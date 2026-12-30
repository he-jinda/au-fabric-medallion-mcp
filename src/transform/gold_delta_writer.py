"""Builds the Gold layer: runs dbt over the stored Silver tables, then writes Delta.

The rules live in `transform/models/gold`. This module loads the input into a
throwaway DuckDB file, refuses incomplete input, runs dbt and its tests, writes the
tables of `gold_contracts.GOLD_TABLES` with MERGE and checks what was stored.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import io
import json
import sys
import tempfile
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from deltalake import DeltaTable

from src.quality import contracts as c
from src.quality import gold_contracts as g
from src.quality.contracts import Column
from src.transform.bronze_batches import find_batches
from src.transform.dbt_runner import run_dbt
from src.transform.delta_tables import (
    arrow_schema,
    check_protocols,
    create_table,
    query,
    read_columns,
)

INPUT_SCHEMA = "gold_input"

# The Silver columns that the Gold models use.
SILVER_INPUT = {
    c.SILVER_WEATHER: [
        "corridor_code",
        "event_ts_utc",
        "temperature_2m",
        "relative_humidity_2m",
        "precipitation",
        "wind_speed_10m",
        "is_forecast",
    ],
    c.SILVER_TRAINS: [
        "trip_id",
        "service_date",
        "stop_id",
        "snapshot_ts_utc",
        "route_id",
        "trip_schedule_relationship",
        "stop_schedule_relationship",
        "arrival_delay_seconds",
        "arrival_time_utc",
    ],
    c.SILVER_HAZARDS: [
        "hazard_id",
        "last_updated_ts_utc",
        "created_ts_utc",
        "main_category",
        "road_name",
        "suburb",
        "is_major",
        "latitude",
        "longitude",
        "_ingestion_ts_utc",
        "_batch_id",
    ],
    c.SILVER_QUARANTINE: ["rule_failed", "raw_payload_json"],
    c.AUDIT_PIPELINE_RUNS: ["source_table", "_batch_id", "ingestion_status"],
}

STATIC_STOP_COLUMNS = (
    Column("stop_id", "VARCHAR"),
    Column("stop_name", "VARCHAR"),
    Column("parent_station", "VARCHAR"),
    Column("latitude", "DOUBLE"),
    Column("longitude", "DOUBLE"),
    Column("route_lines", "VARCHAR"),
    Column("snapshot_ts_utc", c.TIMESTAMP_TYPE, nullable=False),
)
ROUTE_LINE_COLUMNS = (
    Column("route_id", "VARCHAR", nullable=False),
    Column("line_code", "VARCHAR"),
)
CORRIDOR_COLUMNS = (
    Column("corridor_code", "VARCHAR", nullable=False),
    Column("lat", "DOUBLE", nullable=False),
    Column("lon", "DOUBLE", nullable=False),
)
HOLIDAY_COLUMNS = (
    Column("calendar_date", "DATE", nullable=False),
    Column("public_holiday_name", "VARCHAR", nullable=False),
)

# Description -> query that returns the values that make the input unusable.
INPUT_CHECKS = {
    "Static GTFS captures in which every route_lines is NULL": """
        SELECT snapshot_ts_utc FROM gold_input.static_stops
        GROUP BY snapshot_ts_utc HAVING COUNT(NULLIF(route_lines, '')) = 0
    """,
    "Stations without any position": """
        SELECT DISTINCT COALESCE(NULLIF(parent_station, ''), stop_id) AS station_id
        FROM gold_input.static_stops WHERE stop_id <> ''
        GROUP BY snapshot_ts_utc, station_id
        HAVING NOT COALESCE(BOOL_OR(isfinite(latitude) AND isfinite(longitude)), false)
    """,
    "Trains whose route_id is NULL or has no name in any archived payload": """
        SELECT DISTINCT trains.route_id
        FROM (
            SELECT arg_max_null(route_id, snapshot_ts_utc) AS route_id
            FROM gold_input.silver_train_delays
            GROUP BY trip_id, service_date, stop_id
        ) AS trains
        LEFT JOIN gold_input.route_lines AS routes USING (route_id)
        WHERE routes.line_code IS NULL
    """,
    # Without its captures, a hazard would get rows back to its creation.
    "Hazard batches that are not in audit_pipeline_runs": f"""
        SELECT DISTINCT _batch_id FROM gold_input.silver_traffic_hazards
        WHERE _batch_id NOT IN (
            SELECT _batch_id FROM gold_input.audit_pipeline_runs
            WHERE source_table = '{c.RAW_HAZARDS}' AND ingestion_status <> 'FAILED'
        )
    """,
    f"Sydney dates outside dim_date ({g.FIRST_DATE} to {g.LAST_DATE})": f"""
        SELECT DISTINCT CAST(ts AT TIME ZONE '{c.REPORTING_TIMEZONE}' AS DATE) AS day
        FROM (
            SELECT event_ts_utc AS ts FROM gold_input.silver_weather_hourly
            UNION ALL
            SELECT snapshot_ts_utc FROM gold_input.silver_train_delays
            UNION ALL
            SELECT _ingestion_ts_utc FROM gold_input.silver_traffic_hazards
        )
        WHERE day NOT BETWEEN DATE '{g.FIRST_DATE}' AND DATE '{g.LAST_DATE}'
    """,
}


def build_gold(bronze_root: Path, lakehouse_root: Path) -> dict[str, int]:
    """Build every Gold table; see `gold_contracts.BuildGold`."""
    bronze_root = Path(bronze_root).resolve()
    lakehouse_root = Path(lakehouse_root).resolve()
    for table in SILVER_INPUT:
        if not DeltaTable.is_deltatable(str(lakehouse_root / table)):
            raise ValueError(f"No {table} in {lakehouse_root}: build Silver first")
    check_protocols(lakehouse_root, [table.name for table in g.GOLD_TABLES])

    with tempfile.TemporaryDirectory(
        prefix="gold_", ignore_cleanup_errors=True
    ) as temp_dir:
        database = Path(temp_dir) / "gold.duckdb"
        with _connect(database) as con:
            _load_input(con, bronze_root, lakehouse_root)
            _check_input(con)
            _check_against_stored(con, lakehouse_root)
        _check_stored_columns(lakehouse_root)
        try:
            run_dbt(
                database,
                {"build_gold": True, "gold": _dbt_settings()},
                select=["path:models/gold", "path:tests/gold"],
            )
        except RuntimeError as error:
            stations = _stations_to_review(database)
            if not stations:
                raise
            raise RuntimeError(
                "A later timetable disagrees with the first capture of these "
                "stations about a suburban line (ADR-002 section 2.2). Decide, "
                "then add them to REVIEWED_STATION_SCOPE in "
                f"src/quality/contracts.py: {'; '.join(stations)}\n{error}"
            ) from error
        with _connect(database, read_only=True) as con:
            for table in g.GOLD_TABLES:
                _check_required(con, table)
            for table in g.GOLD_TABLES:
                create_table(lakehouse_root / table.name, table.columns)
            return {
                table.name: _write_table(con, lakehouse_root, table)
                for table in g.GOLD_TABLES
            }


def _connect(database: Path, *, read_only: bool = False) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(str(database), read_only=read_only)
    con.execute(f"SET TimeZone = '{c.SESSION_TIMEZONE}'")
    return con


def _stations_to_review(database: Path) -> list[str]:
    """Stations that assert_station_scope_is_reviewed stored, if it ran.

    Called after dbt failed, so it never raises: the dbt error must be shown.
    """
    try:
        with _connect(database, read_only=True) as con:
            stored = con.execute(
                "SELECT table_schema FROM information_schema.tables "
                "WHERE table_name = 'station_scope' ORDER BY table_schema LIMIT 1"
            ).fetchall()
            if not stored:
                return []
            rows = con.execute(
                "SELECT station_id, station_name, distance_to_corridor_km "
                f'FROM "{stored[0][0]}".station_scope ORDER BY station_id'
            ).fetchall()
    except duckdb.Error:
        return []
    return [
        " ".join(filter(None, [station, name])) + f" ({km:.1f} km)"
        for station, name, km in rows
    ]


def _dbt_settings() -> dict[str, Any]:
    """Contract values that the dbt models read as `var("gold")`."""
    return {
        "first_date": g.FIRST_DATE.isoformat(),
        "last_date": g.LAST_DATE.isoformat(),
        "late_after_seconds": g.LATE_AFTER_SECONDS,
        "max_prediction_lead_minutes": g.MAX_PREDICTION_LEAD_MINUTES,
        "moderate_rain_mm": g.MODERATE_RAIN_MM,
        "earth_radius_km": g.EARTH_RADIUS_KM,
        "commute_bands": [vars(band) for band in g.COMMUTE_BANDS],
        "off_peak": g.OFF_PEAK,
        "max_corridor_distance_km": c.MAX_CORRIDOR_DISTANCE_KM,
        "outside_corridor_code": c.OUTSIDE_CORRIDOR_CODE,
        "suburban_line_pattern": c.SUBURBAN_LINE_PATTERN.pattern,
        "reviewed_station_scope": list(c.REVIEWED_STATION_SCOPE),
        "non_passenger_labels": list(c.NON_PASSENGER_ROUTE_LABELS),
        "station_tracked_columns": list(c.STATION_TRACKED_COLUMNS),
        "station_sk_separator": c.STATION_SK_SEPARATOR,
    }


def _check_stored_columns(lakehouse_root: Path) -> None:
    """Refuse tables from an older contract: MERGE leaves out columns they lack.

    Runs after the stored station history was compared with Bronze, which is not
    possible once `dim_station_scd2` has been moved away.
    """
    changed = [
        table.name
        for table in g.GOLD_TABLES
        if DeltaTable.is_deltatable(str(lakehouse_root / table.name))
        and pa.schema(DeltaTable(lakehouse_root / table.name).schema().to_arrow())
        != arrow_schema(table.columns)
    ]
    if changed:
        raise RuntimeError(
            f"Stored columns or types differ from gold_contracts.py: "
            f"{', '.join(changed)}. Move these tables out of {lakehouse_root} and run "
            "again; every run calculates Gold in full"
        )


# --- Input -------------------------------------------------------------------


def _load_input(
    con: duckdb.DuckDBPyConnection, bronze_root: Path, lakehouse_root: Path
) -> None:
    stops, route_lines = _read_static(bronze_root)
    tables = {
        name: read_columns(lakehouse_root / name, columns)
        for name, columns in SILVER_INPUT.items()
    }
    tables["static_stops"] = stops
    tables["route_lines"] = _rows(ROUTE_LINE_COLUMNS, route_lines.items())
    tables["corridors"] = _rows(
        CORRIDOR_COLUMNS, [(x.code, x.latitude, x.longitude) for x in c.CORRIDORS]
    )
    tables["corridor_names"] = _rows(
        g.DIM_CORRIDOR_COLUMNS,
        [(*names, i) for i, names in enumerate(g.CORRIDOR_NAMES.items(), start=1)],
    )
    tables["nsw_public_holidays"] = _rows(
        HOLIDAY_COLUMNS, g.NSW_PUBLIC_HOLIDAYS.items()
    )
    con.execute(f"CREATE SCHEMA {INPUT_SCHEMA}")
    for name, rows in tables.items():
        con.register("arrow_input", rows)
        con.execute(f"CREATE TABLE {INPUT_SCHEMA}.{name} AS SELECT * FROM arrow_input")
        con.unregister("arrow_input")


def _rows(columns: Sequence[Column], rows: Any) -> pa.Table:
    names = [column.name for column in columns]
    return pa.Table.from_pylist(
        [dict(zip(names, row, strict=True)) for row in rows],
        schema=arrow_schema(columns),
    )


def _read_static(bronze_root: Path) -> tuple[pa.Table, dict[str, str | None]]:
    """Stops of every static GTFS capture, and the newest line of every route."""
    captures = []
    # Raises when a capture was lost, which would change the station history.
    for batch in find_batches([bronze_root], c.RAW_STATIC_STOPS):
        if batch.bronze_rows == 0:
            continue
        stops = _read_stops(bronze_root, batch.batch_id)
        captured = stops.column("snapshot_ts_utc")[0].as_py()
        captures.append((captured, stops, _read_routes(bronze_root, batch.batch_id)))
    if not captures:
        raise ValueError(f"No static GTFS capture in {bronze_root}")
    captures.sort(key=lambda capture: capture[0])
    route_lines: dict[str, str | None] = {}
    for _, _, routes in captures:
        route_lines |= routes
    return pa.concat_tables([stops for _, stops, _ in captures]), route_lines


def _read_stops(bronze_root: Path, batch_id: str) -> pa.Table:
    [path] = (bronze_root / c.RAW_STATIC_STOPS).rglob(f"*_{batch_id}.parquet")
    names = [column.name for column in STATIC_STOP_COLUMNS]
    with pq.ParquetFile(path) as parquet:
        return parquet.read(names).select(names).cast(arrow_schema(STATIC_STOP_COLUMNS))


def _read_routes(bronze_root: Path, batch_id: str) -> dict[str, str | None]:
    """route_id -> line name, from the `routes.txt` that was archived with a batch."""
    folder = bronze_root / "_raw_payloads" / c.RAW_STATIC_STOPS
    paths = list(folder.rglob(f"*_{batch_id}.stops_routes.json.gz"))
    if len(paths) != 1:
        raise ValueError(
            f"Expected one archived payload of batch {batch_id}, found {len(paths)}"
        )
    text = json.loads(gzip.decompress(paths[0].read_bytes()))["routes_txt"]
    return {
        row["route_id"].strip(): row["route_short_name"].strip()
        or row["route_long_name"].strip()
        or None
        for row in csv.DictReader(io.StringIO(text))
    }


def _check_input(con: duckdb.DuckDBPyConnection) -> None:
    for problem, sql in INPUT_CHECKS.items():
        values = [row[0] for row in con.execute(sql).fetchall()]
        if values:
            raise ValueError(f"{problem}: {len(values)}, such as {values[0]}")


def _check_against_stored(con: duckdb.DuckDBPyConnection, lakehouse_root: Path) -> None:
    """Refuse input that would delete history or a whole fact table."""
    facts = {
        c.SILVER_WEATHER: g.FACT_WEATHER,
        c.SILVER_TRAINS: g.FACT_TRAINS,
        c.SILVER_HAZARDS: g.FACT_HAZARDS,
    }
    for source, fact in facts.items():
        path = lakehouse_root / fact
        [rows] = con.execute(f"SELECT COUNT(*) FROM {INPUT_SCHEMA}.{source}").fetchone()
        if rows == 0 and DeltaTable.is_deltatable(str(path)):
            stored = DeltaTable(path).count()
            if stored:
                raise ValueError(f"{source} is empty, but {fact} has {stored} rows")

    path = lakehouse_root / g.DIM_STATION
    if DeltaTable.is_deltatable(str(path)):
        con.register("stored", read_columns(path, ["valid_from_utc", "valid_to_utc"]))
        missing = con.execute(
            f"""
            SELECT DISTINCT used_ts_utc
            FROM (
                SELECT unnest([valid_from_utc, valid_to_utc]) AS used_ts_utc FROM stored
            )
            WHERE used_ts_utc IS NOT NULL
                AND used_ts_utc NOT IN (
                    SELECT snapshot_ts_utc FROM {INPUT_SCHEMA}.static_stops
                )
            """
        ).fetchall()
        con.unregister("stored")
        if missing:
            raise ValueError(
                f"{g.DIM_STATION} uses a static GTFS capture that is not in Bronze: "
                f"{missing[0][0]}"
            )


# --- Output ------------------------------------------------------------------


def _check_required(con: duckdb.DuckDBPyConnection, table: g.GoldTable) -> None:
    """Find NULL in a required column before the first table is written."""
    names = [column.name for column in table.columns if not column.nullable]
    counts = con.execute(
        "SELECT "
        + ", ".join(f"COUNT(*) FILTER (WHERE {name} IS NULL)" for name in names)
        + f" FROM {table.name}"
    ).fetchone()
    found = {name: rows for name, rows in zip(names, counts, strict=True) if rows}
    if found:
        raise RuntimeError(f"{table.name} has NULL in required columns: {found}")


def _write_table(
    con: duckdb.DuckDBPyConnection, lakehouse_root: Path, table: g.GoldTable
) -> int:
    """MERGE the full result, check the stored table and return its rows."""
    path = lakehouse_root / table.name
    _merge(con, path, table)
    keys = ", ".join(table.key)
    [expected] = con.execute(f"SELECT COUNT(*) FROM {table.name}").fetchone()
    con.register("stored", read_columns(path, list(table.key)))
    rows, distinct_keys, common_keys = con.execute(
        f"""
        SELECT
            (SELECT COUNT(*) FROM stored),
            (SELECT COUNT(*) FROM (SELECT DISTINCT {keys} FROM stored)),
            (SELECT COUNT(*) FROM stored SEMI JOIN {table.name} USING ({keys}))
        """
    ).fetchone()
    con.unregister("stored")
    if not rows == distinct_keys == common_keys == expected:
        raise RuntimeError(
            f"{table.name} is not as calculated: {expected} rows expected, {rows} "
            f"stored, {distinct_keys} distinct keys, {common_keys} expected keys"
        )
    return rows


def _merge(con: duckdb.DuckDBPyConnection, path: Path, table: g.GoldTable) -> None:
    """Insert and update all rows, and delete those that are no longer calculated."""
    (
        DeltaTable(path)
        .merge(
            query(con, f"SELECT * FROM {table.name}", table.columns),
            predicate=" AND ".join(f"t.{key} = s.{key}" for key in table.key),
            source_alias="s",
            target_alias="t",
        )
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .when_not_matched_by_source_delete()
        .execute()
    )


def main(argv: Sequence[str] | None = None) -> int:
    """Command line entry point."""
    parser = argparse.ArgumentParser(description="Build the Gold Delta tables.")
    parser.add_argument("--bronze-root", type=Path, required=True)
    parser.add_argument("--lakehouse-root", type=Path, required=True)
    args = parser.parse_args(argv)
    for table, rows in build_gold(args.bronze_root, args.lakehouse_root).items():
        print(f"{table}: {rows}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
