"""Helpers shared by the Silver acceptance tests: write Bronze, run, read Delta.

Nothing here knows how a pipeline is built. Tests use only the files under
`bronze_root`, the Delta tables under `lakehouse_root` and the returned result.
"""

from __future__ import annotations

import importlib
import json
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from src.ingestion.base_extractor import to_sydney_iso
from src.quality import contracts as c

REPO_ROOT = Path(__file__).resolve().parents[1]
FIXTURE_BRONZE = REPO_ROOT / "tests" / "fixtures" / "bronze"

SOURCE_SYSTEMS = {
    c.RAW_WEATHER: "open_meteo",
    c.RAW_TRAINS: "tfnsw_sydney_trains",
    c.RAW_HAZARDS: "tfnsw_traffic_hazards",
    c.RAW_STATIC_STOPS: "tfnsw_static_stops",
}


def implementation_exists() -> bool:
    """True when the module named by SILVER_ENTRY_POINT is in the repository."""
    module = c.SILVER_ENTRY_POINT.partition(":")[0]
    return (REPO_ROOT / (module.replace(".", "/") + ".py")).is_file()


def build_silver(
    bronze_root: Path, lakehouse_root: Path, *, inject_anomalies: bool = False
) -> c.SilverRunResult:
    """Call the implementation named by the contract."""
    module, _, name = c.SILVER_ENTRY_POINT.partition(":")
    function: c.BuildSilver = getattr(importlib.import_module(module), name)
    return function(bronze_root, lakehouse_root, inject_anomalies=inject_anomalies)


def utc(text: str) -> datetime:
    """Parse an ISO timestamp without offset as UTC."""
    return datetime.fromisoformat(text).replace(tzinfo=UTC)


def make_batch_id(table: str, ingested: datetime, suffix: str = "0000000a") -> str:
    """Build a batch id in the format the extractors use."""
    return f"{SOURCE_SYSTEMS[table]}_{ingested:%Y%m%dT%H%M%SZ}_{suffix}"


def _bronze_schema(table: str) -> pa.Schema:
    """Schema of the newest real Bronze file of a source, all columns nullable."""
    newest = max((FIXTURE_BRONZE / table).rglob("*.parquet"), key=lambda p: p.name)
    return pa.schema([(f.name, f.type) for f in pq.read_schema(newest)])


def write_batch(
    bronze_root: Path,
    table: str,
    ingested: datetime,
    rows: Sequence[Mapping[str, object]],
    *,
    batch_id: str | None = None,
) -> str:
    """Write one Bronze Parquet file and its SUCCESS manifest; return the batch id.

    A column missing from a row is stored as NULL. Lineage columns are filled in.
    """
    batch_id = batch_id or make_batch_id(table, ingested)
    lineage = {
        "_source_system": SOURCE_SYSTEMS[table],
        "_ingestion_ts_utc": ingested,
        "_batch_id": batch_id,
        "_raw_payload_hash": "0" * 64,
    }
    schema = _bronze_schema(table)
    unknown = {name for row in rows for name in row} - set(schema.names)
    assert not unknown, f"not Bronze columns: {unknown}"
    data = pa.Table.from_pylist([{**row, **lineage} for row in rows], schema=schema)
    folder = bronze_root / table / f"ingestion_date={ingested:%Y-%m-%d}"
    folder.mkdir(parents=True, exist_ok=True)
    pq.write_table(data, folder / f"{table}_{batch_id}.parquet", compression="zstd")
    write_manifest(bronze_root, table, ingested, "SUCCESS", batch_id, len(rows))
    return batch_id


def write_manifest(
    bronze_root: Path,
    table: str,
    ingested: datetime,
    status: str,
    batch_id: str | None = None,
    row_count: int = 0,
) -> str:
    """Write one run manifest in the extractors' layout; return the batch id."""
    batch_id = batch_id or make_batch_id(table, ingested)
    date = f"{ingested:%Y-%m-%d}"
    stem = f"{table}_{batch_id}"
    wrote_file = status == "SUCCESS"
    manifest = {
        "batch_id": batch_id,
        "error_message": "HTTP 503" if status == "FAILED" else None,
        "ingestion_date": date,
        "ingestion_ts_utc": ingested.isoformat(),
        "output_path": (
            f"{table}/ingestion_date={date}/{stem}.parquet" if wrote_file else None
        ),
        "raw_payload_bytes": 0,
        "raw_payload_hash": None if status == "FAILED" else "0" * 64,
        "raw_payload_path": None,
        "row_count": row_count,
        "source_system": SOURCE_SYSTEMS[table],
        "status": status,
        "table_name": table,
    }
    folder = bronze_root / "_manifests" / f"ingestion_date={date}"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / f"{stem}.json").write_text(json.dumps(manifest), encoding="utf-8")
    return batch_id


def weather_row(event: datetime, **changes: object) -> dict[str, object]:
    """A valid weather row; keyword arguments replace values."""
    row: dict[str, object] = {
        "corridor_code": "SYD_CBD",
        "latitude": -33.8688,
        "longitude": 151.2093,
        "event_ts_utc": event,
        "event_ts_sydney": to_sydney_iso(event),
        "temperature_2m": 21.5,
        "relative_humidity_2m": 60,
        "precipitation": 0.2,
        "wind_speed_10m": 12.0,
        "weather_code": 3,
        "api_mode": "forecast",
    }
    return row | changes


def train_row(snapshot: datetime, **changes: object) -> dict[str, object]:
    """A valid stop-level train row; keyword arguments replace values."""
    row: dict[str, object] = {
        "entity_id": "1",
        "trip_id": "TRIP_1",
        "route_id": "NSN_1a",
        "trip_schedule_relationship": "SCHEDULED",
        "stop_id": "STOP_1",
        "arrival_delay_seconds": 60,
        "departure_delay_seconds": 90,
        "stop_schedule_relationship": "SCHEDULED",
        "snapshot_ts_utc": snapshot,
        "event_ts_sydney": to_sydney_iso(snapshot),
        "is_partial_decode": False,
    }
    return row | changes


def hazard_row(updated: datetime, **changes: object) -> dict[str, object]:
    """A valid hazard row inside the Sydney area; arguments replace values."""
    row: dict[str, object] = {
        "hazard_id": "1001",
        "headline": "CRASH Parramatta Road",
        "main_category": "Crash",
        "is_major": False,
        "ended": False,
        "latitude": -33.8688,
        "longitude": 151.2093,
        "created_ts_utc": updated,
        "last_updated_ts_utc": updated,
        "event_ts_sydney": to_sydney_iso(updated),
    }
    return row | changes


def stop_row(stop_id: str | None, snapshot: datetime) -> dict[str, object]:
    """A static GTFS stop."""
    return {
        "stop_id": stop_id,
        "stop_name": f"Station {stop_id}",
        "latitude": -33.8832,
        "longitude": 151.2067,
        "route_lines": "T1",
        "snapshot_ts_utc": snapshot,
        "event_ts_sydney": to_sydney_iso(snapshot),
    }


def open_lakehouse(
    lakehouse_root: Path, bronze_root: Path | None = None
) -> duckdb.DuckDBPyConnection:
    """Load the five output tables, and Bronze as `bronze_<table>`, into DuckDB.

    Bronze tables get `bronze_row_number`, the 1-based position in the file.
    """
    import deltalake

    con = duckdb.connect()
    con.execute(f"SET TimeZone='{c.SESSION_TIMEZONE}'")
    for table in all_output_tables():
        delta = deltalake.DeltaTable(str(lakehouse_root / table))
        con.register("arrow_input", delta.to_pyarrow_table(engine="datafusion"))
        con.execute(f"CREATE TABLE {table} AS SELECT * FROM arrow_input")
        con.unregister("arrow_input")
    for source in c.SOURCES if bronze_root else ():
        if any((bronze_root / source.bronze_table).rglob("*.parquet")):
            glob = (bronze_root / source.bronze_table / "**" / "*.parquet").as_posix()
            con.execute(
                f"CREATE TABLE bronze_{source.bronze_table} AS "
                "SELECT * EXCLUDE (file_row_number), "
                "file_row_number + 1 AS bronze_row_number "
                f"FROM read_parquet('{glob}', union_by_name = true, "
                "file_row_number = true, hive_partitioning = false)"
            )
    return con


def all_output_tables() -> dict[str, tuple[c.Column, ...]]:
    """Output table name -> contract columns."""
    return {
        **{s.silver_table: s.columns for s in c.SOURCES},
        c.SILVER_QUARANTINE: c.QUARANTINE_COLUMNS,
        c.AUDIT_PIPELINE_RUNS: c.AUDIT_COLUMNS,
    }
