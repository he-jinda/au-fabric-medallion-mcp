"""Checks of the stored lakehouse tables. They only read, and work without MCP.

Every function returns finished figures, so that an AI assistant does not have to
calculate. No answer holds text from the original sources: it is written by people
outside this project and could contain instructions for the assistant.
"""

from __future__ import annotations

import json
import math
import re
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
from deltalake import DeltaTable

from src.quality import contracts as c
from src.quality import gold_contracts as g
from src.transform.delta_tables import arrow_schema, read_columns

# Every stored table, Silver first.
TABLES: dict[str, tuple[c.Column, ...]] = {
    **{source.silver_table: source.columns for source in c.SOURCES},
    c.SILVER_QUARANTINE: c.QUARANTINE_COLUMNS,
    c.AUDIT_PIPELINE_RUNS: c.AUDIT_COLUMNS,
    **{table.name: table.columns for table in g.GOLD_TABLES},
}


def _with_limits(condition: str) -> str:
    """Write the limits after their names in a rule, such as TEMPERATURE_C."""
    for name, bounds in vars(c).items():
        if isinstance(bounds, c.Bounds):
            upper = "no limit" if bounds.upper is None else f"{bounds.upper:g}"
            limits = f"{name} ({bounds.lower:g} to {upper})"
            condition = condition.replace(name, limits)
    stop_columns = ", ".join(c.TRAIN_STOP_LEVEL_COLUMNS)
    return condition.replace("TRAIN_STOP_LEVEL_COLUMNS", stop_columns)


RULES = {
    source.bronze_table: {
        rule.rule_id: _with_limits(rule.condition) for rule in source.rules
    }
    for source in c.SOURCES
}
UNKNOWN = "NOT_IN_CONTRACT"

# What each check reads, apart from the duplicate checks, which read the merge key.
_FIELDS_READ = {
    "WEATHER_NULL_KEY": ("corridor_code", "event_ts_utc"),
    "TEMP_OUT_OF_BOUNDS": ("temperature_2m",),
    "HUMIDITY_OUT_OF_BOUNDS": ("relative_humidity_2m",),
    "NEGATIVE_PRECIPITATION": ("precipitation",),
    "TRAIN_NO_STOP_TIME_UPDATE": (
        "trip_id",
        "snapshot_ts_utc",
        *c.TRAIN_STOP_LEVEL_COLUMNS,
    ),
    "PROTOBUF_DECODE_PARTIAL": (
        "is_partial_decode",
        "trip_id",
        "stop_id",
        "snapshot_ts_utc",
    ),
    "TRAIN_NULL_KEY": ("trip_id", "stop_id", "snapshot_ts_utc"),
    "UNMATCHED_STOP_ID": ("stop_id",),
    "DELAY_OUT_OF_BOUNDS": ("arrival_delay_seconds",),
    "HAZARD_NULL_KEY": ("hazard_id", "last_updated_ts_utc"),
    "INVALID_SYDNEY_COORDS": ("latitude", "longitude"),
}
FIELDS_READ = _FIELDS_READ | {
    source.rules[-1].rule_id: source.merge_key for source in c.SOURCES
}

MAX_EXAMPLES = 10
# The same limits as in the Power BI report.
SMALLEST_GROUP = 100
ENOUGH_DAYS = 30

# Text that can only be a number or a time.
_NUMBER_OR_TIME = re.compile(r"[0-9 :.+TZ-]{1,40}", re.ASCII)
# Time and random part of a batch id. The part before it is text.
_BATCH_SUFFIX = re.compile(r"\d{8}T\d{6}Z_[0-9a-f]{8}$", re.ASCII)
_COLUMN_NAME = re.compile(r"[a-z0-9_]{1,40}", re.ASCII)


class CheckError(Exception):
    """A problem to show to the user. The message holds no path and no data."""


def _stored_tables(root: Path) -> set[str]:
    if not root.is_dir():
        raise CheckError("The lakehouse folder does not exist. Build the tables first.")
    return {name for name in TABLES if DeltaTable.is_deltatable(str(root / name))}


def _read(root: Path, table: str, columns: Sequence[str]) -> pa.Table:
    """Read some columns, after checking that they are as in the contract."""
    if table not in _stored_tables(root):
        raise CheckError(f"Table {table} is missing. Build the tables first.")
    stored = pa.schema(DeltaTable(root / table).schema().to_arrow())
    for expected in arrow_schema(TABLES[table]):
        if expected.name in columns and (
            expected.name not in stored.names
            or _describe(stored.field(expected.name)) != _describe(expected)
        ):
            raise CheckError(
                f"Column {expected.name} of table {table} is missing or not as in "
                "the contract. Run validate_schema_drift."
            )
    return read_columns(root / table, list(columns))


def _connect(**tables: pa.Table) -> duckdb.DuckDBPyConnection:
    """An in-memory database that cannot reach files, extensions or the network."""
    con = duckdb.connect()
    # In this order: the time zone needs icu, and nothing can change after the lock.
    con.execute("LOAD icu")
    con.execute(f"SET TimeZone = '{c.SESSION_TIMEZONE}'")
    con.execute("SET enable_external_access = false")
    con.execute("SET lock_configuration = true")
    for name, rows in tables.items():
        con.register(name, rows)
    return con


def _rows(
    con: duckdb.DuckDBPyConnection, sql: str, parameters: Sequence[Any] = ()
) -> list[dict[str, Any]]:
    return con.execute(sql, list(parameters)).to_arrow_table().to_pylist()


# --- Row counts --------------------------------------------------------------

_SILVER_TABLES = {source.bronze_table: source.silver_table for source in c.SOURCES}
_SOURCES_SQL = f"""
WITH known AS (
    SELECT unnest(?) AS source
),
audit_rows AS (
    SELECT
        source_table AS source,
        _batch_id,
        count(*) > 1 AS is_repeated,
        bool_and(ingestion_status IN ('FAILED', 'EMPTY')) AS is_failed,
        sum(bronze_rows) AS bronze_rows,
        sum(rows_offered_to_merge) AS rows_offered_to_merge,
        try_strptime(
            regexp_extract(_batch_id, '_([0-9]{{8}}T[0-9]{{6}}Z)_', 1),
            '%Y%m%dT%H%M%SZ'
        ) AS captured
    FROM audit
    GROUP BY source_table, _batch_id
),
set_aside AS (
    SELECT source_table AS source, _batch_id, count(*) AS n
    FROM quarantine
    GROUP BY ALL
),
-- A full join, so that rows set aside for a capture without an audit row count.
captures AS (
    SELECT
        coalesce(a.source, q.source) AS source,
        a._batch_id IS NOT NULL AS is_audited,
        coalesce(a.is_repeated, false) AS is_repeated,
        coalesce(a.is_failed, false) AS is_failed,
        a.captured,
        coalesce(a.bronze_rows, 0) AS source_rows,
        coalesce(a.rows_offered_to_merge, 0) AS accepted,
        coalesce(q.n, 0) AS set_aside,
        source_rows - accepted - set_aside AS unexplained
    FROM audit_rows a
    FULL JOIN set_aside q ON a.source = q.source AND a._batch_id = q._batch_id
)
SELECT
    coalesce(k.source, '{UNKNOWN}') AS source,
    count(*) FILTER (c.is_audited) AS captures,
    count(*) FILTER (c.is_failed) AS failed_or_empty_captures,
    count(*) FILTER (c.is_repeated) AS captures_listed_twice,
    strftime(max(c.captured) FILTER (NOT c.is_failed), '%Y-%m-%dT%H:%M:%SZ')
        AS latest_good_capture_utc,
    coalesce(sum(c.source_rows), 0)::BIGINT AS source_rows,
    coalesce(sum(c.accepted), 0)::BIGINT AS accepted_rows,
    coalesce(sum(c.set_aside), 0)::BIGINT AS set_aside_rows,
    coalesce(sum(c.unexplained), 0)::BIGINT AS unexplained_rows,
    count(*) FILTER (c.unexplained <> 0) AS captures_with_unexplained_rows
FROM known k
FULL JOIN captures c ON k.source = c.source
GROUP BY ALL
ORDER BY source
"""


def row_counts(root: Path) -> dict[str, Any]:
    """Rows per table, and what happened to the rows of each source."""
    stored = _stored_tables(root)
    problems = [f"Table {name} is missing." for name in TABLES if name not in stored]
    tables = {
        name: DeltaTable(root / name).to_pyarrow_dataset().count_rows()
        if name in stored
        else None
        for name in TABLES
    }
    problems += [
        f"Table {name} is empty."
        for name, rows in tables.items()
        if rows == 0 and name != c.SILVER_QUARANTINE
    ]

    sources = None
    try:
        audit = _read(
            root,
            c.AUDIT_PIPELINE_RUNS,
            [
                "source_table",
                "_batch_id",
                "ingestion_status",
                "bronze_rows",
                "rows_offered_to_merge",
            ],
        )
        quarantine = _read(root, c.SILVER_QUARANTINE, ["source_table", "_batch_id"])
    except CheckError as error:
        problems.append(f"The rows per source cannot be checked. {error}")
    else:
        with _connect(audit=audit, quarantine=quarantine) as con:
            sources = _rows(con, _SOURCES_SQL, [list(RULES)])
        for row in sources:
            name = row["source"]
            silver_rows = tables.get(_SILVER_TABLES.get(name, "")) or 0
            if row["captures_with_unexplained_rows"]:
                problems.append(
                    f"{name}: rows are not explained in "
                    f"{row['captures_with_unexplained_rows']} captures."
                )
            if row["captures_listed_twice"]:
                problems.append(
                    f"{name}: {row['captures_listed_twice']} captures are in the audit "
                    "table more than once, so the figures of this source are too high."
                )
            if name == UNKNOWN:
                problems.append("There are rows of a source without a contract.")
            elif row["captures"] == row["failed_or_empty_captures"]:
                problems.append(f"{name}: no successful capture.")
            elif silver_rows > row["accepted_rows"]:
                problems.append(f"{name}: the Silver table has too many rows.")
    return {
        "result": "PROBLEMS" if problems else "OK",
        "problems": problems,
        "rows_per_table": tables,
        "sources": sources,
        "note": (
            "unexplained_rows = source_rows - accepted_rows - set_aside_rows, and "
            "should be 0. A Silver table can have fewer rows than accepted_rows, "
            "because the same item can appear in many captures. failed_or_empty_"
            "captures are only counted, not listed as a problem. Not found here: "
            "single rows lost from a Silver or Gold table after the build, and a "
            "capture that is missing in the audit table without rows in quarantine."
        ),
    }


# --- Quarantine --------------------------------------------------------------


def _safe(value: Any) -> Any:
    """Numbers, times and flags as they are; of other text only the length."""
    if isinstance(value, float) and not math.isfinite(value):
        return str(value)
    if value is None or isinstance(value, bool | int | float):
        return value
    if isinstance(value, str) and _NUMBER_OR_TIME.fullmatch(value):
        return value
    return f"(text, {len(str(value))} characters, not shown)"


def _example(row: Mapping[str, Any]) -> dict[str, Any]:
    known = row["rule_failed"] in RULES.get(row["source_table"], {})
    fields = FIELDS_READ[row["rule_failed"]] if known else ()
    batch = _BATCH_SUFFIX.search(row["_batch_id"])
    try:
        payload = json.loads(row["raw_payload_json"])
    except ValueError:
        payload = None
    if not isinstance(payload, dict):
        values: Any = "The stored source row is not readable."
    else:
        values = {name: _safe(payload[name]) for name in fields if name in payload}
    return {
        "source": row["source_table"] if known else UNKNOWN,
        "check": row["rule_failed"] if known else UNKNOWN,
        "batch_id_ends_with": batch[0] if batch else UNKNOWN,
        "bronze_row_number": row["bronze_row_number"],
        "values": values,
    }


def quarantine(
    root: Path, source: str | None = None, check: str | None = None, examples: int = 0
) -> dict[str, Any]:
    """Rows that failed a check, per source and check, with a few examples."""
    if source is not None and source not in RULES:
        raise CheckError("Unknown source.")
    if check is not None and check not in FIELDS_READ:
        raise CheckError("Unknown check.")
    if source and check and check not in RULES[source]:
        raise CheckError(f"{check} is not a check of {source}.")
    if not 0 <= examples <= MAX_EXAMPLES:
        raise CheckError(f"examples must be from 0 to {MAX_EXAMPLES}.")

    columns = ["source_table", "rule_failed"]
    if examples:
        columns += ["_batch_id", "bronze_row_number", "_ingestion_ts_utc"]
        columns += ["raw_payload_json"]
    rows = _read(root, c.SILVER_QUARANTINE, columns)
    chosen = "(?1 IS NULL OR source_table = ?1) AND (?2 IS NULL OR rule_failed = ?2)"
    with _connect(quarantine=rows) as con:
        counts = _rows(
            con,
            "SELECT source_table, rule_failed, count(*) AS n FROM quarantine "
            f"WHERE {chosen} GROUP BY ALL "
            "ORDER BY n DESC, source_table, rule_failed",
            [source, check],
        )
        found = (
            _rows(
                con,
                f"SELECT * FROM quarantine WHERE {chosen} ORDER BY "
                "_ingestion_ts_utc DESC, source_table, _batch_id, bronze_row_number "
                "LIMIT ?3",
                [source, check, examples],
            )
            if examples
            else []
        )
    checks = []
    for row in counts:
        meaning = RULES.get(row["source_table"], {}).get(row["rule_failed"])
        checks.append(
            {
                "source": row["source_table"] if meaning else UNKNOWN,
                "check": row["rule_failed"] if meaning else UNKNOWN,
                "rows": row["n"],
                "a_row_fails_when": meaning,
            }
        )
    return {
        "rows": sum(row["n"] for row in counts),
        "checks": checks,
        "examples": [_example(row) for row in found],
        "note": (
            "A row that fails a check is kept here and does not enter Silver. The "
            "same item can appear in many captures, so rows are not separate events. "
            "INVALID_SYDNEY_COORDS mostly marks valid incidents outside Sydney, and "
            "TRAIN_NO_STOP_TIME_UPDATE marks messages about a whole trip. Examples "
            "are the latest rows and show only the values that the check reads. "
            "batch_id_ends_with and bronze_row_number find the row in Bronze."
        ),
    }


# --- Schema ------------------------------------------------------------------


def _describe(field: pa.Field) -> str:
    # The type of a nested column holds the names inside it, which could be any text.
    name = "nested" if pa.types.is_nested(field.type) else str(field.type)
    return f"{name}{'' if field.nullable else ' not null'}"


def schema_drift(root: Path) -> dict[str, Any]:
    """Differences between the stored tables and the data contracts."""
    stored_tables = _stored_tables(root)
    drift: list[dict[str, Any]] = []
    for table, columns in TABLES.items():
        if table not in stored_tables:
            drift.append({"table": table, "problem": "The table is missing."})
            continue
        delta = DeltaTable(root / table)
        expected = {field.name: field for field in arrow_schema(columns)}
        stored = {field.name: field for field in pa.schema(delta.schema().to_arrow())}
        version = delta.protocol().min_reader_version
        found = {
            "missing_columns": [name for name in expected if name not in stored],
            "extra_columns": [
                name if _COLUMN_NAME.fullmatch(name) else "(unusual name, not shown)"
                for name in stored
                if name not in expected
            ],
            "changed_columns": [
                {
                    "column": name,
                    "contract": _describe(field),
                    "stored": _describe(stored[name]),
                }
                for name, field in expected.items()
                if name in stored and _describe(field) != _describe(stored[name])
            ],
            "delta_reader_version": (
                None if version == c.DELTA_READER_VERSION else version
            ),
        }
        if found := {key: value for key, value in found.items() if value}:
            drift.append({"table": table, **found})
    return {
        "result": "DRIFT" if drift else "OK",
        "tables_checked": len(TABLES),
        "tables_with_drift": len(drift),
        "drift": drift,
        "note": (
            "Compares column names, types and NOT NULL with src/quality/contracts.py "
            "and gold_contracts.py. The Delta reader version must be "
            f"{c.DELTA_READER_VERSION}, or Power BI Direct Lake cannot read the table. "
            "The order of the columns and the values are not checked."
        ),
    }


# --- Rain and delays ---------------------------------------------------------

_RAIN_SQL = f"""
WITH bands AS (
    SELECT * FROM (VALUES
        ('NONE', 1, 'no rain'),
        ('LIGHT', 2, 'more than 0 and less than {g.MODERATE_RAIN_MM:g} mm in the hour'),
        ('MODERATE_PLUS', 3, '{g.MODERATE_RAIN_MM:g} mm or more in the hour')
    ) AS t (rain_band, position, meaning)
),
chosen AS (
    SELECT * FROM impact WHERE list_contains($1, corridor_code)
)
SELECT
    b.rain_band,
    any_value(b.meaning) AS meaning,
    count(v.rain_band) AS stop_records,
    count(*) FILTER (v.is_delayed_gt_5min) AS late_stop_records,
    CASE WHEN stop_records >= {SMALLEST_GROUP}
        THEN round(100.0 * late_stop_records / stop_records, 2)::DOUBLE
    END AS late_percent,
    count(DISTINCT v.weather_hour_utc) AS clock_hours,
    count(DISTINCT v.date_key) AS days
FROM bands b
LEFT JOIN chosen v ON v.rain_band = b.rain_band
GROUP BY b.rain_band, b.position
ORDER BY b.position
"""


def rain_vs_delays(root: Path, corridor: str | None = None) -> dict[str, Any]:
    """Share of late train stops for each amount of rain."""
    known = [x.code for x in c.CORRIDORS]
    if corridor is not None and corridor not in known:
        raise CheckError("Unknown corridor.")
    chosen = [corridor] if corridor else known
    impact = _read(
        root,
        g.VIEW_RAIN_DELAY,
        [
            "corridor_code",
            "rain_band",
            "is_delayed_gt_5min",
            "weather_hour_utc",
            "date_key",
        ],
    )
    with _connect(impact=impact) as con:
        bands = _rows(con, _RAIN_SQL, [chosen])
        [period] = _rows(
            con,
            "SELECT count(*) AS stop_records, count(DISTINCT date_key) AS days, "
            "strftime(strptime(min(date_key)::VARCHAR, '%Y%m%d'), '%Y-%m-%d') "
            "AS first_day, "
            "strftime(strptime(max(date_key)::VARCHAR, '%Y%m%d'), '%Y-%m-%d') "
            "AS last_day FROM impact WHERE list_contains($1, corridor_code)",
            [chosen],
        )
        [outside] = _rows(
            con,
            "SELECT count(*) AS n FROM impact "
            "WHERE NOT list_contains($1, corridor_code)",
            [known],
        )
    warnings = []
    if period["days"] < ENOUGH_DAYS:
        warnings.append(
            f"Fewer than {ENOUGH_DAYS} days of data: this checks the pipeline and is "
            "not a finding."
        )
    if missing := period["stop_records"] - sum(x["stop_records"] for x in bands):
        warnings.append(f"{missing} stop records have an unknown rain band.")
    if outside["n"]:
        warnings.append(
            f"{outside['n']} stop records of an unknown corridor are left out."
        )
    return {
        "corridor": corridor or "all four corridors",
        **period,
        "rain_bands": bands,
        "warnings": warnings,
        "note": (
            "Only stops in the four corridors that count in the on-time rate and are "
            "matched to weather that is no longer a forecast, so there are fewer rows "
            "and days than in fact_train_delays. "
            f"Late means more than {g.LATE_AFTER_SECONDS // 60} minutes, by the latest "
            "published delay; this is not the official TfNSW figure. Trains in the "
            "same hour share the same weather, so judge a figure by clock_hours and "
            "days, not by stop_records. late_percent is empty below "
            f"{SMALLEST_GROUP} stop records. The figures show a correlation, not a "
            "cause: time of day and line are not taken into account."
        ),
    }
