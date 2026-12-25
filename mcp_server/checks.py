"""Checks of the stored lakehouse tables. They only read, and work without MCP.

Every function returns finished figures, so that an AI assistant does not have to
calculate. Text from the original sources is not shown, because it is written by people
outside this project and could contain instructions for the assistant. The exception:
`delays` shows short names of lines and stations from the official timetable.
"""

from __future__ import annotations

import json
import math
import re
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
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
FEW_DAYS = (
    f"Fewer than {ENOUGH_DAYS} days of data: this checks the pipeline and is not a "
    "finding."
)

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


# --- Capture gaps ------------------------------------------------------------

# Captures wanted per day and the lowest acceptable share, as in
# snapshot_healthcheck.yml. Weather has one capture a day, so its hours are checked.
CAPTURES_PER_DAY = {c.RAW_TRAINS: 30, c.RAW_HAZARDS: 17}
MIN_CAPTURE_PERCENT, MAX_CAPTURE_PERCENT = 70, 150
MAX_AGE_HOURS = {c.RAW_TRAINS: 24, c.RAW_HAZARDS: 24, c.RAW_WEATHER: 36}
# First and last slot of scheduled_ingest.yml (UTC): 06:37 to 23:07 in summer time,
# one hour earlier in winter time. A capture day starts with the first slot, so a slot
# that GitHub delivers after midnight still counts for its own day.
FIRST_SLOT, LAST_SLOT = "19:37", "12:07"
WORST_DAYS, LATEST_DAYS = 5, 7

# An EMPTY capture is a completed one, as in cadence.py: there was nothing to report.
_CAPTURED_SQL = f"""
SELECT
    source_table AS source,
    bool_and(ingestion_status = 'FAILED') AS is_failed,
    try_strptime(
        regexp_extract(_batch_id, '_([0-9]{{8}}T[0-9]{{6}}Z)_', 1), '%Y%m%dT%H%M%SZ'
    ) AS at_utc,
    (at_utc - INTERVAL '{FIRST_SLOT}')::DATE + 1 AS sydney_day
FROM audit
GROUP BY source_table, _batch_id
"""
# The days start with the first capture of trains or hazards, because weather can be
# older. They end with the last capture of any source, so that a source that stopped
# has days with 0 captures. A day is complete if a capture came after its last slot.
_CAPTURE_DAYS_SQL = f"""
WITH period AS (
    SELECT
        min(at_utc) FILTER (list_contains($3, source)) AS first_utc,
        max(at_utc) FILTER (list_contains($4, source)) AS last_utc
    FROM captured
),
calendar AS (
    SELECT
        day::DATE AS sydney_day,
        day - INTERVAL 1 DAY + INTERVAL '{FIRST_SLOT}' AS opens,
        day + INTERVAL '{LAST_SLOT}' AS closes,
        last_utc >= closes AS is_complete
    FROM period, unnest(generate_series(
        first_utc::DATE::TIMESTAMP, last_utc::DATE + INTERVAL 1 DAY, INTERVAL 1 DAY
    )) AS t (day)
    WHERE first_utc <= opens AND last_utc >= opens
),
completed AS (
    SELECT * FROM captured WHERE source = $1 AND NOT is_failed
),
-- Gaps are inside the scheduled time: captures at night were started by hand or late.
points AS (
    SELECT sydney_day, at_utc AS point
    FROM completed JOIN calendar USING (sydney_day)
    WHERE at_utc < closes
    UNION ALL
    SELECT sydney_day, unnest([opens, closes]) FROM calendar
),
gaps AS (
    SELECT
        sydney_day,
        lag(point) OVER (PARTITION BY sydney_day ORDER BY point) AS gap_from,
        point AS gap_to
    FROM points
),
longest AS (
    SELECT sydney_day, gap_from, gap_to
    FROM gaps
    WHERE gap_from IS NOT NULL
    QUALIFY row_number() OVER (
        PARTITION BY sydney_day ORDER BY gap_to - gap_from DESC, gap_from
    ) = 1
),
counts AS (
    SELECT sydney_day, count(*) AS n FROM completed GROUP BY sydney_day
)
SELECT
    is_complete,
    strftime(sydney_day, '%Y-%m-%d') AS sydney_day,
    coalesce(n, 0) AS captures,
    round(100.0 * captures / $2, 1)::DOUBLE AS percent_of_target,
    round(epoch(gap_to - gap_from) / 60)::BIGINT AS longest_gap_minutes,
    strftime(gap_from AT TIME ZONE 'UTC' AT TIME ZONE 'Australia/Sydney', '%H:%M')
        AS gap_from,
    strftime(gap_to AT TIME ZONE 'UTC' AT TIME ZONE 'Australia/Sydney', '%H:%M')
        AS gap_to
FROM calendar
JOIN longest USING (sydney_day)
LEFT JOIN counts USING (sydney_day)
ORDER BY sydney_day
"""
_WEATHER_HOURS_SQL = """
WITH corridors AS (
    SELECT unnest($1) AS corridor_code
),
hours AS (
    SELECT DISTINCT corridor_code, event_ts_utc FROM weather
    SEMI JOIN corridors USING (corridor_code)
),
period AS (
    SELECT
        coalesce(date_diff('hour', min(event_ts_utc), max(event_ts_utc)) + 1, 0) AS n
    FROM hours
)
SELECT
    n AS hours_per_corridor,
    n * (SELECT count(*) FROM corridors) - (SELECT count(*) FROM hours)
        AS missing_hours
FROM period
"""


def _day_summary(source: str, found: list[dict[str, Any]]) -> dict[str, Any]:
    target = CAPTURES_PER_DAY[source]
    days = [row | {} for row in found if row["is_complete"]]
    for day in days:
        del day["is_complete"]
    unfinished = [row for row in found if not row["is_complete"]]
    captures, wanted = sum(day["captures"] for day in days), target * len(days)
    share = [100 * day["captures"] / target for day in days]
    return {
        "wanted_per_day": target,
        "complete_days": len(days),
        "captures_on_complete_days": captures,
        "wanted_on_complete_days": wanted,
        "percent_of_target": round(100 * captures / wanted, 1) if wanted else None,
        "days_below_limit": sum(x < MIN_CAPTURE_PERCENT for x in share),
        "days_above_limit": sum(x > MAX_CAPTURE_PERCENT for x in share),
        "worst_days": sorted(
            days, key=lambda day: (day["captures"], -day["longest_gap_minutes"])
        )[:WORST_DAYS],
        "latest_days": days[-LATEST_DAYS:],
        "day_not_complete": {
            name: unfinished[-1][name] for name in ("sydney_day", "captures")
        }
        if unfinished
        else None,
    }


def capture_gaps(root: Path, now: datetime | None = None) -> dict[str, Any]:
    """Captures per day against the target, the longest gaps, and missing weather."""
    audit = _read(
        root, c.AUDIT_PIPELINE_RUNS, ["source_table", "_batch_id", "ingestion_status"]
    )
    weather = _read(root, g.FACT_WEATHER, ["corridor_code", "event_ts_utc"])
    with _connect(audit=audit, weather=weather) as con:
        captured = con.execute(_CAPTURED_SQL).to_arrow_table()
        con.register("captured", captured)
        latest = dict(
            con.execute(
                "SELECT source, max(at_utc) FROM captured WHERE NOT is_failed "
                "GROUP BY source"
            ).fetchall()
        )
        days = {
            source: _rows(
                con,
                _CAPTURE_DAYS_SQL,
                [source, target, list(CAPTURES_PER_DAY), list(MAX_AGE_HOURS)],
            )
            for source, target in CAPTURES_PER_DAY.items()
        }
        [hours] = _rows(con, _WEATHER_HOURS_SQL, [[x.code for x in c.CORRIDORS]])
    without_time = captured["at_utc"].null_count

    now = now or datetime.now(UTC)
    problems, ages = [], {}
    for source, limit in MAX_AGE_HOURS.items():
        last, age = latest.get(source), None
        if last is None:
            problems.append(f"{source}: no completed capture.")
        else:
            age = round((now - last.replace(tzinfo=UTC)).total_seconds() / 3600, 1)
            if age > limit:
                problems.append(
                    f"{source}: the latest capture in these tables is {age:g} hours "
                    "old. Either the tables are an old copy, or the capture stopped."
                )
        ages[source] = {
            "latest_completed_capture_utc": last and f"{last:%Y-%m-%dT%H:%M:%SZ}",
            "hours_since_latest_capture": age,
        }
    sources = []
    for source, found in days.items():
        summary = _day_summary(source, found)
        sources.append({"source": source, **ages[source], **summary})
        if not summary["complete_days"]:
            problems.append(f"{source}: there is no complete day to check yet.")
        for count, limit in (
            (summary["days_below_limit"], f"less than {MIN_CAPTURE_PERCENT}%"),
            (summary["days_above_limit"], f"more than {MAX_CAPTURE_PERCENT}%"),
        ):
            if count:
                problems.append(
                    f"{source}: {count} of {summary['complete_days']} complete days "
                    f"have {limit} of the wanted captures."
                )
    if not hours["hours_per_corridor"]:
        problems.append("There are no weather hours.")
    elif hours["missing_hours"]:
        problems.append(f"{hours['missing_hours']} weather hours are missing.")
    if without_time:
        problems.append(
            f"{without_time} captures have no readable time and are left out."
        )
    return {
        "result": "PROBLEMS" if problems else "OK",
        "problems": problems,
        "sources": sources,
        "weather": {"source": c.RAW_WEATHER, **ages[c.RAW_WEATHER], **hours},
        "note": (
            "Changes between two captures were not recorded and cannot be recovered. "
            "Rows lost after a capture are a different question: use check_row_counts. "
            "Known cause of few captures: GitHub starts only part of the scheduled "
            "runs. A day runs from the first scheduled slot (06:37 Sydney summer time, "
            "05:37 winter time) to the last one (23:07 or 22:07). Gaps are inside this "
            "time, and gap_from and gap_to are Sydney times. day_not_complete is the "
            "day of the latest capture, if its last slot has not been seen: it is not "
            "in the other figures and can also be the start of an outage. "
            "missing_hours adds up the four corridors. The weekly station list is not "
            "checked."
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
        warnings.append(FEW_DAYS)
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


# --- Delays by line, time of day and station ---------------------------------

DELAY_GROUPS = {
    "line": "line_code",
    "time_of_day": "commute_band",
    "station": "station_name",
}
WORST_STATIONS = 10
# Names come from the source, so only what looks like a name or a code is shown.
_GROUP_NAME = {
    "line": re.compile(r"[A-Z][A-Z0-9]{1,2}", re.ASCII),
    "time_of_day": re.compile(
        "|".join([x.name for x in g.COMMUTE_BANDS] + [g.OFF_PEAK])
    ),
    "station": re.compile(r"[A-Z][A-Za-z0-9'. ()-]{1,29}", re.ASCII),
}
_DELAYS_SQL = f"""
WITH stops AS (
    SELECT
        t.*,
        b.commute_band,
        s.station_id,
        s.corridor_code <> '{c.OUTSIDE_CORRIDOR_CODE}' AS in_sydney_corridor,
        split_part(s.stop_name, ' Station', 1) AS station_name
    FROM trains t
    LEFT JOIN bands b USING (time_key)
    LEFT JOIN stations s USING (station_sk)
    WHERE t.is_in_on_time_rate
)
SELECT
    grouping({{key}}) = 1 AS is_total,
    {{key}} IS NULL AS is_unmatched,
    min({{name}}) AS name,
    count(*) AS stop_records,
    count(*) FILTER (is_delayed_gt_5min) AS late_stop_records,
    CASE WHEN stop_records >= {SMALLEST_GROUP}
        THEN round(100.0 * late_stop_records / stop_records, 2)::DOUBLE
    END AS late_percent,
    -- Trips changed for trackwork are late much more often, so show regular ones too.
    count(*) FILTER (trip_schedule_relationship = 'SCHEDULED') AS regular_stop_records,
    CASE WHEN regular_stop_records >= {SMALLEST_GROUP}
        THEN round(100.0 * count(*) FILTER (
            trip_schedule_relationship = 'SCHEDULED' AND is_delayed_gt_5min
        ) / regular_stop_records, 2)::DOUBLE
    END AS regular_trips_late_percent,
    bool_or(in_sydney_corridor) AS in_sydney_corridor,
    count(DISTINCT (trip_id, service_date)) AS trips,
    count(DISTINCT date_key) AS days,
    count(*) FILTER (is_delayed_gt_5min IS NULL) AS without_delay,
    count(*) FILTER ({{key}} IS NULL) AS without_group,
    strftime(strptime(min(date_key)::VARCHAR, '%Y%m%d'), '%Y-%m-%d') AS first_day,
    strftime(strptime(max(date_key)::VARCHAR, '%Y%m%d'), '%Y-%m-%d') AS last_day
FROM stops
GROUP BY GROUPING SETS (({{key}}), ())
ORDER BY late_percent DESC NULLS LAST, stop_records DESC, name
"""


def _time_of_day(first_key: int, last_key: int) -> str:
    """Two half hours of the day as clock times, the second one included."""
    start, end = first_key * 30, (last_key + 1) * 30
    return f"{start // 60:02d}:{start % 60:02d} to {end // 60:02d}:{end % 60:02d}"


_BAND_MEANING = {
    band.name: f"{_time_of_day(band.first_time_key, band.last_time_key)}, every day"
    for band in g.COMMUTE_BANDS
} | {g.OFF_PEAK: "all other times"}


_DELAY_FIGURES = (
    *("stop_records", "late_stop_records", "late_percent"),
    *("regular_trips_late_percent", "trips", "days"),
)


def delays(root: Path, group_by: str) -> dict[str, Any]:
    """Share of late train stops for each line, time of day or station."""
    if group_by not in DELAY_GROUPS:
        raise CheckError("Unknown group.")
    trains = _read(
        root,
        g.FACT_TRAINS,
        [
            *("trip_id", "service_date", "station_sk", "date_key", "time_key"),
            *("line_code", "is_delayed_gt_5min", "is_in_on_time_rate"),
            "trip_schedule_relationship",
        ],
    )
    bands = _read(root, g.DIM_TIME_HOUR, ["time_key", "commute_band"])
    stations = _read(
        root, g.DIM_STATION, ["station_sk", "station_id", "stop_name", "corridor_code"]
    )
    # Two stations can share a name, so stations are grouped by their id.
    key = "station_id" if group_by == "station" else DELAY_GROUPS[group_by]
    with _connect(trains=trains, bands=bands, stations=stations) as con:
        found = _rows(con, _DELAYS_SQL.format(key=key, name=DELAY_GROUPS[group_by]))
    [total] = [row for row in found if row["is_total"]]
    groups = []
    for row in found:
        if row["is_total"] or row["is_unmatched"]:
            continue
        name = row["name"] or ""
        known = _GROUP_NAME[group_by].fullmatch(name)
        shown = {"name": name if known else "(unusual name, not shown)"}
        if group_by == "time_of_day" and name in _BAND_MEANING:
            shown["meaning"] = _BAND_MEANING[name]
        if group_by == "station":
            shown["in_sydney_corridor"] = row["in_sydney_corridor"]
        groups.append(shown | {x: row[x] for x in _DELAY_FIGURES})

    small = sum(row["late_percent"] is None for row in groups)
    listed = {"groups": groups}
    if group_by == "station":
        large = [x for x in groups if x["late_percent"] is not None]
        in_sydney = [x for x in large if x["in_sydney_corridor"]]
        listed = {
            "groups": large[:WORST_STATIONS],
            "groups_in_sydney_corridors": in_sydney[:WORST_STATIONS],
        }
    warnings = []
    if total["days"] < ENOUGH_DAYS:
        warnings.append(FEW_DAYS)
    if total["without_delay"]:
        warnings.append(
            f"{total['without_delay']} stop records have no delay and count as not "
            "late."
        )
    if total["without_group"]:
        warnings.append(f"{total['without_group']} stop records have no {group_by}.")
    return {
        "group_by": group_by,
        "area": "all stations of the feed, also far outside Sydney",
        **{x: total[x] for x in (*_DELAY_FIGURES, "first_day", "last_day")},
        "groups_found": len(groups),
        "groups_too_small": small,
        **listed,
        "warnings": warnings,
        "note": (
            "Only stops that count in the on-time rate of the report. Late means more "
            f"than {g.LATE_AFTER_SECONDS // 60} minutes, by the latest published "
            "delay; this is not the official TfNSW figure. Groups are sorted by "
            f"late_percent, which is empty below {SMALLEST_GROUP} stop records. One "
            "late train is late at many stops, so judge a figure by trips and days, "
            "not by stop_records. late_percent mixes regular trips with trips that "
            "were added or changed, mostly for trackwork; regular_trips_late_percent "
            "has only the regular ones. T1 to T9 are Sydney suburban lines, the other "
            "codes are intercity and regional lines of NSW. Stations are from the "
            "whole network: in_sydney_corridor is true for stations in the four "
            "weather corridors. The platforms of a station are one group, and for "
            f"stations only the {WORST_STATIONS} with the highest late_percent are "
            "listed. The figures show where and when trains are late, not why."
        ),
    }
