"""Data contract for the Silver layer: rules, bounds, keys, schemas, entry point.

This module is the single source of truth for Phase 2. It holds declarations only:
no SQL, no I/O and no pipeline logic. Where prose elsewhere (`docs/PLAN.md`,
`skills/`) is less precise than this file, this file wins.

Both benchmark arms implement the contract without editing it, and the frozen
acceptance tests check outcomes against it. It imports the standard library only.

Facts quoted as "measured" come from `data-snapshots` @ `b7b8257` (2026-12-21).
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

# ---------------------------------------------------------------------------
# Time
# ---------------------------------------------------------------------------

# DuckDB casts such as CAST(ts AS DATE) follow the session zone, so every
# connection is pinned to UTC (ADR-003 section 2.3).
SESSION_TIMEZONE = "UTC"
REPORTING_TIMEZONE = "Australia/Sydney"

# Every timestamp column in a Delta table uses this type. A naive TIMESTAMP is
# stored as timestamp_ntz, which Power BI Direct Lake cannot read.
TIMESTAMP_TYPE = "TIMESTAMP WITH TIME ZONE"
DELTA_READER_VERSION = 1
DELTA_WRITER_VERSION = 2

# ---------------------------------------------------------------------------
# Table names
# ---------------------------------------------------------------------------

RAW_WEATHER = "raw_open_meteo_hourly"
RAW_TRAINS = "raw_tfnsw_train_trip_updates"
RAW_HAZARDS = "raw_tfnsw_traffic_hazards"
RAW_STATIC_STOPS = "raw_tfnsw_static_stops"

SILVER_WEATHER = "silver_weather_hourly"
SILVER_TRAINS = "silver_train_delays"
SILVER_HAZARDS = "silver_traffic_hazards"
SILVER_QUARANTINE = "silver_quarantine"
AUDIT_PIPELINE_RUNS = "audit_pipeline_runs"

# ---------------------------------------------------------------------------
# Batches
# ---------------------------------------------------------------------------

# <source_system>_<YYYYMMDDTHHMMSSZ>_<8 hex>. Batch ids are interpolated into
# Delta replace predicates, so an id that does not match must raise, not run.
BATCH_ID_PATTERN = re.compile(r"[a-z0-9_]+_\d{8}T\d{6}Z_[0-9a-f]{8}")
ANOMALY_WEATHER_BATCH_ID = "open_meteo_19700101T000000Z_deadbeef"

# The batches of a source are the union of its run manifests and its Parquet
# files. Neither is enough alone: EMPTY and FAILED runs write no Parquet, and the
# first weather, trains and hazards batches predate manifests.
MANIFEST_STATUSES = ("SUCCESS", "EMPTY", "FAILED")
MISSING_MANIFEST_STATUS = "NO_MANIFEST"

# ---------------------------------------------------------------------------
# Validation bounds (inclusive)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Bounds:
    """Inclusive range of accepted values. None leaves that side open."""

    lower: float | None
    upper: float | None


TEMPERATURE_C = Bounds(-15.0, 55.0)
HUMIDITY_PCT = Bounds(0.0, 100.0)
PRECIPITATION_MM = Bounds(0.0, None)
ARRIVAL_DELAY_SECONDS = Bounds(-1800, 21600)
SYDNEY_LATITUDE = Bounds(-34.5, -33.3)
SYDNEY_LONGITUDE = Bounds(150.3, 151.6)

# ---------------------------------------------------------------------------
# Quarantine rules
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Rule:
    """One rejection rule. `condition` is the exact test, in words."""

    rule_id: str
    condition: str


# Rules are evaluated in the order listed and the first match is the row's
# `rule_failed`, so each rejected row has exactly one reason.
#
# The duplicate rule comes last and ranks only rows that passed every earlier
# rule. Otherwise an invalid copy could win and push out the valid one.
# Of the remaining copies, the one furthest down the Bronze file is kept: all rows
# of a batch share one `_ingestion_ts_utc`, so that column cannot break the tie.
#
# A bounds rule never matches a NULL value.

WEATHER_RULES = (
    Rule("WEATHER_NULL_KEY", "corridor_code or event_ts_utc is NULL"),
    Rule("TEMP_OUT_OF_BOUNDS", "temperature_2m is outside TEMPERATURE_C"),
    Rule("HUMIDITY_OUT_OF_BOUNDS", "relative_humidity_2m is outside HUMIDITY_PCT"),
    Rule("NEGATIVE_PRECIPITATION", "precipitation is outside PRECIPITATION_MM"),
    Rule("WEATHER_DUPLICATE_IN_BATCH", "merge key repeats within the _batch_id"),
)

# A trip update without a stop list is a trip-level message (some are
# cancellations), not a broken decode, so it has its own rule.
# Measured: 5,029 of 229,159 rows.
TRAIN_RULES = (
    Rule(
        "TRAIN_NO_STOP_TIME_UPDATE",
        "trip_id and snapshot_ts_utc are present, and stop_id and every other "
        "stop-level column (TRAIN_STOP_LEVEL_COLUMNS) are NULL",
    ),
    Rule(
        "PROTOBUF_DECODE_PARTIAL",
        "is_partial_decode is true, and either (trip_id and stop_id are both "
        "NULL) or (trip_id, stop_id and snapshot_ts_utc are all present)",
    ),
    Rule("TRAIN_NULL_KEY", "trip_id, stop_id or snapshot_ts_utc is NULL"),
    Rule(
        "UNMATCHED_STOP_ID",
        "stop_id is in no raw_tfnsw_static_stops batch, of any date",
    ),
    Rule(
        "DELAY_OUT_OF_BOUNDS",
        "arrival_delay_seconds is outside ARRIVAL_DELAY_SECONDS",
    ),
    Rule("TRAIN_DUPLICATE_IN_BATCH", "merge key repeats within the _batch_id"),
)

# The feed is state-wide, so INVALID_SYDNEY_COORDS mostly marks valid incidents
# outside the project's area. Measured: 2,511 of 3,170 rows.
HAZARD_RULES = (
    Rule("HAZARD_NULL_KEY", "hazard_id or last_updated_ts_utc is NULL"),
    Rule(
        "INVALID_SYDNEY_COORDS",
        "latitude or longitude is NULL, or outside SYDNEY_LATITUDE / SYDNEY_LONGITUDE",
    ),
    Rule("HAZARD_DUPLICATE_IN_BATCH", "merge key repeats within the _batch_id"),
)

TRAIN_STOP_LEVEL_COLUMNS = (
    "stop_sequence",
    "stop_id",
    "arrival_delay_seconds",
    "arrival_time_utc",
    "departure_delay_seconds",
    "departure_time_utc",
    "stop_schedule_relationship",
)

# The Sydney Trains feed never sends these fields. They must not have a NOT NULL
# rule, and they are not carried into Silver.
TRAIN_COLUMNS_NEVER_SENT = (
    "direction_id",
    "start_date",
    "start_time",
    "vehicle_id",
    "stop_sequence",
)

# ---------------------------------------------------------------------------
# Table schemas
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Column:
    """One output column. `sql_type` is the DuckDB type name."""

    name: str
    sql_type: str
    nullable: bool = True


_LINEAGE_COLUMNS = (
    Column("_source_system", "VARCHAR", nullable=False),
    Column("_ingestion_ts_utc", TIMESTAMP_TYPE, nullable=False),
    Column("_batch_id", "VARCHAR", nullable=False),
    Column("_raw_payload_hash", "VARCHAR", nullable=False),
)

SILVER_WEATHER_COLUMNS = (
    Column("corridor_code", "VARCHAR", nullable=False),
    Column("event_ts_utc", TIMESTAMP_TYPE, nullable=False),
    Column("event_ts_sydney", "VARCHAR", nullable=False),
    Column("temperature_2m", "DOUBLE"),
    Column("relative_humidity_2m", "DOUBLE"),
    Column("precipitation", "DOUBLE"),
    Column("wind_speed_10m", "DOUBLE"),
    Column("weather_code", "BIGINT"),
    Column("api_mode", "VARCHAR", nullable=False),
    # event_ts_utc > _ingestion_ts_utc. A daily batch includes the rest of the
    # current UTC day, which is a forecast. Measured: 44 of 288 rows per batch.
    Column("is_forecast", "BOOLEAN", nullable=False),
    *_LINEAGE_COLUMNS,
)

SILVER_TRAIN_COLUMNS = (
    Column("trip_id", "VARCHAR", nullable=False),
    Column("stop_id", "VARCHAR", nullable=False),
    Column("snapshot_ts_utc", TIMESTAMP_TYPE, nullable=False),
    Column("event_ts_sydney", "VARCHAR", nullable=False),
    # Sydney calendar date of snapshot_ts_utc, because start_date is never sent.
    # A trip that runs past midnight is therefore split over two dates.
    Column("service_date", "DATE", nullable=False),
    Column("route_id", "VARCHAR"),
    Column("trip_schedule_relationship", "VARCHAR"),
    Column("stop_schedule_relationship", "VARCHAR"),
    # NULL means "no delay published" and is accepted as NULL, never as 0 and
    # never filled from the departure delay. Most of these rows still carry a
    # predicted arrival time. Measured: about 12% of accepted rows.
    Column("arrival_delay_seconds", "BIGINT"),
    Column("arrival_time_utc", TIMESTAMP_TYPE),
    Column("departure_delay_seconds", "BIGINT"),
    Column("departure_time_utc", TIMESTAMP_TYPE),
    *_LINEAGE_COLUMNS,
)

# Bronze hazards files written before 2026-12-19 also have raw_properties_json.
# Read by column name across files and ignore it.
SILVER_HAZARD_COLUMNS = (
    Column("hazard_id", "VARCHAR", nullable=False),
    Column("last_updated_ts_utc", TIMESTAMP_TYPE, nullable=False),
    Column("event_ts_sydney", "VARCHAR", nullable=False),
    Column("created_ts_utc", TIMESTAMP_TYPE),
    Column("headline", "VARCHAR"),
    Column("main_category", "VARCHAR"),
    Column("display_name", "VARCHAR"),
    Column("is_major", "BOOLEAN"),
    Column("ended", "BOOLEAN"),
    Column("road_name", "VARCHAR"),
    Column("suburb", "VARCHAR"),
    Column("region", "VARCHAR"),
    Column("latitude", "DOUBLE", nullable=False),
    Column("longitude", "DOUBLE", nullable=False),
    *_LINEAGE_COLUMNS,
)

QUARANTINE_COLUMNS = (
    Column("source_table", "VARCHAR", nullable=False),
    Column("_batch_id", "VARCHAR", nullable=False),
    # 1-based position of the row in the batch's Bronze file.
    Column("bronze_row_number", "BIGINT", nullable=False),
    Column("rule_failed", "VARCHAR", nullable=False),
    # JSON object of the columns stored in that batch's Bronze Parquet file
    # (NULL values included; excludes Hive directory columns such as
    # `ingestion_date` and any pipeline helper columns).
    Column("raw_payload_json", "VARCHAR", nullable=False),
    Column("_raw_payload_hash", "VARCHAR", nullable=False),
    Column("_ingestion_ts_utc", TIMESTAMP_TYPE, nullable=False),
    # Time of the pipeline run, so it differs between replays of a batch.
    Column("quarantined_ts_utc", TIMESTAMP_TYPE, nullable=False),
)

# One row per batch, describing the latest run that processed it.
AUDIT_COLUMNS = (
    Column("source_table", "VARCHAR", nullable=False),
    Column("_batch_id", "VARCHAR", nullable=False),
    Column("run_id", "VARCHAR", nullable=False),
    # A MANIFEST_STATUSES value, or MISSING_MANIFEST_STATUS.
    Column("ingestion_status", "VARCHAR", nullable=False),
    Column("bronze_rows", "BIGINT", nullable=False),
    Column("rows_offered_to_merge", "BIGINT", nullable=False),
    Column("rows_quarantined", "BIGINT", nullable=False),
    Column("processed_ts_utc", TIMESTAMP_TYPE, nullable=False),
)

# ---------------------------------------------------------------------------
# Sources and write rules
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SourceContract:
    """How one Bronze source becomes one Silver table."""

    bronze_table: str
    silver_table: str
    merge_key: tuple[str, ...]
    rules: tuple[Rule, ...]
    columns: tuple[Column, ...]


# Silver tables are written with MERGE on `merge_key`. When several batches carry
# the same key, the row with the latest `_ingestion_ts_utc` wins (ties broken by
# lexicographically greatest `_batch_id`), whatever order the batches are
# processed in: replaying an old batch must not overwrite newer values.
# Measured: 139 of 288 repeated weather keys changed value.
SOURCES = (
    SourceContract(
        RAW_WEATHER,
        SILVER_WEATHER,
        ("corridor_code", "event_ts_utc"),
        WEATHER_RULES,
        SILVER_WEATHER_COLUMNS,
    ),
    SourceContract(
        RAW_TRAINS,
        SILVER_TRAINS,
        ("trip_id", "stop_id", "snapshot_ts_utc"),
        TRAIN_RULES,
        SILVER_TRAIN_COLUMNS,
    ),
    SourceContract(
        RAW_HAZARDS,
        SILVER_HAZARDS,
        ("hazard_id", "last_updated_ts_utc"),
        HAZARD_RULES,
        SILVER_HAZARD_COLUMNS,
    ),
)

# Quarantine and audit rows are written by replacing the whole batch, never with
# MERGE: business keys there can be NULL, and NULL never equals NULL.
# The replace must run even when a batch has no rejected rows, or rows left by an
# earlier run of the same batch would stay.
BATCH_REPLACE_KEY = ("source_table", "_batch_id")
QUARANTINE_ROW_KEY = ("source_table", "_batch_id", "bronze_row_number")


@dataclass(frozen=True)
class BatchReconciliation:
    """Row accounting for one batch.

    `bronze_rows` is counted from the Bronze file and `rows_quarantined` from the
    stored quarantine table. Deriving either from the pipeline's own intermediate
    result would hide a silent drop.

    Each source must also satisfy: distinct accepted merge keys == Silver rows.
    """

    source_table: str
    batch_id: str
    bronze_rows: int
    rows_offered_to_merge: int
    rows_quarantined: int

    @property
    def is_balanced(self) -> bool:
        """True when every Bronze row was either accepted or quarantined."""
        return self.bronze_rows == self.rows_offered_to_merge + self.rows_quarantined


# ---------------------------------------------------------------------------
# Stations and weather corridors (ADR-002 section 2.2)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Corridor:
    """Centre point of one weather corridor."""

    code: str
    latitude: float
    longitude: float


CORRIDORS = (
    Corridor("SYD_CBD", -33.8688, 151.2093),
    Corridor("SYD_PARRAMATTA", -33.8151, 151.0011),
    Corridor("SYD_HORNSBY", -33.7025, 151.0994),
    Corridor("SYD_CAMPBELLTOWN", -34.0650, 150.8142),
)
OUTSIDE_CORRIDOR_CODE = "OUTSIDE_SYD_CORRIDORS"
MAX_CORRIDOR_DISTANCE_KM = 45.0

# Match the whole label. A station is in scope when any of its platforms has one
# in the first capture of the station. Later captures do not move it in or out.
SUBURBAN_LINE_PATTERN = re.compile(r"T[1-9]")

# Stations inside the distance limit whose lines in a later capture disagree with
# their first capture, after a person decided that the first capture stands. The
# Gold build stops for any other such station (assert_station_scope_is_reviewed).
# 2026-12-30: the timetable captured on 2026-12-27 lists T9 at these Central
# Coast stations, 13.9 to 43.5 km from the Hornsby point. They stay outside.
REVIEWED_STATION_SCOPE = (
    "208120",  # Cowan
    "208310",  # Hawkesbury River
    "225010",  # Wondabyne
    "225610",  # Woy Woy
    "225620",  # Koolewong
    "225020",  # Tascott
    "225030",  # Point Clare
    "225040",  # Gosford
    "2250772",  # Narara
    "225060",  # Niagara Park
    "225070",  # Lisarow
)

# Derived from the stop row's own comma-separated `route_lines` (not the
# station-level union used for `corridor_code`): first label in alphabetical
# order among suburban lines, then among other passenger lines, or NULL when
# `route_lines` is NULL or only these labels remain.
NON_PASSENGER_ROUTE_LABELS = ("Non Revenue", "Out Of Service")

# ---------------------------------------------------------------------------
# dim_station_scd2
# ---------------------------------------------------------------------------

# A new version starts when any of these changes. Comparison is NULL-safe and
# position-safe: ('X', NULL) and (NULL, 'X') are different.
STATION_TRACKED_COLUMNS = (
    "stop_name",
    "route_line",
    "corridor_code",
    "lat",
    "lon",
)

# A stop missing from a later capture is closed: valid_to_utc is the
# snapshot_ts_utc of the first capture without it, and is_current is false. If it
# returns, a new version starts at that capture.

# station_sk = md5(stop_id + "|" + str(truncated integer milliseconds since
# 1970-01-01T00:00:00Z of valid_from_utc)) — floor/truncate sub-millisecond
# microseconds (e.g. `epoch_us // 1000`), never round. Integer epoch
# milliseconds do not depend on the session time zone; a formatted string does.
STATION_SK_SEPARATOR = "|"

# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class SilverRunResult:
    """What one pipeline run did, with one entry per batch it processed."""

    run_id: str
    batches: tuple[BatchReconciliation, ...]


class BuildSilver(Protocol):
    """Signature of the function named by `SILVER_ENTRY_POINT`."""

    def __call__(
        self,
        bronze_root: Path,
        lakehouse_root: Path,
        *,
        inject_anomalies: bool = False,
    ) -> SilverRunResult:
        """Process every batch of every source in SOURCES.

        Reads the layout written by `src/ingestion` under `bronze_root` and writes
        each output as a Delta table at `lakehouse_root/<table name>`. All five
        tables exist afterwards, even when a source has no batches.

        Running it again on the same input leaves the same rows in every table,
        apart from `run_id`, `processed_ts_utc` and `quarantined_ts_utc`.

        Raises ValueError for a batch id that does not match BATCH_ID_PATTERN, and
        RuntimeError when a batch does not reconcile.

        `inject_anomalies` synthesises one extra deterministic weather batch
        (`ANOMALY_WEATHER_BATCH_ID`, without writing to or mutating `bronze_root`)
        in which every weather rule matches at least one row. It is for tests on
        a throwaway `lakehouse_root`: the batch is included in `audit_pipeline_runs`
        and the returned `SilverRunResult.batches`, and also contains accepted
        rows, which reach the Silver table. `_ingestion_ts_utc` of every row is the
        instant in the batch id (1970-01-01T00:00:00Z).
        """
        ...


SILVER_ENTRY_POINT = "src.transform.silver_delta_writer:build_silver"
