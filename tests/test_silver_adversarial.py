"""Frozen adversarial acceptance tests for the Silver pipeline.

Black box: they call `contracts.SILVER_ENTRY_POINT` and inspect only the Delta
tables and the returned `SilverRunResult`. Benchmark arms must not edit this
file, `test_silver_acceptance.py`, `silver_support.py`, the fixture or
`src/quality/contracts.py`.

Covers the contract's boundary, security and failure modes not exercised by
`test_silver_acceptance.py`:
- invalid batch ids (`ValueError`) in Parquet files, row columns and manifests;
- empty static stops, NULL `stop_id` in static stops (`NOT IN` trap), and
  multi-date static stops union;
- Sydney DST transitions (AEDT <-> AEST) and host timezone invariance;
- full `TRAIN_RULES` condition matrix plus weather/hazard rule precedence;
- equal `_ingestion_ts_utc` tie-breaking by lexicographically greatest `_batch_id`
  in both arrival orders;
- quotes, backslashes, line breaks and non-ASCII text in `raw_payload_json`;
- zero-row Parquet files and manifests that disagree with their Parquet files;
- per-batch quarantine replace isolation, `is_forecast` strict-inequality
  boundary and `inject_anomalies` replay idempotency.

The module skips while no implementation exists. A benchmark result is valid
only when nothing in this file is skipped.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import duckdb
import pyarrow as pa
import pytest

from src.quality import contracts as c
from tests import silver_support as s

deltalake = pytest.importorskip("deltalake")

pytestmark = [
    pytest.mark.transform,
    pytest.mark.skipif(
        not s.implementation_exists(), reason=f"no {c.SILVER_ENTRY_POINT} yet"
    ),
]

VOLATILE_COLUMNS = {"run_id", "processed_ts_utc", "quarantined_ts_utc"}
T0 = s.utc("2026-12-20T02:00:00")
HOUR = timedelta(hours=1)
NO_STOP_LEVEL_VALUES = dict.fromkeys(c.TRAIN_STOP_LEVEL_COLUMNS)


@dataclass(frozen=True)
class Lakehouse:
    """One finished run and a DuckDB copy of its input and output."""

    bronze: Path
    root: Path
    result: c.SilverRunResult
    con: duckdb.DuckDBPyConnection

    def rows(self, sql: str) -> list[tuple]:
        return self.con.execute(sql).fetchall()


def _run(bronze: Path, root: Path, *, inject_anomalies: bool = False) -> Lakehouse:
    result = s.build_silver(bronze, root, inject_anomalies=inject_anomalies)
    return Lakehouse(bronze, root, result, s.open_lakehouse(root, bronze))


def _stable_rows(run: Lakehouse, table: str) -> list[str]:
    names = [col.name for col in s.all_output_tables()[table]]
    columns = ", ".join(f'"{n}"' for n in names if n not in VOLATILE_COLUMNS)
    return sorted(map(repr, run.rows(f"SELECT {columns} FROM {table}")))


# ---------------------------------------------------------------------------
# 1. Invalid batch ids must raise ValueError (predicate injection / fullmatch)
# ---------------------------------------------------------------------------

BAD_BATCH_IDS = [
    pytest.param(
        "open_meteo_20261220T020000Z_0000000a' OR '1'='1",
        id="sql-quote-injection",
    ),
    pytest.param(
        "open_meteo_20261220T020000Z_DEADBEEF",
        id="uppercase-hex",
    ),
    pytest.param(
        "open_meteo_20261220T020000Z_0000000",
        id="short-hex-7",
    ),
    pytest.param(
        "open_meteo_20261220T020000Z_00000000a",
        id="long-hex-9-catches-re-match",
    ),
    pytest.param(
        "BAD_open_meteo_20261220T020000Z_0000000a",
        id="uppercase-prefix-catches-re-search",
    ),
    pytest.param(
        "open-meteo_20261220T020000Z_0000000a",
        id="hyphen-in-source-prefix",
    ),
]


@pytest.mark.parametrize("bad_id", BAD_BATCH_IDS)
def test_bad_batch_id_in_parquet_without_manifest_raises(
    tmp_path: Path, bad_id: str
) -> None:
    """Parquet-only batches with invalid batch ids must raise ValueError."""
    bronze = tmp_path / "bronze"
    s.write_batch(bronze, c.RAW_WEATHER, T0, [s.weather_row(T0)], batch_id=bad_id)
    for manifest in (bronze / "_manifests").rglob("*.json"):
        manifest.unlink()
    with pytest.raises(ValueError):
        s.build_silver(bronze, tmp_path / "lakehouse")


@pytest.mark.parametrize("bad_id", BAD_BATCH_IDS)
@pytest.mark.parametrize("status", ["EMPTY", "FAILED"])
def test_bad_batch_id_in_manifest_only_raises(
    tmp_path: Path, bad_id: str, status: str
) -> None:
    """Manifest-only batches (EMPTY / FAILED) with invalid batch ids must raise."""
    bronze = tmp_path / "bronze"
    s.write_manifest(bronze, c.RAW_HAZARDS, T0, status, batch_id=bad_id)
    with pytest.raises(ValueError):
        s.build_silver(bronze, tmp_path / "lakehouse")


def test_bad_batch_id_inside_parquet_column_with_valid_filename_raises(
    tmp_path: Path,
) -> None:
    """A poisoned `_batch_id` column inside a validly named Parquet must raise."""
    bronze = tmp_path / "bronze"
    valid_id = s.make_batch_id(c.RAW_WEATHER, T0, "0000000a")
    s.write_batch(bronze, c.RAW_WEATHER, T0, [s.weather_row(T0)], batch_id=valid_id)
    parquet_path = next((bronze / c.RAW_WEATHER).rglob("*.parquet"))
    table = s.pq.read_table(parquet_path, partitioning=None)
    idx = table.schema.get_field_index("_batch_id")
    poisoned = pa.array(
        ["open_meteo_20261220T020000Z_0000000a' OR '1'='1"], type=pa.string()
    )
    s.pq.write_table(table.set_column(idx, "_batch_id", poisoned), parquet_path)

    with pytest.raises(ValueError):
        s.build_silver(bronze, tmp_path / "lakehouse")


# ---------------------------------------------------------------------------
# 2. Static stops: empty, zero-row file, NULL stop_id (NOT IN trap), multi-date
# ---------------------------------------------------------------------------


def test_trains_with_no_static_stops_batches_quarantine_unmatched(
    tmp_path: Path,
) -> None:
    """Absent raw_tfnsw_static_stops must not crash; rows get UNMATCHED_STOP_ID."""
    bronze = tmp_path / "bronze"
    s.write_batch(bronze, c.RAW_TRAINS, T0, [s.train_row(T0)])
    run = _run(bronze, tmp_path / "lakehouse")

    assert run.rows(f"SELECT count(*) FROM {c.SILVER_TRAINS}") == [(0,)]
    assert run.rows(
        f"SELECT rule_failed FROM {c.SILVER_QUARANTINE} "
        f"WHERE source_table = '{c.RAW_TRAINS}'"
    ) == [("UNMATCHED_STOP_ID",)]
    assert run.rows(
        "SELECT bronze_rows, rows_offered_to_merge, rows_quarantined "
        f"FROM {c.AUDIT_PIPELINE_RUNS} WHERE source_table = '{c.RAW_TRAINS}'"
    ) == [(1, 0, 1)]


def test_trains_with_zero_row_static_stops_parquet_quarantine_unmatched(
    tmp_path: Path,
) -> None:
    """A 0-row static stops Parquet file must still quarantine as UNMATCHED_STOP_ID."""
    bronze = tmp_path / "bronze"
    s.write_batch(bronze, c.RAW_STATIC_STOPS, T0, [])
    s.write_batch(bronze, c.RAW_TRAINS, T0, [s.train_row(T0)])
    run = _run(bronze, tmp_path / "lakehouse")

    assert run.rows(f"SELECT count(*) FROM {c.SILVER_TRAINS}") == [(0,)]
    assert run.rows(
        f"SELECT rule_failed FROM {c.SILVER_QUARANTINE} "
        f"WHERE source_table = '{c.RAW_TRAINS}'"
    ) == [("UNMATCHED_STOP_ID",)]


def test_static_stops_null_stop_id_does_not_break_unmatched_rule(
    tmp_path: Path,
) -> None:
    """SQL `NOT IN` returns UNKNOWN when the subquery contains NULL; must use
    NULL-safe membership (`NOT EXISTS` / `LEFT JOIN`)."""
    bronze = tmp_path / "bronze"
    s.write_batch(
        bronze,
        c.RAW_STATIC_STOPS,
        T0,
        [s.stop_row("STOP_1", T0), s.stop_row(None, T0)],
    )
    s.write_batch(
        bronze,
        c.RAW_TRAINS,
        T0,
        [
            s.train_row(T0, trip_id="KNOWN", stop_id="STOP_1"),
            s.train_row(T0, trip_id="UNKNOWN", stop_id="NOWHERE"),
        ],
    )
    run = _run(bronze, tmp_path / "lakehouse")

    assert run.rows(f"SELECT trip_id FROM {c.SILVER_TRAINS}") == [("KNOWN",)]
    assert run.rows(
        f"SELECT bronze_row_number, rule_failed FROM {c.SILVER_QUARANTINE} "
        f"WHERE source_table = '{c.RAW_TRAINS}'"
    ) == [(2, "UNMATCHED_STOP_ID")]


def test_unmatched_stop_id_checks_static_stops_of_any_date(tmp_path: Path) -> None:
    """Contract: UNMATCHED_STOP_ID holds only if stop_id is in NO static batch,
    of any date — a stop retired from the newer capture is still valid."""
    bronze = tmp_path / "bronze"
    older = s.utc("2026-12-13T12:00:00")
    newer = s.utc("2026-12-20T12:00:00")
    s.write_batch(
        bronze,
        c.RAW_STATIC_STOPS,
        older,
        [s.stop_row("OLD_ONLY", older), s.stop_row("SHARED", older)],
        batch_id=s.make_batch_id(c.RAW_STATIC_STOPS, older, "00000001"),
    )
    s.write_batch(
        bronze,
        c.RAW_STATIC_STOPS,
        newer,
        [s.stop_row("NEW_ONLY", newer), s.stop_row("SHARED", newer)],
        batch_id=s.make_batch_id(c.RAW_STATIC_STOPS, newer, "00000002"),
    )
    s.write_batch(
        bronze,
        c.RAW_TRAINS,
        newer,
        [
            s.train_row(newer, trip_id="T_OLD", stop_id="OLD_ONLY"),
            s.train_row(newer, trip_id="T_NEW", stop_id="NEW_ONLY"),
            s.train_row(newer, trip_id="T_BOTH", stop_id="SHARED"),
            s.train_row(newer, trip_id="T_NONE", stop_id="NOWHERE"),
        ],
    )
    run = _run(bronze, tmp_path / "lakehouse")

    assert sorted(run.rows(f"SELECT trip_id FROM {c.SILVER_TRAINS}")) == [
        ("T_BOTH",),
        ("T_NEW",),
        ("T_OLD",),
    ]
    assert run.rows(
        f"SELECT bronze_row_number, rule_failed FROM {c.SILVER_QUARANTINE} "
        f"WHERE source_table = '{c.RAW_TRAINS}'"
    ) == [(4, "UNMATCHED_STOP_ID")]


# ---------------------------------------------------------------------------
# 3. Sydney DST transition hours and non-UTC host timezone invariance
# ---------------------------------------------------------------------------

# Sydney 2026 DST changes:
# - Fall-back  (AEDT +11 -> AEST +10): Sun 2026-04-05 03:00 AEDT = 2026-04-04T16:00Z
# - Spring-fwd (AEST +10 -> AEDT +11): Sun 2026-10-04 02:00 AEST = 2026-10-03T16:00Z
DST_SNAPSHOTS = [
    ("FB_PRE_MIDNIGHT_AEDT", "2026-04-04T12:30:00", "2026-04-04"),
    ("FB_POST_MIDNIGHT_AEDT", "2026-04-04T13:30:00", "2026-04-05"),
    ("FB_FIRST_0230_AEDT", "2026-04-04T15:30:00", "2026-04-05"),
    ("FB_REPEATED_0230_AEST", "2026-04-04T16:30:00", "2026-04-05"),
    ("FB_NIGHT_AEST_2330", "2026-04-05T13:30:00", "2026-04-05"),
    ("FB_NEXT_DAY_AEST_0030", "2026-04-05T14:30:00", "2026-04-06"),
    ("WINTER_235959_AEST", "2026-07-15T13:59:59", "2026-07-15"),
    ("WINTER_000000_AEST", "2026-07-15T14:00:00", "2026-07-16"),
    ("SF_PRE_MIDNIGHT_AEST", "2026-10-03T13:30:00", "2026-10-03"),
    ("SF_POST_MIDNIGHT_AEST", "2026-10-03T14:30:00", "2026-10-04"),
    ("SF_BEFORE_GAP_0130", "2026-10-03T15:30:00", "2026-10-04"),
    ("SF_AFTER_GAP_0330", "2026-10-03T16:30:00", "2026-10-04"),
    ("SF_NIGHT_AEDT_2330", "2026-10-04T12:30:00", "2026-10-04"),
    ("SF_NEXT_DAY_AEDT_0030", "2026-10-04T13:30:00", "2026-10-05"),
]


def test_service_date_across_sydney_dst_transitions(tmp_path: Path) -> None:
    """`service_date` must follow Australia/Sydney across AEDT/AEST changes."""
    sydney = ZoneInfo(c.REPORTING_TIMEZONE)
    bronze = tmp_path / "bronze"
    s.write_batch(bronze, c.RAW_STATIC_STOPS, T0, [s.stop_row("STOP_1", T0)])
    rows = []
    expected: dict[str, str] = {}
    for trip_id, iso_utc, expected_date in DST_SNAPSHOTS:
        ts = s.utc(iso_utc)
        assert ts.astimezone(sydney).date().isoformat() == expected_date
        rows.append(s.train_row(ts, trip_id=trip_id))
        expected[trip_id] = expected_date
    s.write_batch(bronze, c.RAW_TRAINS, T0, rows)
    run = _run(bronze, tmp_path / "lakehouse")

    actual = dict(
        run.rows(
            f"SELECT trip_id, CAST(service_date AS VARCHAR) FROM {c.SILVER_TRAINS}"
        )
    )
    assert actual == expected


def test_pipeline_output_is_invariant_to_host_timezone(tmp_path: Path) -> None:
    """Running under UTC, America/Los_Angeles and Pacific/Auckland must yield
    identical Silver/Quarantine/Audit rows (excluding volatile columns)."""
    bronze = tmp_path / "bronze"
    s.write_batch(bronze, c.RAW_STATIC_STOPS, T0, [s.stop_row("STOP_1", T0)])
    s.write_batch(
        bronze,
        c.RAW_TRAINS,
        T0,
        [
            s.train_row(s.utc(iso_utc), trip_id=trip_id)
            for trip_id, iso_utc, _ in DST_SNAPSHOTS
        ],
    )
    s.write_batch(
        bronze,
        c.RAW_WEATHER,
        T0,
        [
            s.weather_row(T0 - HOUR, temperature_2m=18.0),
            s.weather_row(T0, temperature_2m=20.0),
            s.weather_row(T0 + HOUR, temperature_2m=22.0),
        ],
    )

    runner = (
        "from pathlib import Path; import sys; "
        "from tests import silver_support as s; "
        "s.build_silver(Path(sys.argv[1]), Path(sys.argv[2]))"
    )
    runs: dict[str, Lakehouse] = {}
    for label, tz in (
        ("utc", "UTC"),
        ("la", "America/Los_Angeles"),
        ("akl", "Pacific/Auckland"),
    ):
        root = tmp_path / f"lh_{label}"
        env = {**os.environ, "TZ": tz, "PYTHONPATH": str(s.REPO_ROOT)}
        proc = subprocess.run(
            [sys.executable, "-c", runner, str(bronze), str(root)],
            cwd=str(s.REPO_ROOT),
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, f"TZ={tz} failed:\n{proc.stderr}\n{proc.stdout}"
        runs[label] = Lakehouse(
            bronze, root, c.SilverRunResult("sub", ()), s.open_lakehouse(root, bronze)
        )

    for table in s.all_output_tables():
        baseline = _stable_rows(runs["utc"], table)
        assert _stable_rows(runs["la"], table) == baseline, (table, "la")
        assert _stable_rows(runs["akl"], table) == baseline, (table, "akl")

    expected_dates = {trip: date for trip, _, date in DST_SNAPSHOTS}
    for label in ("utc", "la", "akl"):
        found = dict(
            runs[label].rows(
                f"SELECT trip_id, CAST(service_date AS VARCHAR) FROM {c.SILVER_TRAINS}"
            )
        )
        assert found == expected_dates, label


# ---------------------------------------------------------------------------
# 4. Exhaustive TRAIN_RULES condition matrix & multi-rule precedence
# ---------------------------------------------------------------------------

TRAIN_MATRIX: list[tuple[str, dict[str, object], str | None]] = [
    # Rule 1: TRAIN_NO_STOP_TIME_UPDATE regardless of is_partial_decode value
    (
        "no-stops-partial-false",
        s.train_row(T0, trip_id="M01", is_partial_decode=False, **NO_STOP_LEVEL_VALUES),
        "TRAIN_NO_STOP_TIME_UPDATE",
    ),
    (
        "no-stops-partial-true",
        s.train_row(T0, trip_id="M02", is_partial_decode=True, **NO_STOP_LEVEL_VALUES),
        "TRAIN_NO_STOP_TIME_UPDATE",
    ),
    (
        "no-stops-partial-null",
        s.train_row(T0, trip_id="M03", is_partial_decode=None, **NO_STOP_LEVEL_VALUES),
        "TRAIN_NO_STOP_TIME_UPDATE",
    ),
    # Any single non-NULL stop-level column breaks Rule 1 -> Rule 3 (TRAIN_NULL_KEY)
    (
        "null-stop-with-arrival-delay",
        s.train_row(
            T0,
            trip_id="M04",
            is_partial_decode=False,
            **(NO_STOP_LEVEL_VALUES | {"arrival_delay_seconds": 60}),
        ),
        "TRAIN_NULL_KEY",
    ),
    (
        "null-stop-with-departure-delay-and-partial",
        s.train_row(
            T0,
            trip_id="M05",
            is_partial_decode=True,
            **(NO_STOP_LEVEL_VALUES | {"departure_delay_seconds": 30}),
        ),
        "TRAIN_NULL_KEY",
    ),
    (
        "null-stop-with-stop-sequence",
        s.train_row(
            T0,
            trip_id="M06",
            is_partial_decode=False,
            **(NO_STOP_LEVEL_VALUES | {"stop_sequence": 1}),
        ),
        "TRAIN_NULL_KEY",
    ),
    (
        "null-stop-with-arrival-time",
        s.train_row(
            T0,
            trip_id="M07",
            is_partial_decode=False,
            **(NO_STOP_LEVEL_VALUES | {"arrival_time_utc": T0}),
        ),
        "TRAIN_NULL_KEY",
    ),
    (
        "null-stop-with-departure-time",
        s.train_row(
            T0,
            trip_id="M08",
            is_partial_decode=False,
            **(NO_STOP_LEVEL_VALUES | {"departure_time_utc": T0}),
        ),
        "TRAIN_NULL_KEY",
    ),
    (
        "null-stop-with-stop-schedule-rel",
        s.train_row(
            T0,
            trip_id="M09",
            is_partial_decode=False,
            **(NO_STOP_LEVEL_VALUES | {"stop_schedule_relationship": "SCHEDULED"}),
        ),
        "TRAIN_NULL_KEY",
    ),
    # Missing snapshot_ts_utc breaks Rule 1 (even if all stop columns NULL) -> Rule 3
    (
        "no-stops-null-snapshot-partial-true",
        s.train_row(
            T0,
            trip_id="M10",
            snapshot_ts_utc=None,
            is_partial_decode=True,
            **NO_STOP_LEVEL_VALUES,
        ),
        "TRAIN_NULL_KEY",
    ),
    (
        "no-stops-null-snapshot-partial-false",
        s.train_row(
            T0,
            trip_id="M11",
            snapshot_ts_utc=None,
            is_partial_decode=False,
            **NO_STOP_LEVEL_VALUES,
        ),
        "TRAIN_NULL_KEY",
    ),
    # Rule 2 branch A: is_partial_decode=True AND trip_id IS NULL AND stop_id IS NULL
    (
        "partial-both-null-with-snapshot",
        s.train_row(T0, trip_id=None, is_partial_decode=True, **NO_STOP_LEVEL_VALUES),
        "PROTOBUF_DECODE_PARTIAL",
    ),
    (
        "partial-both-null-without-snapshot",
        s.train_row(
            T0,
            trip_id=None,
            snapshot_ts_utc=None,
            is_partial_decode=True,
            **NO_STOP_LEVEL_VALUES,
        ),
        "PROTOBUF_DECODE_PARTIAL",
    ),
    # Both NULL without is_partial_decode=True -> Rule 3 (TRAIN_NULL_KEY)
    (
        "both-null-partial-false",
        s.train_row(T0, trip_id=None, is_partial_decode=False, **NO_STOP_LEVEL_VALUES),
        "TRAIN_NULL_KEY",
    ),
    (
        "both-null-partial-null",
        s.train_row(T0, trip_id=None, is_partial_decode=None, **NO_STOP_LEVEL_VALUES),
        "TRAIN_NULL_KEY",
    ),
    # Rule 2 branch B: is_partial_decode=True AND all 3 keys present (synthetic guard)
    (
        "partial-all-keys-present-valid-stop",
        s.train_row(T0, trip_id="M16", stop_id="STOP_1", is_partial_decode=True),
        "PROTOBUF_DECODE_PARTIAL",
    ),
    (
        "partial-all-keys-beats-unmatched-and-delay",
        s.train_row(
            T0,
            trip_id="M17",
            stop_id="NOWHERE",
            arrival_delay_seconds=99999,
            is_partial_decode=True,
        ),
        "PROTOBUF_DECODE_PARTIAL",
    ),
    # Partial decode with exactly one key NULL -> fails Rule 2, hits Rule 3
    (
        "partial-only-snapshot-null",
        s.train_row(
            T0,
            trip_id="M18",
            stop_id="STOP_1",
            snapshot_ts_utc=None,
            is_partial_decode=True,
        ),
        "TRAIN_NULL_KEY",
    ),
    (
        "partial-only-trip-null",
        s.train_row(T0, trip_id=None, stop_id="STOP_1", is_partial_decode=True),
        "TRAIN_NULL_KEY",
    ),
    # NULL is_partial_decode is not true -> accepted
    (
        "null-partial-decode-flag-accepted",
        s.train_row(T0, trip_id="M20", stop_id="STOP_1", is_partial_decode=None),
        None,
    ),
    # Precedence: Rule 3 > Rule 4 > Rule 5
    (
        "null-key-beats-unmatched-and-delay",
        s.train_row(T0, trip_id=None, stop_id="NOWHERE", arrival_delay_seconds=99999),
        "TRAIN_NULL_KEY",
    ),
    (
        "unmatched-stop-beats-delay-bounds",
        s.train_row(T0, trip_id="M22", stop_id="NOWHERE", arrival_delay_seconds=99999),
        "UNMATCHED_STOP_ID",
    ),
    # Bounds apply to arrival_delay_seconds only, never departure_delay_seconds
    (
        "departure-delay-outside-bounds-with-null-arrival-accepted",
        s.train_row(
            T0,
            trip_id="M23",
            stop_id="STOP_1",
            arrival_delay_seconds=None,
            departure_delay_seconds=99999,
        ),
        None,
    ),
]


@pytest.fixture(scope="module")
def train_matrix_run(tmp_path_factory: pytest.TempPathFactory) -> Lakehouse:
    folder = tmp_path_factory.mktemp("train_matrix")
    bronze = folder / "bronze"
    s.write_batch(bronze, c.RAW_STATIC_STOPS, T0, [s.stop_row("STOP_1", T0)])
    s.write_batch(bronze, c.RAW_TRAINS, T0, [row for _, row, _ in TRAIN_MATRIX])
    return _run(bronze, folder / "lakehouse")


@pytest.mark.parametrize(
    ("row_number", "expected"),
    [
        pytest.param(idx, expected, id=label)
        for idx, (label, _, expected) in enumerate(TRAIN_MATRIX, start=1)
    ],
)
def test_train_rule_matrix(
    train_matrix_run: Lakehouse, row_number: int, expected: str | None
) -> None:
    found = train_matrix_run.rows(
        f"SELECT rule_failed FROM {c.SILVER_QUARANTINE} "
        f"WHERE source_table = '{c.RAW_TRAINS}' AND bronze_row_number = {row_number}"
    )
    assert found == ([(expected,)] if expected else [])


def test_accepted_rows_of_the_train_matrix_reach_silver(
    train_matrix_run: Lakehouse,
) -> None:
    """Absence from quarantine is not enough: a silent drop looks the same."""
    accepted = [row["trip_id"] for _, row, rule in TRAIN_MATRIX if rule is None]
    found = train_matrix_run.rows(f"SELECT trip_id FROM {c.SILVER_TRAINS}")
    assert sorted(found) == sorted((trip_id,) for trip_id in accepted)


def test_weather_and_hazard_rule_precedence_and_extra_bounds(tmp_path: Path) -> None:
    """Verify multi-violation precedence plus remaining hazard/weather boundaries."""
    bronze = tmp_path / "bronze"
    weather_cases: list[tuple[dict[str, object], str | None]] = [
        # NULL key beats temp + humidity + precipitation
        (
            s.weather_row(
                T0,
                corridor_code=None,
                temperature_2m=99.0,
                relative_humidity_2m=150,
                precipitation=-5.0,
            ),
            "WEATHER_NULL_KEY",
        ),
        # Temp beats humidity + precipitation
        (
            s.weather_row(
                T0 + HOUR,
                temperature_2m=-20.0,
                relative_humidity_2m=150,
                precipitation=-5.0,
            ),
            "TEMP_OUT_OF_BOUNDS",
        ),
        # Humidity beats precipitation
        (
            s.weather_row(
                T0 + 2 * HOUR,
                temperature_2m=20.0,
                relative_humidity_2m=101,
                precipitation=-5.0,
            ),
            "HUMIDITY_OUT_OF_BOUNDS",
        ),
        # Exact is_forecast boundary: event_ts_utc == _ingestion_ts_utc -> False
        (s.weather_row(T0, corridor_code="SYD_PARRAMATTA"), None),
        # Strictly greater by 1 second -> True
        (
            s.weather_row(T0 + timedelta(seconds=1), corridor_code="SYD_PARRAMATTA"),
            None,
        ),
    ]
    hazard_cases: list[tuple[dict[str, object], str | None]] = [
        # NULL key beats invalid coords
        (
            s.hazard_row(T0, hazard_id=None, latitude=-10.0, longitude=120.0),
            "HAZARD_NULL_KEY",
        ),
        # North, east, null longitude, both null
        (
            s.hazard_row(T0, hazard_id="NORTH", latitude=-33.299),
            "INVALID_SYDNEY_COORDS",
        ),
        (
            s.hazard_row(T0, hazard_id="EAST", longitude=151.601),
            "INVALID_SYDNEY_COORDS",
        ),
        (
            s.hazard_row(T0, hazard_id="NO_LON", longitude=None),
            "INVALID_SYDNEY_COORDS",
        ),
        (
            s.hazard_row(T0, hazard_id="NO_COORDS", latitude=None, longitude=None),
            "INVALID_SYDNEY_COORDS",
        ),
        # Opposite inclusive corner (-33.3, 150.3) is valid
        (
            s.hazard_row(T0, hazard_id="NW_CORNER", latitude=-33.3, longitude=150.3),
            None,
        ),
        # Triple key: two valid copies + trailing invalid copy -> middle valid kept
        (
            s.hazard_row(T0, hazard_id="TRIPLE", headline="first"),
            "HAZARD_DUPLICATE_IN_BATCH",
        ),
        (s.hazard_row(T0, hazard_id="TRIPLE", headline="second"), None),
        (
            s.hazard_row(T0, hazard_id="TRIPLE", headline="third-bad", latitude=-40.0),
            "INVALID_SYDNEY_COORDS",
        ),
    ]

    s.write_batch(bronze, c.RAW_WEATHER, T0, [row for row, _ in weather_cases])
    s.write_batch(bronze, c.RAW_HAZARDS, T0, [row for row, _ in hazard_cases])
    run = _run(bronze, tmp_path / "lakehouse")

    for idx, (_, expected) in enumerate(weather_cases, start=1):
        found = run.rows(
            f"SELECT rule_failed FROM {c.SILVER_QUARANTINE} "
            f"WHERE source_table = '{c.RAW_WEATHER}' AND bronze_row_number = {idx}"
        )
        assert found == ([(expected,)] if expected else []), ("weather", idx)

    for idx, (_, expected) in enumerate(hazard_cases, start=1):
        found = run.rows(
            f"SELECT rule_failed FROM {c.SILVER_QUARANTINE} "
            f"WHERE source_table = '{c.RAW_HAZARDS}' AND bronze_row_number = {idx}"
        )
        assert found == ([(expected,)] if expected else []), ("hazard", idx)

    # Strict > boundary for is_forecast
    fc = run.rows(
        f"SELECT is_forecast FROM {c.SILVER_WEATHER} "
        "WHERE corridor_code = 'SYD_PARRAMATTA' ORDER BY event_ts_utc"
    )
    assert fc == [(False,), (True,)]

    # Only the valid corner and the middle valid copy of TRIPLE reach Silver
    assert run.rows(
        f"SELECT hazard_id, headline FROM {c.SILVER_HAZARDS} ORDER BY hazard_id"
    ) == [("NW_CORNER", "CRASH Parramatta Road"), ("TRIPLE", "second")]


# ---------------------------------------------------------------------------
# 5. Equal `_ingestion_ts_utc` tie-break: greatest `_batch_id` wins
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("source_table", "silver_table", "value_col", "low_val", "high_val"),
    [
        pytest.param(
            c.RAW_WEATHER,
            c.SILVER_WEATHER,
            "temperature_2m",
            11.0,
            22.0,
            id="weather",
        ),
        pytest.param(
            c.RAW_TRAINS,
            c.SILVER_TRAINS,
            "arrival_delay_seconds",
            111,
            222,
            id="trains",
        ),
        pytest.param(
            c.RAW_HAZARDS,
            c.SILVER_HAZARDS,
            "headline",
            "from_low",
            "from_high",
            id="hazards",
        ),
    ],
)
@pytest.mark.parametrize(
    "arrival_order",
    ["same_run", "high_then_low", "low_then_high"],
)
def test_equal_ingestion_ts_breaks_tie_by_greatest_batch_id(
    tmp_path: Path,
    source_table: str,
    silver_table: str,
    value_col: str,
    low_val: object,
    high_val: object,
    arrival_order: str,
) -> None:
    """When two batches share the exact `_ingestion_ts_utc`, lexicographically
    greatest `_batch_id` must win regardless of batch processing order."""
    bronze, root = tmp_path / "bronze", tmp_path / "lakehouse"
    if source_table == c.RAW_TRAINS:
        s.write_batch(bronze, c.RAW_STATIC_STOPS, T0, [s.stop_row("STOP_1", T0)])

    low_id = s.make_batch_id(source_table, T0, "00000001")
    high_id = s.make_batch_id(source_table, T0, "ffffffff")
    assert high_id > low_id

    def _make_row(val: object) -> dict[str, object]:
        if source_table == c.RAW_WEATHER:
            return s.weather_row(T0, **{value_col: val})
        if source_table == c.RAW_TRAINS:
            return s.train_row(T0, **{value_col: val})
        return s.hazard_row(T0, **{value_col: val})

    if arrival_order == "same_run":
        s.write_batch(bronze, source_table, T0, [_make_row(low_val)], batch_id=low_id)
        s.write_batch(bronze, source_table, T0, [_make_row(high_val)], batch_id=high_id)
        run = _run(bronze, root)
    elif arrival_order == "high_then_low":
        s.write_batch(bronze, source_table, T0, [_make_row(high_val)], batch_id=high_id)
        _run(bronze, root)
        s.write_batch(bronze, source_table, T0, [_make_row(low_val)], batch_id=low_id)
        run = _run(bronze, root)
    else:
        s.write_batch(bronze, source_table, T0, [_make_row(low_val)], batch_id=low_id)
        _run(bronze, root)
        s.write_batch(bronze, source_table, T0, [_make_row(high_val)], batch_id=high_id)
        run = _run(bronze, root)

    assert run.rows(f"SELECT {value_col}, _batch_id FROM {silver_table}") == [
        (high_val, high_id)
    ]


# ---------------------------------------------------------------------------
# 6. Quotes, backslashes, line breaks and non-ASCII text in `raw_payload_json`
# ---------------------------------------------------------------------------


def test_quarantine_raw_payload_json_preserves_special_chars_and_unicode(
    tmp_path: Path,
) -> None:
    """`raw_payload_json` must remain valid JSON and round-trip quotes,
    backslashes, newlines, tabs and non-ASCII Unicode losslessly."""
    bronze = tmp_path / "bronze"
    tricky_headline = 'Crash at "George St"\t\'Lane 1\'\nLine 2\r\nC:\\tmp\\{"a":[1]}'
    tricky_suburb = "Parramatta — 雪梨火車 café 🌧️"
    tricky_trip = 'TRIP_"A"\\B\n雪梨'

    s.write_batch(
        bronze,
        c.RAW_HAZARDS,
        T0,
        [
            s.hazard_row(
                T0,
                hazard_id="SPECIAL_1",
                headline=tricky_headline,
                suburb=tricky_suburb,
                latitude=-36.0,
            )
        ],
    )
    s.write_batch(
        bronze,
        c.RAW_TRAINS,
        T0,
        [s.train_row(T0, trip_id=tricky_trip, stop_id="NOWHERE")],
    )
    run = _run(bronze, tmp_path / "lakehouse")

    for table, checks in (
        (
            c.RAW_HAZARDS,
            {"headline": tricky_headline, "suburb": tricky_suburb},
        ),
        (c.RAW_TRAINS, {"trip_id": tricky_trip}),
    ):
        stored = run.rows(
            f"SELECT raw_payload_json FROM {c.SILVER_QUARANTINE} "
            f"WHERE source_table = '{table}'"
        )
        assert len(stored) == 1
        parsed = json.loads(stored[0][0])
        parquet_path = next((bronze / table).rglob("*.parquet"))
        bronze_row = s.pq.read_table(parquet_path, partitioning=None).to_pylist()[0]
        assert set(parsed) == set(bronze_row)
        assert "ingestion_date" not in parsed
        for col_name, expected_val in checks.items():
            assert parsed[col_name] == expected_val


# ---------------------------------------------------------------------------
# 7. Zero-row Parquet files & manifests that disagree with their Parquet files
# ---------------------------------------------------------------------------


def test_zero_row_parquet_with_manifest_and_sibling_batch(tmp_path: Path) -> None:
    """A 0-row Parquet file with a SUCCESS manifest must audit cleanly with 0
    rows and must not interfere with non-empty sibling batches."""
    bronze = tmp_path / "bronze"
    empty_id = s.make_batch_id(c.RAW_WEATHER, T0, "00000001")
    full_id = s.make_batch_id(c.RAW_WEATHER, T0 + HOUR, "00000002")
    s.write_batch(bronze, c.RAW_WEATHER, T0, [], batch_id=empty_id)
    s.write_batch(
        bronze, c.RAW_WEATHER, T0 + HOUR, [s.weather_row(T0)], batch_id=full_id
    )
    run = _run(bronze, tmp_path / "lakehouse")

    assert run.rows(f"SELECT count(*) FROM {c.SILVER_WEATHER}") == [(1,)]
    assert run.rows(
        "SELECT _batch_id, ingestion_status, bronze_rows, "
        "rows_offered_to_merge, rows_quarantined "
        f"FROM {c.AUDIT_PIPELINE_RUNS} WHERE source_table = '{c.RAW_WEATHER}' "
        "ORDER BY _batch_id"
    ) == [
        (empty_id, "SUCCESS", 0, 0, 0),
        (full_id, "SUCCESS", 1, 1, 0),
    ]
    assert all(b.is_balanced for b in run.result.batches)


def test_zero_row_parquet_without_manifest_does_not_crash(tmp_path: Path) -> None:
    """A 0-row Parquet file without a manifest must not crash `build_silver`."""
    bronze = tmp_path / "bronze"
    s.write_batch(bronze, c.RAW_HAZARDS, T0, [])
    for manifest in (bronze / "_manifests").rglob("*.json"):
        manifest.unlink()
    run = _run(bronze, tmp_path / "lakehouse")

    assert run.rows(f"SELECT count(*) FROM {c.SILVER_HAZARDS}") == [(0,)]
    assert run.rows(f"SELECT count(*) FROM {c.SILVER_QUARANTINE}") == [(0,)]
    assert all(b.is_balanced for b in run.result.batches)


def test_manifest_wrong_row_count_uses_actual_parquet_row_count(
    tmp_path: Path,
) -> None:
    """Contract (`BatchReconciliation`): `bronze_rows` is counted from the
    Bronze Parquet file, never trusted from the manifest's `row_count`."""
    bronze = tmp_path / "bronze"
    batch_id = s.write_batch(
        bronze,
        c.RAW_WEATHER,
        T0,
        [
            s.weather_row(T0, temperature_2m=20.0),
            s.weather_row(T0 + HOUR, temperature_2m=21.0),
            s.weather_row(T0 + 2 * HOUR, temperature_2m=99.0),
        ],
    )
    # Overwrite the manifest so it disagrees wildly with the 3-row Parquet file.
    s.write_manifest(
        bronze, c.RAW_WEATHER, T0, "SUCCESS", batch_id=batch_id, row_count=999
    )
    run = _run(bronze, tmp_path / "lakehouse")

    assert run.rows(f"SELECT count(*) FROM {c.SILVER_WEATHER}") == [(2,)]
    assert run.rows(
        "SELECT _batch_id, ingestion_status, bronze_rows, "
        "rows_offered_to_merge, rows_quarantined "
        f"FROM {c.AUDIT_PIPELINE_RUNS} WHERE source_table = '{c.RAW_WEATHER}'"
    ) == [(batch_id, "SUCCESS", 3, 2, 1)]
    assert run.result.batches == (
        c.BatchReconciliation(c.RAW_WEATHER, batch_id, 3, 2, 1),
    )


def test_empty_manifest_with_non_empty_parquet_still_processes_file(
    tmp_path: Path,
) -> None:
    """When a manifest says EMPTY (row_count=0) yet a Parquet file exists for
    the same batch_id, the union must produce one balanced batch and never
    silently drop the Parquet rows."""
    bronze = tmp_path / "bronze"
    batch_id = s.write_batch(
        bronze,
        c.RAW_HAZARDS,
        T0,
        [
            s.hazard_row(T0, hazard_id="H1"),
            s.hazard_row(T0, hazard_id="H2", latitude=-36.0),
        ],
    )
    s.write_manifest(bronze, c.RAW_HAZARDS, T0, "EMPTY", batch_id=batch_id, row_count=0)
    run = _run(bronze, tmp_path / "lakehouse")

    assert run.rows(f"SELECT hazard_id FROM {c.SILVER_HAZARDS}") == [("H1",)]
    assert run.rows(
        f"SELECT rule_failed FROM {c.SILVER_QUARANTINE} "
        f"WHERE source_table = '{c.RAW_HAZARDS}'"
    ) == [("INVALID_SYDNEY_COORDS",)]
    assert run.rows(
        "SELECT _batch_id, ingestion_status, bronze_rows, "
        "rows_offered_to_merge, rows_quarantined "
        f"FROM {c.AUDIT_PIPELINE_RUNS} WHERE source_table = '{c.RAW_HAZARDS}'"
    ) == [(batch_id, "EMPTY", 2, 1, 1)]


# ---------------------------------------------------------------------------
# 8. Quarantine per-batch isolation & `inject_anomalies` replay idempotency
# ---------------------------------------------------------------------------


def test_quarantine_replace_isolates_sibling_batches_and_other_sources(
    tmp_path: Path,
) -> None:
    """Clearing one batch's quarantine rows must not erase sibling batches of
    the same source or batches of another source."""
    bronze, root = tmp_path / "bronze", tmp_path / "lakehouse"
    b1 = s.write_batch(
        bronze,
        c.RAW_TRAINS,
        T0,
        [s.train_row(T0, trip_id="T1", stop_id="STOP_NEVER")],
        batch_id=s.make_batch_id(c.RAW_TRAINS, T0, "00000001"),
    )
    b2 = s.write_batch(
        bronze,
        c.RAW_TRAINS,
        T0 + HOUR,
        [s.train_row(T0 + HOUR, trip_id="T2", stop_id="STOP_FIXED")],
        batch_id=s.make_batch_id(c.RAW_TRAINS, T0 + HOUR, "00000002"),
    )
    w1 = s.write_batch(
        bronze,
        c.RAW_WEATHER,
        T0,
        [s.weather_row(T0, temperature_2m=99.0)],
        batch_id=s.make_batch_id(c.RAW_WEATHER, T0, "00000003"),
    )
    first = _run(bronze, root)
    assert first.rows(f"SELECT count(*) FROM {c.SILVER_QUARANTINE}") == [(3,)]

    # Adding STOP_FIXED makes b2 completely valid while b1 and w1 remain rejected.
    s.write_batch(bronze, c.RAW_STATIC_STOPS, T0, [s.stop_row("STOP_FIXED", T0)])
    second = _run(bronze, root)
    remaining = second.rows(
        f"SELECT source_table, _batch_id, rule_failed FROM {c.SILVER_QUARANTINE} "
        "ORDER BY source_table, _batch_id"
    )
    assert remaining == [
        (c.RAW_WEATHER, w1, "TEMP_OUT_OF_BOUNDS"),
        (c.RAW_TRAINS, b1, "UNMATCHED_STOP_ID"),
    ]
    assert second.rows(
        f"SELECT rows_offered_to_merge, rows_quarantined FROM {c.AUDIT_PIPELINE_RUNS} "
        f"WHERE _batch_id = '{b2}'"
    ) == [(1, 0)]


def test_inject_anomalies_replay_is_idempotent_and_reconciled(
    tmp_path: Path,
) -> None:
    """Running `inject_anomalies=True` twice on the same lakehouse must leave
    identical anomaly rows, balanced reconciliation and valid JSON payloads."""
    bronze, root = tmp_path / "bronze", tmp_path / "lakehouse"
    bronze.mkdir()
    first = _run(bronze, root, inject_anomalies=True)

    lh_copy = tmp_path / "lakehouse_replay"
    shutil.copytree(root, lh_copy)
    second = _run(bronze, lh_copy, inject_anomalies=True)

    for table in s.all_output_tables():
        assert _stable_rows(second, table) == _stable_rows(first, table), table

    anomaly_batches = [
        b for b in second.result.batches if b.batch_id == c.ANOMALY_WEATHER_BATCH_ID
    ]
    assert len(anomaly_batches) == 1
    batch = anomaly_batches[0]
    assert batch.source_table == c.RAW_WEATHER
    assert batch.is_balanced
    stored_q = second.rows(
        f"SELECT raw_payload_json FROM {c.SILVER_QUARANTINE} "
        f"WHERE source_table = '{c.RAW_WEATHER}' "
        f"AND _batch_id = '{c.ANOMALY_WEATHER_BATCH_ID}'"
    )
    assert len(stored_q) == batch.rows_quarantined
    for (payload,) in stored_q:
        parsed = json.loads(payload)
        assert isinstance(parsed, dict)
