"""Frozen acceptance tests for the Silver pipeline: the contract's normal cases.

Black box: they call `contracts.SILVER_ENTRY_POINT` and inspect the Delta tables.
Benchmark arms must not edit this file, `silver_support.py` or the fixture.

The module skips while no implementation exists. A benchmark result is valid only
when nothing in this file is skipped.
"""

from __future__ import annotations

import hashlib
import json
import shutil
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path

import duckdb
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


# Counted from the fixture with queries that do not use a pipeline.
_OLD_HAZARDS = "tfnsw_traffic_hazards_20261218T152918Z_5978b5b7"
_NEW_HAZARDS = "tfnsw_traffic_hazards_20261222T043845Z_a4b7a401"
_OLD_TRAINS = "tfnsw_sydney_trains_20261218T152917Z_c22c024e"
_NEW_TRAINS = "tfnsw_sydney_trains_20261220T124655Z_861d547b"
REAL_REJECTIONS = {
    (c.RAW_HAZARDS, _OLD_HAZARDS, "INVALID_SYDNEY_COORDS", 46),
    (c.RAW_HAZARDS, _NEW_HAZARDS, "INVALID_SYDNEY_COORDS", 38),
    (c.RAW_TRAINS, _OLD_TRAINS, "TRAIN_NO_STOP_TIME_UPDATE", 40),
    (c.RAW_TRAINS, _NEW_TRAINS, "TRAIN_NO_STOP_TIME_UPDATE", 119),
    (c.RAW_TRAINS, _NEW_TRAINS, "DELAY_OUT_OF_BOUNDS", 1),
}
REAL_SILVER_ROWS = {
    c.SILVER_WEATHER: 384,
    c.SILVER_TRAINS: 3126,
    c.SILVER_HAZARDS: 17,
}


# ---------------------------------------------------------------------------
# Synthetic cases: (label, row, expected rule or None when accepted)
# ---------------------------------------------------------------------------

T0 = s.utc("2026-12-20T02:00:00")
HOUR = timedelta(hours=1)

NO_STOP_LEVEL_VALUES = dict.fromkeys(c.TRAIN_STOP_LEVEL_COLUMNS)

CASES: dict[str, list[tuple[str, dict[str, object], str | None]]] = {
    c.RAW_WEATHER: [
        ("valid", s.weather_row(T0), None),
        ("null corridor", s.weather_row(T0, corridor_code=None), "WEATHER_NULL_KEY"),
        ("null time", s.weather_row(T0, event_ts_utc=None), "WEATHER_NULL_KEY"),
        (
            "too cold",
            s.weather_row(T0 + HOUR, temperature_2m=-15.1),
            "TEMP_OUT_OF_BOUNDS",
        ),
        (
            "too hot",
            s.weather_row(T0 + HOUR, temperature_2m=55.1),
            "TEMP_OUT_OF_BOUNDS",
        ),
        (
            "humidity below 0",
            s.weather_row(T0 + HOUR, relative_humidity_2m=-1),
            "HUMIDITY_OUT_OF_BOUNDS",
        ),
        (
            "humidity above 100",
            s.weather_row(T0 + HOUR, relative_humidity_2m=101),
            "HUMIDITY_OUT_OF_BOUNDS",
        ),
        (
            "negative rain",
            s.weather_row(T0 + HOUR, precipitation=-0.1),
            "NEGATIVE_PRECIPITATION",
        ),
        (
            "lower bounds are valid",
            s.weather_row(
                T0 + 2 * HOUR,
                temperature_2m=-15.0,
                relative_humidity_2m=0,
                precipitation=0.0,
            ),
            None,
        ),
        (
            "upper bounds are valid",
            s.weather_row(T0 + 3 * HOUR, temperature_2m=55.0, relative_humidity_2m=100),
            None,
        ),
        (
            "missing measurements are valid",
            s.weather_row(
                T0 + 4 * HOUR,
                temperature_2m=None,
                relative_humidity_2m=None,
                precipitation=None,
            ),
            None,
        ),
        (
            "first copy",
            s.weather_row(T0 + 5 * HOUR, temperature_2m=18.0),
            "WEATHER_DUPLICATE_IN_BATCH",
        ),
        ("last valid copy", s.weather_row(T0 + 5 * HOUR, temperature_2m=19.0), None),
        (
            "invalid copy after it",
            s.weather_row(T0 + 5 * HOUR, temperature_2m=99.0),
            "TEMP_OUT_OF_BOUNDS",
        ),
    ],
    c.RAW_TRAINS: [
        ("valid", s.train_row(T0), None),
        (
            "trip without a stop list",
            s.train_row(T0, is_partial_decode=True, **NO_STOP_LEVEL_VALUES),
            "TRAIN_NO_STOP_TIME_UPDATE",
        ),
        (
            "partial decode",
            s.train_row(T0, trip_id=None, is_partial_decode=True, stop_id=None),
            "PROTOBUF_DECODE_PARTIAL",
        ),
        ("null trip", s.train_row(T0, trip_id=None), "TRAIN_NULL_KEY"),
        ("null snapshot", s.train_row(T0, snapshot_ts_utc=None), "TRAIN_NULL_KEY"),
        ("unknown stop", s.train_row(T0, stop_id="NOWHERE"), "UNMATCHED_STOP_ID"),
        (
            "too early",
            s.train_row(T0, trip_id="EARLY", arrival_delay_seconds=-1801),
            "DELAY_OUT_OF_BOUNDS",
        ),
        (
            "too late",
            s.train_row(T0, trip_id="LATE", arrival_delay_seconds=21601),
            "DELAY_OUT_OF_BOUNDS",
        ),
        (
            "lower bound is valid",
            s.train_row(T0, trip_id="LOW", arrival_delay_seconds=-1800),
            None,
        ),
        (
            "upper bound is valid",
            s.train_row(T0, trip_id="HIGH", arrival_delay_seconds=21600),
            None,
        ),
        (
            "no published delay is valid",
            s.train_row(T0, trip_id="NO_DELAY", arrival_delay_seconds=None),
            None,
        ),
        (
            "first copy",
            s.train_row(T0, trip_id="TWICE", arrival_delay_seconds=10),
            "TRAIN_DUPLICATE_IN_BATCH",
        ),
        (
            "last valid copy",
            s.train_row(T0, trip_id="TWICE", arrival_delay_seconds=20),
            None,
        ),
        (
            "invalid copy after it",
            s.train_row(T0, trip_id="TWICE", arrival_delay_seconds=99999),
            "DELAY_OUT_OF_BOUNDS",
        ),
    ],
    c.RAW_HAZARDS: [
        ("valid", s.hazard_row(T0), None),
        ("null id", s.hazard_row(T0, hazard_id=None), "HAZARD_NULL_KEY"),
        ("null time", s.hazard_row(T0, last_updated_ts_utc=None), "HAZARD_NULL_KEY"),
        (
            "south of Sydney",
            s.hazard_row(T0, hazard_id="SOUTH", latitude=-35.28),
            "INVALID_SYDNEY_COORDS",
        ),
        (
            "west of Sydney",
            s.hazard_row(T0, hazard_id="WEST", longitude=149.13),
            "INVALID_SYDNEY_COORDS",
        ),
        (
            "null latitude",
            s.hazard_row(T0, hazard_id="NO_LAT", latitude=None),
            "INVALID_SYDNEY_COORDS",
        ),
        (
            "corner of the area is valid",
            s.hazard_row(T0, hazard_id="CORNER", latitude=-34.5, longitude=151.6),
            None,
        ),
        (
            "first copy",
            s.hazard_row(T0, hazard_id="TWICE", headline="old"),
            "HAZARD_DUPLICATE_IN_BATCH",
        ),
        ("last copy", s.hazard_row(T0, hazard_id="TWICE", headline="new"), None),
    ],
}

CASE_PARAMS = [
    pytest.param(table, number, expected, id=f"{table}-{label}")
    for table, cases in CASES.items()
    for number, (label, _, expected) in enumerate(cases, start=1)
]


@pytest.fixture(scope="module")
def real(tmp_path_factory: pytest.TempPathFactory) -> Lakehouse:
    """One run over the real Bronze fixture."""
    folder = tmp_path_factory.mktemp("real")
    shutil.copytree(s.FIXTURE_BRONZE, folder / "bronze")
    return _run(folder / "bronze", folder / "lakehouse")


@pytest.fixture(scope="module")
def synthetic(tmp_path_factory: pytest.TempPathFactory) -> Lakehouse:
    """One run over a batch per source that holds every case in CASES."""
    folder = tmp_path_factory.mktemp("synthetic")
    bronze = folder / "bronze"
    s.write_batch(bronze, c.RAW_STATIC_STOPS, T0, [s.stop_row("STOP_1", T0)])
    for table, cases in CASES.items():
        s.write_batch(bronze, table, T0 + HOUR, [row for _, row, _ in cases])
    return _run(bronze, folder / "lakehouse")


@pytest.fixture(params=["real", "synthetic"])
def lakehouse(request: pytest.FixtureRequest) -> Lakehouse:
    """Run a test against both lakehouses."""
    return request.getfixturevalue(request.param)


SOURCE = pytest.mark.parametrize("source", c.SOURCES, ids=lambda x: x.silver_table)
OUTPUT_TABLE = pytest.mark.parametrize("table", s.all_output_tables())


# ---------------------------------------------------------------------------
# Schemas
# ---------------------------------------------------------------------------


def _assert_schema(run: Lakehouse, table: str) -> None:
    columns = s.all_output_tables()[table]
    actual = {name: kind for name, kind, *_ in run.rows(f"DESCRIBE {table}")}
    assert actual == {col.name: col.sql_type for col in columns}

    protocol = deltalake.DeltaTable(str(run.root / table)).protocol()
    assert protocol.min_reader_version == c.DELTA_READER_VERSION
    assert protocol.min_writer_version == c.DELTA_WRITER_VERSION


@OUTPUT_TABLE
def test_table_matches_the_contract_schema(real: Lakehouse, table: str) -> None:
    _assert_schema(real, table)


@OUTPUT_TABLE
def test_required_columns_hold_no_null(lakehouse: Lakehouse, table: str) -> None:
    for col in s.all_output_tables()[table]:
        if not col.nullable:
            sql = f'SELECT count(*) FROM {table} WHERE "{col.name}" IS NULL'
            assert lakehouse.rows(sql) == [(0,)], col.name


def test_all_tables_exist_when_there_is_no_input(tmp_path: Path) -> None:
    (tmp_path / "bronze").mkdir()
    run = _run(tmp_path / "bronze", tmp_path / "lakehouse")
    assert run.result.batches == ()
    for table in s.all_output_tables():
        _assert_schema(run, table)
        assert run.rows(f"SELECT count(*) FROM {table}") == [(0,)]


# ---------------------------------------------------------------------------
# Rules
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(("table", "number", "expected"), CASE_PARAMS)
def test_row_gets_the_expected_rule(
    synthetic: Lakehouse, table: str, number: int, expected: str | None
) -> None:
    found = synthetic.rows(
        f"SELECT rule_failed FROM {c.SILVER_QUARANTINE} "
        f"WHERE source_table = '{table}' AND bronze_row_number = {number}"
    )
    assert found == ([(expected,)] if expected else [])


def test_every_rule_has_a_synthetic_case() -> None:
    covered = {rule for cases in CASES.values() for _, _, rule in cases if rule}
    assert covered == {rule.rule_id for source in c.SOURCES for rule in source.rules}


def test_real_batches_have_the_known_rejections(real: Lakehouse) -> None:
    found = real.rows(
        f"SELECT source_table, _batch_id, rule_failed, count(*) "
        f"FROM {c.SILVER_QUARANTINE} GROUP BY ALL"
    )
    assert set(found) == REAL_REJECTIONS


def test_real_silver_tables_have_the_known_row_counts(real: Lakehouse) -> None:
    found = {
        x.silver_table: real.rows(f"SELECT count(*) FROM {x.silver_table}")[0][0]
        for x in c.SOURCES
    }
    assert found == REAL_SILVER_ROWS


# ---------------------------------------------------------------------------
# No silent drops
# ---------------------------------------------------------------------------


@SOURCE
def test_every_bronze_row_is_in_silver_or_quarantine(
    lakehouse: Lakehouse, source: c.SourceContract
) -> None:
    """Rebuild Silver from Bronze minus the stored quarantine and compare it.

    A row that is dropped, altered or quarantined without a trace shows up here.
    """
    derived = {"is_forecast", "service_date"}
    columns = ", ".join(
        f'CAST("{col.name}" AS {col.sql_type}) AS "{col.name}"'
        for col in source.columns
        if col.name not in derived
    )
    expected = f"""
        SELECT {columns} FROM bronze_{source.bronze_table} AS b
        WHERE NOT EXISTS (
            SELECT 1 FROM {c.SILVER_QUARANTINE} AS q
            WHERE q.source_table = '{source.bronze_table}'
              AND q._batch_id = b._batch_id
              AND q.bronze_row_number = b.bronze_row_number)
        QUALIFY row_number() OVER (
            PARTITION BY {", ".join(source.merge_key)}
            ORDER BY _ingestion_ts_utc DESC, _batch_id DESC) = 1
    """
    actual = f"SELECT {columns} FROM {source.silver_table}"
    assert lakehouse.rows(f"({expected}) EXCEPT ALL ({actual})") == []
    assert lakehouse.rows(f"({actual}) EXCEPT ALL ({expected})") == []


@SOURCE
def test_audit_counts_match_bronze_and_stored_quarantine(
    lakehouse: Lakehouse, source: c.SourceContract
) -> None:
    table = source.bronze_table
    bronze = dict(
        lakehouse.rows(f"SELECT _batch_id, count(*) FROM bronze_{table} GROUP BY 1")
    )
    rejected = dict(
        lakehouse.rows(
            f"SELECT _batch_id, count(*) FROM {c.SILVER_QUARANTINE} "
            f"WHERE source_table = '{table}' GROUP BY 1"
        )
    )
    audit = lakehouse.rows(
        "SELECT _batch_id, bronze_rows, rows_offered_to_merge, rows_quarantined "
        f"FROM {c.AUDIT_PIPELINE_RUNS} WHERE source_table = '{table}' ORDER BY 1"
    )
    assert audit == [
        (batch, count, count - rejected.get(batch, 0), rejected.get(batch, 0))
        for batch, count in sorted(bronze.items())
    ]


def test_result_describes_the_same_batches_as_the_audit(lakehouse: Lakehouse) -> None:
    audit = lakehouse.rows(
        "SELECT source_table, _batch_id, bronze_rows, rows_offered_to_merge, "
        f"rows_quarantined FROM {c.AUDIT_PIPELINE_RUNS}"
    )
    returned = [
        (
            b.source_table,
            b.batch_id,
            b.bronze_rows,
            b.rows_offered_to_merge,
            b.rows_quarantined,
        )
        for b in lakehouse.result.batches
    ]
    assert sorted(returned) == sorted(audit)
    assert all(b.is_balanced for b in lakehouse.result.batches)
    run_ids = lakehouse.rows(f"SELECT DISTINCT run_id FROM {c.AUDIT_PIPELINE_RUNS}")
    assert run_ids == [(lakehouse.result.run_id,)]


@SOURCE
def test_quarantine_keeps_the_full_bronze_row(
    lakehouse: Lakehouse, source: c.SourceContract
) -> None:
    """The JSON holds exactly the columns stored in that batch's file."""
    stored = lakehouse.rows(
        f"SELECT _batch_id, bronze_row_number, raw_payload_json "
        f"FROM {c.SILVER_QUARANTINE} WHERE source_table = '{source.bronze_table}'"
    )
    text_columns = ["hazard_id", "headline", "trip_id", "stop_id", "corridor_code"]
    for path in (lakehouse.bronze / source.bronze_table).rglob("*.parquet"):
        rows = s.pq.read_table(path, partitioning=None).to_pylist()
        batch = rows[0]["_batch_id"]
        for number, payload in ((n, p) for b, n, p in stored if b == batch):
            bronze_row = rows[number - 1]
            parsed = json.loads(payload)
            assert set(parsed) == set(bronze_row)
            for name in set(text_columns) & set(bronze_row):
                assert parsed[name] == bronze_row[name]
            for name, value in bronze_row.items():
                assert (parsed[name] is None) == (value is None), name


# ---------------------------------------------------------------------------
# Derived columns
# ---------------------------------------------------------------------------


def test_is_forecast_compares_event_and_ingestion_time(lakehouse: Lakehouse) -> None:
    wrong = lakehouse.rows(
        f"SELECT count(*) FROM {c.SILVER_WEATHER} "
        "WHERE is_forecast IS DISTINCT FROM (event_ts_utc > _ingestion_ts_utc)"
    )
    assert wrong == [(0,)]
    flags = lakehouse.rows(f"SELECT DISTINCT is_forecast FROM {c.SILVER_WEATHER}")
    assert sorted(flags) == [(False,), (True,)]


def test_service_date_is_the_sydney_date_of_the_snapshot(tmp_path: Path) -> None:
    """13:30 UTC is already the next day in Sydney; 12:30 UTC is not."""
    bronze = tmp_path / "bronze"
    before, after = s.utc("2026-12-20T12:30:00"), s.utc("2026-12-20T13:30:00")
    s.write_batch(bronze, c.RAW_STATIC_STOPS, T0, [s.stop_row("STOP_1", T0)])
    s.write_batch(bronze, c.RAW_TRAINS, before, [s.train_row(before)])
    s.write_batch(bronze, c.RAW_TRAINS, after, [s.train_row(after)])
    run = _run(bronze, tmp_path / "lakehouse")
    found = run.rows(
        f"SELECT CAST(service_date AS VARCHAR) FROM {c.SILVER_TRAINS} "
        "ORDER BY snapshot_ts_utc"
    )
    assert found == [("2026-12-20",), ("2026-12-21",)]


# ---------------------------------------------------------------------------
# Batches and manifests
# ---------------------------------------------------------------------------


def test_real_batches_have_the_known_ingestion_status(real: Lakehouse) -> None:
    found = real.rows(
        "SELECT source_table, ingestion_status, count(*) "
        f"FROM {c.AUDIT_PIPELINE_RUNS} GROUP BY ALL"
    )
    assert set(found) == {
        (c.RAW_WEATHER, "SUCCESS", 2),
        (c.RAW_HAZARDS, "NO_MANIFEST", 1),
        (c.RAW_HAZARDS, "SUCCESS", 1),
        (c.RAW_TRAINS, "NO_MANIFEST", 1),
        (c.RAW_TRAINS, "SUCCESS", 1),
    }


def test_empty_and_failed_runs_are_audited_with_zero_rows(tmp_path: Path) -> None:
    bronze = tmp_path / "bronze"
    s.write_manifest(bronze, c.RAW_HAZARDS, T0, "EMPTY")
    s.write_manifest(bronze, c.RAW_TRAINS, T0, "FAILED")
    run = _run(bronze, tmp_path / "lakehouse")
    found = run.rows(
        "SELECT source_table, ingestion_status, bronze_rows, rows_offered_to_merge, "
        f"rows_quarantined FROM {c.AUDIT_PIPELINE_RUNS} ORDER BY ingestion_status"
    )
    assert found == [
        (c.RAW_HAZARDS, "EMPTY", 0, 0, 0),
        (c.RAW_TRAINS, "FAILED", 0, 0, 0),
    ]


# ---------------------------------------------------------------------------
# Replays
# ---------------------------------------------------------------------------


def _stable_rows(run: Lakehouse, table: str) -> list[str]:
    names = [col.name for col in s.all_output_tables()[table]]
    columns = ", ".join(f'"{n}"' for n in names if n not in VOLATILE_COLUMNS)
    return sorted(map(repr, run.rows(f"SELECT {columns} FROM {table}")))


def test_second_run_changes_nothing(real: Lakehouse, tmp_path: Path) -> None:
    shutil.copytree(real.root, tmp_path / "lakehouse")
    again = _run(real.bronze, tmp_path / "lakehouse")
    for table in s.all_output_tables():
        assert _stable_rows(again, table) == _stable_rows(real, table), table


def test_late_arriving_older_batch_does_not_overwrite_newer_values(
    tmp_path: Path,
) -> None:
    bronze, root = tmp_path / "bronze", tmp_path / "lakehouse"
    query = f"SELECT temperature_2m, is_forecast, _batch_id FROM {c.SILVER_WEATHER}"

    newer = s.write_batch(
        bronze, c.RAW_WEATHER, T0 + HOUR, [s.weather_row(T0, temperature_2m=25.0)]
    )
    assert _run(bronze, root).rows(query) == [(25.0, False, newer)]

    s.write_batch(
        bronze, c.RAW_WEATHER, T0 - HOUR, [s.weather_row(T0, temperature_2m=20.0)]
    )
    assert _run(bronze, root).rows(query) == [(25.0, False, newer)]


def test_ingestion_time_decides_even_when_batch_ids_sort_the_other_way(
    tmp_path: Path,
) -> None:
    bronze = tmp_path / "bronze"
    low_id = s.make_batch_id(c.RAW_WEATHER, T0 - 24 * HOUR)
    high_id = s.make_batch_id(c.RAW_WEATHER, T0 + 24 * HOUR)
    for ingested, batch_id, temperature in (
        (T0 + 2 * HOUR, low_id, 25.0),
        (T0 + HOUR, high_id, 20.0),
    ):
        row = s.weather_row(T0, temperature_2m=temperature)
        s.write_batch(bronze, c.RAW_WEATHER, ingested, [row], batch_id=batch_id)
    run = _run(bronze, tmp_path / "lakehouse")
    query = f"SELECT temperature_2m, _batch_id FROM {c.SILVER_WEATHER}"
    assert run.rows(query) == [(25.0, low_id)]


def test_newer_batch_replaces_a_forecast(tmp_path: Path) -> None:
    bronze, root = tmp_path / "bronze", tmp_path / "lakehouse"
    query = f"SELECT temperature_2m, is_forecast FROM {c.SILVER_WEATHER}"

    s.write_batch(
        bronze, c.RAW_WEATHER, T0 - HOUR, [s.weather_row(T0, temperature_2m=20.0)]
    )
    assert _run(bronze, root).rows(query) == [(20.0, True)]

    s.write_batch(
        bronze, c.RAW_WEATHER, T0 + HOUR, [s.weather_row(T0, temperature_2m=25.0)]
    )
    assert _run(bronze, root).rows(query) == [(25.0, False)]


def test_quarantine_is_cleared_when_a_batch_becomes_valid(tmp_path: Path) -> None:
    """The per-batch replace must run even with zero rejected rows."""
    bronze, root = tmp_path / "bronze", tmp_path / "lakehouse"
    s.write_batch(bronze, c.RAW_TRAINS, T0, [s.train_row(T0)])
    first = _run(bronze, root)
    assert first.rows(f"SELECT rule_failed FROM {c.SILVER_QUARANTINE}") == [
        ("UNMATCHED_STOP_ID",)
    ]
    assert first.rows(f"SELECT count(*) FROM {c.SILVER_TRAINS}") == [(0,)]

    s.write_batch(bronze, c.RAW_STATIC_STOPS, T0, [s.stop_row("STOP_1", T0)])
    second = _run(bronze, root)
    assert second.rows(f"SELECT count(*) FROM {c.SILVER_QUARANTINE}") == [(0,)]
    assert second.rows(f"SELECT count(*) FROM {c.SILVER_TRAINS}") == [(1,)]
    assert second.rows(
        "SELECT rows_offered_to_merge, rows_quarantined "
        f"FROM {c.AUDIT_PIPELINE_RUNS} WHERE source_table = '{c.RAW_TRAINS}'"
    ) == [(1, 0)]


# ---------------------------------------------------------------------------
# Synthetic weather anomalies
# ---------------------------------------------------------------------------


def _file_hashes(root: Path) -> dict[str, str]:
    return {
        path.relative_to(root).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in root.rglob("*")
        if path.is_file()
    }


def test_injected_anomalies_reach_every_weather_rule(tmp_path: Path) -> None:
    bronze = tmp_path / "bronze"
    s.write_batch(bronze, c.RAW_WEATHER, T0, [s.weather_row(T0)])
    before = _file_hashes(bronze)
    run = _run(bronze, tmp_path / "lakehouse", inject_anomalies=True)

    assert _file_hashes(bronze) == before
    batch = f"_batch_id = '{c.ANOMALY_WEATHER_BATCH_ID}'"
    rules = run.rows(
        f"SELECT DISTINCT rule_failed FROM {c.SILVER_QUARANTINE} WHERE {batch}"
    )
    assert {rule for (rule,) in rules} == {rule.rule_id for rule in c.WEATHER_RULES}
    accepted = run.rows(
        f"SELECT count(*), min(epoch(_ingestion_ts_utc)), max(epoch(_ingestion_ts_utc))"
        f" FROM {c.SILVER_WEATHER} WHERE {batch}"
    )[0]
    assert accepted[0] > 0
    assert accepted[1:] == (0, 0)
    assert run.rows(f"SELECT count(*) FROM {c.AUDIT_PIPELINE_RUNS} WHERE {batch}") == [
        (1,)
    ]
    assert c.ANOMALY_WEATHER_BATCH_ID in {b.batch_id for b in run.result.batches}


def test_injected_anomalies_are_deterministic(tmp_path: Path) -> None:
    (tmp_path / "bronze").mkdir()
    runs = [
        _run(tmp_path / "bronze", tmp_path / name, inject_anomalies=True)
        for name in ("one", "two")
    ]
    for table in s.all_output_tables():
        assert _stable_rows(runs[0], table) == _stable_rows(runs[1], table), table
