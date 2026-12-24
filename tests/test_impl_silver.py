"""Tests of the Silver implementation beyond the frozen acceptance suite.

Small Bronze batches are written per scenario. Scenarios share one pipeline run
where they can, because each run starts dbt.
"""

from __future__ import annotations

import json
import math
import os
import re
import subprocess
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

deltalake = pytest.importorskip("deltalake")
pytest.importorskip("dbt.version")
yaml = pytest.importorskip("yaml")

from src.ingestion.base_extractor import to_sydney_iso  # noqa: E402
from src.quality import contracts as c  # noqa: E402
from src.transform import silver_delta_writer as writer  # noqa: E402
from src.transform.bronze_batches import find_batches  # noqa: E402
from src.transform.dbt_runner import DBT_PROJECT_DIR  # noqa: E402
from src.transform.delta_tables import arrow_schema  # noqa: E402

pytestmark = pytest.mark.transform

FIXTURE = Path(__file__).parent / "fixtures" / "bronze"
MODELS = DBT_PROJECT_DIR / "models"
T0 = datetime(2026, 12, 20, 1, 0, tzinfo=UTC)
PREFIX = {
    c.RAW_WEATHER: "open_meteo",
    c.RAW_TRAINS: "tfnsw_sydney_trains",
    c.RAW_HAZARDS: "tfnsw_traffic_hazards",
    c.RAW_STATIC_STOPS: "tfnsw_static_stops",
}
DEFAULTS: dict[str, dict[str, Any]] = {
    c.RAW_WEATHER: {
        "corridor_code": "SYD_CBD",
        "event_ts_utc": T0,
        "temperature_2m": 20.0,
        "relative_humidity_2m": 50,
        "precipitation": 0.0,
        "wind_speed_10m": 5.0,
        "weather_code": 1,
        "api_mode": "incremental",
    },
    c.RAW_TRAINS: {
        "trip_id": "trip",
        "stop_id": "S1",
        "snapshot_ts_utc": T0,
        "route_id": "T1",
        "trip_schedule_relationship": "SCHEDULED",
        "stop_schedule_relationship": "SCHEDULED",
        "stop_sequence": None,
        "arrival_delay_seconds": 60,
        "arrival_time_utc": None,
        "departure_delay_seconds": 60,
        "departure_time_utc": None,
        "is_partial_decode": False,
    },
    c.RAW_HAZARDS: {
        "hazard_id": "1",
        "last_updated_ts_utc": T0,
        "created_ts_utc": T0,
        "latitude": -33.9,
        "longitude": 151.0,
    },
    c.RAW_STATIC_STOPS: {"stop_id": "S1"},
}


def batch_id(table: str, ingested: datetime, suffix: str = "00000001") -> str:
    return f"{PREFIX[table]}_{ingested:%Y%m%dT%H%M%SZ}_{suffix}"


def write_batch(
    root: Path,
    table: str,
    rows: list[dict[str, Any]],
    ingested: datetime = T0,
    suffix: str = "00000001",
) -> str:
    """Write rows (changes to a valid row) as one Bronze file."""
    lineage = {
        "_source_system": PREFIX[table],
        "_ingestion_ts_utc": ingested,
        "_batch_id": batch_id(table, ingested, suffix),
        "_raw_payload_hash": "0" * 64,
    }
    folder = root / table / f"ingestion_date={ingested:%Y-%m-%d}"
    folder.mkdir(parents=True, exist_ok=True)
    pq.write_table(
        pa.Table.from_pylist([DEFAULTS[table] | row | lineage for row in rows]),
        folder / f"{table}_{lineage['_batch_id']}.parquet",
    )
    return lineage["_batch_id"]


def write_manifest(
    root: Path, table: str, batch: str, status: str, row_count: int | None = None
) -> None:
    folder = root / "_manifests" / "ingestion_date=2026-12-20"
    folder.mkdir(parents=True, exist_ok=True)
    manifest = {
        "table_name": table,
        "batch_id": batch,
        "status": status,
        "row_count": row_count,
    }
    (folder / f"{table}_{batch}.json").write_text(json.dumps(manifest))


def read(lakehouse: Path, table: str) -> list[dict[str, Any]]:
    delta = deltalake.DeltaTable(lakehouse / table)
    return delta.to_pyarrow_table(engine="datafusion").to_pylist()


# --- dbt project against the contract (no pipeline run) ----------------------


def test_dbt_bounds_match_the_contract() -> None:
    project = yaml.safe_load(
        (DBT_PROJECT_DIR / "dbt_project.yml").read_text(encoding="utf-8")
    )
    for name in (
        "TEMPERATURE_C",
        "HUMIDITY_PCT",
        "PRECIPITATION_MM",
        "ARRIVAL_DELAY_SECONDS",
        "SYDNEY_LATITUDE",
        "SYDNEY_LONGITUDE",
    ):
        bounds = getattr(c, name)
        assert project["vars"][name.lower()] == {
            "lower": bounds.lower,
            "upper": bounds.upper,
        }
    assert project["vars"]["reporting_timezone"] == c.REPORTING_TIMEZONE


@pytest.mark.parametrize("source", c.SOURCES, ids=lambda s: s.silver_table)
def test_rules_and_merge_keys_follow_the_contract(source: c.SourceContract) -> None:
    validated = writer.VALIDATED_MODELS[source.bronze_table]
    sql = (MODELS / "staging" / f"{validated}.sql").read_text(encoding="utf-8")
    rule_ids = re.findall(r"['\"]([A-Z]+(?:_[A-Z]+)+)['\"]", sql)
    assert rule_ids == [rule.rule_id for rule in source.rules]

    key_list = json.dumps(list(source.merge_key))
    assert key_list in sql
    silver = MODELS / "silver" / f"{source.silver_table}.sql"
    assert key_list in silver.read_text(encoding="utf-8")


# --- Pipeline scenarios -------------------------------------------------------


def test_rules_edge_values_and_payloads(tmp_path: Path) -> None:
    bronze, lake = tmp_path / "bronze", tmp_path / "lake"
    # Weather: NaN is not a valid measurement, NULL is allowed, and an invalid
    # last copy must not push out the valid one before it.
    write_batch(
        bronze,
        c.RAW_WEATHER,
        [
            {"temperature_2m": 1.0},
            {"temperature_2m": 2.0},
            {"temperature_2m": 99.0},
            {"corridor_code": "A", "temperature_2m": math.nan},
            {"corridor_code": "B", "precipitation": math.nan},
            {"corridor_code": "C", "temperature_2m": None, "precipitation": None},
        ],
    )
    write_batch(bronze, c.RAW_STATIC_STOPS, [{"stop_id": "S1"}, {"stop_id": None}])
    no_stop = dict.fromkeys(c.TRAIN_STOP_LEVEL_COLUMNS)
    trains = [
        ({}, None),
        ({"trip_id": "null delay", "arrival_delay_seconds": None}, None),
        ({"trip_id": "low", "arrival_delay_seconds": -1800}, None),
        ({"trip_id": "too low", "arrival_delay_seconds": -1801}, "DELAY_OUT_OF_BOUNDS"),
        ({**no_stop, "is_partial_decode": True}, "TRAIN_NO_STOP_TIME_UPDATE"),
        (
            {**no_stop, "trip_id": None, "is_partial_decode": True},
            "PROTOBUF_DECODE_PARTIAL",
        ),
        ({"trip_id": "p", "is_partial_decode": True}, "PROTOBUF_DECODE_PARTIAL"),
        ({"trip_id": None, "is_partial_decode": True}, "TRAIN_NULL_KEY"),
        ({"stop_id": None, "is_partial_decode": True}, "TRAIN_NULL_KEY"),
        ({"stop_id": "S9", "arrival_delay_seconds": 99999}, "UNMATCHED_STOP_ID"),
    ]
    write_batch(bronze, c.RAW_TRAINS, [row for row, _ in trains])
    # Hazards: only the older file has raw_properties_json.
    write_batch(
        bronze, c.RAW_HAZARDS, [{"latitude": -36.0, "raw_properties_json": "{}"}]
    )
    write_batch(
        bronze,
        c.RAW_HAZARDS,
        [{"latitude": None}, {"longitude": math.nan}, {"longitude": 151.6}],
        T0 + timedelta(hours=1),
    )

    writer.build_silver(bronze, lake)

    rejected = {
        table: {
            row["bronze_row_number"]: row["rule_failed"]
            for row in read(lake, c.SILVER_QUARANTINE)
            if row["source_table"] == table
        }
        for table in (c.RAW_WEATHER, c.RAW_TRAINS)
    }
    assert rejected[c.RAW_WEATHER] == {
        1: "WEATHER_DUPLICATE_IN_BATCH",
        3: "TEMP_OUT_OF_BOUNDS",
        4: "TEMP_OUT_OF_BOUNDS",
        5: "NEGATIVE_PRECIPITATION",
    }
    assert rejected[c.RAW_TRAINS] == {
        number: rule for number, (_, rule) in enumerate(trains, start=1) if rule
    }
    weather = {r["corridor_code"]: r for r in read(lake, c.SILVER_WEATHER)}
    assert weather["SYD_CBD"]["temperature_2m"] == 2.0
    assert weather["C"]["temperature_2m"] is None
    delays = {
        r["trip_id"]: r["arrival_delay_seconds"]
        for r in read(lake, "silver_train_delays")
    }
    assert delays == {"trip": 60, "null delay": None, "low": -1800}
    assert [r["longitude"] for r in read(lake, c.SILVER_HAZARDS)] == [151.6]

    # Each payload has exactly the columns of its own file, as strict JSON.
    def no_constant(name: str) -> None:
        raise AssertionError(f"{name} is not valid JSON")

    columns = {}
    for path in bronze.rglob("*.parquet"):
        names = pq.read_schema(path).names
        columns[path.stem.split("_", 1)[1]] = names
    for row in read(lake, c.SILVER_QUARANTINE):
        payload = json.loads(row["raw_payload_json"], parse_constant=no_constant)
        [names] = [n for stem, n in columns.items() if stem.endswith(row["_batch_id"])]
        assert list(payload) == names


def test_sydney_time_around_daylight_saving(tmp_path: Path) -> None:
    bronze, lake = tmp_path / "bronze", tmp_path / "lake"
    # 02:30 local happens twice on 2027-04-04, and is skipped on 2026-10-04.
    events = [
        datetime(2027, 4, 3, 15, 30, tzinfo=UTC),
        datetime(2027, 4, 3, 16, 30, tzinfo=UTC),
        datetime(2026, 10, 3, 15, 59, 59, tzinfo=UTC),
        datetime(2026, 10, 3, 16, 0, 0, 5000, tzinfo=UTC),
        datetime(2026, 12, 20, 13, 0, tzinfo=UTC),
    ]
    write_batch(bronze, c.RAW_STATIC_STOPS, [{}])
    write_batch(bronze, c.RAW_TRAINS, [{"snapshot_ts_utc": ts} for ts in events])

    writer.build_silver(bronze, lake)

    rows = {r["snapshot_ts_utc"]: r for r in read(lake, c.SILVER_TRAINS)}
    assert {ts: r["event_ts_sydney"] for ts, r in rows.items()} == {
        ts: to_sydney_iso(ts) for ts in events
    }
    assert rows[events[0]]["service_date"] == date(2027, 4, 4)
    assert rows[events[4]]["service_date"] == date(2026, 12, 21)


def test_replays_and_changed_input(tmp_path: Path) -> None:
    """Old replays never win, and a reprocessed batch leaves no stale rows."""
    both, old_only, lake = tmp_path / "both", tmp_path / "old", tmp_path / "lake"
    later = T0 + timedelta(days=1)
    old = [{"temperature_2m": 10.0}, {"corridor_code": "OLD"}]
    write_batch(both, c.RAW_WEATHER, old)
    write_batch(old_only, c.RAW_WEATHER, old)
    write_batch(both, c.RAW_WEATHER, [{"temperature_2m": 11.0}], later)
    winner = write_batch(
        both, c.RAW_WEATHER, [{"temperature_2m": 12.0}], later, "f" * 8
    )
    write_batch(both, c.RAW_TRAINS, [{}])

    def weather() -> dict[str, tuple[float, str]]:
        return {
            r["corridor_code"]: (r["temperature_2m"], r["_batch_id"])
            for r in read(lake, c.SILVER_WEATHER)
        }

    writer.build_silver(both, lake)
    assert weather()["SYD_CBD"] == (12.0, winner)
    assert [r["rule_failed"] for r in read(lake, c.SILVER_QUARANTINE)] == [
        "UNMATCHED_STOP_ID"
    ]

    # Only the old batch: the newer stored row stays.
    writer.build_silver(old_only, lake)
    assert weather()["SYD_CBD"] == (12.0, winner)
    assert len(read(lake, c.AUDIT_PIPELINE_RUNS)) == 4

    # The winning row turns out invalid, OLD disappears, the stop list arrives.
    write_batch(both, c.RAW_WEATHER, [{"temperature_2m": 99.0}], later, "f" * 8)
    write_batch(both, c.RAW_WEATHER, old[:1])
    write_batch(both, c.RAW_STATIC_STOPS, [{}], later)
    writer.build_silver(both, lake)
    assert {key: value for key, (value, _) in weather().items()} == {"SYD_CBD": 11.0}
    assert [r["rule_failed"] for r in read(lake, c.SILVER_QUARANTINE)] == [
        "TEMP_OUT_OF_BOUNDS"
    ]
    assert len(read(lake, c.SILVER_TRAINS)) == 1


def test_batches_without_files_and_schemas(tmp_path: Path) -> None:
    bronze, lake = tmp_path / "bronze", tmp_path / "lake"
    empty, failed = (batch_id(c.RAW_WEATHER, T0, s * 8) for s in "ab")
    write_manifest(bronze, c.RAW_WEATHER, empty, "EMPTY")
    write_manifest(bronze, c.RAW_WEATHER, failed, "FAILED")
    write_manifest(bronze, "raw_other_source", "not for a Silver source", "SUCCESS")

    result = writer.build_silver(bronze, lake)

    assert result.batches == tuple(
        c.BatchReconciliation(c.RAW_WEATHER, batch, 0, 0, 0)
        for batch in (empty, failed)
    )
    audit = read(lake, c.AUDIT_PIPELINE_RUNS)
    assert {r["_batch_id"]: r["ingestion_status"] for r in audit} == {
        empty: "EMPTY",
        failed: "FAILED",
    }
    schemas = {source.silver_table: source.columns for source in c.SOURCES} | {
        c.SILVER_QUARANTINE: c.QUARANTINE_COLUMNS,
        c.AUDIT_PIPELINE_RUNS: c.AUDIT_COLUMNS,
    }
    for table, columns in schemas.items():
        delta = deltalake.DeltaTable(lake / table)
        assert [(f.name, f.nullable) for f in delta.schema().fields] == [
            (column.name, column.nullable) for column in columns
        ]
        assert delta.protocol().min_reader_version == c.DELTA_READER_VERSION
        assert delta.protocol().min_writer_version == c.DELTA_WRITER_VERSION


def test_anomaly_batch_hits_every_weather_rule(tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    result = writer.build_silver(FIXTURE, lake, inject_anomalies=True)
    [batch] = [b for b in result.batches if b.batch_id == c.ANOMALY_WEATHER_BATCH_ID]
    assert batch.rows_offered_to_merge > 0
    assert {
        r["rule_failed"]
        for r in read(lake, c.SILVER_QUARANTINE)
        if r["_batch_id"] == batch.batch_id
    } == {rule.rule_id for rule in c.WEATHER_RULES}


def test_row_missing_from_the_pipeline_raises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """If dbt sees fewer rows than the Bronze file has, nothing reaches Silver."""
    bronze, partial, lake = tmp_path / "b", tmp_path / "partial", tmp_path / "lake"
    write_batch(bronze, c.RAW_WEATHER, [{}, {"corridor_code": "LOST"}])
    write_batch(partial, c.RAW_WEATHER, [{}])
    run_dbt = writer._run_dbt
    monkeypatch.setattr(
        writer, "_run_dbt", lambda _root, extra, db: run_dbt(partial, extra, db)
    )
    with pytest.raises(RuntimeError, match="do not reconcile"):
        writer.build_silver(bronze, lake)
    assert read(lake, c.SILVER_WEATHER) == []


def test_stale_silver_row_raises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Only rows of a batch in this run may be reported as unexpected."""
    first, second, lake = tmp_path / "first", tmp_path / "second", tmp_path / "lake"
    write_batch(first, c.RAW_WEATHER, [{}, {"corridor_code": "STALE"}])
    other_run = [{"corridor_code": "OTHER"}]
    write_batch(first, c.RAW_WEATHER, other_run, T0 + timedelta(days=1))
    writer.build_silver(first, lake)
    write_batch(second, c.RAW_WEATHER, [{}])
    monkeypatch.setattr(writer, "_merge_silver", lambda *_: None)
    with pytest.raises(RuntimeError, match="0 duplicate, 0 missing, 1 unexpected"):
        writer.build_silver(second, lake)


def test_lost_bronze_file_raises_and_keeps_silver(tmp_path: Path) -> None:
    """A lost file must not delete rows, or bring back an older batch's value."""
    bronze, lake = tmp_path / "bronze", tmp_path / "lake"
    later = T0 + timedelta(days=1)
    batches = [
        (c.RAW_WEATHER, write_batch(bronze, c.RAW_WEATHER, [{"temperature_2m": 20.0}])),
        (
            c.RAW_WEATHER,
            write_batch(bronze, c.RAW_WEATHER, [{"temperature_2m": 25.0}], later),
        ),
        (c.RAW_STATIC_STOPS, write_batch(bronze, c.RAW_STATIC_STOPS, [{}])),
        (c.RAW_TRAINS, write_batch(bronze, c.RAW_TRAINS, [{}])),
        (c.RAW_HAZARDS, write_batch(bronze, c.RAW_HAZARDS, [{}])),
    ]
    for table, batch in batches:
        write_manifest(bronze, table, batch, "SUCCESS", row_count=1)
    writer.build_silver(bronze, lake)

    tables = [source.silver_table for source in c.SOURCES]
    tables += [c.SILVER_QUARANTINE, c.AUDIT_PIPELINE_RUNS]

    def versions() -> dict[str, int]:
        return {table: deltalake.DeltaTable(lake / table).version() for table in tables}

    before = versions()

    for table, batch in batches[1:]:  # one lost file in each source table
        [path] = (bronze / table).rglob(f"*{batch}.parquet")
        content = path.read_bytes()
        path.unlink()
        with pytest.raises(ValueError, match=f"{table}: SUCCESS manifest but no"):
            writer.build_silver(bronze, lake)
        assert versions() == before  # nothing was written
        path.write_bytes(content)
    assert [r["temperature_2m"] for r in read(lake, c.SILVER_WEATHER)] == [25.0]
    assert len(read(lake, c.SILVER_TRAINS)) == 1
    assert len(read(lake, c.SILVER_HAZARDS)) == 1


def test_unreadable_delta_protocol_raises_before_any_write(tmp_path: Path) -> None:
    """Deletion vectors raise the reader version, which Direct Lake cannot use."""
    bronze, lake = tmp_path / "bronze", tmp_path / "lake"
    write_batch(bronze, c.RAW_WEATHER, [{}])
    deltalake.DeltaTable.create(
        lake / c.AUDIT_PIPELINE_RUNS,
        schema=arrow_schema(c.AUDIT_COLUMNS),
        configuration={"delta.enableDeletionVectors": "true"},
    )
    with pytest.raises(RuntimeError, match="reader version 3"):
        writer.build_silver(bronze, lake)
    assert [path.name for path in lake.iterdir()] == [c.AUDIT_PIPELINE_RUNS]


def test_dbt_on_its_own_leaves_no_database_file(tmp_path: Path) -> None:
    cwd = tmp_path / "cwd"
    cwd.mkdir()
    env = {k: v for k, v in os.environ.items() if k != "SILVER_DUCKDB_PATH"}
    command = [
        sys.executable,
        "-m",
        "dbt.cli.main",
        "build",
        f"--project-dir={DBT_PROJECT_DIR}",
        f"--profiles-dir={DBT_PROJECT_DIR}",
        f"--target-path={tmp_path / 'target'}",
        f"--log-path={tmp_path / 'logs'}",
        f"--vars={json.dumps({'bronze_root': FIXTURE.as_posix()})}",
        "--no-version-check",
    ]
    result = subprocess.run(
        command,
        cwd=cwd,
        env=env | {"PYTHONUTF8": "1"},
        capture_output=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert list(cwd.iterdir()) == []
    assert list(tmp_path.rglob("*.duckdb")) == []


# --- Batch discovery ----------------------------------------------------------


def test_wrong_manifest_row_count_only_warns(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    batch = write_batch(tmp_path, c.RAW_WEATHER, [{}])
    write_manifest(tmp_path, c.RAW_WEATHER, batch, "SUCCESS", row_count=1)
    assert find_batches([tmp_path], c.RAW_WEATHER)[0].bronze_rows == 1
    assert not caplog.records

    write_manifest(tmp_path, c.RAW_WEATHER, batch, "SUCCESS", row_count=999)
    assert find_batches([tmp_path], c.RAW_WEATHER)[0].bronze_rows == 1
    assert "the manifest says 999 rows, the Bronze file has 1" in caplog.text


def _rename_batch(path: Path, new_id: str | None) -> None:
    table = pq.ParquetFile(path).read()
    index = table.schema.get_field_index("_batch_id")
    ids = pa.array([new_id] * table.num_rows, pa.string())
    pq.write_table(table.set_column(index, "_batch_id", ids), path)


@pytest.mark.parametrize("bad", ["B1", "x' OR 1=1 --", None])
def test_unsafe_batch_ids_raise_before_any_write(tmp_path: Path, bad: Any) -> None:
    lake = tmp_path / "lake"
    write_manifest(tmp_path / "manifest", c.RAW_HAZARDS, "placeholder", "EMPTY")
    [manifest] = (tmp_path / "manifest").rglob("*.json")
    manifest.write_text(
        json.dumps({"table_name": c.RAW_HAZARDS, "batch_id": bad, "status": "EMPTY"})
    )
    write_batch(tmp_path / "file", c.RAW_HAZARDS, [{}])
    [parquet] = (tmp_path / "file").rglob("*.parquet")
    _rename_batch(parquet, bad)
    for root in ("manifest", "file"):
        with pytest.raises(ValueError, match="Invalid batch id"):
            writer.build_silver(tmp_path / root, lake)
    assert not lake.exists()


def test_broken_bronze_layouts_raise(tmp_path: Path) -> None:
    write_batch(tmp_path / "a", c.RAW_WEATHER, [{}])
    [path] = (tmp_path / "a").rglob("*.parquet")
    copy = path.parent.parent / "ingestion_date=2026-12-21" / path.name
    copy.parent.mkdir()
    copy.write_bytes(path.read_bytes())
    with pytest.raises(ValueError, match="more than one Bronze file"):
        find_batches([tmp_path / "a"], c.RAW_WEATHER)

    copy.unlink()
    _rename_batch(path, batch_id(c.RAW_WEATHER, T0, "0000000f"))
    with pytest.raises(ValueError, match="batch in its name"):
        find_batches([tmp_path / "a"], c.RAW_WEATHER)


def test_missing_bronze_root_raises(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="does not exist"):
        writer.build_silver(tmp_path / "typo", tmp_path / "lakehouse")
    assert not (tmp_path / "lakehouse").exists()


def test_glob_characters_in_the_bronze_root_raise(tmp_path: Path) -> None:
    write_batch(tmp_path / "snap[1]", c.RAW_WEATHER, [{}])
    with pytest.raises(ValueError, match="contains one of"):
        writer.build_silver(tmp_path / "snap[1]", tmp_path / "lakehouse")
    assert not (tmp_path / "lakehouse").exists()


def test_broken_manifests_raise(tmp_path: Path) -> None:
    # The second manifest would hide that the file of a SUCCESS batch is lost.
    batch = batch_id(c.RAW_WEATHER, T0)
    write_manifest(tmp_path, c.RAW_WEATHER, batch, "SUCCESS", 1)
    [path] = tmp_path.rglob("*.json")
    copy = path.parent.parent / "ingestion_date=2026-12-21" / path.name
    copy.parent.mkdir()
    copy.write_text(path.read_text().replace("SUCCESS", "EMPTY"))
    with pytest.raises(ValueError, match="more than one manifest"):
        find_batches([tmp_path], c.RAW_WEATHER)

    copy.unlink()
    path.write_text("[]")
    with pytest.raises(ValueError, match="not a JSON object"):
        find_batches([tmp_path], c.RAW_WEATHER)


def test_file_without_rows_is_a_batch(tmp_path: Path) -> None:
    batch = write_batch(tmp_path, c.RAW_WEATHER, [{}])
    [path] = tmp_path.rglob("*.parquet")
    pq.write_table(pq.ParquetFile(path).read().slice(0, 0), path)
    [found] = find_batches([tmp_path], c.RAW_WEATHER)
    assert (found.batch_id, found.bronze_rows) == (batch, 0)
    assert found.ingestion_status == c.MISSING_MANIFEST_STATUS
