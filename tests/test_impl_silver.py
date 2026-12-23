"""Implementation unit & integration tests for the Silver dbt + Delta pipeline.

Marked ``@pytest.mark.transform`` and guarded with ``pytest.importorskip`` so
lean ingestion CI (``requirements.txt`` only) skips cleanly without failing.
"""

from __future__ import annotations

import datetime as dt
import json
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

deltalake = pytest.importorskip("deltalake")
pytest.importorskip("dbt.adapters.duckdb")

from src.ingestion.base_extractor import to_sydney_iso  # noqa: E402
from src.quality import contracts as c  # noqa: E402
from src.transform.silver_delta_writer import build_silver  # noqa: E402

pytestmark = pytest.mark.transform

REPO_ROOT = Path(__file__).resolve().parents[1]
FIXTURE_BRONZE = REPO_ROOT / "tests" / "fixtures" / "bronze"


def _read_delta_rows(lakehouse_root: Path, table_name: str) -> list[dict[str, Any]]:
    tbl = deltalake.DeltaTable(str(lakehouse_root / table_name)).to_pyarrow_table(
        engine="datafusion"
    )
    return tbl.to_pylist()


def _write_parquet(path: Path, table: pa.Table) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, path)


def _write_manifest(
    bronze_root: Path,
    table_name: str,
    batch_id: str,
    status: str,
    ingestion_date: str = "2026-12-20",
) -> None:
    manifest_path = (
        bronze_root
        / "_manifests"
        / f"ingestion_date={ingestion_date}"
        / f"{table_name}_{batch_id}.json"
    )
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(
        json.dumps(
            {
                "table_name": table_name,
                "batch_id": batch_id,
                "status": status,
                "ingestion_date": ingestion_date,
                "row_count": 0,
            }
        ),
        encoding="utf-8",
    )


def test_real_fixture_end_to_end_idempotency_and_schema_evolution(
    tmp_path: Path,
) -> None:
    """Real Bronze fixture produces all 5 Direct Lake tables and replays cleanly."""
    lakehouse = tmp_path / "lakehouse"
    res1 = build_silver(FIXTURE_BRONZE, lakehouse)
    assert res1.run_id
    assert len(res1.batches) == 6
    assert all(b.is_balanced for b in res1.batches)

    expected_tables = (
        c.SILVER_WEATHER,
        c.SILVER_TRAINS,
        c.SILVER_HAZARDS,
        c.SILVER_QUARANTINE,
        c.AUDIT_PIPELINE_RUNS,
    )
    expected_schemas = {
        c.SILVER_WEATHER: c.SILVER_WEATHER_COLUMNS,
        c.SILVER_TRAINS: c.SILVER_TRAIN_COLUMNS,
        c.SILVER_HAZARDS: c.SILVER_HAZARD_COLUMNS,
        c.SILVER_QUARANTINE: c.QUARANTINE_COLUMNS,
        c.AUDIT_PIPELINE_RUNS: c.AUDIT_COLUMNS,
    }
    for tbl_name in expected_tables:
        dt_tbl = deltalake.DeltaTable(str(lakehouse / tbl_name))
        assert dt_tbl.protocol().min_reader_version == c.DELTA_READER_VERSION
        fields = dt_tbl.schema().fields
        assert [f.name for f in fields] == [
            col.name for col in expected_schemas[tbl_name]
        ]
        assert all("timestamp_ntz" not in str(f.type).lower() for f in fields)

    # Verify schema evolution on raw_tfnsw_traffic_hazards raw_payload_json
    q_rows = _read_delta_rows(lakehouse, c.SILVER_QUARANTINE)
    pre_haz = [
        r
        for r in q_rows
        if r["source_table"] == c.RAW_HAZARDS and "20261218" in r["_batch_id"]
    ]
    post_haz = [
        r
        for r in q_rows
        if r["source_table"] == c.RAW_HAZARDS and "20261222" in r["_batch_id"]
    ]
    assert pre_haz and post_haz
    for r in pre_haz:
        payload = json.loads(r["raw_payload_json"])
        assert "raw_properties_json" in payload
        assert "ingestion_date" not in payload
    for r in post_haz:
        payload = json.loads(r["raw_payload_json"])
        assert "raw_properties_json" not in payload
        assert "ingestion_date" not in payload

    # Verify manifest vs NO_MANIFEST statuses in audit_pipeline_runs
    audit_by_batch = {
        (r["source_table"], r["_batch_id"]): r["ingestion_status"]
        for r in _read_delta_rows(lakehouse, c.AUDIT_PIPELINE_RUNS)
    }
    assert (
        audit_by_batch[(c.RAW_TRAINS, "tfnsw_sydney_trains_20261218T152917Z_c22c024e")]
        == c.MISSING_MANIFEST_STATUS
    )
    assert (
        audit_by_batch[
            (c.RAW_HAZARDS, "tfnsw_traffic_hazards_20261218T152918Z_5978b5b7")
        ]
        == c.MISSING_MANIFEST_STATUS
    )
    assert (
        audit_by_batch[(c.RAW_TRAINS, "tfnsw_sydney_trains_20261220T124655Z_861d547b")]
        == "SUCCESS"
    )

    # Replay on same input: identical rows; updated run_id/processed/quarantined_ts
    def _sort_weather(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return sorted(rows, key=lambda r: (r["corridor_code"], r["event_ts_utc"]))

    snap1_weather = _sort_weather(_read_delta_rows(lakehouse, c.SILVER_WEATHER))
    snap1_q_ts = {r["quarantined_ts_utc"] for r in q_rows}
    snap1_audit = _read_delta_rows(lakehouse, c.AUDIT_PIPELINE_RUNS)

    res2 = build_silver(FIXTURE_BRONZE, lakehouse)
    assert res2.run_id != res1.run_id
    assert res2.batches == res1.batches
    assert _sort_weather(_read_delta_rows(lakehouse, c.SILVER_WEATHER)) == snap1_weather

    q_rows_2 = _read_delta_rows(lakehouse, c.SILVER_QUARANTINE)
    assert len(q_rows_2) == len(q_rows)
    assert {r["quarantined_ts_utc"] for r in q_rows_2} != snap1_q_ts

    audit_2 = _read_delta_rows(lakehouse, c.AUDIT_PIPELINE_RUNS)
    assert len(audit_2) == len(snap1_audit)
    assert {r["run_id"] for r in audit_2} == {res2.run_id}


def test_empty_bronze_root_creates_all_five_empty_delta_tables(
    tmp_path: Path,
) -> None:
    """Empty bronze_root creates all 5 Delta tables with 0 rows and protocol 1."""
    bronze = tmp_path / "empty_bronze"
    bronze.mkdir()
    lakehouse = tmp_path / "lakehouse"

    res = build_silver(bronze, lakehouse)
    assert res.batches == ()
    for tbl_name in (
        c.SILVER_WEATHER,
        c.SILVER_TRAINS,
        c.SILVER_HAZARDS,
        c.SILVER_QUARANTINE,
        c.AUDIT_PIPELINE_RUNS,
    ):
        dt_tbl = deltalake.DeltaTable(str(lakehouse / tbl_name))
        assert dt_tbl.protocol().min_reader_version == c.DELTA_READER_VERSION
        assert dt_tbl.to_pyarrow_table(engine="datafusion").num_rows == 0


def test_inject_anomalies_triggers_all_weather_rules_without_mutating_bronze(
    tmp_path: Path,
) -> None:
    """inject_anomalies triggers all WEATHER_RULES and leaves bronze_root untouched."""
    bronze = tmp_path / "bronze"
    bronze.mkdir()
    lakehouse = tmp_path / "lakehouse"

    before_files = sorted(bronze.rglob("*"))
    res = build_silver(bronze, lakehouse, inject_anomalies=True)
    after_files = sorted(bronze.rglob("*"))
    assert before_files == after_files == []

    assert len(res.batches) == 1
    rec = res.batches[0]
    assert rec.source_table == c.RAW_WEATHER
    assert rec.batch_id == c.ANOMALY_WEATHER_BATCH_ID
    assert rec.is_balanced
    assert rec.rows_offered_to_merge >= 1
    assert rec.rows_quarantined >= len(c.WEATHER_RULES)

    q_rows = _read_delta_rows(lakehouse, c.SILVER_QUARANTINE)
    seen_rules = {r["rule_failed"] for r in q_rows}
    expected_rules = {rule.rule_id for rule in c.WEATHER_RULES}
    assert seen_rules == expected_rules

    silver_rows = _read_delta_rows(lakehouse, c.SILVER_WEATHER)
    assert len(silver_rows) == rec.rows_offered_to_merge
    epoch = dt.datetime(1970, 1, 1, 0, 0, 0, tzinfo=dt.UTC)
    assert all(r["_ingestion_ts_utc"] == epoch for r in silver_rows)
    assert all(r["_batch_id"] == c.ANOMALY_WEATHER_BATCH_ID for r in silver_rows)


def test_manifest_only_empty_failed_and_stale_quarantine_clearing(
    tmp_path: Path,
) -> None:
    """EMPTY/FAILED manifests appear in audit; 0-reject replays clear quarantine."""
    bronze = tmp_path / "bronze"
    lakehouse = tmp_path / "lakehouse"
    batch_id = "open_meteo_20261220T120000Z_11111111"
    empty_id = "tfnsw_sydney_trains_20261220T120000Z_22222222"
    failed_id = "tfnsw_traffic_hazards_20261220T120000Z_33333333"
    ts = dt.datetime(2026, 12, 20, 10, 0, 0, tzinfo=dt.UTC)
    ing = dt.datetime(2026, 12, 20, 12, 0, 0, tzinfo=dt.UTC)

    # Run 1: weather batch has 1 bad row, plus EMPTY & FAILED manifests
    w_path = (
        bronze
        / c.RAW_WEATHER
        / "ingestion_date=2026-12-20"
        / f"{c.RAW_WEATHER}_{batch_id}.parquet"
    )
    _write_parquet(
        w_path,
        pa.Table.from_pylist(
            [
                {
                    "corridor_code": "SYD_CBD",
                    "latitude": -33.8688,
                    "longitude": 151.2093,
                    "event_ts_utc": ts,
                    "event_ts_sydney": to_sydney_iso(ts),
                    "temperature_2m": 99.0,
                    "relative_humidity_2m": 50.0,
                    "precipitation": 0.0,
                    "wind_speed_10m": 10.0,
                    "weather_code": 0,
                    "api_mode": "incremental",
                    "_source_system": "open_meteo",
                    "_ingestion_ts_utc": ing,
                    "_batch_id": batch_id,
                    "_raw_payload_hash": "abc",
                }
            ]
        ),
    )
    _write_manifest(bronze, c.RAW_TRAINS, empty_id, "EMPTY")
    _write_manifest(bronze, c.RAW_HAZARDS, failed_id, "FAILED")

    res1 = build_silver(bronze, lakehouse)
    assert len(res1.batches) == 3
    assert len(_read_delta_rows(lakehouse, c.SILVER_QUARANTINE)) == 1

    # Run 2: replace weather batch with clean row -> stale quarantine row cleared
    _write_parquet(
        w_path,
        pa.Table.from_pylist(
            [
                {
                    "corridor_code": "SYD_CBD",
                    "latitude": -33.8688,
                    "longitude": 151.2093,
                    "event_ts_utc": ts,
                    "event_ts_sydney": to_sydney_iso(ts),
                    "temperature_2m": 22.0,
                    "relative_humidity_2m": 50.0,
                    "precipitation": 0.0,
                    "wind_speed_10m": 10.0,
                    "weather_code": 0,
                    "api_mode": "incremental",
                    "_source_system": "open_meteo",
                    "_ingestion_ts_utc": ing,
                    "_batch_id": batch_id,
                    "_raw_payload_hash": "abc",
                }
            ]
        ),
    )
    res2 = build_silver(bronze, lakehouse)
    assert all(b.is_balanced for b in res2.batches)
    assert len(_read_delta_rows(lakehouse, c.SILVER_QUARANTINE)) == 0
    audit_map = {
        (r["source_table"], r["_batch_id"]): r
        for r in _read_delta_rows(lakehouse, c.AUDIT_PIPELINE_RUNS)
    }
    assert audit_map[(c.RAW_TRAINS, empty_id)]["ingestion_status"] == "EMPTY"
    assert audit_map[(c.RAW_HAZARDS, failed_id)]["ingestion_status"] == "FAILED"
    assert audit_map[(c.RAW_WEATHER, batch_id)]["rows_quarantined"] == 0


def test_cross_batch_precedence_and_invalid_batch_id_rejected(
    tmp_path: Path,
) -> None:
    """Older replays never overwrite newer data; bad batch_id raises ValueError."""
    lakehouse = tmp_path / "lakehouse"
    ts = dt.datetime(2026, 4, 4, 15, 0, 0, tzinfo=dt.UTC)
    ts_dst2 = dt.datetime(2026, 4, 4, 16, 0, 0, tzinfo=dt.UTC)

    def _make_bronze(root: Path, batch_id: str, ing: dt.datetime, temp: float) -> None:
        p = (
            root
            / c.RAW_WEATHER
            / "ingestion_date=2026-04-04"
            / f"{c.RAW_WEATHER}_{batch_id}.parquet"
        )
        _write_parquet(
            p,
            pa.Table.from_pylist(
                [
                    {
                        "corridor_code": "SYD_CBD",
                        "latitude": -33.8688,
                        "longitude": 151.2093,
                        "event_ts_utc": ts,
                        "event_ts_sydney": to_sydney_iso(ts),
                        "temperature_2m": temp,
                        "relative_humidity_2m": 50.0,
                        "precipitation": 0.0,
                        "wind_speed_10m": 10.0,
                        "weather_code": 0,
                        "api_mode": "incremental",
                        "_source_system": "open_meteo",
                        "_ingestion_ts_utc": ing,
                        "_batch_id": batch_id,
                        "_raw_payload_hash": "h",
                    },
                    {
                        "corridor_code": "SYD_CBD",
                        "latitude": -33.8688,
                        "longitude": 151.2093,
                        "event_ts_utc": ts_dst2,
                        "event_ts_sydney": to_sydney_iso(ts_dst2),
                        "temperature_2m": temp + 1.0,
                        "relative_humidity_2m": 50.0,
                        "precipitation": 0.0,
                        "wind_speed_10m": 10.0,
                        "weather_code": 0,
                        "api_mode": "incremental",
                        "_source_system": "open_meteo",
                        "_ingestion_ts_utc": ing,
                        "_batch_id": batch_id,
                        "_raw_payload_hash": "h",
                    },
                ]
            ),
        )

    b_new = tmp_path / "b_new"
    b_old = tmp_path / "b_old"
    b_tie = tmp_path / "b_tie"
    b_bad = tmp_path / "b_bad"

    ing_new = dt.datetime(2026, 4, 5, 12, 0, 0, tzinfo=dt.UTC)
    ing_old = dt.datetime(2026, 4, 4, 12, 0, 0, tzinfo=dt.UTC)

    _make_bronze(b_new, "open_meteo_20260405T120000Z_bbbbbbbb", ing_new, 25.0)
    _make_bronze(b_old, "open_meteo_20260404T120000Z_aaaaaaaa", ing_old, 10.0)
    _make_bronze(b_tie, "open_meteo_20260405T120000Z_cccccccc", ing_new, 27.5)
    _make_bronze(b_bad, "BAD' OR 1=1", ing_new, 20.0)

    build_silver(b_new, lakehouse)
    build_silver(b_old, lakehouse)
    rows = {r["event_ts_utc"]: r for r in _read_delta_rows(lakehouse, c.SILVER_WEATHER)}
    assert len(rows) == 2  # Both DST fallback hours preserved distinctly
    assert rows[ts]["temperature_2m"] == pytest.approx(25.0)

    # Equal _ingestion_ts_utc tie broken by lexicographically greatest _batch_id
    build_silver(b_tie, lakehouse)
    rows_tie = {
        r["event_ts_utc"]: r for r in _read_delta_rows(lakehouse, c.SILVER_WEATHER)
    }
    assert rows_tie[ts]["temperature_2m"] == pytest.approx(27.5)

    with pytest.raises(ValueError):
        build_silver(b_bad, lakehouse)


def test_train_rules_priority_and_sydney_service_date(tmp_path: Path) -> None:
    """Verify all 6 TRAIN_RULES, precedence, NULL delay, and service_date."""
    bronze = tmp_path / "bronze"
    lakehouse = tmp_path / "lakehouse"
    ing = dt.datetime(2026, 12, 20, 14, 0, 0, tzinfo=dt.UTC)
    # 2026-12-20 13:30 UTC == 2026-12-21 00:30 AEDT -> service_date must be 2026-12-21
    snap = dt.datetime(2026, 12, 20, 13, 30, 0, tzinfo=dt.UTC)
    batch_id = "tfnsw_sydney_trains_20261220T140000Z_abcdef01"

    # Static stops across two dates
    _write_parquet(
        bronze / c.RAW_STATIC_STOPS / "ingestion_date=2026-12-10" / "stops_1.parquet",
        pa.Table.from_pylist(
            [
                {
                    "stop_id": "200060",
                    "_batch_id": "tfnsw_static_stops_20261210T000000Z_00000001",
                }
            ]
        ),
    )
    _write_parquet(
        bronze / c.RAW_STATIC_STOPS / "ingestion_date=2026-12-20" / "stops_2.parquet",
        pa.Table.from_pylist(
            [
                {
                    "stop_id": "215010",
                    "_batch_id": "tfnsw_static_stops_20261220T000000Z_00000002",
                }
            ]
        ),
    )

    def _row(**overrides: Any) -> dict[str, Any]:
        base: dict[str, Any] = {
            "entity_id": "E1",
            "trip_id": "T1",
            "route_id": "R1",
            "direction_id": None,
            "start_date": None,
            "start_time": None,
            "trip_schedule_relationship": "SCHEDULED",
            "vehicle_id": None,
            "stop_sequence": None,
            "stop_id": "200060",
            "arrival_delay_seconds": 120,
            "arrival_time_utc": None,
            "departure_delay_seconds": 90,
            "departure_time_utc": None,
            "stop_schedule_relationship": "SCHEDULED",
            "snapshot_ts_utc": snap,
            "event_ts_sydney": to_sydney_iso(snap),
            "feed_timestamp_epoch": int(snap.timestamp()),
            "is_partial_decode": False,
            "_source_system": "tfnsw_sydney_trains",
            "_ingestion_ts_utc": ing,
            "_batch_id": batch_id,
            "_raw_payload_hash": "h",
        }
        base.update(overrides)
        return base

    train_rows = [
        # 1. TRAIN_NO_STOP_TIME_UPDATE (all stop-level cols NULL)
        _row(
            trip_id="NO_STU",
            stop_id=None,
            arrival_delay_seconds=None,
            departure_delay_seconds=None,
            stop_schedule_relationship=None,
            is_partial_decode=True,
        ),
        # 2. PROTOBUF_DECODE_PARTIAL (both trip_id and stop_id NULL)
        _row(trip_id=None, stop_id=None, is_partial_decode=True),
        # 3. PROTOBUF_DECODE_PARTIAL (all keys present, is_partial_decode=True)
        _row(trip_id="PARTIAL_KEYS", stop_id="200060", is_partial_decode=True),
        # 4. TRAIN_NULL_KEY (stop_id NULL, arrival_delay_seconds NOT NULL)
        _row(
            trip_id="NULL_STOP",
            stop_id=None,
            arrival_delay_seconds=30,
            is_partial_decode=True,
        ),
        # 5. UNMATCHED_STOP_ID (beats DELAY_OUT_OF_BOUNDS!)
        _row(trip_id="UNMATCHED", stop_id="999999", arrival_delay_seconds=99999),
        # 6. DELAY_OUT_OF_BOUNDS
        _row(trip_id="TOO_LATE", stop_id="200060", arrival_delay_seconds=21601),
        # 7. Valid duplicate #1 -> TRAIN_DUPLICATE_IN_BATCH (superseded by row 8)
        _row(trip_id="DUP_TRIP", stop_id="215010", arrival_delay_seconds=100),
        # 8. Valid duplicate #2 -> ACCEPTED winner (further down file)
        _row(trip_id="DUP_TRIP", stop_id="215010", arrival_delay_seconds=200),
        # 9. Invalid row with same key -> DELAY_OUT_OF_BOUNDS, does not displace row 8
        _row(trip_id="DUP_TRIP", stop_id="215010", arrival_delay_seconds=-1801),
        # 10. Accepted row with NULL arrival_delay_seconds (kept as NULL)
        _row(
            trip_id="NULL_DELAY",
            stop_id="200060",
            arrival_delay_seconds=None,
            departure_delay_seconds=45,
        ),
    ]
    _write_parquet(
        bronze
        / c.RAW_TRAINS
        / "ingestion_date=2026-12-20"
        / f"{c.RAW_TRAINS}_{batch_id}.parquet",
        pa.Table.from_pylist(train_rows),
    )

    res = build_silver(bronze, lakehouse)
    assert len(res.batches) == 1
    assert res.batches[0].bronze_rows == 10
    assert res.batches[0].rows_offered_to_merge == 2
    assert res.batches[0].rows_quarantined == 8

    q_by_row = {
        r["bronze_row_number"]: r["rule_failed"]
        for r in _read_delta_rows(lakehouse, c.SILVER_QUARANTINE)
    }
    assert q_by_row == {
        1: "TRAIN_NO_STOP_TIME_UPDATE",
        2: "PROTOBUF_DECODE_PARTIAL",
        3: "PROTOBUF_DECODE_PARTIAL",
        4: "TRAIN_NULL_KEY",
        5: "UNMATCHED_STOP_ID",
        6: "DELAY_OUT_OF_BOUNDS",
        7: "TRAIN_DUPLICATE_IN_BATCH",
        9: "DELAY_OUT_OF_BOUNDS",
    }

    silver_by_trip = {
        r["trip_id"]: r for r in _read_delta_rows(lakehouse, c.SILVER_TRAINS)
    }
    assert set(silver_by_trip) == {"DUP_TRIP", "NULL_DELAY"}
    assert silver_by_trip["DUP_TRIP"]["arrival_delay_seconds"] == 200
    assert silver_by_trip["DUP_TRIP"]["service_date"] == dt.date(2026, 12, 21)
    assert silver_by_trip["NULL_DELAY"]["arrival_delay_seconds"] is None
    assert silver_by_trip["NULL_DELAY"]["departure_delay_seconds"] == 45
