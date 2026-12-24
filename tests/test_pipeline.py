"""Phase 1 & 1.5 unit tests for Bronze ingestion extractors and core guardrails.

Covers:
- Secret hygiene (header redaction, MissingSecretError on absent TFNSW_API_KEY)
- Open-Meteo backfill (3-year Archive API) & incremental (past_days=2) modes
- Australia/Sydney AEDT -> AEST DST fallback boundary preservation
- TfNSW Sydney Trains GTFS-R v2 Protobuf decoding (valid + partial/dirty feeds)
- TfNSW Live Traffic Hazards GeoJSON decoding ([lon, lat] order + dirty records)
- TfNSW Sydney Trains Static GTFS ZIP parsing (stops + route_line + parent propagation)
- True Bronze replayability (gzipped raw payload archiving for ephemeral TfNSW feeds)
- Run manifest observability for SUCCESS, EMPTY, and FAILED runs (no secret leakage)
- Mandatory Bronze audit columns and ingestion_date=YYYY-MM-DD Parquet layout
- Manifest-driven cadence gate (hourly hazards, 30-minute trains on oversampled cron)
- Daily health check fails when weather or static GTFS is overdue
"""

from __future__ import annotations

import gzip
import io
import itertools
import json
import os
import re
import subprocess
import sys
import textwrap
import zipfile
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pyarrow.parquet as pq
import pytest
import requests
from google.transit import gtfs_realtime_pb2

from src.ingestion.base_extractor import (
    MissingSecretError,
    sanitize_headers,
    sha256_bytes,
    to_sydney_iso,
)
from src.ingestion.cadence import is_capture_due, latest_completed_capture_ts
from src.ingestion.cadence import main as cadence_main
from src.ingestion.open_meteo_extractor import (
    ARCHIVE_API_URL,
    FORECAST_API_URL,
    SYDNEY_CORRIDORS,
    OpenMeteoExtractor,
    SydneyCorridor,
)
from src.ingestion.tfnsw_hazards_extractor import TfNSWHazardsExtractor
from src.ingestion.tfnsw_hazards_extractor import main as hazards_main
from src.ingestion.tfnsw_static_stops_extractor import TfNSWStaticStopsExtractor
from src.ingestion.tfnsw_static_stops_extractor import main as static_stops_main
from src.ingestion.tfnsw_trains_extractor import TfNSWTrainsExtractor
from src.ingestion.tfnsw_trains_extractor import main as trains_main

MANDATORY_AUDIT_COLS = {
    "_source_system",
    "_ingestion_ts_utc",
    "_batch_id",
    "_raw_payload_hash",
}


def _mock_response(content: bytes, status_code: int = 200) -> MagicMock:
    resp = MagicMock(spec=requests.Response)
    resp.content = content
    resp.status_code = status_code
    if status_code >= 400:
        http_err = requests.HTTPError(f"{status_code} Client Error", response=resp)
        resp.raise_for_status.side_effect = http_err
    else:
        resp.raise_for_status.return_value = None
    return resp


def _build_sample_gtfs_protobuf() -> bytes:
    """Create a realistic GTFS-R v2 FeedMessage with normal + partial entities."""
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.header.gtfs_realtime_version = "2.0"
    feed.header.timestamp = 1760000000  # 2025-10-09T08:53:20Z (AEDT +11)

    e1 = feed.entity.add()
    e1.id = "trip_entity_1"
    e1.trip_update.trip.trip_id = "123A.1001.101.2.T.8.7777"
    e1.trip_update.trip.route_id = "T1_NorthShore"
    e1.trip_update.trip.direction_id = 1
    e1.trip_update.trip.start_date = "20251009"
    e1.trip_update.trip.start_time = "19:30:00"
    e1.trip_update.trip.schedule_relationship = (
        gtfs_realtime_pb2.TripDescriptor.SCHEDULED
    )
    e1.trip_update.vehicle.id = "WARATAH_A42"

    stu1 = e1.trip_update.stop_time_update.add()
    stu1.stop_sequence = 1
    stu1.stop_id = "200060"
    stu1.arrival.delay = 420
    stu1.arrival.time = 1760000420
    stu1.departure.delay = 450
    stu1.departure.time = 1760000480
    stu1.schedule_relationship = gtfs_realtime_pb2.TripUpdate.StopTimeUpdate.SCHEDULED

    stu2 = e1.trip_update.stop_time_update.add()
    stu2.stop_sequence = 2
    stu2.stop_id = "215010"
    stu2.arrival.delay = 360
    stu2.arrival.time = 1760001800

    # Dirty/partial TripUpdate without StopTimeUpdates (must NOT be silently dropped)
    e2 = feed.entity.add()
    e2.id = "trip_entity_partial"
    e2.trip_update.trip.trip_id = "999Z.PARTIAL"

    return feed.SerializeToString()


def _build_sample_hazards_geojson() -> bytes:
    """Create a realistic TfNSW Live Traffic Hazards GeoJSON (valid + dirty)."""
    payload = {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "id": 987654,
                "geometry": {
                    "type": "Point",
                    "coordinates": [151.2093, -33.8688],  # [lon, lat]
                },
                "properties": {
                    "headline": "ACCIDENT - M1 Harbour Bridge Southbound",
                    "mainCategory": "Accident",
                    "displayName": "ACCIDENT",
                    "isMajor": True,
                    "ended": False,
                    "created": 1760000000000,
                    "lastUpdated": 1760000600000,
                    "roads": [
                        {
                            "mainStreet": "Bradfield Highway",
                            "suburb": "Sydney",
                            "region": "SYD_MET",
                        }
                    ],
                },
            },
            {
                "type": "Feature",
                "id": None,
                "geometry": {
                    "type": "LineString",
                    "coordinates": [[149.1300, -35.2809], [149.1400, -35.2900]],
                },
                "properties": {
                    "headline": "REGIONAL INCIDENT",
                    "mainCategory": "Breakdown",
                    "displayName": "BREAKDOWN",
                    "isMajor": False,
                    "ended": False,
                    "created": 1760000000000,
                    "lastUpdated": 1760000300000,
                    "roads": [],
                },
            },
        ],
    }
    return json.dumps(payload).encode("utf-8")


def _build_sample_static_gtfs_zip() -> bytes:
    """Create a realistic in-memory Sydney Trains static GTFS ZIP bundle."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(
            "stops.txt",
            (
                "stop_id,stop_code,stop_name,stop_lat,stop_lon,"
                "location_type,parent_station,platform_code\n"
                "200010,200010,Central Station,-33.8832,151.2067,1,,\n"
                "200060,200060,Central Station Platform 16,"
                "-33.8832,151.2067,0,200010,16\n"
                "215010,215010,Parramatta Station Platform 1,"
                "-33.8174,151.0054,0,,1\n"
                "999999,,Unmapped Missing Coord Stop,,,0,,\n"
            ),
        )
        zf.writestr(
            "routes.txt",
            (
                "route_id,route_short_name,route_long_name\n"
                "NSN_1,T1,North Shore & Western Line\n"
                "ESI_4,T4,Eastern Suburbs & Illawarra Line\n"
            ),
        )
        zf.writestr(
            "trips.txt",
            ("route_id,service_id,trip_id\nNSN_1,WKD,TRIP_T1_A\nESI_4,WKD,TRIP_T4_A\n"),
        )
        zf.writestr(
            "stop_times.txt",
            (
                "trip_id,stop_id,stop_sequence\n"
                "TRIP_T1_A,200060,1\n"
                "TRIP_T1_A,215010,2\n"
                "TRIP_T4_A,200060,1\n"
            ),
        )
    return buf.getvalue()


# ---------------------------------------------------------------------------
# 1. Secret Hygiene & Timezone Discipline
# ---------------------------------------------------------------------------


def test_sanitize_headers_redacts_authorization() -> None:
    headers = {
        "Authorization": "apikey super_secret_token_12345",
        "Accept": "application/json",
        "X-API-Key": "another_secret",
    }
    sanitized = sanitize_headers(headers)
    assert sanitized["Authorization"] == "<REDACTED>"
    assert sanitized["X-API-Key"] == "<REDACTED>"
    assert sanitized["Accept"] == "application/json"
    assert "super_secret_token_12345" not in str(sanitized)


def test_sydney_dst_fallback_preserves_distinct_utc_and_offsets() -> None:
    ts_aedt = datetime(2026, 4, 4, 15, 0, tzinfo=UTC)
    ts_aest = datetime(2026, 4, 4, 16, 0, tzinfo=UTC)

    assert ts_aedt != ts_aest
    assert to_sydney_iso(ts_aedt) == "2026-04-05T02:00:00+11:00"
    assert to_sydney_iso(ts_aest) == "2026-04-05T02:00:00+10:00"


# ---------------------------------------------------------------------------
# 2. Open-Meteo Extractor Tests (Backfill + Incremental + Manifest)
# ---------------------------------------------------------------------------


def test_open_meteo_request_builder_backfill_and_incremental() -> None:
    corridor = SYDNEY_CORRIDORS[0]
    anchor = date(2026, 12, 19)

    backfill_ext = OpenMeteoExtractor(mode="backfill", years=3, rate_limit_seconds=0)
    url_bf, params_bf = backfill_ext._build_request(corridor, anchor)
    assert url_bf == ARCHIVE_API_URL
    assert params_bf["timezone"] == "GMT"
    assert params_bf["end_date"] == "2026-12-14"
    assert params_bf["start_date"] == "2023-12-14"

    inc_ext = OpenMeteoExtractor(mode="incremental", past_days=2, rate_limit_seconds=0)
    url_inc, params_inc = inc_ext._build_request(corridor, anchor)
    assert url_inc == FORECAST_API_URL
    assert params_inc["timezone"] == "GMT"
    assert params_inc["past_days"] == 2
    assert params_inc["forecast_days"] == 1


def test_open_meteo_extract_writes_partitioned_parquet_and_manifest(
    tmp_path: Path,
) -> None:
    sample_payload = json.dumps(
        {
            "latitude": -33.8688,
            "longitude": 151.2093,
            "hourly": {
                "time": ["2026-04-04T15:00", "2026-04-04T16:00"],
                "temperature_2m": [21.5, 21.0],
                "relative_humidity_2m": [78, 80],
                "precipitation": [0.0, 2.4],
                "wind_speed_10m": [14.2, 18.5],
                "weather_code": [3, 61],
            },
        }
    ).encode("utf-8")

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = _mock_response(sample_payload)

    extractor = OpenMeteoExtractor(
        mode="incremental",
        past_days=2,
        corridors=(SydneyCorridor("SYD_CBD", -33.8688, 151.2093),),
        output_root=tmp_path,
        rate_limit_seconds=0,
        session=mock_session,
    )
    result = extractor.extract()

    assert result.status == "SUCCESS"
    assert result.row_count == 2
    assert result.output_path is not None and result.output_path.exists()
    assert result.raw_payload_path is None  # Replayable API skips raw .gz
    assert result.manifest_path is not None and result.manifest_path.exists()
    assert f"ingestion_date={result.ingestion_date}" in str(result.output_path)

    manifest = json.loads(result.manifest_path.read_text(encoding="utf-8"))
    assert manifest["status"] == "SUCCESS"
    assert manifest["row_count"] == 2
    assert manifest["raw_payload_bytes"] == len(sample_payload)

    df = pd.read_parquet(result.output_path)
    assert MANDATORY_AUDIT_COLS.issubset(df.columns)
    assert (df["_source_system"] == "open_meteo").all()
    assert str(df["event_ts_utc"].dt.tz) == "UTC"
    assert list(df["event_ts_sydney"]) == [
        "2026-04-05T02:00:00+11:00",
        "2026-04-05T02:00:00+10:00",
    ]


# ---------------------------------------------------------------------------
# 3. TfNSW Sydney Trains GTFS-R v2 Protobuf Extractor Tests
# ---------------------------------------------------------------------------


def test_tfnsw_trains_missing_api_key_fails_cleanly(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    monkeypatch.delenv("TFNSW_API_KEY", raising=False)
    monkeypatch.setattr("src.ingestion.base_extractor.load_dotenv", lambda: False)

    extractor = TfNSWTrainsExtractor(output_root=tmp_path)
    with pytest.raises(MissingSecretError, match="TFNSW_API_KEY"):
        extractor.extract()

    # Verify FAILED manifest was written even when secret was missing
    manifests = list((tmp_path / "_manifests").rglob("*.json"))
    assert len(manifests) == 1
    manifest = json.loads(manifests[0].read_text(encoding="utf-8"))
    assert manifest["status"] == "FAILED"
    assert "MissingSecretError" in manifest["error_message"]

    exit_code = trains_main(["--output-dir", str(tmp_path)])
    captured = capsys.readouterr()
    assert exit_code == 1
    assert "TFNSW_API_KEY" in captured.err
    assert "Authorization" not in captured.err


def test_tfnsw_trains_protobuf_extract_archives_raw_gz_and_manifest(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    fake_key = "test_secret_tfnsw_key_xyz"
    monkeypatch.setenv("TFNSW_API_KEY", fake_key)

    proto_bytes = _build_sample_gtfs_protobuf()
    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = _mock_response(proto_bytes)

    extractor = TfNSWTrainsExtractor(
        output_root=tmp_path,
        rate_limit_seconds=0,
        session=mock_session,
    )
    result = extractor.extract()

    call_kwargs = mock_session.get.call_args.kwargs
    assert call_kwargs["headers"]["Authorization"] == f"apikey {fake_key}"
    assert call_kwargs["headers"]["Accept"] == "application/x-google-protobuf"

    assert result.status == "SUCCESS"
    assert result.row_count == 3
    assert result.output_path is not None
    assert result.raw_payload_path is not None and result.raw_payload_path.exists()
    assert result.raw_payload_path.name.endswith(".pb.gz")
    assert gzip.decompress(result.raw_payload_path.read_bytes()) == proto_bytes
    assert result.manifest_path is not None and result.manifest_path.exists()

    df = pd.read_parquet(result.output_path)
    assert MANDATORY_AUDIT_COLS.issubset(df.columns)
    assert (df["_source_system"] == "tfnsw_sydney_trains").all()
    assert str(df["snapshot_ts_utc"].dt.tz) == "UTC"
    assert df["is_partial_decode"].sum() == 1
    assert df.loc[df["stop_id"] == "200060", "arrival_delay_seconds"].iloc[0] == 420
    assert df["event_ts_sydney"].iloc[0].endswith("+11:00")


def test_tfnsw_trains_http_error_never_leaks_api_key_in_error_or_manifest(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    fake_key = "ultra_secret_key_never_log_me"
    monkeypatch.setenv("TFNSW_API_KEY", fake_key)

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = _mock_response(b"Unauthorized", status_code=401)

    extractor = TfNSWTrainsExtractor(
        output_root=tmp_path,
        rate_limit_seconds=0,
        session=mock_session,
    )
    with pytest.raises(requests.HTTPError) as exc_info:
        extractor.extract()

    assert fake_key not in str(exc_info.value)
    assert "<REDACTED>" in str(exc_info.value)

    manifests = list((tmp_path / "_manifests").rglob("*.json"))
    assert len(manifests) == 1
    manifest_text = manifests[0].read_text(encoding="utf-8")
    assert fake_key not in manifest_text
    assert "<REDACTED>" in manifest_text
    assert json.loads(manifest_text)["status"] == "FAILED"


def test_tfnsw_trains_corrupt_protobuf_raises_value_error(tmp_path: Path) -> None:
    extractor = TfNSWTrainsExtractor(api_key="dummy", output_root=tmp_path)
    with pytest.raises(ValueError, match="Failed to decode GTFS-R Protobuf"):
        extractor.parse_protobuf(b"\xff\xff\xff\xff\xff", datetime.now(UTC))


# ---------------------------------------------------------------------------
# 4. TfNSW Live Traffic Hazards GeoJSON Extractor Tests
# ---------------------------------------------------------------------------


def test_tfnsw_hazards_missing_api_key_fails_cleanly(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    monkeypatch.delenv("TFNSW_API_KEY", raising=False)
    monkeypatch.setattr("src.ingestion.base_extractor.load_dotenv", lambda: False)

    exit_code = hazards_main(["--output-dir", str(tmp_path)])
    captured = capsys.readouterr()
    assert exit_code == 1
    assert "TFNSW_API_KEY" in captured.err
    assert "Authorization" not in captured.err


def test_tfnsw_hazards_geojson_extract_archives_raw_gz_and_preserves_dirty_rows(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    fake_key = "test_hazards_key_999"
    monkeypatch.setenv("TFNSW_API_KEY", fake_key)

    geojson_bytes = _build_sample_hazards_geojson()
    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = _mock_response(geojson_bytes)

    extractor = TfNSWHazardsExtractor(
        output_root=tmp_path,
        rate_limit_seconds=0,
        session=mock_session,
    )
    result = extractor.extract()

    call_kwargs = mock_session.get.call_args.kwargs
    assert call_kwargs["headers"]["Authorization"] == f"apikey {fake_key}"
    assert result.status == "SUCCESS"
    assert result.row_count == 2
    assert result.output_path is not None
    assert result.raw_payload_path is not None and result.raw_payload_path.exists()
    assert result.raw_payload_path.name.endswith(".geojson.gz")
    assert gzip.decompress(result.raw_payload_path.read_bytes()) == geojson_bytes

    df = pd.read_parquet(result.output_path)
    assert MANDATORY_AUDIT_COLS.issubset(df.columns)
    assert (df["_source_system"] == "tfnsw_traffic_hazards").all()

    valid_row = df[df["hazard_id"] == "987654"].iloc[0]
    assert valid_row["latitude"] == pytest.approx(-33.8688)
    assert valid_row["longitude"] == pytest.approx(151.2093)
    assert valid_row["road_name"] == "Bradfield Highway"
    assert valid_row["suburb"] == "Sydney"
    assert str(df["last_updated_ts_utc"].dt.tz) == "UTC"
    assert valid_row["event_ts_sydney"].endswith("+11:00")

    dirty_row = df[df["hazard_id"].isna()].iloc[0]
    assert dirty_row["latitude"] == pytest.approx(-35.2809)
    assert dirty_row["longitude"] == pytest.approx(149.1300)

    # Raw properties are omitted from Parquet when raw .geojson.gz is archived
    assert "raw_properties_json" not in df.columns
    parquet_meta = pq.ParquetFile(result.output_path).metadata
    assert parquet_meta.row_group(0).column(0).compression == "ZSTD"


def test_tfnsw_hazards_keeps_raw_properties_when_raw_archive_disabled(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setenv("TFNSW_API_KEY", "test_hazards_key_no_archive")

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = _mock_response(_build_sample_hazards_geojson())

    extractor = TfNSWHazardsExtractor(
        output_root=tmp_path,
        rate_limit_seconds=0,
        save_raw_payload=False,
        session=mock_session,
    )
    result = extractor.extract()

    assert result.raw_payload_path is None
    df = pd.read_parquet(result.output_path)
    assert "raw_properties_json" in df.columns
    valid_row = df[df["hazard_id"] == "987654"].iloc[0]
    assert json.loads(valid_row["raw_properties_json"])["mainCategory"] == "Accident"


def test_tfnsw_hazards_empty_feed_writes_empty_manifest(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setenv("TFNSW_API_KEY", "test_key_empty")
    empty_geojson = json.dumps({"type": "FeatureCollection", "features": []}).encode(
        "utf-8"
    )

    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = _mock_response(empty_geojson)

    extractor = TfNSWHazardsExtractor(
        output_root=tmp_path,
        rate_limit_seconds=0,
        session=mock_session,
    )
    result = extractor.extract()

    assert result.status == "EMPTY"
    assert result.row_count == 0
    assert result.output_path is None
    assert result.manifest_path is not None and result.manifest_path.exists()

    manifest = json.loads(result.manifest_path.read_text(encoding="utf-8"))
    assert manifest["status"] == "EMPTY"
    assert manifest["row_count"] == 0
    assert manifest["output_path"] is None
    assert manifest["raw_payload_bytes"] == len(empty_geojson)


# ---------------------------------------------------------------------------
# 5. TfNSW Sydney Trains Static GTFS Extractor Tests
# ---------------------------------------------------------------------------


def test_tfnsw_static_stops_missing_api_key_fails_cleanly(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    monkeypatch.delenv("TFNSW_API_KEY", raising=False)
    monkeypatch.setattr("src.ingestion.base_extractor.load_dotenv", lambda: False)

    exit_code = static_stops_main(["--output-dir", str(tmp_path)])
    captured = capsys.readouterr()
    assert exit_code == 1
    assert "TFNSW_API_KEY" in captured.err
    assert "Authorization" not in captured.err


def test_tfnsw_static_stops_extract_parses_routes_and_archives_compact_gz(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    fake_key = "test_static_gtfs_key"
    monkeypatch.setenv("TFNSW_API_KEY", fake_key)

    zip_bytes = _build_sample_static_gtfs_zip()
    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = _mock_response(zip_bytes)

    extractor = TfNSWStaticStopsExtractor(
        output_root=tmp_path,
        rate_limit_seconds=0,
        session=mock_session,
    )
    result = extractor.extract()

    call_kwargs = mock_session.get.call_args.kwargs
    assert call_kwargs["headers"]["Authorization"] == f"apikey {fake_key}"
    assert result.status == "SUCCESS"
    assert result.row_count == 4
    assert result.output_path is not None and result.output_path.exists()
    assert result.raw_payload_path is not None and result.raw_payload_path.exists()
    assert result.raw_payload_path.name.endswith(".stops_routes.json.gz")
    assert result.raw_payload_hash == sha256_bytes(zip_bytes)

    archived_bundle = json.loads(
        gzip.decompress(result.raw_payload_path.read_bytes()).decode("utf-8")
    )
    assert (
        "stops_txt" in archived_bundle
        and "Central Station" in archived_bundle["stops_txt"]
    )
    assert (
        "routes_txt" in archived_bundle
        and "North Shore" in archived_bundle["routes_txt"]
    )

    df = pd.read_parquet(result.output_path)
    assert MANDATORY_AUDIT_COLS.issubset(df.columns)
    assert (df["_source_system"] == "tfnsw_static_stops").all()

    platform_row = df[df["stop_id"] == "200060"].iloc[0]
    assert platform_row["route_line"] == "T1"
    assert platform_row["route_lines"] == "T1,T4"
    assert platform_row["latitude"] == pytest.approx(-33.8832)

    # Parent station inherits routes from child platform
    parent_row = df[df["stop_id"] == "200010"].iloc[0]
    assert parent_row["route_lines"] == "T1,T4"

    # Dirty stop with missing coordinates preserved in Bronze (Zero Silent Drops)
    dirty_row = df[df["stop_id"] == "999999"].iloc[0]
    assert pd.isna(dirty_row["latitude"])
    assert pd.isna(dirty_row["longitude"])


def test_tfnsw_static_stops_bad_zip_records_failed_manifest(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setenv("TFNSW_API_KEY", "dummy_static_key")
    mock_session = MagicMock(spec=requests.Session)
    mock_session.get.return_value = _mock_response(b"not a valid zip file")

    extractor = TfNSWStaticStopsExtractor(
        output_root=tmp_path,
        rate_limit_seconds=0,
        session=mock_session,
    )
    with pytest.raises(ValueError, match="Invalid GTFS ZIP payload"):
        extractor.extract()

    manifests = list((tmp_path / "_manifests").rglob("*.json"))
    assert len(manifests) == 1
    manifest = json.loads(manifests[0].read_text(encoding="utf-8"))
    assert manifest["status"] == "FAILED"
    assert "ValueError" in manifest["error_message"]


# ---------------------------------------------------------------------------
# 6. Manifest-Driven Capture Cadence Gate Tests (hourly hazards, self-healing)
# ---------------------------------------------------------------------------

HAZARDS_TABLE = "raw_tfnsw_traffic_hazards"


def _write_manifest(
    bronze_root: Path,
    table_name: str,
    ts_utc: datetime,
    status: str,
) -> Path:
    partition = bronze_root / "_manifests" / f"ingestion_date={ts_utc:%Y-%m-%d}"
    partition.mkdir(parents=True, exist_ok=True)
    path = (
        partition / f"{table_name}_batch_{ts_utc:%Y%m%dT%H%M%SZ}_{status.lower()}.json"
    )
    path.write_text(
        json.dumps(
            {
                "table_name": table_name,
                "status": status,
                "ingestion_ts_utc": ts_utc.isoformat(),
            }
        ),
        encoding="utf-8",
    )
    return path


def test_cadence_due_when_no_manifests_exist(tmp_path: Path) -> None:
    due, reason = is_capture_due(tmp_path, HAZARDS_TABLE, min_interval_minutes=45)
    assert due is True
    assert "no completed capture" in reason


def test_cadence_skips_recent_capture_and_self_heals_after_dropped_slot(
    tmp_path: Path,
) -> None:
    last_capture = datetime(2026, 12, 18, 20, 36, tzinfo=UTC)
    _write_manifest(tmp_path, HAZARDS_TABLE, last_capture, "SUCCESS")

    # Next 30-min slot (36 min later): hazards captured recently -> skip
    due, _ = is_capture_due(
        tmp_path,
        HAZARDS_TABLE,
        min_interval_minutes=45,
        now_utc=datetime(2026, 12, 18, 21, 12, tzinfo=UTC),
    )
    assert due is False

    # A slot was dropped by the scheduler; the following run (91 min later) captures
    due, _ = is_capture_due(
        tmp_path,
        HAZARDS_TABLE,
        min_interval_minutes=45,
        now_utc=datetime(2026, 12, 18, 22, 7, tzinfo=UTC),
    )
    assert due is True


def test_cadence_ignores_failed_runs_other_tables_and_corrupt_manifests(
    tmp_path: Path,
) -> None:
    old_success = datetime(2026, 12, 18, 20, 0, tzinfo=UTC)
    recent = datetime(2026, 12, 18, 21, 50, tzinfo=UTC)
    now = datetime(2026, 12, 18, 22, 0, tzinfo=UTC)

    _write_manifest(tmp_path, HAZARDS_TABLE, old_success, "SUCCESS")
    _write_manifest(tmp_path, HAZARDS_TABLE, recent, "FAILED")
    _write_manifest(tmp_path, "raw_tfnsw_train_trip_updates", recent, "SUCCESS")
    corrupt = (
        tmp_path
        / "_manifests"
        / "ingestion_date=2026-12-18"
        / f"{HAZARDS_TABLE}_corrupt.json"
    )
    corrupt.write_text("{not valid json", encoding="utf-8")

    assert latest_completed_capture_ts(tmp_path, HAZARDS_TABLE) == old_success
    due, _ = is_capture_due(
        tmp_path, HAZARDS_TABLE, min_interval_minutes=45, now_utc=now
    )
    assert due is True  # a recent FAILED run must never postpone the next attempt


def test_cadence_empty_manifest_counts_and_spans_utc_midnight(tmp_path: Path) -> None:
    before_midnight = datetime(2026, 12, 18, 23, 40, tzinfo=UTC)
    _write_manifest(tmp_path, HAZARDS_TABLE, before_midnight, "EMPTY")

    due, _ = is_capture_due(
        tmp_path,
        HAZARDS_TABLE,
        min_interval_minutes=45,
        now_utc=datetime(2026, 12, 19, 0, 10, tzinfo=UTC),
    )
    assert due is False


def test_cadence_cli_prints_only_true_or_false(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    exit_code = cadence_main(
        [
            "--bronze-root",
            str(tmp_path / "does_not_exist"),
            "--table-name",
            HAZARDS_TABLE,
            "--min-interval-minutes",
            "45",
        ]
    )
    captured = capsys.readouterr()
    assert exit_code == 0
    assert captured.out.strip() == "true"  # fail-open when the snapshot store is absent


# ---------------------------------------------------------------------------
# 7. Sydney Trains Cadence Gate (oversampled cron + manifest gate, see LL-011..LL-014)
# ---------------------------------------------------------------------------

TRAINS_TABLE = "raw_tfnsw_train_trip_updates"
# 20, not 25: see ADR-002 2.3 and LL-013 (cross-model review R1, SF-2).
TRAINS_MIN_INTERVAL_MINUTES = 20
_REPO_ROOT = Path(__file__).resolve().parents[1]
SCHEDULED_INGEST_WORKFLOW = (
    _REPO_ROOT / ".github" / "workflows" / "scheduled_ingest.yml"
)
SNAPSHOT_HEALTHCHECK_WORKFLOW = (
    _REPO_ROOT / ".github" / "workflows" / "snapshot_healthcheck.yml"
)
ADR_002 = _REPO_ROOT / "docs" / "ADR" / "ADR-002-static-gtfs-and-corridor-mapping.md"


def _simulate_gated_runs(
    bronze_root: Path,
    table_name: str,
    run_starts_utc: list[datetime],
    min_interval_minutes: float,
) -> list[datetime]:
    """Replay workflow runs through the gate; a due run writes a SUCCESS manifest."""
    captured: list[datetime] = []
    for run_start in run_starts_utc:
        due, _ = is_capture_due(
            bronze_root, table_name, min_interval_minutes, now_utc=run_start
        )
        if due:
            # The extractor stamps the manifest ~1 minute after the gate ran.
            _write_manifest(
                bronze_root, table_name, run_start + timedelta(minutes=1), "SUCCESS"
            )
            captured.append(run_start)
    return captured


def test_cadence_trains_gate_turns_15_minute_slots_into_30_minute_captures(
    tmp_path: Path,
) -> None:
    # Every oversampled slot delivered on time (20:07 ... 23:52 UTC, 16 runs).
    first = datetime(2026, 12, 21, 20, 7, tzinfo=UTC)
    runs = [first + timedelta(minutes=15 * i) for i in range(16)]

    captured = _simulate_gated_runs(
        tmp_path, TRAINS_TABLE, runs, TRAINS_MIN_INTERVAL_MINUTES
    )

    assert captured == runs[::2]  # :07 and :37 capture, :22 and :52 exit cheaply
    gaps = {(b - a).total_seconds() / 60 for a, b in itertools.pairwise(captured)}
    assert gaps == {30.0}


def test_cadence_trains_gate_self_heals_within_one_slot_after_dropped_or_late_run(
    tmp_path: Path,
) -> None:
    # 20:07 delivered; 20:22 delivered 3 min late; 20:37 dropped by the scheduler;
    # 20:52 delivered; then the pattern re-anchors on the delivered runs.
    runs = [
        datetime(2026, 12, 21, 20, 7, tzinfo=UTC),
        datetime(2026, 12, 21, 20, 25, tzinfo=UTC),  # 17 min after capture
        datetime(2026, 12, 21, 20, 52, tzinfo=UTC),  # 44 min after capture
        datetime(2026, 12, 21, 21, 7, tzinfo=UTC),  # 14 min after capture
        datetime(2026, 12, 21, 21, 22, tzinfo=UTC),  # 29 min after capture
    ]

    captured = _simulate_gated_runs(
        tmp_path, TRAINS_TABLE, runs, TRAINS_MIN_INTERVAL_MINUTES
    )

    assert captured == [runs[0], runs[2], runs[4]]


def test_cadence_trains_gate_late_slot_captures_instead_of_leaving_a_long_gap(
    tmp_path: Path,
) -> None:
    # LL-013 (review R1, SF-2). The 20:07 slot starts 6 minutes late; the later
    # slots are on time. The 20:37 slot is then 23 min after the last capture.
    runs = [
        datetime(2026, 12, 21, 20, 13, tzinfo=UTC),
        datetime(2026, 12, 21, 20, 22, tzinfo=UTC),  # 8 min after capture
        datetime(2026, 12, 21, 20, 37, tzinfo=UTC),  # 23 min after capture
        datetime(2026, 12, 21, 20, 52, tzinfo=UTC),
        datetime(2026, 12, 21, 21, 7, tzinfo=UTC),
    ]

    captured = _simulate_gated_runs(
        tmp_path / "interval_20", TRAINS_TABLE, runs, TRAINS_MIN_INTERVAL_MINUTES
    )
    assert captured == [runs[0], runs[2], runs[4]]
    gaps = [(b - a).total_seconds() / 60 for a, b in itertools.pairwise(captured)]
    assert max(gaps) <= 30

    # The interval first proposed (25 min) skips the 20:37 slot and leaves 39 min.
    with_25 = _simulate_gated_runs(tmp_path / "interval_25", TRAINS_TABLE, runs, 25)
    assert with_25 == [runs[0], runs[3]]
    assert (with_25[1] - with_25[0]).total_seconds() / 60 == 39


def test_cadence_trains_gate_never_skips_runs_at_the_measured_delivered_cadence(
    tmp_path: Path,
) -> None:
    # Real trains manifest timestamps from data-snapshots (2026-12-18 UTC, first
    # scheduled morning), including the shortest delivered gap observed in the
    # first 3 days (22:07:27 -> 22:34:06 = 26.6 min). The gate may only remove
    # surplus oversampled runs, never a run the old 30-slot schedule delivered.
    delivered = [
        datetime(2026, 12, 18, 20, 37, 26, tzinfo=UTC),
        datetime(2026, 12, 18, 21, 13, 10, tzinfo=UTC),
        datetime(2026, 12, 18, 22, 7, 27, tzinfo=UTC),
        datetime(2026, 12, 18, 22, 34, 6, tzinfo=UTC),
        datetime(2026, 12, 18, 23, 18, 14, tzinfo=UTC),
    ]

    for capture_ts in delivered:
        # The gate runs before Python setup and pip install, so it can be up to
        # ~1.5 min ahead of the manifest stamp on a cold cache; 3 min leaves a
        # margin (LL-013: at a 25-min interval this replay fails).
        due, reason = is_capture_due(
            tmp_path,
            TRAINS_TABLE,
            TRAINS_MIN_INTERVAL_MINUTES,
            now_utc=capture_ts - timedelta(minutes=3),
        )
        assert due is True, reason
        _write_manifest(tmp_path, TRAINS_TABLE, capture_ts, "SUCCESS")


def test_cadence_gates_trains_and_hazards_independently(tmp_path: Path) -> None:
    now = datetime(2026, 12, 21, 21, 7, tzinfo=UTC)
    _write_manifest(tmp_path, TRAINS_TABLE, now - timedelta(minutes=15), "SUCCESS")
    _write_manifest(tmp_path, HAZARDS_TABLE, now - timedelta(minutes=59), "SUCCESS")

    trains_due, _ = is_capture_due(
        tmp_path, TRAINS_TABLE, TRAINS_MIN_INTERVAL_MINUTES, now
    )
    hazards_due, _ = is_capture_due(tmp_path, HAZARDS_TABLE, 45, now)

    assert trains_due is False  # surplus oversampled slot for trains ...
    assert hazards_due is True  # ... can still be the run that captures hazards


def _expand_cron_field(field: str) -> list[int]:
    values: list[int] = []
    for part in field.split(","):
        if "-" in part:
            start, end = part.split("-")
            values.extend(range(int(start), int(end) + 1))
        else:
            values.append(int(part))
    return values


def test_scheduled_ingest_cron_oversamples_and_matches_reconcile_slot() -> None:
    workflow = SCHEDULED_INGEST_WORKFLOW.read_text(encoding="utf-8")
    crons = re.findall(r'^\s*- cron: "([^"]+)"\s*$', workflow, flags=re.MULTILINE)
    assert len(crons) == 5

    slots: set[int] = set()  # minutes after 00:00 UTC
    for cron in crons:
        minute, hour, dom, month, dow = cron.split()
        assert (dom, month, dow) == ("*", "*", "*")
        for h in _expand_cron_field(hour):
            for m in _expand_cron_field(minute):
                assert (h * 60 + m) not in slots, f"duplicate slot in {cron!r}"
                slots.add(h * 60 + m)
    assert len(slots) == 59

    # Open-Meteo incremental and Sunday static GTFS are gated on this exact string.
    reconcile = re.search(
        r'^\s*RECONCILE_CRON: "([^"]+)"\s*$', workflow, flags=re.MULTILINE
    )
    assert reconcile is not None
    assert reconcile.group(1) == crons[-1] == "7 12 * * *"
    assert workflow.count('"7 12 * * *"') == 2  # schedule entry + RECONCILE_CRON only

    # Daytime window (19:37 UTC -> 07:52 UTC next day) is oversampled every 15 min,
    # and the trains gate interval sits between one and two slot widths.
    window = sorted((s - (19 * 60 + 37)) % 1440 for s in slots)
    daytime = [s for s in window if s <= (7 * 60 + 52 - (19 * 60 + 37)) % 1440]
    assert {b - a for a, b in itertools.pairwise(daytime)} == {15}
    interval = re.search(r'TRAINS_MIN_INTERVAL_MINUTES: "(\d+)"', workflow)
    assert interval is not None
    assert 15 < int(interval.group(1)) == TRAINS_MIN_INTERVAL_MINUTES < 30

    # A run where nothing is due must be decided before Python is installed.
    assert workflow.index("id: gate") < workflow.index("actions/setup-python")

    # Fail-open contract (review R1, N-3): every step behind the gate runs unless
    # the gate said an explicit 'false'; a missing output must never skip it.
    gated = re.findall(
        r"^\s*if: (steps\.gate\.outputs\.any_due.*)$", workflow, flags=re.MULTILINE
    )
    assert len(gated) == 6
    assert all(
        cond.startswith("steps.gate.outputs.any_due != 'false'") for cond in gated
    )
    assert "any_due == " not in workflow
    # A skipped run must not fail the job ('' != '0' would be true on its own).
    assert gated[-1] == (
        "steps.gate.outputs.any_due != 'false' "
        "&& steps.extract.outputs.any_failed != '0'"
    )

    # LL-014: the decision record states the same interval as the workflow.
    adr = ADR_002.read_text(encoding="utf-8")
    assert f"`>= {TRAINS_MIN_INTERVAL_MINUTES}` minutes old" in adr


def test_workflows_alert_when_the_cadence_gate_fails_open() -> None:
    # LL-012 (review R1, SF-1): failing open keeps the data, but a gate that is
    # stuck open captures on all 59 slots/day, so it must not be silent.
    workflow = SCHEDULED_INGEST_WORKFLOW.read_text(encoding="utf-8")

    # 1. The gate CLI's own fail-open reasons and its errors raise a warning.
    assert 'grep -qE "fail-open|no completed capture"' in workflow
    assert "::warning::Cadence gate failed open" in workflow
    assert "|| echo true" not in workflow  # the silent fallback is gone
    # ... and the phrases grepped for are the ones cadence.py actually emits.
    cadence_source = (_REPO_ROOT / "src" / "ingestion" / "cadence.py").read_text(
        encoding="utf-8"
    )
    assert "fail-open: could not inspect manifests" in cadence_source
    assert "no completed capture found" in cadence_source

    # 2. A failed gate step (hidden by continue-on-error) raises a warning.
    assert "if: steps.gate.outcome == 'failure'" in workflow
    assert workflow.index("id: gate") < workflow.index(
        "steps.gate.outcome == 'failure'"
    )

    # 3. The daily healthcheck has an upper bound as well as a lower bound, set
    #    between normal operation (<= ~150%) and a stuck-open gate (59/30 = 197%).
    healthcheck = SNAPSHOT_HEALTHCHECK_WORKFLOW.read_text(encoding="utf-8")
    max_pct = re.search(r'MAX_COMPLETENESS_PCT: "(\d+)"', healthcheck)
    expected_trains = re.search(r'EXPECTED_TRAINS_PER_DAY: "(\d+)"', healthcheck)
    assert max_pct is not None and expected_trains is not None
    assert "elif pct > max_pct:" in healthcheck
    stuck_open_pct = 59 / int(expected_trains.group(1)) * 100
    assert 135 <= int(max_pct.group(1)) < stuck_open_pct


def _run_healthcheck(
    repo: Path,
    last_success_hours: dict[str, float],
    extra_manifests: tuple[dict[str, str], ...] = (),
) -> subprocess.CompletedProcess[str]:
    """Run the script embedded in the health check workflow on fake manifests."""
    now = datetime.now(UTC)
    manifests = repo / "bronze" / "_manifests"
    manifests.mkdir(parents=True)
    for source, hours in last_success_hours.items():
        # The newer FAILED and EMPTY runs must not count as a success.
        for age, status in ((hours, "SUCCESS"), (0.2, "FAILED"), (0.1, "EMPTY")):
            manifest = {
                "source_system": source,
                "status": status,
                "ingestion_ts_utc": (now - timedelta(hours=age)).isoformat(),
            }
            path = manifests / f"{source}_{status}.json"
            path.write_text(json.dumps(manifest), encoding="utf-8")
    for number, manifest in enumerate(extra_manifests):
        # "0" sorts first, so the script reads these before the valid manifests.
        path = manifests / f"0_{number}.json"
        path.write_text(json.dumps(manifest), encoding="utf-8")
    git = ["git", "-c", "user.name=test", "-c", "user.email=test@example.invalid"]
    git += ["-c", "commit.gpgsign=false"]
    subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
    commit = [*git, "commit", "-q", "--allow-empty", "-m", "test"]
    subprocess.run(commit, cwd=repo, check=True)

    workflow = SNAPSHOT_HEALTHCHECK_WORKFLOW.read_text(encoding="utf-8")
    script = re.search(r"<<'PY'\n(.*?)\n +PY\n?$", workflow, re.DOTALL)
    assert script is not None
    settings = dict(re.findall(r'^ +([A-Z_]+): "(\d+)"$', workflow, re.MULTILINE))
    return subprocess.run(
        [sys.executable, "-c", textwrap.dedent(script.group(1))],
        cwd=repo,
        env=os.environ
        | settings
        | {"GITHUB_STEP_SUMMARY": str(repo / "summary.md"), "PYTHONUTF8": "1"},
        capture_output=True,
        encoding="utf-8",
        check=False,
    )


@pytest.mark.parametrize(
    ("ages", "overdue"),
    [
        # Just inside and just outside the limits of 36 and 180 hours.
        ({"open_meteo": 35, "tfnsw_static_stops": 179}, []),
        ({"open_meteo": 37, "tfnsw_static_stops": 1}, ["open_meteo"]),
        ({"open_meteo": 1, "tfnsw_static_stops": 181}, ["tfnsw_static_stops"]),
        ({}, ["open_meteo", "tfnsw_static_stops"]),
    ],
)
def test_healthcheck_fails_when_weather_or_static_gtfs_is_overdue(
    tmp_path: Path, ages: dict[str, float], overdue: list[str]
) -> None:
    result = _run_healthcheck(tmp_path, ages)
    errors = re.findall(r"::error::Source '(\w+)' is overdue", result.stdout)
    assert errors == overdue, result.stdout + result.stderr
    assert result.returncode == (1 if overdue else 0)
    summary = (tmp_path / "summary.md").read_text(encoding="utf-8")
    assert "| Source | Last success |" in summary


@pytest.mark.parametrize("weather_age", [1, 49])
def test_healthcheck_ignores_backfills_and_bad_times(
    tmp_path: Path, weather_age: float
) -> None:
    now = datetime.now(UTC)
    manifest = {"source_system": "open_meteo", "status": "SUCCESS"}
    extra = (
        manifest
        | {"ingestion_ts_utc": now.isoformat(), "output_path": "x_backfill.parquet"},
        manifest | {"ingestion_ts_utc": now.replace(tzinfo=None).isoformat()},
        manifest | {"ingestion_ts_utc": (now + timedelta(days=9)).isoformat()},
    )
    ages = {"open_meteo": weather_age, "tfnsw_static_stops": 1}
    result = _run_healthcheck(tmp_path, ages, extra)
    overdue = "Source 'open_meteo' is overdue" in result.stdout
    assert overdue == (weather_age == 49), result.stdout + result.stderr
    assert result.returncode == (1 if overdue else 0)
    assert result.stdout.count("Could not parse manifest") == 2
