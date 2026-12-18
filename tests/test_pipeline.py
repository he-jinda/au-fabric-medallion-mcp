"""Phase 1 unit tests for Bronze ingestion extractors and core guardrails.

Covers:
- Secret hygiene (header redaction, MissingSecretError on absent TFNSW_API_KEY)
- Open-Meteo backfill (3-year Archive API) & incremental (past_days=2) modes
- Australia/Sydney AEDT -> AEST DST fallback boundary preservation
- TfNSW Sydney Trains GTFS-R v2 Protobuf decoding (valid + partial/dirty feeds)
- TfNSW Live Traffic Hazards GeoJSON decoding ([lon, lat] order + dirty records)
- Mandatory Bronze audit columns and ingestion_date=YYYY-MM-DD Parquet layout
"""

from __future__ import annotations

import json
from datetime import date, datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pytest
import requests
from google.transit import gtfs_realtime_pb2

from src.ingestion.base_extractor import (
    MissingSecretError,
    sanitize_headers,
    to_sydney_iso,
)
from src.ingestion.open_meteo_extractor import (
    ARCHIVE_API_URL,
    FORECAST_API_URL,
    OpenMeteoExtractor,
    SYDNEY_CORRIDORS,
    SydneyCorridor,
)
from src.ingestion.tfnsw_hazards_extractor import (
    TfNSWHazardsExtractor,
    main as hazards_main,
)
from src.ingestion.tfnsw_trains_extractor import (
    TfNSWTrainsExtractor,
    main as trains_main,
)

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

    # Entity 1: Valid TripUpdate with 2 StopTimeUpdates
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
    stu1.stop_id = "200060"  # Central Station
    stu1.arrival.delay = 420  # +7 min delay
    stu1.arrival.time = 1760000420
    stu1.departure.delay = 450
    stu1.departure.time = 1760000480
    stu1.schedule_relationship = (
        gtfs_realtime_pb2.TripUpdate.StopTimeUpdate.SCHEDULED
    )

    stu2 = e1.trip_update.stop_time_update.add()
    stu2.stop_sequence = 2
    stu2.stop_id = "215010"  # Parramatta Station
    stu2.arrival.delay = 360
    stu2.arrival.time = 1760001800

    # Entity 2: Dirty/partial TripUpdate without StopTimeUpdates (must NOT be silently dropped)
    e2 = feed.entity.add()
    e2.id = "trip_entity_partial"
    e2.trip_update.trip.trip_id = "999Z.PARTIAL"

    return feed.SerializeToString()


def _build_sample_hazards_geojson() -> bytes:
    """Create a realistic TfNSW Live Traffic Hazards GeoJSON with valid + dirty features."""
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
                # Dirty feature: missing id & out-of-Sydney coords (must be preserved in Bronze)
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
    # NSW clocks fall back on 2026-04-05 at 03:00 AEDT -> 02:00 AEST
    ts_aedt = datetime(2026, 4, 4, 15, 0, tzinfo=timezone.utc)  # 02:00 +11:00
    ts_aest = datetime(2026, 4, 4, 16, 0, tzinfo=timezone.utc)  # 02:00 +10:00

    assert ts_aedt != ts_aest
    assert to_sydney_iso(ts_aedt) == "2026-04-05T02:00:00+11:00"
    assert to_sydney_iso(ts_aest) == "2026-04-05T02:00:00+10:00"


# ---------------------------------------------------------------------------
# 2. Open-Meteo Extractor Tests (Backfill + Incremental)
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


def test_open_meteo_extract_writes_partitioned_parquet(tmp_path: Path) -> None:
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
    assert result.output_path is not None
    assert result.output_path.exists()
    assert f"ingestion_date={result.ingestion_date}" in str(result.output_path)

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

    exit_code = trains_main(["--output-dir", str(tmp_path)])
    captured = capsys.readouterr()
    assert exit_code == 1
    assert "TFNSW_API_KEY" in captured.err
    assert "Authorization" not in captured.err


def test_tfnsw_trains_protobuf_extract_and_auth_header(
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

    # Verify exact TfNSW header contract
    call_kwargs = mock_session.get.call_args.kwargs
    assert call_kwargs["headers"]["Authorization"] == f"apikey {fake_key}"
    assert call_kwargs["headers"]["Accept"] == "application/x-google-protobuf"

    # 2 valid stop_time_updates + 1 partial entity preserved (Zero Silent Drops)
    assert result.status == "SUCCESS"
    assert result.row_count == 3
    assert result.output_path is not None

    df = pd.read_parquet(result.output_path)
    assert MANDATORY_AUDIT_COLS.issubset(df.columns)
    assert (df["_source_system"] == "tfnsw_sydney_trains").all()
    assert str(df["snapshot_ts_utc"].dt.tz) == "UTC"
    assert df["is_partial_decode"].sum() == 1
    assert df.loc[df["stop_id"] == "200060", "arrival_delay_seconds"].iloc[0] == 420
    assert df["event_ts_sydney"].iloc[0].endswith("+11:00")


def test_tfnsw_trains_http_error_never_leaks_api_key(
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


def test_tfnsw_trains_corrupt_protobuf_raises_value_error(tmp_path: Path) -> None:
    extractor = TfNSWTrainsExtractor(api_key="dummy", output_root=tmp_path)
    with pytest.raises(ValueError, match="Failed to decode GTFS-R Protobuf"):
        extractor.parse_protobuf(b"\xff\xff\xff\xff\xff", datetime.now(timezone.utc))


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


def test_tfnsw_hazards_geojson_extract_preserves_dirty_rows(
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

    # Dirty row (missing hazard_id + LineString outside Sydney) preserved for Silver Quarantine
    dirty_row = df[df["hazard_id"].isna()].iloc[0]
    assert dirty_row["latitude"] == pytest.approx(-35.2809)
    assert dirty_row["longitude"] == pytest.approx(149.1300)
