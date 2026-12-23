"""Synthetic weather batch in which every weather rule rejects at least one row."""

from __future__ import annotations

import hashlib
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from src.ingestion.base_extractor import UTC_TZ, to_sydney_iso
from src.quality.contracts import (
    ANOMALY_WEATHER_BATCH_ID,
    CORRIDORS,
    HUMIDITY_PCT,
    PRECIPITATION_MM,
    RAW_WEATHER,
    TEMPERATURE_C,
)

_INGESTION_TS = datetime(1970, 1, 1, tzinfo=UTC_TZ)
_TIMESTAMP = pa.timestamp("us", tz="UTC")
_SCHEMA = pa.schema(
    {
        "corridor_code": pa.string(),
        "latitude": pa.float64(),
        "longitude": pa.float64(),
        "event_ts_utc": _TIMESTAMP,
        "event_ts_sydney": pa.string(),
        "temperature_2m": pa.float64(),
        "relative_humidity_2m": pa.float64(),
        "precipitation": pa.float64(),
        "wind_speed_10m": pa.float64(),
        "weather_code": pa.int64(),
        "api_mode": pa.string(),
        "_source_system": pa.string(),
        "_ingestion_ts_utc": _TIMESTAMP,
        "_batch_id": pa.string(),
        "_raw_payload_hash": pa.string(),
    }
)


def write_anomaly_batch(bronze_root: Path) -> None:
    """Write the batch in the Bronze layout under a (temporary) root."""
    partition = bronze_root / RAW_WEATHER / f"ingestion_date={_INGESTION_TS:%Y-%m-%d}"
    partition.mkdir(parents=True)
    pq.write_table(
        pa.Table.from_pylist(_anomaly_rows(), schema=_SCHEMA),
        partition / f"{RAW_WEATHER}_{ANOMALY_WEATHER_BATCH_ID}_anomalies.parquet",
    )


def _anomaly_rows() -> list[dict[str, Any]]:
    """Return accepted, boundary and broken rows in a fixed order."""
    overrides: list[dict[str, Any]] = [
        # Accepted: ordinary values, and values exactly on the bounds.
        {},
        {
            "temperature_2m": TEMPERATURE_C.lower,
            "relative_humidity_2m": HUMIDITY_PCT.lower,
            "precipitation": PRECIPITATION_MM.lower,
        },
        {
            "temperature_2m": TEMPERATURE_C.upper,
            "relative_humidity_2m": HUMIDITY_PCT.upper,
        },
        # Rejected, in the order of WEATHER_RULES.
        {"corridor_code": None},
        {"event_ts_utc": None, "event_ts_sydney": None},
        {"temperature_2m": TEMPERATURE_C.lower - 0.1},
        {"temperature_2m": TEMPERATURE_C.upper + 0.1},
        {"relative_humidity_2m": HUMIDITY_PCT.lower - 1.0},
        {"relative_humidity_2m": HUMIDITY_PCT.upper + 1.0},
        {"precipitation": PRECIPITATION_MM.lower - 0.1},
    ]
    rows = [_weather_row(hour) | change for hour, change in enumerate(overrides)]
    # A second copy of the first row: the later one is kept, the first rejected.
    rows.append(_weather_row(0) | {"temperature_2m": 21.0})
    return rows


def _weather_row(hours_before_ingestion: int) -> dict[str, Any]:
    """Return a valid row; each hour gives a different merge key."""
    corridor = CORRIDORS[0]
    event_ts = _INGESTION_TS - timedelta(hours=hours_before_ingestion)
    return {
        "corridor_code": corridor.code,
        "latitude": corridor.latitude,
        "longitude": corridor.longitude,
        "event_ts_utc": event_ts,
        "event_ts_sydney": to_sydney_iso(event_ts),
        "temperature_2m": 20.0,
        "relative_humidity_2m": 50.0,
        "precipitation": 0.0,
        "wind_speed_10m": 10.0,
        "weather_code": 0,
        "api_mode": "synthetic_anomaly",
        "_source_system": "open_meteo",
        "_ingestion_ts_utc": _INGESTION_TS,
        "_batch_id": ANOMALY_WEATHER_BATCH_ID,
        "_raw_payload_hash": hashlib.sha256(
            ANOMALY_WEATHER_BATCH_ID.encode()
        ).hexdigest(),
    }
