"""Open-Meteo Sydney Weather Bronze Extractor.

Supports two operational modes:
1. ``backfill``: Historical Archive API (default 3 years) across 4 Greater
   Sydney corridors to build seasonal & Australian FY baselines (~105k rows).
2. ``incremental``: Daily Forecast/Recent API with ``past_days=2`` to capture
   fresh and revised observations for idempotent downstream MERGE.

All primary timestamps are requested in UTC (``timezone=GMT``) and stored as
UTC ``event_ts_utc``, alongside a reporting-only ``event_ts_sydney`` column in
``Australia/Sydney`` local time.
"""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Sequence

import pandas as pd

from src.ingestion.base_extractor import (
    BaseExtractor,
    ExtractionResult,
    configure_logging,
    sha256_bytes,
    to_sydney_iso,
    utc_now,
)

ARCHIVE_API_URL = "https://archive-api.open-meteo.com/v1/archive"
FORECAST_API_URL = "https://api.open-meteo.com/v1/forecast"

HOURLY_VARIABLES: tuple[str, ...] = (
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "weather_code",
)


@dataclass(frozen=True)
class SydneyCorridor:
    """Geographic coordinate specification for a Sydney monitoring corridor."""

    code: str
    latitude: float
    longitude: float


SYDNEY_CORRIDORS: tuple[SydneyCorridor, ...] = (
    SydneyCorridor(code="SYD_CBD", latitude=-33.8688, longitude=151.2093),
    SydneyCorridor(code="SYD_PARRAMATTA", latitude=-33.8151, longitude=151.0011),
    SydneyCorridor(code="SYD_HORNSBY", latitude=-33.7025, longitude=151.0994),
    SydneyCorridor(code="SYD_CAMPBELLTOWN", latitude=-34.0650, longitude=150.8142),
)

RAW_OPEN_METEO_COLUMNS: tuple[str, ...] = (
    "corridor_code",
    "latitude",
    "longitude",
    "event_ts_utc",
    "event_ts_sydney",
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "weather_code",
    "api_mode",
    "_source_system",
    "_ingestion_ts_utc",
    "_batch_id",
    "_raw_payload_hash",
)


def _subtract_years(anchor: date, years: int) -> date:
    """Safely subtract calendar years, clamping Feb 29 to Feb 28 if needed."""
    try:
        return anchor.replace(year=anchor.year - years)
    except ValueError:
        return anchor.replace(year=anchor.year - years, month=2, day=28)


class OpenMeteoExtractor(BaseExtractor):
    """Bronze extractor for Open-Meteo hourly weather across Sydney corridors."""

    source_system = "open_meteo"
    table_name = "raw_open_meteo_hourly"

    def __init__(
        self,
        mode: str = "incremental",
        years: int = 3,
        past_days: int = 2,
        start_date: date | None = None,
        end_date: date | None = None,
        corridors: Sequence[SydneyCorridor] = SYDNEY_CORRIDORS,
        **kwargs: Any,
    ) -> None:
        if mode not in {"backfill", "incremental"}:
            raise ValueError(f"Unsupported mode '{mode}'. Use 'backfill' or 'incremental'.")
        if years < 1:
            raise ValueError("years must be >= 1.")
        if past_days < 0 or past_days > 92:
            raise ValueError("past_days must be between 0 and 92.")
        super().__init__(**kwargs)
        self.mode = mode
        self.years = years
        self.past_days = past_days
        self.start_date = start_date
        self.end_date = end_date
        self.corridors = tuple(corridors)

    def _resolve_backfill_window(self, today_utc: date) -> tuple[date, date]:
        """Resolve archive start/end dates accounting for Open-Meteo archive lag."""
        # Open-Meteo Archive API lags live weather by ~2-5 days; default end_date to today - 5 days
        resolved_end = self.end_date or (today_utc - timedelta(days=5))
        resolved_start = self.start_date or _subtract_years(resolved_end, self.years)
        if resolved_start > resolved_end:
            raise ValueError(
                f"start_date ({resolved_start}) cannot be after end_date ({resolved_end})."
            )
        return resolved_start, resolved_end

    def _build_request(
        self,
        corridor: SydneyCorridor,
        today_utc: date,
    ) -> tuple[str, dict[str, Any]]:
        """Construct Open-Meteo endpoint URL and query parameters for a corridor."""
        params: dict[str, Any] = {
            "latitude": corridor.latitude,
            "longitude": corridor.longitude,
            "hourly": ",".join(HOURLY_VARIABLES),
            "timezone": "GMT",
        }
        if self.mode == "backfill":
            start_dt, end_dt = self._resolve_backfill_window(today_utc)
            params["start_date"] = start_dt.isoformat()
            params["end_date"] = end_dt.isoformat()
            return ARCHIVE_API_URL, params

        params["past_days"] = self.past_days
        params["forecast_days"] = 1
        return FORECAST_API_URL, params

    def _parse_corridor_payload(
        self,
        corridor: SydneyCorridor,
        payload_bytes: bytes,
    ) -> pd.DataFrame:
        """Parse Open-Meteo hourly JSON payload into a typed Bronze DataFrame."""
        payload = json.loads(payload_bytes.decode("utf-8"))
        hourly = payload.get("hourly") or {}
        times = hourly.get("time") or []

        if not times:
            return pd.DataFrame(columns=RAW_OPEN_METEO_COLUMNS[:-4])

        event_ts_utc = pd.to_datetime(times, utc=True, errors="coerce")
        df = pd.DataFrame(
            {
                "corridor_code": corridor.code,
                "latitude": float(payload.get("latitude", corridor.latitude)),
                "longitude": float(payload.get("longitude", corridor.longitude)),
                "event_ts_utc": event_ts_utc,
                "event_ts_sydney": [to_sydney_iso(ts) for ts in event_ts_utc],
                "temperature_2m": pd.to_numeric(
                    hourly.get("temperature_2m"), errors="coerce"
                ),
                "relative_humidity_2m": pd.to_numeric(
                    hourly.get("relative_humidity_2m"), errors="coerce"
                ),
                "precipitation": pd.to_numeric(
                    hourly.get("precipitation"), errors="coerce"
                ),
                "wind_speed_10m": pd.to_numeric(
                    hourly.get("wind_speed_10m"), errors="coerce"
                ),
                "weather_code": pd.Series(
                    hourly.get("weather_code"), dtype="Int64"
                ),
                "api_mode": self.mode,
                "_raw_payload_hash": sha256_bytes(payload_bytes),
            }
        )
        return df

    def extract(self) -> ExtractionResult:
        """Fetch hourly weather for all configured corridors and write Bronze Parquet."""
        ingestion_ts = utc_now()
        batch_id = self.generate_batch_id(ingestion_ts)
        today_utc = ingestion_ts.date()

        frames: list[pd.DataFrame] = []
        total_raw_bytes = 0
        payload_hashes_seen: list[str] = []

        try:
            for corridor in self.corridors:
                url, params = self._build_request(corridor, today_utc)
                self.logger.info(
                    "Fetching Open-Meteo (%s) for corridor=%s",
                    self.mode,
                    corridor.code,
                )
                raw_bytes = self.request_bytes(url=url, params=params)
                total_raw_bytes += len(raw_bytes)
                payload_hashes_seen.append(sha256_bytes(raw_bytes))
                corridor_df = self._parse_corridor_payload(corridor, raw_bytes)
                frames.append(corridor_df)

            if frames:
                combined = pd.concat(frames, ignore_index=True)
            else:
                combined = pd.DataFrame(columns=RAW_OPEN_METEO_COLUMNS[:-3])

            if not combined.empty:
                payload_hashes = combined.pop("_raw_payload_hash")
                enriched = self.attach_audit_columns(
                    combined,
                    ingestion_ts_utc=ingestion_ts,
                    batch_id=batch_id,
                    raw_payload_hash=payload_hashes,
                )
            else:
                enriched = pd.DataFrame(columns=RAW_OPEN_METEO_COLUMNS)

            batch_hash = (
                sha256_bytes("|".join(payload_hashes_seen).encode("utf-8"))
                if payload_hashes_seen
                else None
            )
            return self.write_bronze_parquet(
                df=enriched,
                ingestion_ts_utc=ingestion_ts,
                batch_id=batch_id,
                filename_suffix=self.mode,
                raw_payload_bytes=total_raw_bytes,
                raw_payload_hash=batch_hash,
            )
        except Exception as exc:
            self.record_failure_manifest(
                ingestion_ts_utc=ingestion_ts,
                batch_id=batch_id,
                exc=exc,
                raw_payload_bytes=total_raw_bytes,
            )
            raise


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Extract Open-Meteo hourly weather data for Sydney corridors."
    )
    parser.add_argument(
        "--mode",
        choices=("backfill", "incremental"),
        default="incremental",
        help="Extraction mode: 'backfill' (Archive API) or 'incremental' (Forecast past_days).",
    )
    parser.add_argument(
        "--years",
        type=int,
        default=3,
        help="Number of historical years to backfill when --mode=backfill (default: 3).",
    )
    parser.add_argument(
        "--past-days",
        type=int,
        default=2,
        help="Number of past days to fetch when --mode=incremental (default: 2).",
    )
    parser.add_argument(
        "--start-date",
        type=date.fromisoformat,
        default=None,
        help="Optional explicit YYYY-MM-DD start date for backfill mode.",
    )
    parser.add_argument(
        "--end-date",
        type=date.fromisoformat,
        default=None,
        help="Optional explicit YYYY-MM-DD end date for backfill mode.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="Optional override for Bronze output root directory.",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for Open-Meteo Bronze extraction."""
    configure_logging()
    args = _parse_args(argv)
    extractor = OpenMeteoExtractor(
        mode=args.mode,
        years=args.years,
        past_days=args.past_days,
        start_date=args.start_date,
        end_date=args.end_date,
        output_root=args.output_dir,
    )
    result = extractor.extract()
    print(
        f"[open_meteo] status={result.status} mode={args.mode} "
        f"rows={result.row_count} batch_id={result.batch_id} "
        f"path={result.output_path}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
