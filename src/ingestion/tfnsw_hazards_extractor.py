"""TfNSW Live Traffic Hazards GeoJSON Bronze Extractor.

Fetches open road incident hazards from the Transport for NSW Open Data Hub:
    https://api.transport.nsw.gov.au/v1/live/hazards/incident/open

Guardrails enforced:
- Secret Hygiene: Requires ``TFNSW_API_KEY`` via environment variable / GitHub
  Secrets and passes ``Authorization: apikey <TFNSW_API_KEY>`` without ever
  logging the header or key value.
- Zero Silent Drops: Features with missing coordinates, out-of-Sydney coords,
  or missing IDs are preserved as-is in Bronze so downstream Silver Quarantine
  rules classify them transparently.
- Timezone Discipline: Epoch millisecond/second timestamps are explicitly
  converted to UTC before deriving ``event_ts_sydney``.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime
from pathlib import Path
from typing import Any, Sequence

import pandas as pd

from src.ingestion.base_extractor import (
    BaseExtractor,
    ExtractionResult,
    MissingSecretError,
    UTC_TZ,
    configure_logging,
    require_env_var,
    sha256_bytes,
    to_sydney_iso,
    utc_now,
)

TFNSW_TRAFFIC_HAZARDS_URL = (
    "https://api.transport.nsw.gov.au/v1/live/hazards/incident/open"
)

RAW_TFNSW_HAZARDS_COLUMNS: tuple[str, ...] = (
    "hazard_id",
    "headline",
    "main_category",
    "display_name",
    "is_major",
    "ended",
    "road_name",
    "suburb",
    "region",
    "latitude",
    "longitude",
    "created_ts_utc",
    "last_updated_ts_utc",
    "event_ts_sydney",
    "_source_system",
    "_ingestion_ts_utc",
    "_batch_id",
    "_raw_payload_hash",
)


def _parse_timestamp_utc(value: Any) -> datetime | None:
    """Parse TfNSW epoch ms, epoch seconds, or ISO-8601 string into UTC datetime."""
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)):
        numeric = float(value)
        if numeric <= 0:
            return None
        # TfNSW Live Traffic timestamps are epoch milliseconds (13 digits)
        if numeric > 1e11:
            numeric /= 1000.0
        return datetime.fromtimestamp(numeric, tz=UTC_TZ)
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            return None
        if stripped.isdigit():
            return _parse_timestamp_utc(int(stripped))
        parsed = pd.to_datetime(stripped, utc=True, errors="coerce")
        if pd.isna(parsed):
            return None
        return parsed.to_pydatetime()
    return None


def _extract_lon_lat(geometry: dict[str, Any] | None) -> tuple[float | None, float | None]:
    """Extract (longitude, latitude) from GeoJSON Point/MultiPoint/LineString."""
    if not isinstance(geometry, dict):
        return None, None
    coords = geometry.get("coordinates")
    if not isinstance(coords, list) or not coords:
        return None, None

    # Unwrap nested coordinate arrays (e.g., LineString / MultiPoint / Polygon)
    cursor: Any = coords
    while isinstance(cursor, list) and cursor and isinstance(cursor[0], list):
        cursor = cursor[0]

    if (
        isinstance(cursor, list)
        and len(cursor) >= 2
        and isinstance(cursor[0], (int, float))
        and isinstance(cursor[1], (int, float))
    ):
        return float(cursor[0]), float(cursor[1])
    return None, None


class TfNSWHazardsExtractor(BaseExtractor):
    """Bronze extractor for TfNSW Live Traffic Hazards GeoJSON feed."""

    source_system = "tfnsw_traffic_hazards"
    table_name = "raw_tfnsw_traffic_hazards"
    # Long free-text columns compress far better with ZSTD than Snappy.
    parquet_compression = "zstd"

    def __init__(
        self,
        api_key: str | None = None,
        endpoint_url: str = TFNSW_TRAFFIC_HAZARDS_URL,
        save_raw_payload: bool = True,
        **kwargs: Any,
    ) -> None:
        super().__init__(save_raw_payload=save_raw_payload, **kwargs)
        self._api_key = api_key
        self.endpoint_url = endpoint_url

    def _get_api_key(self) -> str:
        if self._api_key is not None:
            stripped = self._api_key.strip()
            if stripped:
                return stripped
            raise MissingSecretError(
                "Provided TfNSW API key is empty. Set TFNSW_API_KEY via environment variable."
            )
        return require_env_var("TFNSW_API_KEY")

    def _build_headers(self) -> dict[str, str]:
        api_key = self._get_api_key()
        return {
            "Authorization": f"apikey {api_key}",
            "Accept": "application/json",
        }

    def parse_geojson(
        self,
        payload_bytes: bytes,
        include_raw_properties: bool = False,
    ) -> pd.DataFrame:
        """Decode TfNSW Live Traffic Hazards GeoJSON into a Bronze DataFrame.

        The full per-feature ``properties`` JSON is NOT duplicated into Parquet by
        default: the lossless source of truth is the archived ``.geojson.gz`` raw
        payload. Pass ``include_raw_properties=True`` (done automatically when raw
        payload archiving is disabled) to keep a ``raw_properties_json`` column so
        provenance is never lost.
        """
        payload = json.loads(payload_bytes.decode("utf-8"))
        features = payload.get("features")
        if not isinstance(features, list) or not features:
            return pd.DataFrame(columns=RAW_TFNSW_HAZARDS_COLUMNS[:-4])

        rows: list[dict[str, Any]] = []
        for feature in features:
            if not isinstance(feature, dict):
                continue
            properties = feature.get("properties")
            if not isinstance(properties, dict):
                properties = {}

            raw_id = feature.get("id")
            if raw_id is None:
                raw_id = properties.get("id")
            hazard_id = str(raw_id) if raw_id is not None and str(raw_id).strip() else None

            lon, lat = _extract_lon_lat(feature.get("geometry"))
            created_ts_utc = _parse_timestamp_utc(properties.get("created"))
            last_updated_ts_utc = _parse_timestamp_utc(properties.get("lastUpdated"))

            roads = properties.get("roads")
            primary_road = (
                roads[0]
                if isinstance(roads, list) and roads and isinstance(roads[0], dict)
                else {}
            )

            row: dict[str, Any] = {
                "hazard_id": hazard_id,
                "headline": properties.get("headline"),
                "main_category": properties.get("mainCategory"),
                "display_name": properties.get("displayName"),
                "is_major": properties.get("isMajor"),
                "ended": properties.get("ended"),
                "road_name": primary_road.get("mainStreet"),
                "suburb": primary_road.get("suburb"),
                "region": primary_road.get("region"),
                "latitude": lat,
                "longitude": lon,
                "created_ts_utc": created_ts_utc,
                "last_updated_ts_utc": last_updated_ts_utc,
                "event_ts_sydney": to_sydney_iso(last_updated_ts_utc),
            }
            if include_raw_properties:
                row["raw_properties_json"] = json.dumps(
                    properties, separators=(",", ":"), sort_keys=True
                )
            rows.append(row)

        if not rows:
            return pd.DataFrame(columns=RAW_TFNSW_HAZARDS_COLUMNS[:-4])

        df = pd.DataFrame(rows)
        df["latitude"] = pd.to_numeric(df["latitude"], errors="coerce")
        df["longitude"] = pd.to_numeric(df["longitude"], errors="coerce")
        df["created_ts_utc"] = pd.to_datetime(df["created_ts_utc"], utc=True)
        df["last_updated_ts_utc"] = pd.to_datetime(df["last_updated_ts_utc"], utc=True)
        return df

    def extract(self) -> ExtractionResult:
        """Fetch live TfNSW Traffic Hazards GeoJSON, archive raw .geojson.gz, and write Bronze Parquet."""
        ingestion_ts = utc_now()
        batch_id = self.generate_batch_id(ingestion_ts)
        raw_bytes = b""
        payload_hash: str | None = None
        raw_payload_path: Path | None = None

        try:
            headers = self._build_headers()
            self.logger.info("Fetching TfNSW Live Traffic Hazards GeoJSON snapshot")
            raw_bytes = self.request_bytes(url=self.endpoint_url, headers=headers)
            payload_hash = sha256_bytes(raw_bytes)

            if self.save_raw_payload:
                raw_payload_path = self.write_raw_payload_gz(
                    payload_bytes=raw_bytes,
                    ingestion_ts_utc=ingestion_ts,
                    batch_id=batch_id,
                    extension="geojson",
                )

            # Keep per-row raw properties only when no raw .geojson.gz was archived.
            df = self.parse_geojson(
                raw_bytes,
                include_raw_properties=raw_payload_path is None,
            )
            if not df.empty:
                enriched = self.attach_audit_columns(
                    df,
                    ingestion_ts_utc=ingestion_ts,
                    batch_id=batch_id,
                    raw_payload_hash=payload_hash,
                )
            else:
                enriched = pd.DataFrame(columns=RAW_TFNSW_HAZARDS_COLUMNS)

            return self.write_bronze_parquet(
                df=enriched,
                ingestion_ts_utc=ingestion_ts,
                batch_id=batch_id,
                raw_payload_bytes=len(raw_bytes),
                raw_payload_hash=payload_hash,
                raw_payload_path=raw_payload_path,
            )
        except Exception as exc:
            self.record_failure_manifest(
                ingestion_ts_utc=ingestion_ts,
                batch_id=batch_id,
                exc=exc,
                raw_payload_bytes=len(raw_bytes),
                raw_payload_hash=payload_hash,
                raw_payload_path=raw_payload_path,
            )
            raise


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Extract TfNSW Live Traffic Hazards (GeoJSON)."
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="Optional override for Bronze output root directory.",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for TfNSW Live Traffic Hazards Bronze extraction."""
    configure_logging()
    args = _parse_args(argv)
    try:
        extractor = TfNSWHazardsExtractor(output_root=args.output_dir)
        result = extractor.extract()
    except MissingSecretError as exc:
        print(f"[tfnsw_hazards] ERROR: {exc}", file=sys.stderr)
        return 1

    print(
        f"[tfnsw_hazards] status={result.status} rows={result.row_count} "
        f"batch_id={result.batch_id} path={result.output_path}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
