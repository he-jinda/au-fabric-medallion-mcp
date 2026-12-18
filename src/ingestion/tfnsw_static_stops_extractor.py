"""TfNSW Sydney Trains Static GTFS Schedule Bronze Extractor.

Fetches the Sydney Trains-specific static GTFS timetable ZIP bundle:
    https://api.transport.nsw.gov.au/v1/gtfs/schedule/sydneytrains

This static bundle aligns 1-to-1 with the Sydney Trains GTFS-R v2 realtime feed
and powers three downstream capabilities:
1. ``UNMATCHED_STOP_ID`` referential integrity check in Silver Quarantine.
2. ``dim_station_scd2`` Slowly Changing Dimension Type 2 tracking.
3. Deterministic Station -> Weather Corridor mapping (per ADR-002).

Guardrails enforced:
- Secret Hygiene: Requires ``TFNSW_API_KEY`` strictly via env/GitHub Secrets.
- Zero Silent Drops: Preserves all rows from ``stops.txt`` (including platforms,
  parent stations, and nullable coordinates).
- Git Snapshot FinOps: Computes ``_raw_payload_hash`` over the complete ZIP
  download, while archiving a compact gzipped bundle of ``stops.txt`` +
  ``routes.txt`` (~20-50 KB) rather than committing multi-MB ``stop_times.txt``.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import sys
import zipfile
from collections import defaultdict
from pathlib import Path
from typing import Any, Sequence

import pandas as pd

from src.ingestion.base_extractor import (
    BaseExtractor,
    ExtractionResult,
    MissingSecretError,
    configure_logging,
    require_env_var,
    sha256_bytes,
    to_sydney_iso,
    utc_now,
)

TFNSW_SYDNEY_TRAINS_STATIC_GTFS_URL = (
    "https://api.transport.nsw.gov.au/v1/gtfs/schedule/sydneytrains"
)

RAW_TFNSW_STATIC_STOPS_COLUMNS: tuple[str, ...] = (
    "stop_id",
    "stop_code",
    "stop_name",
    "latitude",
    "longitude",
    "location_type",
    "parent_station",
    "platform_code",
    "route_line",
    "route_lines",
    "snapshot_ts_utc",
    "event_ts_sydney",
    "_source_system",
    "_ingestion_ts_utc",
    "_batch_id",
    "_raw_payload_hash",
)


def _find_zip_member(zf: zipfile.ZipFile, filename: str) -> str | None:
    """Locate a GTFS text file inside a ZIP archive (case-insensitive basename)."""
    target = filename.lower()
    for name in zf.namelist():
        if Path(name).name.lower() == target:
            return name
    return None


def _read_zip_text(zf: zipfile.ZipFile, member: str) -> str:
    """Read a UTF-8 (with optional BOM) text member from a GTFS ZIP archive."""
    return zf.read(member).decode("utf-8-sig", errors="replace")


def _extract_stop_route_lines(zf: zipfile.ZipFile) -> dict[str, list[str]]:
    """Derive sorted unique route short names serving each stop_id via GTFS joins."""
    routes_member = _find_zip_member(zf, "routes.txt")
    trips_member = _find_zip_member(zf, "trips.txt")
    stop_times_member = _find_zip_member(zf, "stop_times.txt")
    if not (routes_member and trips_member and stop_times_member):
        return {}

    # 1. route_id -> display route label (route_short_name or route_long_name)
    route_labels: dict[str, str] = {}
    with zf.open(routes_member) as fh:
        reader = csv.DictReader(io.TextIOWrapper(fh, encoding="utf-8-sig"))
        for row in reader:
            route_id = (row.get("route_id") or "").strip()
            if not route_id:
                continue
            label = (
                (row.get("route_short_name") or "").strip()
                or (row.get("route_long_name") or "").strip()
                or route_id
            )
            route_labels[route_id] = label

    # 2. trip_id -> route_label
    trip_to_route: dict[str, str] = {}
    with zf.open(trips_member) as fh:
        reader = csv.DictReader(io.TextIOWrapper(fh, encoding="utf-8-sig"))
        for row in reader:
            trip_id = (row.get("trip_id") or "").strip()
            route_id = (row.get("route_id") or "").strip()
            label = route_labels.get(route_id)
            if trip_id and label:
                trip_to_route[trip_id] = label

    # 3. stop_id -> set of route_labels (streamed row-by-row to stay memory-light)
    stop_routes: dict[str, set[str]] = defaultdict(set)
    with zf.open(stop_times_member) as fh:
        reader = csv.DictReader(io.TextIOWrapper(fh, encoding="utf-8-sig"))
        for row in reader:
            stop_id = (row.get("stop_id") or "").strip()
            trip_id = (row.get("trip_id") or "").strip()
            label = trip_to_route.get(trip_id)
            if stop_id and label:
                stop_routes[stop_id].add(label)

    return {sid: sorted(labels) for sid, labels in stop_routes.items()}


class TfNSWStaticStopsExtractor(BaseExtractor):
    """Bronze extractor for TfNSW Sydney Trains static GTFS stops & route lines."""

    source_system = "tfnsw_static_stops"
    table_name = "raw_tfnsw_static_stops"

    def __init__(
        self,
        api_key: str | None = None,
        endpoint_url: str = TFNSW_SYDNEY_TRAINS_STATIC_GTFS_URL,
        save_raw_payload: bool = True,
        timeout_seconds: float = 60.0,
        **kwargs: Any,
    ) -> None:
        super().__init__(
            save_raw_payload=save_raw_payload,
            timeout_seconds=timeout_seconds,
            **kwargs,
        )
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
            "Accept": "application/zip",
        }

    def parse_gtfs_zip(
        self,
        zip_bytes: bytes,
        ingestion_ts_utc: Any,
    ) -> tuple[pd.DataFrame, bytes]:
        """Parse stops.txt (+ optional route linkage) from a static GTFS ZIP bundle.

        Returns:
            A tuple of ``(bronze_dataframe, compact_raw_stops_routes_json_bytes)``.
        """
        try:
            zf = zipfile.ZipFile(io.BytesIO(zip_bytes))
        except zipfile.BadZipFile as exc:
            raise ValueError(
                f"Invalid GTFS ZIP payload ({len(zip_bytes)} bytes): {exc}"
            ) from exc

        with zf:
            stops_member = _find_zip_member(zf, "stops.txt")
            if stops_member is None:
                raise ValueError("GTFS ZIP archive is missing required 'stops.txt'.")

            stops_text = _read_zip_text(zf, stops_member)
            routes_member = _find_zip_member(zf, "routes.txt")
            routes_text = _read_zip_text(zf, routes_member) if routes_member else ""

            compact_archive_bytes = json.dumps(
                {
                    "stops_txt": stops_text,
                    "routes_txt": routes_text,
                },
                separators=(",", ":"),
            ).encode("utf-8")

            stop_route_map = _extract_stop_route_lines(zf)

            rows: list[dict[str, Any]] = []
            event_ts_sydney = to_sydney_iso(ingestion_ts_utc)
            reader = csv.DictReader(io.StringIO(stops_text))
            for row in reader:
                stop_id = (row.get("stop_id") or "").strip() or None
                parent_station = (row.get("parent_station") or "").strip() or None

                # Resolve routes directly on stop_id, or fallback to child platforms later
                labels = stop_route_map.get(stop_id, []) if stop_id else []
                rows.append(
                    {
                        "stop_id": stop_id,
                        "stop_code": (row.get("stop_code") or "").strip() or None,
                        "stop_name": (row.get("stop_name") or "").strip() or None,
                        "latitude": (row.get("stop_lat") or "").strip() or None,
                        "longitude": (row.get("stop_lon") or "").strip() or None,
                        "location_type": (row.get("location_type") or "").strip() or None,
                        "parent_station": parent_station,
                        "platform_code": (row.get("platform_code") or "").strip() or None,
                        "route_line": labels[0] if labels else None,
                        "route_lines": ",".join(labels) if labels else None,
                        "snapshot_ts_utc": ingestion_ts_utc,
                        "event_ts_sydney": event_ts_sydney,
                    }
                )

            # Propagate child platform route_lines up to parent_station rows when absent
            parent_routes: dict[str, set[str]] = defaultdict(set)
            for item in rows:
                parent_id = item["parent_station"]
                if parent_id and item["route_lines"]:
                    parent_routes[parent_id].update(item["route_lines"].split(","))

            for item in rows:
                sid = item["stop_id"]
                if sid and not item["route_lines"] and sid in parent_routes:
                    sorted_labels = sorted(parent_routes[sid])
                    item["route_line"] = sorted_labels[0]
                    item["route_lines"] = ",".join(sorted_labels)

        if not rows:
            return pd.DataFrame(columns=RAW_TFNSW_STATIC_STOPS_COLUMNS[:-4]), compact_archive_bytes

        df = pd.DataFrame(rows)
        df["latitude"] = pd.to_numeric(df["latitude"], errors="coerce")
        df["longitude"] = pd.to_numeric(df["longitude"], errors="coerce")
        df["location_type"] = pd.to_numeric(df["location_type"], errors="coerce").astype("Int64")
        df["snapshot_ts_utc"] = pd.to_datetime(df["snapshot_ts_utc"], utc=True)
        return df, compact_archive_bytes

    def extract(self) -> ExtractionResult:
        """Fetch weekly Sydney Trains static GTFS bundle and write Bronze Parquet."""
        ingestion_ts = utc_now()
        batch_id = self.generate_batch_id(ingestion_ts)
        zip_bytes = b""
        payload_hash: str | None = None
        raw_payload_path: Path | None = None

        try:
            headers = self._build_headers()
            self.logger.info("Fetching TfNSW Sydney Trains static GTFS schedule ZIP")
            zip_bytes = self.request_bytes(url=self.endpoint_url, headers=headers)
            payload_hash = sha256_bytes(zip_bytes)

            df, compact_archive_bytes = self.parse_gtfs_zip(
                zip_bytes=zip_bytes,
                ingestion_ts_utc=ingestion_ts,
            )

            if self.save_raw_payload:
                raw_payload_path = self.write_raw_payload_gz(
                    payload_bytes=compact_archive_bytes,
                    ingestion_ts_utc=ingestion_ts,
                    batch_id=batch_id,
                    extension="stops_routes.json",
                )

            if not df.empty:
                enriched = self.attach_audit_columns(
                    df,
                    ingestion_ts_utc=ingestion_ts,
                    batch_id=batch_id,
                    raw_payload_hash=payload_hash,
                )
            else:
                enriched = pd.DataFrame(columns=RAW_TFNSW_STATIC_STOPS_COLUMNS)

            return self.write_bronze_parquet(
                df=enriched,
                ingestion_ts_utc=ingestion_ts,
                batch_id=batch_id,
                raw_payload_bytes=len(zip_bytes),
                raw_payload_hash=payload_hash,
                raw_payload_path=raw_payload_path,
            )
        except Exception as exc:
            self.record_failure_manifest(
                ingestion_ts_utc=ingestion_ts,
                batch_id=batch_id,
                exc=exc,
                raw_payload_bytes=len(zip_bytes),
                raw_payload_hash=payload_hash,
                raw_payload_path=raw_payload_path,
            )
            raise


def _parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Extract TfNSW Sydney Trains Static GTFS stops & routes (ZIP)."
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="Optional override for Bronze output root directory.",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for TfNSW Static GTFS stops Bronze extraction."""
    configure_logging()
    args = _parse_args(argv)
    try:
        extractor = TfNSWStaticStopsExtractor(output_root=args.output_dir)
        result = extractor.extract()
    except MissingSecretError as exc:
        print(f"[tfnsw_static_stops] ERROR: {exc}", file=sys.stderr)
        return 1

    print(
        f"[tfnsw_static_stops] status={result.status} rows={result.row_count} "
        f"batch_id={result.batch_id} path={result.output_path}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
