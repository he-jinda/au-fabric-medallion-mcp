"""TfNSW Sydney Trains GTFS-Realtime v2 Protobuf Bronze Extractor.

Fetches live Sydney Trains Trip Updates from the Transport for NSW Open Data Hub:
    https://api.transport.nsw.gov.au/v2/gtfs/realtime/sydneytrains

Guardrails enforced:
- Secret Hygiene: Requires ``TFNSW_API_KEY`` via environment variable / GitHub
  Secrets and passes ``Authorization: apikey <TFNSW_API_KEY>`` without ever
  logging the header or key value.
- Zero Silent Drops: Partial/malformed entities (e.g., TripUpdate without
  StopTimeUpdate or missing trip_id) are preserved in Bronze with
  ``is_partial_decode=True`` so downstream Silver Quarantine classifies them.
- Timezone Discipline: Protobuf UNIX epoch ``int64`` timestamps are explicitly
  converted to UTC before deriving ``event_ts_sydney``.
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime
from pathlib import Path
from typing import Any, Sequence

import pandas as pd
from google.protobuf.message import DecodeError
from google.transit import gtfs_realtime_pb2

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

TFNSW_SYDNEY_TRAINS_URL = (
    "https://api.transport.nsw.gov.au/v2/gtfs/realtime/sydneytrains"
)

RAW_TFNSW_TRAINS_COLUMNS: tuple[str, ...] = (
    "entity_id",
    "trip_id",
    "route_id",
    "direction_id",
    "start_date",
    "start_time",
    "trip_schedule_relationship",
    "vehicle_id",
    "stop_sequence",
    "stop_id",
    "arrival_delay_seconds",
    "arrival_time_utc",
    "departure_delay_seconds",
    "departure_time_utc",
    "stop_schedule_relationship",
    "snapshot_ts_utc",
    "event_ts_sydney",
    "feed_timestamp_epoch",
    "is_partial_decode",
    "_source_system",
    "_ingestion_ts_utc",
    "_batch_id",
    "_raw_payload_hash",
)


def _epoch_seconds_to_utc(epoch_val: int | None) -> datetime | None:
    """Convert a positive UNIX epoch int64 (seconds) to a UTC datetime."""
    if epoch_val is None or epoch_val <= 0:
        return None
    return datetime.fromtimestamp(int(epoch_val), tz=UTC_TZ)


def _enum_name(enum_descriptor: Any, value: int) -> str:
    """Resolve a Protobuf enum value to its name, falling back to stringified int."""
    try:
        return enum_descriptor.Name(value)
    except ValueError:
        return str(value)


class TfNSWTrainsExtractor(BaseExtractor):
    """Bronze extractor for TfNSW Sydney Trains GTFS-R v2 Trip Updates."""

    source_system = "tfnsw_sydney_trains"
    table_name = "raw_tfnsw_train_trip_updates"

    def __init__(
        self,
        api_key: str | None = None,
        endpoint_url: str = TFNSW_SYDNEY_TRAINS_URL,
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
            "Accept": "application/x-google-protobuf",
        }

    def parse_protobuf(
        self,
        payload_bytes: bytes,
        ingestion_ts_utc: datetime,
    ) -> pd.DataFrame:
        """Decode a GTFS-R v2 FeedMessage payload into a flat Bronze DataFrame."""
        feed = gtfs_realtime_pb2.FeedMessage()
        try:
            feed.ParseFromString(payload_bytes)
        except DecodeError as exc:
            raise ValueError(
                f"Failed to decode GTFS-R Protobuf payload ({len(payload_bytes)} bytes): {exc}"
            ) from exc

        header_epoch = (
            int(feed.header.timestamp)
            if feed.HasField("header") and feed.header.HasField("timestamp")
            else None
        )
        snapshot_ts_utc = _epoch_seconds_to_utc(header_epoch) or ingestion_ts_utc
        event_ts_sydney = to_sydney_iso(snapshot_ts_utc)

        trip_sched_enum = gtfs_realtime_pb2.TripDescriptor.ScheduleRelationship
        stop_sched_enum = (
            gtfs_realtime_pb2.TripUpdate.StopTimeUpdate.ScheduleRelationship
        )

        rows: list[dict[str, Any]] = []
        for entity in feed.entity:
            entity_id = entity.id or None
            if not entity.HasField("trip_update"):
                rows.append(
                    {
                        "entity_id": entity_id,
                        "trip_id": None,
                        "route_id": None,
                        "direction_id": None,
                        "start_date": None,
                        "start_time": None,
                        "trip_schedule_relationship": None,
                        "vehicle_id": None,
                        "stop_sequence": None,
                        "stop_id": None,
                        "arrival_delay_seconds": None,
                        "arrival_time_utc": None,
                        "departure_delay_seconds": None,
                        "departure_time_utc": None,
                        "stop_schedule_relationship": None,
                        "snapshot_ts_utc": snapshot_ts_utc,
                        "event_ts_sydney": event_ts_sydney,
                        "feed_timestamp_epoch": header_epoch,
                        "is_partial_decode": True,
                    }
                )
                continue

            tu = entity.trip_update
            has_trip = tu.HasField("trip")
            trip = tu.trip
            trip_id = trip.trip_id if (has_trip and trip.trip_id) else None
            route_id = trip.route_id if (has_trip and trip.route_id) else None
            direction_id = (
                int(trip.direction_id)
                if (has_trip and trip.HasField("direction_id"))
                else None
            )
            start_date = trip.start_date if (has_trip and trip.start_date) else None
            start_time = trip.start_time if (has_trip and trip.start_time) else None
            trip_sched = (
                _enum_name(trip_sched_enum, trip.schedule_relationship)
                if (has_trip and trip.HasField("schedule_relationship"))
                else None
            )
            vehicle_id = (
                tu.vehicle.id
                if (tu.HasField("vehicle") and tu.vehicle.id)
                else None
            )

            # Preserve TripUpdate rows with no StopTimeUpdate so Quarantine logs them
            if not tu.stop_time_update:
                rows.append(
                    {
                        "entity_id": entity_id,
                        "trip_id": trip_id,
                        "route_id": route_id,
                        "direction_id": direction_id,
                        "start_date": start_date,
                        "start_time": start_time,
                        "trip_schedule_relationship": trip_sched,
                        "vehicle_id": vehicle_id,
                        "stop_sequence": None,
                        "stop_id": None,
                        "arrival_delay_seconds": None,
                        "arrival_time_utc": None,
                        "departure_delay_seconds": None,
                        "departure_time_utc": None,
                        "stop_schedule_relationship": None,
                        "snapshot_ts_utc": snapshot_ts_utc,
                        "event_ts_sydney": event_ts_sydney,
                        "feed_timestamp_epoch": header_epoch,
                        "is_partial_decode": True,
                    }
                )
                continue

            for stu in tu.stop_time_update:
                stop_id = stu.stop_id or None
                stop_sequence = (
                    int(stu.stop_sequence) if stu.HasField("stop_sequence") else None
                )
                arrival_delay = (
                    int(stu.arrival.delay)
                    if (stu.HasField("arrival") and stu.arrival.HasField("delay"))
                    else None
                )
                arrival_time = (
                    _epoch_seconds_to_utc(stu.arrival.time)
                    if (stu.HasField("arrival") and stu.arrival.HasField("time"))
                    else None
                )
                departure_delay = (
                    int(stu.departure.delay)
                    if (stu.HasField("departure") and stu.departure.HasField("delay"))
                    else None
                )
                departure_time = (
                    _epoch_seconds_to_utc(stu.departure.time)
                    if (stu.HasField("departure") and stu.departure.HasField("time"))
                    else None
                )
                stop_sched = (
                    _enum_name(stop_sched_enum, stu.schedule_relationship)
                    if stu.HasField("schedule_relationship")
                    else None
                )
                is_partial = (trip_id is None) or (stop_id is None)
                rows.append(
                    {
                        "entity_id": entity_id,
                        "trip_id": trip_id,
                        "route_id": route_id,
                        "direction_id": direction_id,
                        "start_date": start_date,
                        "start_time": start_time,
                        "trip_schedule_relationship": trip_sched,
                        "vehicle_id": vehicle_id,
                        "stop_sequence": stop_sequence,
                        "stop_id": stop_id,
                        "arrival_delay_seconds": arrival_delay,
                        "arrival_time_utc": arrival_time,
                        "departure_delay_seconds": departure_delay,
                        "departure_time_utc": departure_time,
                        "stop_schedule_relationship": stop_sched,
                        "snapshot_ts_utc": snapshot_ts_utc,
                        "event_ts_sydney": event_ts_sydney,
                        "feed_timestamp_epoch": header_epoch,
                        "is_partial_decode": is_partial,
                    }
                )

        if not rows:
            return pd.DataFrame(columns=RAW_TFNSW_TRAINS_COLUMNS[:-4])

        df = pd.DataFrame(rows)
        df["direction_id"] = pd.Series(df["direction_id"], dtype="Int64")
        df["stop_sequence"] = pd.Series(df["stop_sequence"], dtype="Int64")
        df["arrival_delay_seconds"] = pd.Series(
            df["arrival_delay_seconds"], dtype="Int64"
        )
        df["departure_delay_seconds"] = pd.Series(
            df["departure_delay_seconds"], dtype="Int64"
        )
        df["feed_timestamp_epoch"] = pd.Series(
            df["feed_timestamp_epoch"], dtype="Int64"
        )
        df["snapshot_ts_utc"] = pd.to_datetime(df["snapshot_ts_utc"], utc=True)
        df["arrival_time_utc"] = pd.to_datetime(df["arrival_time_utc"], utc=True)
        df["departure_time_utc"] = pd.to_datetime(df["departure_time_utc"], utc=True)
        return df

    def extract(self) -> ExtractionResult:
        """Fetch live GTFS-R v2 Sydney Trains feed, archive raw .pb.gz, and write Bronze Parquet."""
        ingestion_ts = utc_now()
        batch_id = self.generate_batch_id(ingestion_ts)
        raw_bytes = b""
        payload_hash: str | None = None
        raw_payload_path: Path | None = None

        try:
            headers = self._build_headers()
            self.logger.info("Fetching TfNSW Sydney Trains GTFS-R v2 snapshot")
            raw_bytes = self.request_bytes(url=self.endpoint_url, headers=headers)
            payload_hash = sha256_bytes(raw_bytes)

            if self.save_raw_payload:
                raw_payload_path = self.write_raw_payload_gz(
                    payload_bytes=raw_bytes,
                    ingestion_ts_utc=ingestion_ts,
                    batch_id=batch_id,
                    extension="pb",
                )

            df = self.parse_protobuf(raw_bytes, ingestion_ts_utc=ingestion_ts)
            if not df.empty:
                enriched = self.attach_audit_columns(
                    df,
                    ingestion_ts_utc=ingestion_ts,
                    batch_id=batch_id,
                    raw_payload_hash=payload_hash,
                )
            else:
                enriched = pd.DataFrame(columns=RAW_TFNSW_TRAINS_COLUMNS)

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
        description="Extract TfNSW Sydney Trains GTFS-R v2 Trip Updates (Protobuf)."
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=None,
        help="Optional override for Bronze output root directory.",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint for TfNSW Sydney Trains Bronze extraction."""
    configure_logging()
    args = _parse_args(argv)
    try:
        extractor = TfNSWTrainsExtractor(output_root=args.output_dir)
        result = extractor.extract()
    except MissingSecretError as exc:
        print(f"[tfnsw_trains] ERROR: {exc}", file=sys.stderr)
        return 1

    print(
        f"[tfnsw_trains] status={result.status} rows={result.row_count} "
        f"batch_id={result.batch_id} path={result.output_path}"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
