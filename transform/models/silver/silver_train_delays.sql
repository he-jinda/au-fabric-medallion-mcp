SELECT
    trip_id,
    stop_id,
    snapshot_ts_utc,
    {{ sydney_iso("snapshot_ts_utc") }} AS event_ts_sydney,
    CAST({{ sydney_time("snapshot_ts_utc") }} AS DATE) AS service_date,
    route_id,
    trip_schedule_relationship,
    stop_schedule_relationship,
    arrival_delay_seconds,
    arrival_time_utc,
    departure_delay_seconds,
    departure_time_utc,
    _source_system,
    _ingestion_ts_utc,
    _batch_id,
    _raw_payload_hash
FROM ({{ latest_accepted(ref("stg_train_trip_updates_validated"), ["trip_id", "stop_id", "snapshot_ts_utc"]) }})
