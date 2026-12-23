{# Accepted TfNSW Sydney Trains trip update rows, deduplicated across batches by
   latest _ingestion_ts_utc (ties broken by greatest _batch_id). #}

WITH ranked AS (
    SELECT
        trip_id,
        stop_id,
        snapshot_ts_utc,
        event_ts_sydney,
        service_date,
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
        _raw_payload_hash,
        ROW_NUMBER() OVER (
            PARTITION BY trip_id, stop_id, snapshot_ts_utc
            ORDER BY _ingestion_ts_utc DESC, _batch_id DESC
        ) AS _cross_batch_rn
    FROM {{ ref('stg_train_delays') }}
    WHERE rule_failed IS NULL
)
SELECT
    trip_id,
    stop_id,
    snapshot_ts_utc,
    event_ts_sydney,
    service_date,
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
FROM ranked
WHERE _cross_batch_rn = 1
