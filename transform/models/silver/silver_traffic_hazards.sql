{# Accepted TfNSW Live Traffic Hazards rows, deduplicated across batches by latest
   _ingestion_ts_utc (ties broken by greatest _batch_id). #}

WITH ranked AS (
    SELECT
        hazard_id,
        last_updated_ts_utc,
        event_ts_sydney,
        created_ts_utc,
        headline,
        main_category,
        display_name,
        is_major,
        ended,
        road_name,
        suburb,
        region,
        latitude,
        longitude,
        _source_system,
        _ingestion_ts_utc,
        _batch_id,
        _raw_payload_hash,
        ROW_NUMBER() OVER (
            PARTITION BY hazard_id, last_updated_ts_utc
            ORDER BY _ingestion_ts_utc DESC, _batch_id DESC
        ) AS _cross_batch_rn
    FROM {{ ref('stg_traffic_hazards') }}
    WHERE rule_failed IS NULL
)
SELECT
    hazard_id,
    last_updated_ts_utc,
    event_ts_sydney,
    created_ts_utc,
    headline,
    main_category,
    display_name,
    is_major,
    ended,
    road_name,
    suburb,
    region,
    latitude,
    longitude,
    _source_system,
    _ingestion_ts_utc,
    _batch_id,
    _raw_payload_hash
FROM ranked
WHERE _cross_batch_rn = 1
