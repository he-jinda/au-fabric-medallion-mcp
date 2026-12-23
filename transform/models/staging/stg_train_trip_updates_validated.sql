{{ config(materialized="table") }}

WITH ruled AS (
    SELECT
        updates.*,
        CASE
            WHEN updates.trip_id IS NOT NULL
                AND updates.snapshot_ts_utc IS NOT NULL
                AND COALESCE(
                    CAST(updates.stop_sequence AS VARCHAR),
                    updates.stop_id,
                    CAST(updates.arrival_delay_seconds AS VARCHAR),
                    CAST(updates.arrival_time_utc AS VARCHAR),
                    CAST(updates.departure_delay_seconds AS VARCHAR),
                    CAST(updates.departure_time_utc AS VARCHAR),
                    updates.stop_schedule_relationship
                ) IS NULL
                THEN 'TRAIN_NO_STOP_TIME_UPDATE'
            WHEN updates.is_partial_decode
                AND (
                    (updates.trip_id IS NULL AND updates.stop_id IS NULL)
                    OR (
                        updates.trip_id IS NOT NULL
                        AND updates.stop_id IS NOT NULL
                        AND updates.snapshot_ts_utc IS NOT NULL
                    )
                )
                THEN 'PROTOBUF_DECODE_PARTIAL'
            WHEN updates.trip_id IS NULL
                OR updates.stop_id IS NULL
                OR updates.snapshot_ts_utc IS NULL
                THEN 'TRAIN_NULL_KEY'
            WHEN stops.stop_id IS NULL
                THEN 'UNMATCHED_STOP_ID'
            WHEN {{ out_of_bounds("updates.arrival_delay_seconds", var("arrival_delay_seconds")) }}
                THEN 'DELAY_OUT_OF_BOUNDS'
        END AS first_rule_failed
    FROM {{ ref("stg_train_trip_updates") }} AS updates
    LEFT JOIN {{ ref("stg_static_stop_ids") }} AS stops
        ON updates.stop_id = stops.stop_id
)

{{ with_duplicate_rule("ruled", ["trip_id", "stop_id", "snapshot_ts_utc"], "TRAIN_DUPLICATE_IN_BATCH") }}
