-- Last cancellation of each trip and service date. The feed sends most of them
-- without stops, and Silver keeps those rows in quarantine.
WITH messages AS (
    SELECT
        json_extract_string(raw_payload_json, '$.trip_id') AS trip_id,
        CAST(json_extract_string(raw_payload_json, '$.snapshot_ts_utc') AS TIMESTAMPTZ) AS snapshot_ts_utc,
        json_extract_string(raw_payload_json, '$.trip_schedule_relationship') AS trip_schedule_relationship
    FROM {{ source("gold_input", "silver_quarantine") }}
    WHERE rule_failed = 'TRAIN_NO_STOP_TIME_UPDATE'
    UNION ALL
    SELECT trip_id, snapshot_ts_utc, trip_schedule_relationship
    FROM {{ source("gold_input", "silver_train_delays") }}
)

SELECT
    trip_id,
    CAST({{ sydney_time("snapshot_ts_utc") }} AS DATE) AS service_date,
    MAX(snapshot_ts_utc) AS last_cancelled_ts_utc
FROM messages
WHERE trip_schedule_relationship = 'CANCELED'
GROUP BY ALL
