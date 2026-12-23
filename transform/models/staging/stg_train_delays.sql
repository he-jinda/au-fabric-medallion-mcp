{# Staging & validation for raw_tfnsw_train_trip_updates per src/quality/contracts.py TRAIN_RULES. #}

{% set train_schema = [
    ('entity_id', 'VARCHAR'),
    ('trip_id', 'VARCHAR'),
    ('route_id', 'VARCHAR'),
    ('direction_id', 'BIGINT'),
    ('start_date', 'VARCHAR'),
    ('start_time', 'VARCHAR'),
    ('trip_schedule_relationship', 'VARCHAR'),
    ('vehicle_id', 'VARCHAR'),
    ('stop_sequence', 'VARCHAR'),
    ('stop_id', 'VARCHAR'),
    ('arrival_delay_seconds', 'BIGINT'),
    ('arrival_time_utc', 'TIMESTAMP WITH TIME ZONE'),
    ('departure_delay_seconds', 'BIGINT'),
    ('departure_time_utc', 'TIMESTAMP WITH TIME ZONE'),
    ('stop_schedule_relationship', 'VARCHAR'),
    ('snapshot_ts_utc', 'TIMESTAMP WITH TIME ZONE'),
    ('event_ts_sydney', 'VARCHAR'),
    ('feed_timestamp_epoch', 'BIGINT'),
    ('is_partial_decode', 'BOOLEAN'),
    ('_source_system', 'VARCHAR'),
    ('_ingestion_ts_utc', 'TIMESTAMP WITH TIME ZONE'),
    ('_batch_id', 'VARCHAR'),
    ('_raw_payload_hash', 'VARCHAR'),
] %}

WITH bronze AS (
    {{ read_bronze_source('raw_tfnsw_train_trip_updates', train_schema) }}
),
typed AS (
    SELECT
        CAST(trip_id AS VARCHAR) AS trip_id,
        CAST(stop_id AS VARCHAR) AS stop_id,
        CAST(snapshot_ts_utc AS TIMESTAMP WITH TIME ZONE) AS snapshot_ts_utc,
        COALESCE(
            CAST(event_ts_sydney AS VARCHAR),
            {{ format_sydney_iso('CAST(snapshot_ts_utc AS TIMESTAMP WITH TIME ZONE)') }}
        ) AS event_ts_sydney,
        CAST(
            CAST(snapshot_ts_utc AS TIMESTAMP WITH TIME ZONE) AT TIME ZONE 'Australia/Sydney'
            AS DATE
        ) AS service_date,
        CAST(route_id AS VARCHAR) AS route_id,
        CAST(trip_schedule_relationship AS VARCHAR) AS trip_schedule_relationship,
        CAST(stop_schedule_relationship AS VARCHAR) AS stop_schedule_relationship,
        CAST(stop_sequence AS VARCHAR) AS stop_sequence,
        CAST(arrival_delay_seconds AS BIGINT) AS arrival_delay_seconds,
        CAST(arrival_time_utc AS TIMESTAMP WITH TIME ZONE) AS arrival_time_utc,
        CAST(departure_delay_seconds AS BIGINT) AS departure_delay_seconds,
        CAST(departure_time_utc AS TIMESTAMP WITH TIME ZONE) AS departure_time_utc,
        COALESCE(CAST(is_partial_decode AS BOOLEAN), FALSE) AS is_partial_decode,
        CAST(_source_system AS VARCHAR) AS _source_system,
        CAST(_ingestion_ts_utc AS TIMESTAMP WITH TIME ZONE) AS _ingestion_ts_utc,
        CAST(_batch_id AS VARCHAR) AS _batch_id,
        CAST(_raw_payload_hash AS VARCHAR) AS _raw_payload_hash,
        _bronze_row_number,
        _raw_payload_json,
        _source_file
    FROM bronze
),
valid_stops AS (
    SELECT stop_id AS matched_stop_id
    FROM {{ ref('stg_static_stops') }}
),
base_checked AS (
    SELECT
        t.*,
        CASE
            WHEN t.trip_id IS NOT NULL
                AND t.snapshot_ts_utc IS NOT NULL
                AND t.stop_sequence IS NULL
                AND t.stop_id IS NULL
                AND t.arrival_delay_seconds IS NULL
                AND t.arrival_time_utc IS NULL
                AND t.departure_delay_seconds IS NULL
                AND t.departure_time_utc IS NULL
                AND t.stop_schedule_relationship IS NULL
                THEN 'TRAIN_NO_STOP_TIME_UPDATE'
            WHEN t.is_partial_decode = TRUE
                AND (
                    (t.trip_id IS NULL AND t.stop_id IS NULL)
                    OR (
                        t.trip_id IS NOT NULL
                        AND t.stop_id IS NOT NULL
                        AND t.snapshot_ts_utc IS NOT NULL
                    )
                )
                THEN 'PROTOBUF_DECODE_PARTIAL'
            WHEN t.trip_id IS NULL
                OR t.stop_id IS NULL
                OR t.snapshot_ts_utc IS NULL
                THEN 'TRAIN_NULL_KEY'
            WHEN vs.matched_stop_id IS NULL
                THEN 'UNMATCHED_STOP_ID'
            WHEN t.arrival_delay_seconds IS NOT NULL
                AND (t.arrival_delay_seconds < -1800 OR t.arrival_delay_seconds > 21600)
                THEN 'DELAY_OUT_OF_BOUNDS'
            ELSE NULL
        END AS base_rule_failed
    FROM typed AS t
    LEFT JOIN valid_stops AS vs
        ON t.stop_id = vs.matched_stop_id
),
dedup_ranked AS (
    SELECT
        *,
        CASE
            WHEN base_rule_failed IS NULL THEN
                ROW_NUMBER() OVER (
                    PARTITION BY _batch_id, trip_id, stop_id, snapshot_ts_utc, (base_rule_failed IS NULL)
                    ORDER BY _bronze_row_number DESC, _source_file DESC
                )
            ELSE NULL
        END AS _in_batch_rn
    FROM base_checked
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
    _raw_payload_hash,
    _bronze_row_number AS bronze_row_number,
    _raw_payload_json AS raw_payload_json,
    COALESCE(
        base_rule_failed,
        CASE WHEN _in_batch_rn > 1 THEN 'TRAIN_DUPLICATE_IN_BATCH' ELSE NULL END
    ) AS rule_failed
FROM dedup_ranked
