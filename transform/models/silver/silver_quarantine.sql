{# Unified Silver Quarantine table across all Bronze sources (Zero Silent Drops). #}

{% set run_ts_expr = "COALESCE(TRY_CAST(NULLIF('" ~ (var('run_ts_utc', '') | replace("'", "''")) ~ "', '') AS TIMESTAMP WITH TIME ZONE), current_timestamp)" %}

SELECT
    CAST('raw_open_meteo_hourly' AS VARCHAR) AS source_table,
    _batch_id,
    bronze_row_number,
    rule_failed,
    raw_payload_json,
    _raw_payload_hash,
    _ingestion_ts_utc,
    CAST({{ run_ts_expr }} AS TIMESTAMP WITH TIME ZONE) AS quarantined_ts_utc
FROM {{ ref('stg_weather_hourly') }}
WHERE rule_failed IS NOT NULL

UNION ALL

SELECT
    CAST('raw_tfnsw_train_trip_updates' AS VARCHAR) AS source_table,
    _batch_id,
    bronze_row_number,
    rule_failed,
    raw_payload_json,
    _raw_payload_hash,
    _ingestion_ts_utc,
    CAST({{ run_ts_expr }} AS TIMESTAMP WITH TIME ZONE) AS quarantined_ts_utc
FROM {{ ref('stg_train_delays') }}
WHERE rule_failed IS NOT NULL

UNION ALL

SELECT
    CAST('raw_tfnsw_traffic_hazards' AS VARCHAR) AS source_table,
    _batch_id,
    bronze_row_number,
    rule_failed,
    raw_payload_json,
    _raw_payload_hash,
    _ingestion_ts_utc,
    CAST({{ run_ts_expr }} AS TIMESTAMP WITH TIME ZONE) AS quarantined_ts_utc
FROM {{ ref('stg_traffic_hazards') }}
WHERE rule_failed IS NOT NULL
