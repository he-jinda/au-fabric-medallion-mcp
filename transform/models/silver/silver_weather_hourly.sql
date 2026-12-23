{# Accepted Open-Meteo hourly weather rows, deduplicated across batches by latest
   _ingestion_ts_utc (ties broken by greatest _batch_id). #}

WITH ranked AS (
    SELECT
        corridor_code,
        event_ts_utc,
        event_ts_sydney,
        temperature_2m,
        relative_humidity_2m,
        precipitation,
        wind_speed_10m,
        weather_code,
        api_mode,
        is_forecast,
        _source_system,
        _ingestion_ts_utc,
        _batch_id,
        _raw_payload_hash,
        ROW_NUMBER() OVER (
            PARTITION BY corridor_code, event_ts_utc
            ORDER BY _ingestion_ts_utc DESC, _batch_id DESC
        ) AS _cross_batch_rn
    FROM {{ ref('stg_weather_hourly') }}
    WHERE rule_failed IS NULL
)
SELECT
    corridor_code,
    event_ts_utc,
    event_ts_sydney,
    temperature_2m,
    relative_humidity_2m,
    precipitation,
    wind_speed_10m,
    weather_code,
    api_mode,
    is_forecast,
    _source_system,
    _ingestion_ts_utc,
    _batch_id,
    _raw_payload_hash
FROM ranked
WHERE _cross_batch_rn = 1
