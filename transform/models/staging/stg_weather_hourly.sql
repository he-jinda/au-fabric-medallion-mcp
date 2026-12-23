{# Staging & validation for raw_open_meteo_hourly per src/quality/contracts.py WEATHER_RULES. #}

{% set weather_schema = [
    ('corridor_code', 'VARCHAR'),
    ('latitude', 'DOUBLE'),
    ('longitude', 'DOUBLE'),
    ('event_ts_utc', 'TIMESTAMP WITH TIME ZONE'),
    ('event_ts_sydney', 'VARCHAR'),
    ('temperature_2m', 'DOUBLE'),
    ('relative_humidity_2m', 'DOUBLE'),
    ('precipitation', 'DOUBLE'),
    ('wind_speed_10m', 'DOUBLE'),
    ('weather_code', 'BIGINT'),
    ('api_mode', 'VARCHAR'),
    ('_source_system', 'VARCHAR'),
    ('_ingestion_ts_utc', 'TIMESTAMP WITH TIME ZONE'),
    ('_batch_id', 'VARCHAR'),
    ('_raw_payload_hash', 'VARCHAR'),
] %}

WITH bronze AS (
    {{ read_bronze_source('raw_open_meteo_hourly', weather_schema) }}
),
typed AS (
    SELECT
        CAST(corridor_code AS VARCHAR) AS corridor_code,
        CAST(event_ts_utc AS TIMESTAMP WITH TIME ZONE) AS event_ts_utc,
        COALESCE(
            CAST(event_ts_sydney AS VARCHAR),
            {{ format_sydney_iso('CAST(event_ts_utc AS TIMESTAMP WITH TIME ZONE)') }}
        ) AS event_ts_sydney,
        CAST(temperature_2m AS DOUBLE) AS temperature_2m,
        CAST(relative_humidity_2m AS DOUBLE) AS relative_humidity_2m,
        CAST(precipitation AS DOUBLE) AS precipitation,
        CAST(wind_speed_10m AS DOUBLE) AS wind_speed_10m,
        CAST(weather_code AS BIGINT) AS weather_code,
        CAST(api_mode AS VARCHAR) AS api_mode,
        CAST(
            CAST(event_ts_utc AS TIMESTAMP WITH TIME ZONE)
            > CAST(_ingestion_ts_utc AS TIMESTAMP WITH TIME ZONE)
            AS BOOLEAN
        ) AS is_forecast,
        CAST(_source_system AS VARCHAR) AS _source_system,
        CAST(_ingestion_ts_utc AS TIMESTAMP WITH TIME ZONE) AS _ingestion_ts_utc,
        CAST(_batch_id AS VARCHAR) AS _batch_id,
        CAST(_raw_payload_hash AS VARCHAR) AS _raw_payload_hash,
        _bronze_row_number,
        _raw_payload_json,
        _source_file
    FROM bronze
),
base_checked AS (
    SELECT
        *,
        CASE
            WHEN corridor_code IS NULL OR event_ts_utc IS NULL
                THEN 'WEATHER_NULL_KEY'
            WHEN temperature_2m IS NOT NULL
                AND (isnan(temperature_2m) OR temperature_2m < -15.0 OR temperature_2m > 55.0)
                THEN 'TEMP_OUT_OF_BOUNDS'
            WHEN relative_humidity_2m IS NOT NULL
                AND (isnan(relative_humidity_2m) OR relative_humidity_2m < 0.0 OR relative_humidity_2m > 100.0)
                THEN 'HUMIDITY_OUT_OF_BOUNDS'
            WHEN precipitation IS NOT NULL
                AND (isnan(precipitation) OR precipitation < 0.0)
                THEN 'NEGATIVE_PRECIPITATION'
            ELSE NULL
        END AS base_rule_failed
    FROM typed
),
dedup_ranked AS (
    SELECT
        *,
        CASE
            WHEN base_rule_failed IS NULL THEN
                ROW_NUMBER() OVER (
                    PARTITION BY _batch_id, corridor_code, event_ts_utc, (base_rule_failed IS NULL)
                    ORDER BY _bronze_row_number DESC, _source_file DESC
                )
            ELSE NULL
        END AS _in_batch_rn
    FROM base_checked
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
    _raw_payload_hash,
    _bronze_row_number AS bronze_row_number,
    _raw_payload_json AS raw_payload_json,
    COALESCE(
        base_rule_failed,
        CASE WHEN _in_batch_rn > 1 THEN 'WEATHER_DUPLICATE_IN_BATCH' ELSE NULL END
    ) AS rule_failed
FROM dedup_ranked
