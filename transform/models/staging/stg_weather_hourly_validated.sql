{{ config(materialized="table") }}

WITH ruled AS (
    SELECT
        *,
        CASE
            WHEN corridor_code IS NULL OR event_ts_utc IS NULL
                THEN 'WEATHER_NULL_KEY'
            WHEN {{ out_of_bounds("temperature_2m", var("temperature_c")) }}
                THEN 'TEMP_OUT_OF_BOUNDS'
            WHEN {{ out_of_bounds("relative_humidity_2m", var("humidity_pct")) }}
                THEN 'HUMIDITY_OUT_OF_BOUNDS'
            WHEN {{ out_of_bounds("precipitation", var("precipitation_mm")) }}
                THEN 'NEGATIVE_PRECIPITATION'
        END AS first_rule_failed
    FROM {{ ref("stg_weather_hourly") }}
)

{{ with_duplicate_rule("ruled", ["corridor_code", "event_ts_utc"], "WEATHER_DUPLICATE_IN_BATCH") }}
