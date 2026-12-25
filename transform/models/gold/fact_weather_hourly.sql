-- One row per corridor and hour, described by the start of the hour. Open-Meteo
-- labels rain with the end of its hour, so it comes from the row one hour later
-- (ADR-002 section 2.3). LEAD() would take a later hour when one is missing.
SELECT
    started.corridor_code,
    started.event_ts_utc,
    {{ date_key("started.event_ts_utc") }} AS date_key,
    {{ time_key("started.event_ts_utc") }} AS time_key,
    started.temperature_2m AS temperature_c,
    started.relative_humidity_2m AS relative_humidity_pct,
    started.wind_speed_10m AS wind_speed_kmh,
    ended.precipitation AS rain_mm,
    CASE
        WHEN ended.precipitation IS NULL THEN NULL
        WHEN ended.precipitation = 0 THEN 'NONE'
        WHEN ended.precipitation < {{ var("gold").moderate_rain_mm }} THEN 'LIGHT'
        ELSE 'MODERATE_PLUS'
    END AS rain_band,
    list_position(['NONE', 'LIGHT', 'MODERATE_PLUS'], rain_band) AS rain_band_sort,
    started.is_forecast OR COALESCE(ended.is_forecast, false) AS is_forecast
FROM {{ source("gold_input", "silver_weather_hourly") }} AS started
LEFT JOIN {{ source("gold_input", "silver_weather_hourly") }} AS ended
    ON started.corridor_code = ended.corridor_code
    AND ended.event_ts_utc = started.event_ts_utc + INTERVAL 1 HOUR
