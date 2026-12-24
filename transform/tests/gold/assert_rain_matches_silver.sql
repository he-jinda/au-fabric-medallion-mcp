-- Rain only moves by one hour. The first hour after a gap has no earlier row.
WITH silver AS (
    SELECT
        ended.corridor_code,
        SUM(CAST(ended.precipitation AS DECIMAL(18, 6))) AS silver_rain
    FROM {{ source("gold_input", "silver_weather_hourly") }} AS ended
    SEMI JOIN {{ source("gold_input", "silver_weather_hourly") }} AS started
        ON started.corridor_code = ended.corridor_code
        AND started.event_ts_utc = ended.event_ts_utc - INTERVAL 1 HOUR
    GROUP BY ended.corridor_code
),

gold AS (
    SELECT corridor_code, SUM(CAST(rain_mm AS DECIMAL(18, 6))) AS gold_rain
    FROM {{ ref("fact_weather_hourly") }}
    GROUP BY corridor_code
)

SELECT *
FROM silver
FULL OUTER JOIN gold USING (corridor_code)
WHERE COALESCE(silver_rain, 0) <> COALESCE(gold_rain, 0)
