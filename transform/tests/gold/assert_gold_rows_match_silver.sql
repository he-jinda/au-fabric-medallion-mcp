-- Every Silver row is counted once in Gold, and no Gold row has another origin.
WITH counts AS (
    SELECT
        'train stops' AS what,
        (SELECT COUNT(*) FROM {{ ref("fact_train_delays") }}) AS gold_rows,
        (
            SELECT COUNT(*)
            FROM (SELECT DISTINCT trip_id, service_date, stop_id FROM {{ source("gold_input", "silver_train_delays") }})
        ) AS expected_rows
    UNION ALL
    SELECT
        'train snapshots',
        (SELECT COALESCE(SUM(snapshot_count), 0) FROM {{ ref("fact_train_delays") }}),
        (SELECT COUNT(*) FROM {{ source("gold_input", "silver_train_delays") }})
    UNION ALL
    SELECT
        'weather hours',
        (SELECT COUNT(*) FROM {{ ref("fact_weather_hourly") }}),
        (SELECT COUNT(*) FROM {{ source("gold_input", "silver_weather_hourly") }})
    UNION ALL
    SELECT
        'hazards',
        (SELECT COUNT(DISTINCT hazard_id) FROM {{ ref("fact_traffic_hazards") }}),
        (SELECT COUNT(DISTINCT hazard_id) FROM {{ source("gold_input", "silver_traffic_hazards") }})
    UNION ALL
    SELECT
        'current stops',
        (SELECT COUNT(*) FROM {{ ref("dim_station_scd2") }} WHERE is_current),
        (
            SELECT COUNT(*)
            FROM {{ source("gold_input", "static_stops") }}
            WHERE stop_id <> ''
                AND snapshot_ts_utc = (SELECT MAX(snapshot_ts_utc) FROM {{ source("gold_input", "static_stops") }})
        )
)

SELECT * FROM counts WHERE gold_rows <> expected_rows
