-- Per batch: Bronze rows == accepted rows + quarantined rows. Bronze is counted
-- from the files again, so a row lost in staging shows up here.
WITH bronze AS (
    {{ bronze_batch_counts("raw_open_meteo_hourly") }}
    UNION ALL
    {{ bronze_batch_counts("raw_tfnsw_train_trip_updates") }}
    UNION ALL
    {{ bronze_batch_counts("raw_tfnsw_traffic_hazards") }}
),

accepted AS (
    SELECT source_table, _batch_id, COUNT(*) AS accepted_rows
    FROM (
        SELECT 'raw_open_meteo_hourly' AS source_table, _batch_id, rule_failed
        FROM {{ ref("stg_weather_hourly_validated") }}
        UNION ALL
        SELECT 'raw_tfnsw_train_trip_updates', _batch_id, rule_failed
        FROM {{ ref("stg_train_trip_updates_validated") }}
        UNION ALL
        SELECT 'raw_tfnsw_traffic_hazards', _batch_id, rule_failed
        FROM {{ ref("stg_traffic_hazards_validated") }}
    )
    WHERE rule_failed IS NULL
    GROUP BY ALL
),

quarantined AS (
    SELECT source_table, _batch_id, COUNT(*) AS quarantined_rows
    FROM {{ ref("silver_quarantine") }}
    GROUP BY ALL
)

SELECT
    source_table,
    _batch_id,
    COALESCE(bronze_rows, 0) AS bronze_rows,
    COALESCE(accepted_rows, 0) AS accepted_rows,
    COALESCE(quarantined_rows, 0) AS quarantined_rows
FROM bronze
FULL OUTER JOIN accepted USING (source_table, _batch_id)
FULL OUTER JOIN quarantined USING (source_table, _batch_id)
WHERE COALESCE(bronze_rows, 0) <> COALESCE(accepted_rows, 0) + COALESCE(quarantined_rows, 0)
