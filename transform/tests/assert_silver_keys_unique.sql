{# Assert composite primary/merge key uniqueness across all Silver models and silver_quarantine. #}

SELECT 'silver_weather_hourly' AS table_name, COUNT(*) AS dup_count
FROM {{ ref('silver_weather_hourly') }}
GROUP BY corridor_code, event_ts_utc
HAVING COUNT(*) > 1

UNION ALL

SELECT 'silver_train_delays' AS table_name, COUNT(*) AS dup_count
FROM {{ ref('silver_train_delays') }}
GROUP BY trip_id, stop_id, snapshot_ts_utc
HAVING COUNT(*) > 1

UNION ALL

SELECT 'silver_traffic_hazards' AS table_name, COUNT(*) AS dup_count
FROM {{ ref('silver_traffic_hazards') }}
GROUP BY hazard_id, last_updated_ts_utc
HAVING COUNT(*) > 1

UNION ALL

SELECT 'silver_quarantine' AS table_name, COUNT(*) AS dup_count
FROM {{ ref('silver_quarantine') }}
GROUP BY source_table, _batch_id, bronze_row_number
HAVING COUNT(*) > 1
