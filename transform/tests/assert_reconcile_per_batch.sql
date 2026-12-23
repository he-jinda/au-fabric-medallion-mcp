{# Singular reconciliation test (ADR-003):
   1. Per-batch: bronze_rows == rows_offered_to_merge + rows_quarantined
      (counted independently from Bronze Parquet vs staging accepted vs silver_quarantine).
   2. Per-source table level: distinct accepted merge keys == silver_rows. #}

WITH bronze_counts AS (
    SELECT CAST('raw_open_meteo_hourly' AS VARCHAR) AS source_table, _batch_id, bronze_rows
    FROM ({{ count_bronze_rows_by_batch('raw_open_meteo_hourly') }})
    UNION ALL
    SELECT CAST('raw_tfnsw_train_trip_updates' AS VARCHAR) AS source_table, _batch_id, bronze_rows
    FROM ({{ count_bronze_rows_by_batch('raw_tfnsw_train_trip_updates') }})
    UNION ALL
    SELECT CAST('raw_tfnsw_traffic_hazards' AS VARCHAR) AS source_table, _batch_id, bronze_rows
    FROM ({{ count_bronze_rows_by_batch('raw_tfnsw_traffic_hazards') }})
),
offered_counts AS (
    SELECT CAST('raw_open_meteo_hourly' AS VARCHAR) AS source_table, _batch_id, COUNT(*) AS offered_rows
    FROM {{ ref('stg_weather_hourly') }}
    WHERE rule_failed IS NULL
    GROUP BY _batch_id
    UNION ALL
    SELECT CAST('raw_tfnsw_train_trip_updates' AS VARCHAR) AS source_table, _batch_id, COUNT(*) AS offered_rows
    FROM {{ ref('stg_train_delays') }}
    WHERE rule_failed IS NULL
    GROUP BY _batch_id
    UNION ALL
    SELECT CAST('raw_tfnsw_traffic_hazards' AS VARCHAR) AS source_table, _batch_id, COUNT(*) AS offered_rows
    FROM {{ ref('stg_traffic_hazards') }}
    WHERE rule_failed IS NULL
    GROUP BY _batch_id
),
quarantine_counts AS (
    SELECT source_table, _batch_id, COUNT(*) AS quarantined_rows
    FROM {{ ref('silver_quarantine') }}
    GROUP BY source_table, _batch_id
),
all_batches AS (
    SELECT source_table, _batch_id FROM bronze_counts
    UNION
    SELECT source_table, _batch_id FROM offered_counts
    UNION
    SELECT source_table, _batch_id FROM quarantine_counts
),
per_batch_failures AS (
    SELECT
        ab.source_table,
        ab._batch_id,
        COALESCE(b.bronze_rows, 0) AS bronze_rows,
        COALESCE(o.offered_rows, 0) AS offered_rows,
        COALESCE(q.quarantined_rows, 0) AS quarantined_rows,
        'batch_reconciliation_mismatch' AS failure_reason
    FROM all_batches AS ab
    LEFT JOIN bronze_counts AS b
        ON ab.source_table = b.source_table AND ab._batch_id = b._batch_id
    LEFT JOIN offered_counts AS o
        ON ab.source_table = o.source_table AND ab._batch_id = o._batch_id
    LEFT JOIN quarantine_counts AS q
        ON ab.source_table = q.source_table AND ab._batch_id = q._batch_id
    WHERE COALESCE(b.bronze_rows, 0) <> COALESCE(o.offered_rows, 0) + COALESCE(q.quarantined_rows, 0)
),
silver_key_checks AS (
    SELECT
        'raw_open_meteo_hourly' AS source_table,
        (SELECT COUNT(DISTINCT (corridor_code, event_ts_utc)) FROM {{ ref('stg_weather_hourly') }} WHERE rule_failed IS NULL) AS distinct_keys,
        (SELECT COUNT(*) FROM {{ ref('silver_weather_hourly') }}) AS silver_rows
    UNION ALL
    SELECT
        'raw_tfnsw_train_trip_updates' AS source_table,
        (SELECT COUNT(DISTINCT (trip_id, stop_id, snapshot_ts_utc)) FROM {{ ref('stg_train_delays') }} WHERE rule_failed IS NULL) AS distinct_keys,
        (SELECT COUNT(*) FROM {{ ref('silver_train_delays') }}) AS silver_rows
    UNION ALL
    SELECT
        'raw_tfnsw_traffic_hazards' AS source_table,
        (SELECT COUNT(DISTINCT (hazard_id, last_updated_ts_utc)) FROM {{ ref('stg_traffic_hazards') }} WHERE rule_failed IS NULL) AS distinct_keys,
        (SELECT COUNT(*) FROM {{ ref('silver_traffic_hazards') }}) AS silver_rows
),
silver_key_failures AS (
    SELECT
        source_table,
        CAST(NULL AS VARCHAR) AS _batch_id,
        distinct_keys AS bronze_rows,
        silver_rows AS offered_rows,
        CAST(0 AS BIGINT) AS quarantined_rows,
        'silver_distinct_key_mismatch' AS failure_reason
    FROM silver_key_checks
    WHERE distinct_keys <> silver_rows
)
SELECT * FROM per_batch_failures
UNION ALL
SELECT * FROM silver_key_failures
