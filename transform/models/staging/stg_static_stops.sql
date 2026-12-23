{# Distinct stop_id reference set across all raw_tfnsw_static_stops batches of any date. #}

{% set static_stop_schema = [
    ('stop_id', 'VARCHAR'),
    ('stop_name', 'VARCHAR'),
    ('_batch_id', 'VARCHAR'),
] %}

WITH bronze AS (
    {{ read_bronze_source('raw_tfnsw_static_stops', static_stop_schema) }}
)
SELECT DISTINCT
    CAST(stop_id AS VARCHAR) AS stop_id
FROM bronze
WHERE stop_id IS NOT NULL
