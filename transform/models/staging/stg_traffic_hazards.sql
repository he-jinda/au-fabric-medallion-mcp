{# Staging & validation for raw_tfnsw_traffic_hazards per src/quality/contracts.py HAZARD_RULES. #}

{% set hazard_schema = [
    ('hazard_id', 'VARCHAR'),
    ('headline', 'VARCHAR'),
    ('main_category', 'VARCHAR'),
    ('display_name', 'VARCHAR'),
    ('is_major', 'BOOLEAN'),
    ('ended', 'BOOLEAN'),
    ('road_name', 'VARCHAR'),
    ('suburb', 'VARCHAR'),
    ('region', 'VARCHAR'),
    ('latitude', 'DOUBLE'),
    ('longitude', 'DOUBLE'),
    ('created_ts_utc', 'TIMESTAMP WITH TIME ZONE'),
    ('last_updated_ts_utc', 'TIMESTAMP WITH TIME ZONE'),
    ('event_ts_sydney', 'VARCHAR'),
    ('_source_system', 'VARCHAR'),
    ('_ingestion_ts_utc', 'TIMESTAMP WITH TIME ZONE'),
    ('_batch_id', 'VARCHAR'),
    ('_raw_payload_hash', 'VARCHAR'),
] %}

WITH bronze AS (
    {{ read_bronze_source('raw_tfnsw_traffic_hazards', hazard_schema) }}
),
typed AS (
    SELECT
        CAST(hazard_id AS VARCHAR) AS hazard_id,
        CAST(last_updated_ts_utc AS TIMESTAMP WITH TIME ZONE) AS last_updated_ts_utc,
        COALESCE(
            CAST(event_ts_sydney AS VARCHAR),
            {{ format_sydney_iso('CAST(last_updated_ts_utc AS TIMESTAMP WITH TIME ZONE)') }}
        ) AS event_ts_sydney,
        CAST(created_ts_utc AS TIMESTAMP WITH TIME ZONE) AS created_ts_utc,
        CAST(headline AS VARCHAR) AS headline,
        CAST(main_category AS VARCHAR) AS main_category,
        CAST(display_name AS VARCHAR) AS display_name,
        CAST(is_major AS BOOLEAN) AS is_major,
        CAST(ended AS BOOLEAN) AS ended,
        CAST(road_name AS VARCHAR) AS road_name,
        CAST(suburb AS VARCHAR) AS suburb,
        CAST(region AS VARCHAR) AS region,
        CAST(latitude AS DOUBLE) AS latitude,
        CAST(longitude AS DOUBLE) AS longitude,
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
            WHEN hazard_id IS NULL OR last_updated_ts_utc IS NULL
                THEN 'HAZARD_NULL_KEY'
            WHEN latitude IS NULL
                OR longitude IS NULL
                OR isnan(latitude)
                OR isnan(longitude)
                OR latitude < -34.5
                OR latitude > -33.3
                OR longitude < 150.3
                OR longitude > 151.6
                THEN 'INVALID_SYDNEY_COORDS'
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
                    PARTITION BY _batch_id, hazard_id, last_updated_ts_utc, (base_rule_failed IS NULL)
                    ORDER BY _bronze_row_number DESC, _source_file DESC
                )
            ELSE NULL
        END AS _in_batch_rn
    FROM base_checked
)
SELECT
    hazard_id,
    last_updated_ts_utc,
    event_ts_sydney,
    created_ts_utc,
    headline,
    main_category,
    display_name,
    is_major,
    ended,
    road_name,
    suburb,
    region,
    latitude,
    longitude,
    _source_system,
    _ingestion_ts_utc,
    _batch_id,
    _raw_payload_hash,
    _bronze_row_number AS bronze_row_number,
    _raw_payload_json AS raw_payload_json,
    COALESCE(
        base_rule_failed,
        CASE WHEN _in_batch_rn > 1 THEN 'HAZARD_DUPLICATE_IN_BATCH' ELSE NULL END
    ) AS rule_failed
FROM dedup_ranked
