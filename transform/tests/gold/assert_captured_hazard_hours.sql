-- was_captured is true exactly in the hours of a hazards run that did not fail.
SELECT hazards.hazard_id, hazards.event_ts_utc
FROM {{ ref("fact_traffic_hazards") }} AS hazards
WHERE hazards.was_captured IS DISTINCT FROM (
    strftime(hazards.event_ts_utc, '%Y%m%dT%H') IN (
        SELECT regexp_extract(_batch_id, '_(\d{8}T\d{2})', 1)
        FROM {{ source("gold_input", "audit_pipeline_runs") }}
        WHERE source_table = 'raw_tfnsw_traffic_hazards' AND ingestion_status <> 'FAILED'
    )
)
