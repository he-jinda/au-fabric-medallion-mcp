-- was_captured is true exactly in the hours of a hazards run that did not fail.
SELECT hazards.hazard_id, hazards.event_ts_utc
FROM {{ ref("fact_traffic_hazards") }} AS hazards
WHERE hazards.was_captured <> EXISTS (
    SELECT 1
    FROM {{ source("gold_input", "audit_pipeline_runs") }} AS runs
    WHERE runs.source_table = 'raw_tfnsw_traffic_hazards'
        AND runs.ingestion_status <> 'FAILED'
        AND contains(runs._batch_id, strftime(hazards.event_ts_utc, '_%Y%m%dT%H'))
)
