{{ config(materialized="table") }}

WITH ruled AS (
    SELECT
        *,
        CASE
            WHEN hazard_id IS NULL OR last_updated_ts_utc IS NULL
                THEN 'HAZARD_NULL_KEY'
            WHEN latitude IS NULL
                OR longitude IS NULL
                OR {{ out_of_bounds("latitude", var("sydney_latitude")) }}
                OR {{ out_of_bounds("longitude", var("sydney_longitude")) }}
                THEN 'INVALID_SYDNEY_COORDS'
        END AS first_rule_failed
    FROM {{ ref("stg_traffic_hazards") }}
)

{{ with_duplicate_rule("ruled", ["hazard_id", "last_updated_ts_utc"], "HAZARD_DUPLICATE_IN_BATCH") }}
