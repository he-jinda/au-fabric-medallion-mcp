-- One row per hazard and hour, from its creation or the first capture (whichever
-- is later) to the last capture that shows it.
WITH captures AS (
    SELECT DISTINCT
        strptime(regexp_extract(_batch_id, '_(\d{8}T\d{6})Z_', 1), '%Y%m%dT%H%M%S') AT TIME ZONE 'UTC' AS captured_ts_utc
    FROM {{ source("gold_input", "audit_pipeline_runs") }}
    WHERE source_table = 'raw_tfnsw_traffic_hazards'
        AND ingestion_status <> 'FAILED'
),

periods AS (
    SELECT
        hazard_id,
        MIN(created_ts_utc) AS created_ts_utc,
        MIN(last_updated_ts_utc) AS first_updated_ts_utc,
        MAX(_ingestion_ts_utc) AS last_seen_ts_utc
    FROM {{ source("gold_input", "silver_traffic_hazards") }}
    GROUP BY hazard_id
),

hours AS (
    SELECT
        *,
        unnest(generate_series(
            LEAST(
                date_trunc('hour', GREATEST(
                    CASE
                        WHEN created_ts_utc <= last_seen_ts_utc THEN created_ts_utc
                        ELSE first_updated_ts_utc
                    END,
                    (SELECT MIN(captured_ts_utc) FROM captures)
                )),
                date_trunc('hour', last_seen_ts_utc)
            ),
            date_trunc('hour', last_seen_ts_utc),
            INTERVAL 1 HOUR
        )) AS event_ts_utc
    FROM periods
),

latest AS (
    SELECT hazard_id, main_category, road_name, suburb, is_major, latitude, longitude
    FROM {{ source("gold_input", "silver_traffic_hazards") }}
    QUALIFY ROW_NUMBER() OVER (PARTITION BY hazard_id ORDER BY last_updated_ts_utc DESC) = 1
),

located AS (
    {{ with_nearest_corridor("latest", ["hazard_id"], "latitude", "longitude") }}
)

SELECT
    hours.hazard_id,
    hours.event_ts_utc,
    {{ date_key("hours.event_ts_utc") }} AS date_key,
    {{ time_key("hours.event_ts_utc") }} AS time_key,
    CASE
        WHEN located.distance_km <= {{ var("gold").max_corridor_distance_km }} THEN located.nearest_corridor
        ELSE {{ sql_string(var("gold").outside_corridor_code) }}
    END AS corridor_code,
    located.main_category,
    located.road_name,
    located.suburb,
    located.is_major,
    located.latitude,
    located.longitude,
    hours.created_ts_utc,
    hours.last_seen_ts_utc,
    COALESCE(date_trunc('hour', hours.created_ts_utc) = hours.event_ts_utc, false) AS is_first_hour,
    hours.event_ts_utc IN (SELECT date_trunc('hour', captured_ts_utc) FROM captures) AS was_captured
FROM hours
INNER JOIN located USING (hazard_id)
