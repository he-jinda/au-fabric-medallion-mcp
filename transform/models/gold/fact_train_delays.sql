-- The last known state of each train at each stop (ADR-002 section 2.3).
WITH updates AS (
    SELECT
        silver.*,
        cancellations.last_cancelled_ts_utc,
        COUNT(*) OVER (PARTITION BY silver.trip_id, silver.service_date, silver.stop_id) AS snapshot_count
    FROM {{ source("gold_input", "silver_train_delays") }} AS silver
    LEFT JOIN {{ ref("stg_trip_cancellations") }} AS cancellations USING (trip_id, service_date)
),

latest AS (
    SELECT
        *,
        stop_schedule_relationship IS NOT DISTINCT FROM 'SKIPPED' AS is_stop_skipped,
        COALESCE(last_cancelled_ts_utc > snapshot_ts_utc, false)
            OR trip_schedule_relationship IS NOT DISTINCT FROM 'CANCELED' AS is_cancelled
    FROM updates
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY trip_id, service_date, stop_id ORDER BY snapshot_ts_utc DESC
    ) = 1
),

-- The feed clears the delay of some trains after they have passed, so the last
-- published delay can be in an earlier snapshot. A cancelled or skipped stop has none.
published AS (
    SELECT trip_id, service_date, stop_id, arrival_delay_seconds, arrival_time_utc, snapshot_ts_utc
    FROM updates
    SEMI JOIN (SELECT * FROM latest WHERE NOT is_stop_skipped AND NOT is_cancelled) AS running
        USING (trip_id, service_date, stop_id)
    WHERE arrival_delay_seconds IS NOT NULL
        AND (last_cancelled_ts_utc IS NULL OR snapshot_ts_utc > last_cancelled_ts_utc)
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY trip_id, service_date, stop_id ORDER BY snapshot_ts_utc DESC
    ) = 1
),

observed AS (
    SELECT
        latest.* EXCLUDE (arrival_time_utc, arrival_delay_seconds),
        COALESCE(latest.arrival_time_utc, published.arrival_time_utc) AS arrival_time_utc,
        published.arrival_delay_seconds AS latest_observed_delay_seconds,
        published.snapshot_ts_utc AS delay_snapshot_ts_utc,
        routes.line_code
    FROM latest
    -- Keys only: with a condition on `latest` here, DuckDB compares every row with
    -- every row.
    LEFT JOIN published USING (trip_id, service_date, stop_id)
    LEFT JOIN {{ source("gold_input", "route_lines") }} AS routes
        ON latest.route_id = routes.route_id
),

classified AS (
    SELECT
        *,
        COALESCE(arrival_time_utc, delay_snapshot_ts_utc, snapshot_ts_utc) AS event_ts_utc,
        (epoch_us(arrival_time_utc) - epoch_us(delay_snapshot_ts_utc)) / 60000000 AS prediction_lead_minutes,
        CASE
            WHEN line_code IN ({{ sql_strings(var("gold").non_passenger_labels) }}) THEN 'NON_PASSENGER'
            WHEN regexp_full_match(line_code, '{{ var("gold").suburban_line_pattern }}') THEN 'SUBURBAN'
            WHEN line_code IS NOT NULL THEN 'INTERCITY'
        END AS service_group
    FROM observed
),

-- The first version also covers trains seen before the first station capture.
stations AS (
    SELECT
        stop_id,
        station_sk,
        CASE
            WHEN LAG(valid_from_utc) OVER (PARTITION BY stop_id ORDER BY valid_from_utc) IS NULL
                THEN CAST('-infinity' AS TIMESTAMPTZ)
            ELSE valid_from_utc
        END AS used_from_utc
    FROM {{ ref("dim_station_scd2") }}
)

SELECT
    trains.trip_id,
    trains.service_date,
    trains.stop_id,
    stations.station_sk,
    {{ date_key("trains.event_ts_utc") }} AS date_key,
    {{ time_key("trains.event_ts_utc") }} AS time_key,
    trains.event_ts_utc,
    trains.route_id,
    trains.line_code,
    trains.service_group,
    trains.trip_schedule_relationship,
    trains.snapshot_ts_utc AS latest_snapshot_ts_utc,
    trains.delay_snapshot_ts_utc,
    trains.arrival_time_utc,
    trains.prediction_lead_minutes,
    trains.latest_observed_delay_seconds,
    trains.latest_observed_delay_seconds > {{ var("gold").late_after_seconds }} AS is_delayed_gt_5min,
    trains.is_stop_skipped,
    trains.is_cancelled,
    trains.latest_observed_delay_seconds IS NOT NULL
        AND trains.service_group <> 'NON_PASSENGER'
        AND COALESCE(trains.prediction_lead_minutes <= {{ var("gold").max_prediction_lead_minutes }}, true)
        AS is_in_on_time_rate,
    trains.snapshot_count
FROM classified AS trains
ASOF LEFT JOIN stations
    ON trains.stop_id = stations.stop_id
    AND trains.snapshot_ts_utc >= stations.used_from_utc
