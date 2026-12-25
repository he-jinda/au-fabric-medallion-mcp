-- fact_train_delays = view rows + rows left out, each with its first reason.
WITH reasons AS (
    SELECT
        trains.trip_id,
        trains.service_date,
        trains.stop_id,
        CASE
            WHEN trains.latest_observed_delay_seconds IS NULL THEN 'no delay'
            WHEN trains.service_group = 'NON_PASSENGER' THEN 'not a passenger train'
            WHEN stations.corridor_code = {{ sql_string(var("gold").outside_corridor_code) }} THEN 'outside'
            WHEN trains.prediction_lead_minutes > {{ var("gold").max_prediction_lead_minutes }} THEN 'too early'
            WHEN weather.event_ts_utc IS NULL
                OR trains.event_ts_utc >= weather.event_ts_utc + INTERVAL 1 HOUR THEN 'no weather'
            WHEN weather.is_forecast THEN 'forecast'
            WHEN weather.rain_mm IS NULL THEN 'no rain value'
        END AS reason
    FROM {{ ref("fact_train_delays") }} AS trains
    LEFT JOIN {{ ref("dim_station_scd2") }} AS stations USING (station_sk)
    -- The last weather hour that started before the train, however old it is.
    ASOF LEFT JOIN {{ ref("fact_weather_hourly") }} AS weather
        ON stations.corridor_code = weather.corridor_code
        AND trains.event_ts_utc >= weather.event_ts_utc
)

SELECT *
FROM (SELECT * FROM reasons WHERE reason IS NULL) AS kept
FULL OUTER JOIN (SELECT trip_id, service_date, stop_id, true AS in_view FROM {{ ref("vw_rain_vs_train_delay_impact") }}) AS impact
    USING (trip_id, service_date, stop_id)
WHERE kept.trip_id IS NULL OR impact.in_view IS NULL
