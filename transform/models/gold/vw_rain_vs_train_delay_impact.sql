-- One flat table for the rain-against-delay pages: trains that count in the
-- on-time rate, in a weather corridor, with observed weather.
SELECT
    trains.trip_id,
    trains.service_date,
    trains.stop_id,
    trains.station_sk,
    stations.station_id,
    stations.stop_name,
    trains.date_key,
    trains.time_key,
    stations.corridor_code,
    trains.line_code,
    trains.service_group,
    trains.trip_schedule_relationship,
    trains.latest_observed_delay_seconds,
    trains.is_delayed_gt_5min,
    trains.prediction_lead_minutes,
    weather.event_ts_utc AS weather_hour_utc,
    weather.temperature_c,
    weather.relative_humidity_pct,
    weather.wind_speed_kmh,
    weather.rain_mm,
    weather.rain_band,
    weather.rain_band_sort,
    times.commute_band,
    times.commute_band_sort,
    dates.is_working_day
FROM {{ ref("fact_train_delays") }} AS trains
INNER JOIN {{ ref("dim_station_scd2") }} AS stations USING (station_sk)
-- The UTC hour, because Sydney clock hours repeat when daylight saving ends.
INNER JOIN {{ ref("fact_weather_hourly") }} AS weather
    ON stations.corridor_code = weather.corridor_code
    AND date_trunc('hour', trains.event_ts_utc) = weather.event_ts_utc
INNER JOIN {{ ref("dim_date") }} AS dates ON trains.date_key = dates.date_key
INNER JOIN {{ ref("dim_time_hour") }} AS times ON trains.time_key = times.time_key
WHERE trains.is_in_on_time_rate
    AND NOT weather.is_forecast
    AND weather.rain_mm IS NOT NULL
