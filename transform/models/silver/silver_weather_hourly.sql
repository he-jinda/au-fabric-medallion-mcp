SELECT
    corridor_code,
    event_ts_utc,
    {{ sydney_iso("event_ts_utc") }} AS event_ts_sydney,
    temperature_2m,
    relative_humidity_2m,
    precipitation,
    wind_speed_10m,
    weather_code,
    api_mode,
    event_ts_utc > _ingestion_ts_utc AS is_forecast,
    _source_system,
    _ingestion_ts_utc,
    _batch_id,
    _raw_payload_hash
FROM ({{ latest_accepted(ref("stg_weather_hourly_validated"), ["corridor_code", "event_ts_utc"]) }})
