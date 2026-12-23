{{ bronze_rows("raw_open_meteo_hourly", {
    "corridor_code": "VARCHAR",
    "event_ts_utc": "TIMESTAMP WITH TIME ZONE",
    "temperature_2m": "DOUBLE",
    "relative_humidity_2m": "DOUBLE",
    "precipitation": "DOUBLE",
    "wind_speed_10m": "DOUBLE",
    "weather_code": "BIGINT",
    "api_mode": "VARCHAR",
    "_source_system": "VARCHAR",
    "_ingestion_ts_utc": "TIMESTAMP WITH TIME ZONE",
    "_batch_id": "VARCHAR",
    "_raw_payload_hash": "VARCHAR",
}) }}
