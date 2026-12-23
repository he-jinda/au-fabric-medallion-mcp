{% set validated_models = {
    "raw_open_meteo_hourly": ref("stg_weather_hourly_validated"),
    "raw_tfnsw_train_trip_updates": ref("stg_train_trip_updates_validated"),
    "raw_tfnsw_traffic_hazards": ref("stg_traffic_hazards_validated"),
} %}
{% for source_table, validated in validated_models.items() %}
SELECT
    '{{ source_table }}' AS source_table,
    _batch_id,
    bronze_row_number,
    rule_failed,
    raw_payload_json,
    _raw_payload_hash,
    _ingestion_ts_utc,
    CAST('{{ run_started_at.isoformat() }}' AS TIMESTAMP WITH TIME ZONE) AS quarantined_ts_utc
FROM {{ validated }}
WHERE rule_failed IS NOT NULL
{{ "UNION ALL" if not loop.last }}
{% endfor %}
