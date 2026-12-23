-- Per source: distinct accepted merge keys == Silver rows.
{% set sources = [
    (ref("silver_weather_hourly"), ref("stg_weather_hourly_validated"), "corridor_code, event_ts_utc"),
    (ref("silver_train_delays"), ref("stg_train_trip_updates_validated"), "trip_id, stop_id, snapshot_ts_utc"),
    (ref("silver_traffic_hazards"), ref("stg_traffic_hazards_validated"), "hazard_id, last_updated_ts_utc"),
] %}
{% for silver, validated, merge_key in sources %}
SELECT '{{ silver.identifier }}' AS silver_table, accepted_keys, silver_rows
FROM
    (
        SELECT COUNT(*) AS accepted_keys
        FROM (SELECT DISTINCT {{ merge_key }} FROM {{ validated }} WHERE rule_failed IS NULL)
    ),
    (SELECT COUNT(*) AS silver_rows FROM {{ silver }})
WHERE accepted_keys <> silver_rows
{{ "UNION ALL" if not loop.last }}
{% endfor %}
