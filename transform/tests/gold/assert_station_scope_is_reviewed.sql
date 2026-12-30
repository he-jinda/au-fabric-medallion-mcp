-- The first capture of a station decides whether it gets a weather corridor
-- (ADR-002 section 2.2). When a later timetable disagrees for a station inside the
-- distance limit, a person must look at it before the tables are written: the
-- network may really have changed. After the decision, add the station to
-- REVIEWED_STATION_SCOPE in src/quality/contracts.py.
-- The failing rows are stored, so that the Gold writer can name the stations.
{{ config(store_failures=true, schema="review", alias="station_scope") }}
SELECT
    station_id,
    COALESCE(MIN(stop_name) FILTER (WHERE stop_id = station_id), MIN(stop_name)) AS station_name,
    MIN(captured_ts_utc) AS first_capture_that_differs,
    ANY_VALUE(is_sydney_trains_tline) AS counts_as_sydney_trains,
    MIN(distance_to_corridor_km) AS distance_to_corridor_km
FROM {{ ref("stg_station_captures") }}
WHERE has_tline_in_capture <> is_sydney_trains_tline
    AND distance_to_corridor_km <= {{ var("gold").max_corridor_distance_km }}
{%- if var("gold").reviewed_station_scope %}
    AND station_id NOT IN ({{ sql_strings(var("gold").reviewed_station_scope) }})
{%- endif %}
GROUP BY station_id
