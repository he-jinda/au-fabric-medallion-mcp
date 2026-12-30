-- One row per static GTFS capture and stop, with the corridor of its station
-- (ADR-002 section 2.2). The corridor is decided for the whole station, so all
-- its platforms share it. Whether a station counts as a Sydney Trains station is
-- decided by its first capture: a later timetable cannot move it in or out.
WITH stops AS (
    SELECT
        snapshot_ts_utc AS captured_ts_utc,
        stop_id,
        stop_name,
        COALESCE(NULLIF(parent_station, ''), stop_id) AS station_id,
        -- Half a position, or one that is not a number, is no position.
        CASE WHEN isfinite(latitude) AND isfinite(longitude) THEN latitude END AS lat,
        CASE WHEN isfinite(latitude) AND isfinite(longitude) THEN longitude END AS lon,
        list_filter(string_split(route_lines, ','), lambda label: label <> '') AS lines
    FROM {{ source("gold_input", "static_stops") }}
    WHERE stop_id <> ''
),

in_capture AS (
    SELECT
        captured_ts_utc,
        station_id,
        -- The station's own row, or the average of its stops without one.
        COALESCE(MAX(lat) FILTER (WHERE stop_id = station_id), AVG(lat)) AS station_lat,
        COALESCE(MAX(lon) FILTER (WHERE stop_id = station_id), AVG(lon)) AS station_lon,
        COALESCE(BOOL_OR(
            len(list_filter(lines, lambda line: regexp_full_match(line, '{{ var("gold").suburban_line_pattern }}'))) > 0
        ), false) AS has_tline_in_capture
    FROM stops
    GROUP BY captured_ts_utc, station_id
),

stations AS (
    SELECT
        *,
        FIRST_VALUE(has_tline_in_capture) OVER (
            PARTITION BY station_id ORDER BY captured_ts_utc
        ) AS is_sydney_trains_tline
    FROM in_capture
),

nearest AS (
    {{ with_nearest_corridor("stations", ["captured_ts_utc", "station_id"], "station_lat", "station_lon") }}
)

SELECT
    stops.captured_ts_utc,
    stops.stop_id,
    stops.stop_name,
    stops.station_id,
    -- First suburban line in alphabetical order, then first other passenger line.
    COALESCE(
        list_min(list_filter(stops.lines, lambda line: regexp_full_match(line, '{{ var("gold").suburban_line_pattern }}'))),
        list_min(list_filter(stops.lines, lambda line: line NOT IN ({{ sql_strings(var("gold").non_passenger_labels) }})))
    ) AS route_line,
    CASE
        WHEN nearest.is_sydney_trains_tline
            AND nearest.distance_km <= {{ var("gold").max_corridor_distance_km }}
            THEN nearest.nearest_corridor
        ELSE {{ sql_string(var("gold").outside_corridor_code) }}
    END AS corridor_code,
    stops.lat,
    stops.lon,
    nearest.is_sydney_trains_tline,
    -- Only for assert_station_scope_is_reviewed.
    nearest.has_tline_in_capture,
    nearest.distance_km AS distance_to_corridor_km
FROM stops
INNER JOIN nearest USING (captured_ts_utc, station_id)
