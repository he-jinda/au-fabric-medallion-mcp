-- One row per version of a stop. A version ends when a tracked column changes or
-- when the stop is missing from a capture (src/quality/contracts.py).
{%- set tracked %}{
    {%- for column in var("gold").station_tracked_columns %}'{{ column }}': stops.{{ column }}{{ ", " if not loop.last }}{% endfor -%}
}{% endset %}
WITH captures AS (
    SELECT
        captured_ts_utc,
        LAG(captured_ts_utc) OVER (ORDER BY captured_ts_utc) AS previous_ts_utc,
        LEAD(captured_ts_utc) OVER (ORDER BY captured_ts_utc) AS next_ts_utc
    FROM (SELECT DISTINCT captured_ts_utc FROM {{ ref("stg_station_captures") }})
),

compared AS (
    SELECT
        stops.*,
        captures.next_ts_utc,
        LAG(stops.captured_ts_utc) OVER history IS NULL
            OR LAG(stops.captured_ts_utc) OVER history <> captures.previous_ts_utc
            -- NULL-safe, column by column: ('X', NULL) is not (NULL, 'X').
            OR LAG({{ tracked }}) OVER history IS DISTINCT FROM {{ tracked }}
            AS starts_version
    FROM {{ ref("stg_station_captures") }} AS stops
    INNER JOIN captures USING (captured_ts_utc)
    WINDOW history AS (PARTITION BY stops.stop_id ORDER BY stops.captured_ts_utc)
),

numbered AS (
    SELECT
        *,
        COUNT(*) FILTER (WHERE starts_version) OVER (
            PARTITION BY stop_id ORDER BY captured_ts_utc
            ROWS UNBOUNDED PRECEDING
        ) AS version_number
    FROM compared
),

versions AS (
    SELECT
        *,
        MIN(captured_ts_utc) OVER (PARTITION BY stop_id, version_number) AS valid_from_utc
    FROM numbered
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY stop_id, version_number ORDER BY captured_ts_utc DESC
    ) = 1
)

SELECT
    md5(stop_id || '{{ var("gold").station_sk_separator }}' || CAST(epoch_us(valid_from_utc) // 1000 AS VARCHAR)) AS station_sk,
    stop_id,
    stop_name,
    station_id,
    route_line,
    corridor_code,
    lat,
    lon,
    is_sydney_trains_tline,
    distance_to_corridor_km,
    valid_from_utc,
    next_ts_utc AS valid_to_utc,
    next_ts_utc IS NULL AS is_current
FROM versions
