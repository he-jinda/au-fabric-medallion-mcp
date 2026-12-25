-- One row per half hour, because the commute bands change at 09:30 and 16:30.
SELECT
    time_key,
    time_key // 2 AS hour_of_day,
    printf('%02d:00', time_key // 2) AS hour_label,
    printf('%02d:%02d', time_key // 2, time_key % 2 * 30) AS half_hour_label,
    CASE
        {%- for band in var("gold").commute_bands %}
        WHEN time_key BETWEEN {{ band.first_time_key }} AND {{ band.last_time_key }} THEN {{ sql_string(band.name) }}
        {%- endfor %}
        ELSE {{ sql_string(var("gold").off_peak) }}
    END AS commute_band,
    CASE
        {%- for band in var("gold").commute_bands %}
        WHEN time_key BETWEEN {{ band.first_time_key }} AND {{ band.last_time_key }} THEN {{ loop.index }}
        {%- endfor %}
        ELSE {{ var("gold").commute_bands | length + 1 }}
    END AS commute_band_sort
FROM (SELECT unnest(generate_series(0, 47)) AS time_key)
