{#- Building blocks shared by the Gold models. -#}

{#- Sydney calendar day of a UTC instant, as the integer YYYYMMDD. -#}
{%- macro date_key(column) -%}
CAST(strftime({{ sydney_time(column) }}, '%Y%m%d') AS BIGINT)
{%- endmacro -%}


{#- Sydney half hour of the day of a UTC instant, from 0 to 47. -#}
{%- macro time_key(column) -%}
hour({{ sydney_time(column) }}) * 2 + minute({{ sydney_time(column) }}) // 30
{%- endmacro -%}


{#- Great-circle distance between two points in degrees (haversine). -#}
{%- macro distance_km(lat_1, lon_1, lat_2, lon_2) -%}
2 * {{ var("gold").earth_radius_km }} * asin(sqrt(
    pow(sin(radians({{ lat_2 }} - {{ lat_1 }}) / 2), 2)
    + cos(radians({{ lat_1 }})) * cos(radians({{ lat_2 }}))
        * pow(sin(radians({{ lon_2 }} - {{ lon_1 }}) / 2), 2)
))
{%- endmacro -%}


{#-
  Every row of `relation` with its nearest corridor centre: `nearest_corridor` and
  `distance_km`. `key` identifies a row. A tie goes to the first code.
-#}
{%- macro with_nearest_corridor(relation, key, lat, lon) -%}
SELECT
    located.*,
    corridors.corridor_code AS nearest_corridor,
    {{ distance_km("located." ~ lat, "located." ~ lon, "corridors.lat", "corridors.lon") }} AS distance_km
FROM {{ relation }} AS located
CROSS JOIN {{ source("gold_input", "corridors") }} AS corridors
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY {% for column in key %}located.{{ column }}{{ ", " if not loop.last }}{% endfor %}
    ORDER BY distance_km, corridors.corridor_code
) = 1
{%- endmacro -%}


{#- SQL list of strings, for IN (...). -#}
{%- macro sql_strings(values) -%}
{%- for value in values -%}{{ sql_string(value) }}{{ ", " if not loop.last }}{%- endfor -%}
{%- endmacro -%}
