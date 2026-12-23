{#- Building blocks shared by the validation and Silver models. -#}

{#-
  True when the value is outside the inclusive bounds, NULL for a NULL value.
  DuckDB sorts NaN above every number, so NaN needs its own test when there is
  no upper bound.
-#}
{%- macro out_of_bounds(column, bounds) -%}
(
    {%- if bounds.lower is not none %}{{ column }} < CAST({{ bounds.lower }} AS DOUBLE) OR {% endif -%}
    {%- if bounds.upper is not none %}{{ column }} > CAST({{ bounds.upper }} AS DOUBLE) OR {% endif -%}
    isnan(CAST({{ column }} AS DOUBLE)))
{%- endmacro -%}


{#-
  Adds the duplicate rule, then reports the one reason per row as `rule_failed`.
  `relation` must have `first_rule_failed`. Only rows that passed every earlier
  rule are ranked, and the one furthest down the Bronze file is kept.
-#}
{%- macro with_duplicate_rule(relation, merge_key, duplicate_rule) -%}
SELECT
    * EXCLUDE (first_rule_failed, raw_payload_json, copy_rank),
    COALESCE(
        first_rule_failed,
        CASE WHEN copy_rank > 1 THEN {{ sql_string(duplicate_rule) }} END
    ) AS rule_failed,
    -- Only rejected rows need their payload, and it is large.
    CASE
        WHEN first_rule_failed IS NOT NULL OR copy_rank > 1 THEN raw_payload_json
    END AS raw_payload_json
FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY first_rule_failed IS NULL, _batch_id, {{ merge_key | join(", ") }}
            ORDER BY bronze_row_number DESC
        ) AS copy_rank
    FROM {{ relation }}
)
{%- endmacro -%}


{#- Accepted rows, one per merge key: the latest ingestion wins across batches. -#}
{%- macro latest_accepted(relation, merge_key) -%}
SELECT *
FROM {{ relation }}
WHERE rule_failed IS NULL
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY {{ merge_key | join(", ") }}
    ORDER BY _ingestion_ts_utc DESC, _batch_id DESC
) = 1
{%- endmacro -%}


{#- Sydney wall-clock time of a UTC instant (naive, so never written to Delta). -#}
{%- macro sydney_time(column) -%}
({{ column }} AT TIME ZONE {{ sql_string(var("reporting_timezone")) }})
{%- endmacro -%}


{#-
  ISO 8601 Sydney time with its UTC offset, in the format the extractors write.
  The offset keeps the two passes through 02:00-02:59 in April apart.
-#}
{%- macro sydney_iso(column) -%}
{%- set offset_minutes = "date_diff('minute', " ~ column ~ " AT TIME ZONE 'UTC', " ~ sydney_time(column) ~ ")" -%}
strftime({{ sydney_time(column) }}, '%Y-%m-%dT%H:%M:%S')
    || CASE
        WHEN date_part('microseconds', {{ column }}) % 1000000 = 0 THEN ''
        ELSE strftime({{ sydney_time(column) }}, '.%f')
    END
    || printf('+%02d:%02d', {{ offset_minutes }} // 60, {{ offset_minutes }} % 60)
{%- endmacro -%}
