{# Format a UTC TIMESTAMPTZ as an Australia/Sydney ISO-8601 string (VARCHAR)
   without persisting any naive TIMESTAMP column. #}

{% macro format_sydney_iso(ts_utc_expr) %}
CASE
    WHEN {{ ts_utc_expr }} IS NULL THEN NULL
    ELSE
        strftime({{ ts_utc_expr }} AT TIME ZONE 'Australia/Sydney', '%Y-%m-%dT%H:%M:%S')
        || CASE
            WHEN CAST(extract('microsecond' FROM ({{ ts_utc_expr }} AT TIME ZONE 'Australia/Sydney')) AS BIGINT) % 1000000 <> 0
                THEN '.' || lpad(
                    CAST(CAST(extract('microsecond' FROM ({{ ts_utc_expr }} AT TIME ZONE 'Australia/Sydney')) AS BIGINT) % 1000000 AS VARCHAR),
                    6,
                    '0'
                )
            ELSE ''
        END
        || CASE
            WHEN date_diff('minute', CAST({{ ts_utc_expr }} AS TIMESTAMP), {{ ts_utc_expr }} AT TIME ZONE 'Australia/Sydney') >= 0
                THEN '+'
            ELSE '-'
        END
        || lpad(
            CAST(abs(date_diff('minute', CAST({{ ts_utc_expr }} AS TIMESTAMP), {{ ts_utc_expr }} AT TIME ZONE 'Australia/Sydney')) // 60 AS VARCHAR),
            2,
            '0'
        )
        || ':'
        || lpad(
            CAST(abs(date_diff('minute', CAST({{ ts_utc_expr }} AS TIMESTAMP), {{ ts_utc_expr }} AT TIME ZONE 'Australia/Sydney')) % 60 AS VARCHAR),
            2,
            '0'
        )
END
{% endmacro %}
