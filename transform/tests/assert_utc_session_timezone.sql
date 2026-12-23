{# Assert the DuckDB session is pinned to UTC (ADR-003 section 2.3). #}

SELECT current_setting('TimeZone') AS session_timezone
WHERE current_setting('TimeZone') <> 'UTC'
