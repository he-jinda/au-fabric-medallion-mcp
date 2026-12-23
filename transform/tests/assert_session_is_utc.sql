-- Implicit casts on timestamps follow the session zone, so it must be UTC.
SELECT current_setting('TimeZone') AS session_timezone
WHERE current_setting('TimeZone') <> 'UTC'
