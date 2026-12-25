WITH days AS (
    SELECT CAST(unnest(generate_series(
        DATE '{{ var("gold").first_date }}', DATE '{{ var("gold").last_date }}', INTERVAL 1 DAY
    )) AS DATE) AS calendar_date
)

SELECT
    CAST(strftime(days.calendar_date, '%Y%m%d') AS BIGINT) AS date_key,
    days.calendar_date,
    year(days.calendar_date) AS calendar_year,
    month(days.calendar_date) AS month_number,
    monthname(days.calendar_date) AS month_name,
    isodow(days.calendar_date) AS day_of_week_number,
    dayname(days.calendar_date) AS day_name,
    -- Six months later, the financial year is the calendar year.
    'FY' || year(days.calendar_date + INTERVAL 6 MONTH) AS financial_year,
    quarter(days.calendar_date + INTERVAL 6 MONTH) AS financial_quarter,
    ['Summer', 'Autumn', 'Winter', 'Spring'][month(days.calendar_date) % 12 // 3 + 1] AS season,
    month(days.calendar_date) % 12 // 3 + 1 AS season_sort,
    isodow(days.calendar_date) >= 6 AS is_weekend,
    holidays.public_holiday_name IS NOT NULL AS is_nsw_public_holiday,
    holidays.public_holiday_name,
    isodow(days.calendar_date) < 6 AND holidays.public_holiday_name IS NULL AS is_working_day
FROM days
LEFT JOIN {{ source("gold_input", "nsw_public_holidays") }} AS holidays
    ON days.calendar_date = holidays.calendar_date
