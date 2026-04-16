-- ############################################################################
-- FILE: transformation/stockstream/models/dim/dim_date.sql
--
-- PURPOSE:
--   Creates a calendar dimension table with one row per date.
--   Contains date attributes used for time-based analysis.
--   FCT and MART models join to this table on trade_date.
--
-- SOURCE:
--   Generated entirely by SQL — no source table needed.
--   Uses Snowflake's GENERATOR function to create date rows.
--
-- DESTINATION:
--   STOCKSTREAM.DIM.DIM_DATE
--
-- WHAT IS A DATE DIMENSION:
--   Instead of computing date attributes (day of week, quarter,
--   is_weekend) in every query, we pre-compute them once here.
--   Any model can then join on date_day to get all attributes.
--
--   Example without dim_date:
--     SELECT DAYOFWEEK(trade_date), QUARTER(trade_date) FROM fct_trades
--
--   Example with dim_date:
--     SELECT d.day_of_week, d.quarter
--     FROM fct_trades f
--     JOIN dim_date d ON f.trade_date = d.date_day
--
-- DATE RANGE GENERATED:
--   From 2020-01-01 to 2030-12-31
--   Covers historical data and future dates for the pipeline
--
-- MATERIALIZATION:
--   table — physical table, rebuilt on every dbt run
--   Small table (~4000 rows for 10 years) — fast to rebuild
--
-- HOW TO RUN:
--   dbt run --select dim_date
--
-- HOW TO TEST:
--   dbt test --select dim_date
-- ############################################################################


{{ config(
    materialized='table',
    schema='DIM'
) }}


WITH date_spine AS (

    SELECT
        DATEADD(
            DAY,
            SEQ4(),
            '2020-01-01'::DATE
        ) AS date_day
    -- DATEADD(DAY, SEQ4(), start_date) generates a sequence of dates.
    --
    -- SEQ4() is a Snowflake function that generates sequential integers
    -- starting from 0: 0, 1, 2, 3, 4, ...
    --
    -- DATEADD(DAY, 0, '2020-01-01') = 2020-01-01
    -- DATEADD(DAY, 1, '2020-01-01') = 2020-01-02
    -- DATEADD(DAY, 2, '2020-01-01') = 2020-01-03
    -- ... and so on
    --
    -- This generates one row per day starting from 2020-01-01.

    FROM TABLE(GENERATOR(ROWCOUNT => 4018))
    -- GENERATOR(ROWCOUNT => 4018) generates exactly 4018 rows.
    -- 4018 days from 2020-01-01 covers through approximately 2030-12-31.
    -- 365 days × 11 years ≈ 4015 days + leap year adjustments = 4018

),

final AS (

    SELECT

        -- ── PRIMARY KEY ───────────────────────────────────────

        date_day,
        -- The date itself — primary key of this dimension.
        -- FCT tables join to DIM_DATE on this column.
        -- Format: 2024-03-15 (DATE type)

        -- ── DATE COMPONENTS ───────────────────────────────────

        YEAR(date_day)                                  AS year,
        -- 4-digit year
        -- Example: 2024

        QUARTER(date_day)                               AS quarter,
        -- Quarter of the year: 1, 2, 3, or 4
        -- Q1 = Jan-Mar, Q2 = Apr-Jun, Q3 = Jul-Sep, Q4 = Oct-Dec

        MONTH(date_day)                                 AS month_number,
        -- Month as integer: 1-12
        -- Example: 3 for March

        MONTHNAME(date_day)                             AS month_name,
        -- Full month name
        -- Example: "March", "September"

        DAYOFMONTH(date_day)                            AS day_of_month,
        -- Day within the month: 1-31
        -- Example: 15 for March 15th

        DAYOFWEEK(date_day)                             AS day_of_week,
        -- Day of the week as integer
        -- Snowflake: 0=Sunday, 1=Monday, ..., 6=Saturday

        DAYNAME(date_day)                               AS day_name,
        -- Full day name
        -- Example: "Monday", "Friday"

        WEEKOFYEAR(date_day)                            AS week_of_year,
        -- Week number within the year: 1-53
        -- Example: week 11 for mid-March

        DAYOFYEAR(date_day)                             AS day_of_year,
        -- Day number within the year: 1-365 (or 366 for leap years)
        -- Example: 75 for March 15th in a non-leap year

        -- ── FORMATTED DATE STRINGS ────────────────────────────

        TO_CHAR(date_day, 'YYYY-MM-DD')                 AS date_string,
        -- ISO 8601 date string
        -- Example: "2024-03-15"
        -- Useful for display and string comparisons

        TO_CHAR(date_day, 'YYYY-MM')                    AS year_month,
        -- Year and month combined
        -- Example: "2024-03"
        -- Useful for monthly aggregations

        TO_CHAR(date_day, 'YYYY-Q')                     AS year_quarter,
        -- Year and quarter combined
        -- Example: "2024-1" for Q1 2024
        -- Useful for quarterly aggregations

        CONCAT('W', LPAD(WEEKOFYEAR(date_day)::VARCHAR, 2, '0'),
               '-', YEAR(date_day))                     AS year_week,
        -- Year and week combined
        -- Example: "W11-2024" for week 11 of 2024
        -- LPAD pads week number to 2 digits: W01, W02, ... W52

        -- ── BOOLEAN FLAGS ─────────────────────────────────────

        CASE
            WHEN DAYOFWEEK(date_day) IN (0, 6)
            THEN TRUE
            ELSE FALSE
        END                                             AS is_weekend,
        -- TRUE for Saturday (6) and Sunday (0)
        -- FALSE for weekdays Monday-Friday
        -- Stock markets are closed on weekends

        CASE
            WHEN DAYOFWEEK(date_day) NOT IN (0, 6)
            THEN TRUE
            ELSE FALSE
        END                                             AS is_weekday,
        -- TRUE for Monday-Friday
        -- FALSE for weekends
        -- Most trading days are weekdays

        CASE
            WHEN DAYOFWEEK(date_day) NOT IN (0, 6)
            -- Exclude weekends
            AND NOT (
                -- Exclude US market holidays
                -- New Year's Day
                (MONTH(date_day) = 1  AND DAYOFMONTH(date_day) = 1)
                -- Martin Luther King Jr. Day (3rd Monday of January)
                OR (MONTH(date_day) = 1  AND DAYOFWEEK(date_day) = 1
                    AND DAYOFMONTH(date_day) BETWEEN 15 AND 21)
                -- Presidents Day (3rd Monday of February)
                OR (MONTH(date_day) = 2  AND DAYOFWEEK(date_day) = 1
                    AND DAYOFMONTH(date_day) BETWEEN 15 AND 21)
                -- Good Friday (approximate — Friday before Easter)
                -- Independence Day
                OR (MONTH(date_day) = 7  AND DAYOFMONTH(date_day) = 4)
                -- Labor Day (1st Monday of September)
                OR (MONTH(date_day) = 9  AND DAYOFWEEK(date_day) = 1
                    AND DAYOFMONTH(date_day) BETWEEN 1 AND 7)
                -- Thanksgiving (4th Thursday of November)
                OR (MONTH(date_day) = 11 AND DAYOFWEEK(date_day) = 4
                    AND DAYOFMONTH(date_day) BETWEEN 22 AND 28)
                -- Christmas Day
                OR (MONTH(date_day) = 12 AND DAYOFMONTH(date_day) = 25)
            )
            THEN TRUE
            ELSE FALSE
        END                                             AS is_trading_day,
        -- TRUE if US stock markets are open on this day
        -- Excludes weekends and major US market holidays
        -- Note: This is an approximation — some holidays fall
        -- on different dates each year (e.g. Good Friday)
        -- For production use a complete holiday calendar table

        CASE
            WHEN MONTH(date_day) IN (12, 1, 2)
            THEN 'WINTER'
            WHEN MONTH(date_day) IN (3, 4, 5)
            THEN 'SPRING'
            WHEN MONTH(date_day) IN (6, 7, 8)
            THEN 'SUMMER'
            ELSE 'FALL'
        END                                             AS season,
        -- Calendar season based on month
        -- Used for seasonal analysis of stock performance
        -- Some sectors show seasonal patterns (retail in winter, etc.)

        -- ── RELATIVE DATE FLAGS ───────────────────────────────

        CASE
            WHEN date_day = CURRENT_DATE()
            THEN TRUE
            ELSE FALSE
        END                                             AS is_today,
        -- TRUE only for today's date
        -- Useful for filtering current day data

        CASE
            WHEN date_day = DATEADD(DAY, -1, CURRENT_DATE())
            THEN TRUE
            ELSE FALSE
        END                                             AS is_yesterday,
        -- TRUE only for yesterday's date
        -- Useful for daily comparison analysis

        CASE
            WHEN date_day >= DATEADD(DAY, -7, CURRENT_DATE())
             AND date_day <= CURRENT_DATE()
            THEN TRUE
            ELSE FALSE
        END                                             AS is_last_7_days,
        -- TRUE for dates within the last 7 days
        -- Useful for weekly rolling analysis

        CASE
            WHEN date_day >= DATEADD(DAY, -30, CURRENT_DATE())
             AND date_day <= CURRENT_DATE()
            THEN TRUE
            ELSE FALSE
        END                                             AS is_last_30_days,
        -- TRUE for dates within the last 30 days
        -- Useful for monthly rolling analysis

        CASE
            WHEN date_day > CURRENT_DATE()
            THEN TRUE
            ELSE FALSE
        END                                             AS is_future,
        -- TRUE for dates in the future
        -- Useful to filter out future dates from analysis

        -- ── MONTH START AND END FLAGS ─────────────────────────

        CASE
            WHEN date_day = DATE_TRUNC('MONTH', date_day)
            THEN TRUE
            ELSE FALSE
        END                                             AS is_month_start,
        -- TRUE for the first day of each month
        -- DATE_TRUNC('MONTH') returns the first day of the month

        CASE
            WHEN date_day = LAST_DAY(date_day)
            THEN TRUE
            ELSE FALSE
        END                                             AS is_month_end,
        -- TRUE for the last day of each month
        -- LAST_DAY() returns the last day of the month
        -- Handles months with 28, 29, 30, or 31 days automatically

        -- ── QUARTER START AND END FLAGS ───────────────────────

        CASE
            WHEN date_day = DATE_TRUNC('QUARTER', date_day)
            THEN TRUE
            ELSE FALSE
        END                                             AS is_quarter_start,
        -- TRUE for Jan 1, Apr 1, Jul 1, Oct 1
        -- Useful for quarterly earnings analysis

        CASE
            WHEN date_day = DATEADD(
                DAY, -1,
                DATEADD(QUARTER, 1, DATE_TRUNC('QUARTER', date_day))
            )
            THEN TRUE
            ELSE FALSE
        END                                             AS is_quarter_end
        -- TRUE for Mar 31, Jun 30, Sep 30, Dec 31
        -- DATEADD(QUARTER, 1, start) moves to next quarter start
        -- DATEADD(DAY, -1, next_quarter_start) = last day of quarter

    FROM date_spine
    WHERE date_day <= '2030-12-31'
    -- Cap at end of 2030 — no dates beyond our pipeline's horizon

)

SELECT * FROM final
ORDER BY date_day
-- Order by date for readability in Snowflake UI

-- ############################################################################
-- SAMPLE OUTPUT (a few rows):
--
-- date_day     : 2024-03-15
-- year         : 2024
-- quarter      : 1
-- month_number : 3
-- month_name   : March
-- day_of_month : 15
-- day_of_week  : 5
-- day_name     : Friday
-- week_of_year : 11
-- day_of_year  : 75
-- date_string  : 2024-03-15
-- year_month   : 2024-03
-- year_quarter : 2024-1
-- year_week    : W11-2024
-- is_weekend   : FALSE
-- is_weekday   : TRUE
-- is_trading_day: TRUE
-- season       : SPRING
-- is_today     : FALSE
-- is_yesterday : FALSE
-- is_last_7_days: FALSE
-- is_last_30_days: FALSE
-- is_future    : FALSE
-- is_month_start: FALSE
-- is_month_end : FALSE
-- is_quarter_start: FALSE
-- is_quarter_end: FALSE
-- ############################################################################