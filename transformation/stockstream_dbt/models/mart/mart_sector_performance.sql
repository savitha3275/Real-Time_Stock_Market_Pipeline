-- ############################################################################
-- FILE: transformation/stockstream/models/mart/mart_sector_performance.sql
--
-- PURPOSE:
--   Aggregates daily stock performance by sector.
--   Answers questions like:
--     "Which sector performed best today?"
--     "Is Technology outperforming Healthcare this month?"
--     "Which sector has the highest average volume?"
--
-- SOURCE:
--   MART.MART_DAILY_SUMMARY    pre-aggregated daily summary per ticker
--
-- DESTINATION:
--   STOCKSTREAM.MART.MART_SECTOR_PERFORMANCE
--
-- WHAT THIS MODEL DOES:
--   Groups MART_DAILY_SUMMARY by sector and trade_date.
--   For each sector on each day it computes:
--     - Average return across all tickers in the sector
--     - Best and worst performing ticker in the sector
--     - Total sector volume
--     - Count of gainers vs losers
--     - Sector momentum score
--
-- GRAIN:
--   One row per sector per trade_date.
--   Example: Technology on 2024-03-15 = one row.
--
-- MATERIALIZATION:
--   table — physical table, rebuilt on every dbt run
--
-- HOW TO RUN:
--   dbt run --select mart_sector_performance
--
-- HOW TO TEST:
--   dbt test --select mart_sector_performance
-- ############################################################################


{{ config(
    materialized='table',
    schema='MART'
) }}


WITH daily_summary AS (

    SELECT *
    FROM {{ ref('mart_daily_summary') }}
    -- References MART.MART_DAILY_SUMMARY
    -- dbt runs mart_daily_summary before mart_sector_performance

),

sector_aggregated AS (

    SELECT

        -- ── IDENTIFIERS ───────────────────────────────────────

        sector,
        -- Broad economic sector
        -- Example: "Technology", "Healthcare"

        trade_date,
        -- The trading day this row represents

        -- ── DATE CONTEXT ──────────────────────────────────────

        year,
        quarter,
        month_number,
        month_name,
        day_name,
        year_month,
        year_quarter,
        season,

        -- ── TICKER COUNT ──────────────────────────────────────

        COUNT(DISTINCT ticker)                          AS ticker_count,
        -- Number of tickers tracked in this sector on this day
        -- Example: Technology has 5 tickers: AAPL, GOOGL, MSFT, NVDA, META

        -- ── RETURN METRICS ────────────────────────────────────

        ROUND(AVG(daily_return_pct), 4)                 AS avg_return_pct,
        -- Average daily return across all tickers in the sector
        -- This is the headline sector performance metric
        -- Example: Technology avg return = +1.8% on 2024-03-15
        -- Positive = sector moved up on average
        -- Negative = sector moved down on average

        ROUND(MAX(daily_return_pct), 4)                 AS best_return_pct,
        -- Highest daily return among all tickers in the sector
        -- Identifies the strongest performer within the sector

        ROUND(MIN(daily_return_pct), 4)                 AS worst_return_pct,
        -- Lowest daily return among all tickers in the sector
        -- Identifies the weakest performer within the sector

        ROUND(
            MAX(daily_return_pct) - MIN(daily_return_pct),
            4
        )                                               AS return_dispersion,
        -- Difference between best and worst return in the sector
        -- High dispersion = tickers moving independently
        -- Low dispersion  = all tickers moving together (sector rotation)
        -- Example: best=+3.2%, worst=-1.5% → dispersion=4.7%

        -- ── BEST AND WORST TICKER ─────────────────────────────

        MAX(
            CASE
                WHEN daily_return_pct = (
                    SELECT MAX(daily_return_pct)
                    FROM daily_summary ds2
                    WHERE ds2.sector = daily_summary.sector
                    AND ds2.trade_date = daily_summary.trade_date
                )
                THEN ticker
                ELSE NULL
            END
        )                                               AS best_ticker,
        -- Ticker with the highest return in this sector on this day
        -- Subquery finds the max return for this sector+date
        -- CASE returns the ticker only when it matches the max
        -- MAX() collapses the NULLs to get the single ticker name

        MAX(
            CASE
                WHEN daily_return_pct = (
                    SELECT MIN(daily_return_pct)
                    FROM daily_summary ds2
                    WHERE ds2.sector = daily_summary.sector
                    AND ds2.trade_date = daily_summary.trade_date
                )
                THEN ticker
                ELSE NULL
            END
        )                                               AS worst_ticker,
        -- Ticker with the lowest return in this sector on this day

        -- ── VOLUME METRICS ────────────────────────────────────

        SUM(total_volume)                               AS total_sector_volume,
        -- Total shares traded across all tickers in the sector
        -- High sector volume = strong investor interest in this sector

        SUM(total_dollar_volume)                        AS total_sector_dollar_volume,
        -- Total dollar value traded across all tickers in the sector
        -- More meaningful than raw volume for cross-sector comparison

        ROUND(AVG(total_dollar_volume), 2)              AS avg_ticker_dollar_volume,
        -- Average dollar volume per ticker in the sector
        -- Controls for the number of tickers per sector

        -- ── GAINER VS LOSER COUNT ─────────────────────────────

        SUM(
            CASE WHEN daily_direction = 'UP' THEN 1 ELSE 0 END
        )                                               AS gainers_count,
        -- Number of tickers that went up in this sector today
        -- Example: 4 out of 5 Technology tickers went up

        SUM(
            CASE WHEN daily_direction = 'DOWN' THEN 1 ELSE 0 END
        )                                               AS losers_count,
        -- Number of tickers that went down in this sector today

        SUM(
            CASE WHEN daily_direction = 'FLAT' THEN 1 ELSE 0 END
        )                                               AS flat_count,
        -- Number of tickers that ended flat in this sector today

        ROUND(
            SUM(CASE WHEN daily_direction = 'UP' THEN 1 ELSE 0 END)
            / NULLIF(COUNT(DISTINCT ticker), 0) * 100,
            1
        )                                               AS gainer_pct,
        -- Percentage of tickers in the sector that gained today
        -- 100% = every ticker in the sector went up (rare)
        -- 0%   = every ticker in the sector went down (sector selloff)
        -- > 50% = more gainers than losers in this sector

        -- ── VOLATILITY METRICS ────────────────────────────────

        ROUND(AVG(daily_range_pct), 4)                  AS avg_daily_range_pct,
        -- Average intraday price range across all sector tickers
        -- High avg_daily_range_pct = volatile sector day

        ROUND(AVG(avg_candle_volatility), 4)             AS avg_candle_volatility,
        -- Average candle-level volatility across all sector tickers
        -- Measures minute-by-minute choppiness in the sector

        -- ── SECTOR MOMENTUM SCORE ─────────────────────────────

        ROUND(
            AVG(daily_return_pct)
            * (
                SUM(CASE WHEN daily_direction = 'UP' THEN 1 ELSE 0 END)
                / NULLIF(COUNT(DISTINCT ticker), 0)
            ),
            4
        )                                               AS momentum_score,
        -- Composite score combining average return and breadth.
        -- Formula: avg_return × (gainers / total_tickers)
        --
        -- Why this works:
        -- A sector with avg_return=+2% but only 1 out of 5 tickers up
        -- has momentum_score = 2.0 × 0.2 = 0.4 (weak breadth)
        --
        -- A sector with avg_return=+1% and 5 out of 5 tickers up
        -- has momentum_score = 1.0 × 1.0 = 1.0 (strong breadth)
        --
        -- Higher momentum_score = broad sector participation in the move
        -- More reliable signal than average return alone

        -- ── SECTOR CLASSIFICATION ─────────────────────────────

        CASE
            WHEN ROUND(AVG(daily_return_pct), 4) >= 1.5
            THEN 'STRONG_OUTPERFORM'
            -- Sector up 1.5% or more — strong day for this sector

            WHEN ROUND(AVG(daily_return_pct), 4) >= 0.5
            THEN 'OUTPERFORM'
            -- Sector up 0.5% to 1.5% — moderately positive day

            WHEN ROUND(AVG(daily_return_pct), 4) >= -0.5
            THEN 'NEUTRAL'
            -- Sector between -0.5% and +0.5% — flat day

            WHEN ROUND(AVG(daily_return_pct), 4) >= -1.5
            THEN 'UNDERPERFORM'
            -- Sector down 0.5% to 1.5% — moderately negative day

            ELSE 'STRONG_UNDERPERFORM'
            -- Sector down 1.5% or more — bad day for this sector
        END                                             AS sector_classification,
        -- Quick label for how the sector performed today
        -- Used for dashboard color coding and filtering

        -- ── METADATA ──────────────────────────────────────────

        CURRENT_TIMESTAMP()                             AS dbt_updated_at

    FROM daily_summary
    WHERE
        sector != 'Unknown'
        -- Exclude tickers where sector could not be determined
        AND is_trading_day = TRUE
        -- Only include actual trading days

    GROUP BY
        sector,
        trade_date,
        year,
        quarter,
        month_number,
        month_name,
        day_name,
        year_month,
        year_quarter,
        season

)

SELECT * FROM sector_aggregated
ORDER BY
    trade_date DESC,
    avg_return_pct DESC
-- Most recent dates first
-- Within each date, best performing sectors first

-- ############################################################################
-- SAMPLE OUTPUT (sectors on one day):
--
-- sector       trade_date  ticker_count  avg_return_pct  gainers_count  sector_classification
-- ─────────────────────────────────────────────────────────────────────────────────────────
-- Technology   2024-03-15  5             +1.84%          4              STRONG_OUTPERFORM
-- Healthcare   2024-03-15  1             +0.92%          1              OUTPERFORM
-- Consumer     2024-03-15  2             -0.23%          1              NEUTRAL
-- ############################################################################