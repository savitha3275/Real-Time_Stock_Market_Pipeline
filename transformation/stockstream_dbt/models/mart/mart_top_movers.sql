-- ############################################################################
-- FILE: transformation/stockstream/models/mart/mart_top_movers.sql
--
-- PURPOSE:
--   Identifies the biggest gainers and losers for each trading day.
--   Ranks all tickers by daily return percentage.
--   Used for "top movers" dashboards and alerts.
--
-- SOURCE:
--   MART.MART_DAILY_SUMMARY    pre-aggregated daily summary per ticker
--
-- DESTINATION:
--   STOCKSTREAM.MART.MART_TOP_MOVERS
--
-- WHAT THIS MODEL DOES:
--   For each trading day:
--     1. Takes all tickers with their daily return
--     2. Ranks them from biggest gainer to biggest loser
--     3. Adds a rank column (1 = best performer)
--     4. Adds a category (TOP_GAINER, TOP_LOSER, NEUTRAL)
--     5. Adds context metrics for each mover
--
-- GRAIN:
--   One row per ticker per trade_date.
--   Same grain as MART_DAILY_SUMMARY but with rank columns added.
--
-- MATERIALIZATION:
--   table — physical table, rebuilt on every dbt run
--
-- HOW TO RUN:
--   dbt run --select mart_top_movers
--
-- HOW TO TEST:
--   dbt test --select mart_top_movers
-- ############################################################################


{{ config(
    materialized='table',
    schema='MART'
) }}


WITH daily_summary AS (

    SELECT *
    FROM {{ ref('mart_daily_summary') }}
    -- References MART.MART_DAILY_SUMMARY
    -- dbt runs mart_daily_summary before mart_top_movers

),

ranked AS (

    SELECT

        -- ── IDENTIFIERS ───────────────────────────────────────

        ticker,
        trade_date,
        company_name,
        sector,
        industry,
        market_cap_category,

        -- ── DAILY PERFORMANCE ─────────────────────────────────

        daily_open,
        daily_high,
        daily_low,
        daily_close,
        daily_return_pct,
        daily_return_abs,
        daily_direction,
        daily_range,
        daily_range_pct,
        total_volume,
        total_dollar_volume,
        bullish_candle_pct,

        -- ── RANKING ───────────────────────────────────────────

        RANK() OVER (
            PARTITION BY trade_date
            ORDER BY daily_return_pct DESC
        )                                               AS return_rank,
        -- Ranks tickers from best to worst performer each day.
        -- RANK() gives same rank to ties.
        -- PARTITION BY trade_date = restart ranking for each day.
        -- ORDER BY daily_return_pct DESC = highest return gets rank 1.
        --
        -- Example for 2024-03-15:
        --   NVDA  +3.2%  rank 1
        --   MSFT  +2.1%  rank 2
        --   AAPL  +1.3%  rank 3
        --   AMZN  -0.5%  rank 4
        --   TSLA  -2.8%  rank 5

        RANK() OVER (
            PARTITION BY trade_date
            ORDER BY daily_return_pct ASC
        )                                               AS loss_rank,
        -- Ranks tickers from worst to best performer each day.
        -- loss_rank 1 = biggest loser of the day.
        -- ORDER BY daily_return_pct ASC = lowest return gets rank 1.
        --
        -- Example for 2024-03-15:
        --   TSLA  -2.8%  rank 1 (biggest loser)
        --   AMZN  -0.5%  rank 2
        --   AAPL  +1.3%  rank 3
        --   MSFT  +2.1%  rank 4
        --   NVDA  +3.2%  rank 5

        RANK() OVER (
            PARTITION BY trade_date
            ORDER BY total_dollar_volume DESC
        )                                               AS volume_rank,
        -- Ranks tickers by dollar volume traded each day.
        -- volume_rank 1 = most actively traded stock.
        -- High volume on a big move = strong conviction.

        RANK() OVER (
            PARTITION BY trade_date
            ORDER BY daily_range_pct DESC
        )                                               AS volatility_rank,
        -- Ranks tickers by intraday price range percentage.
        -- volatility_rank 1 = most volatile stock of the day.
        -- High volatility = big price swings during the day.

        COUNT(*) OVER (
            PARTITION BY trade_date
        )                                               AS total_tickers_that_day,
        -- Total number of tickers tracked on this date.
        -- Used to calculate percentile rank below.
        -- Example: if 8 tickers, total_tickers_that_day = 8.

        -- ── MOVER CATEGORY ────────────────────────────────────

        CASE
            WHEN daily_return_pct >= 2.0
            THEN 'STRONG_GAINER'
            -- Up 2% or more — significant positive move
            -- Likely driven by news, earnings, or sector momentum

            WHEN daily_return_pct >= 0.5
            THEN 'GAINER'
            -- Up 0.5% to 2% — moderate positive move

            WHEN daily_return_pct >= -0.5
            THEN 'NEUTRAL'
            -- Between -0.5% and +0.5% — relatively flat day

            WHEN daily_return_pct >= -2.0
            THEN 'LOSER'
            -- Down 0.5% to 2% — moderate negative move

            ELSE 'STRONG_LOSER'
            -- Down 2% or more — significant negative move
            -- Likely driven by bad news, earnings miss, or sector selloff
        END                                             AS mover_category,
        -- Classifies each ticker's daily performance.
        -- Used for filtering in dashboards:
        --   "Show me all STRONG_GAINERs today"
        --   "Alert me when any ticker is a STRONG_LOSER"

        -- ── PERCENTILE RANK ───────────────────────────────────

        ROUND(
            (
                COUNT(*) OVER (PARTITION BY trade_date)
                - RANK() OVER (
                    PARTITION BY trade_date
                    ORDER BY daily_return_pct DESC
                ) + 1
            )
            / NULLIF(
                COUNT(*) OVER (PARTITION BY trade_date),
                0
            ) * 100,
            1
        )                                               AS return_percentile,
        -- Percentile rank of this ticker's return for the day.
        -- 100th percentile = best performer.
        -- 50th percentile = middle of the pack.
        -- 1st percentile  = worst performer.
        --
        -- Example with 8 tickers:
        --   rank 1 (best)  → 100th percentile
        --   rank 4         → 62.5th percentile
        --   rank 8 (worst) → 12.5th percentile

        -- ── DATE CONTEXT ──────────────────────────────────────

        year,
        quarter,
        month_name,
        day_name,
        year_month,
        season,
        is_trading_day,

        -- ── METADATA ──────────────────────────────────────────

        dbt_updated_at

    FROM daily_summary
    WHERE is_trading_day = TRUE
    -- Only include actual trading days
    -- Excludes weekends and market holidays

),

final AS (

    SELECT
        *,

        CASE
            WHEN return_rank = 1
            THEN TRUE
            ELSE FALSE
        END                                             AS is_top_gainer,
        -- TRUE for the best performing ticker each day
        -- Used for daily "top gainer" highlight in dashboards

        CASE
            WHEN loss_rank = 1
            THEN TRUE
            ELSE FALSE
        END                                             AS is_top_loser,
        -- TRUE for the worst performing ticker each day
        -- Used for daily "top loser" highlight in dashboards

        CASE
            WHEN volume_rank = 1
            THEN TRUE
            ELSE FALSE
        END                                             AS is_most_active,
        -- TRUE for the most actively traded ticker each day
        -- High volume = most institutional interest that day

        CASE
            WHEN volatility_rank = 1
            THEN TRUE
            ELSE FALSE
        END                                             AS is_most_volatile
        -- TRUE for the most volatile ticker each day
        -- Highest intraday price range percentage

    FROM ranked

)

SELECT * FROM final
ORDER BY
    trade_date DESC,
    return_rank ASC
-- Most recent dates first
-- Within each date, best performers first

-- ############################################################################
-- SAMPLE OUTPUT (8 tickers on one day):
--
-- trade_date    ticker  daily_return_pct  return_rank  mover_category
-- ──────────────────────────────────────────────────────────────────────
-- 2024-03-15    NVDA    +3.21%            1            STRONG_GAINER
-- 2024-03-15    MSFT    +2.15%            2            STRONG_GAINER
-- 2024-03-15    AAPL    +1.27%            3            GAINER
-- 2024-03-15    GOOGL   +0.83%            4            GAINER
-- 2024-03-15    AMZN    +0.12%            5            NEUTRAL
-- 2024-03-15    META    -0.34%            6            NEUTRAL
-- 2024-03-15    NFLX    -1.45%            7            LOSER
-- 2024-03-15    TSLA    -2.89%            8            STRONG_LOSER
-- ############################################################################