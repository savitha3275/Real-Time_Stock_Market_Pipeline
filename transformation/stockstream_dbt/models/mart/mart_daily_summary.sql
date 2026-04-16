-- ############################################################################
-- FILE: transformation/stockstream/models/mart/mart_daily_summary.sql
--
-- PURPOSE:
--   Creates a daily summary of stock performance per ticker.
--   Aggregates all intraday candles into one row per ticker per day.
--   This is the most commonly queried table for dashboards.
--
-- SOURCE:
--   FCT.FCT_TRADES    enriched OHLCV fact table
--
-- DESTINATION:
--   STOCKSTREAM.MART.MART_DAILY_SUMMARY
--
-- WHAT THIS MODEL DOES:
--   Takes 390 intraday candles per ticker per day and produces
--   ONE summary row per ticker per day with:
--     - Daily open (first candle open)
--     - Daily close (last candle close)
--     - Daily high (max of all candle highs)
--     - Daily low (min of all candle lows)
--     - Total volume (sum of all candle volumes)
--     - Total dollar volume
--     - Average candle return
--     - Number of bullish vs bearish candles
--     - Volatility metrics
--
-- GRAIN:
--   One row per ticker per trade_date.
--   Example: AAPL on 2024-03-15 = one row.
--
-- MATERIALIZATION:
--   table — physical table, data stored in Snowflake
--   This is the primary reporting table — dashboards query this.
--
-- HOW TO RUN:
--   dbt run --select mart_daily_summary
--
-- HOW TO TEST:
--   dbt test --select mart_daily_summary
-- ############################################################################


{{ config(
    materialized='table',
    schema='MART'
) }}


WITH daily_candles AS (

    SELECT *
    FROM {{ ref('fct_trades') }}
    -- References FCT.FCT_TRADES
    -- dbt runs fct_trades before mart_daily_summary automatically

),

first_last_candle AS (

    -- ─────────────────────────────────────────────────────────
    -- Get the FIRST and LAST candle per ticker per day.
    -- First candle open  = daily open price
    -- Last candle close  = daily close price
    --
    -- We use FIRST_VALUE and LAST_VALUE window functions
    -- to get these without a separate subquery.
    -- ─────────────────────────────────────────────────────────

    SELECT
        ticker,
        trade_date,

        FIRST_VALUE(open) OVER (
            PARTITION BY ticker, trade_date
            ORDER BY candle_timestamp ASC
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        )                                               AS daily_open,
        -- Opening price of the first candle of the day
        -- This is the official daily open price
        -- FIRST_VALUE gets the open from the earliest candle
        -- PARTITION BY ticker, trade_date = restart per ticker per day
        -- ORDER BY candle_timestamp ASC = earliest candle first

        LAST_VALUE(close) OVER (
            PARTITION BY ticker, trade_date
            ORDER BY candle_timestamp ASC
            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
        )                                               AS daily_close
        -- Closing price of the last candle of the day
        -- This is the official daily close price
        -- LAST_VALUE gets the close from the latest candle

    FROM daily_candles

),

aggregated AS (

    SELECT

        -- ── IDENTIFIERS ───────────────────────────────────────

        dc.ticker,
        dc.trade_date,

        -- ── COMPANY CONTEXT ───────────────────────────────────

        dc.company_name,
        dc.sector,
        dc.industry,
        dc.market_cap_category,
        dc.pe_category,
        dc.has_dividend,

        -- ── DATE CONTEXT ──────────────────────────────────────

        dc.year,
        dc.quarter,
        dc.month_number,
        dc.month_name,
        dc.day_name,
        dc.year_month,
        dc.year_quarter,
        dc.season,
        dc.is_trading_day,

        -- ── DAILY OHLCV ───────────────────────────────────────

        MAX(fl.daily_open)                              AS daily_open,
        -- Daily opening price from first candle
        -- MAX used here because all rows for the same
        -- ticker+date have the same daily_open value
        -- Any aggregate function would give same result

        MAX(dc.high)                                    AS daily_high,
        -- Highest price reached during the entire trading day
        -- MAX of all candle highs

        MIN(dc.low)                                     AS daily_low,
        -- Lowest price reached during the entire trading day
        -- MIN of all candle lows

        MAX(fl.daily_close)                             AS daily_close,
        -- Daily closing price from last candle

        SUM(dc.volume)                                  AS total_volume,
        -- Total shares traded across all candles for the day
        -- Sum of all 390 candle volumes

        SUM(dc.dollar_volume)                           AS total_dollar_volume,
        -- Total dollar value of all trades for the day
        -- Sum of (volume × typical_price) for all candles

        -- ── DAILY RETURN METRICS ──────────────────────────────

        ROUND(
            (MAX(fl.daily_close) - MAX(fl.daily_open))
            / NULLIF(MAX(fl.daily_open), 0) * 100,
            4
        )                                               AS daily_return_pct,
        -- Daily return as percentage
        -- Formula: (daily_close - daily_open) / daily_open * 100
        -- Positive = stock ended higher than it opened
        -- Negative = stock ended lower than it opened

        ROUND(
            MAX(fl.daily_close) - MAX(fl.daily_open),
            4
        )                                               AS daily_return_abs,
        -- Daily return in absolute dollars
        -- daily_close - daily_open

        CASE
            WHEN MAX(fl.daily_close) > MAX(fl.daily_open)
            THEN 'UP'
            WHEN MAX(fl.daily_close) < MAX(fl.daily_open)
            THEN 'DOWN'
            ELSE 'FLAT'
        END                                             AS daily_direction,
        -- Whether the stock ended the day up, down, or flat
        -- UP   = closed higher than opened
        -- DOWN = closed lower than opened
        -- FLAT = closed exactly where it opened (rare)

        -- ── VOLATILITY METRICS ────────────────────────────────

        ROUND(
            MAX(dc.high) - MIN(dc.low),
            4
        )                                               AS daily_range,
        -- Daily price range = daily_high - daily_low
        -- Measures total intraday price movement in dollars
        -- Wide range = high volatility day

        ROUND(
            (MAX(dc.high) - MIN(dc.low))
            / NULLIF(MAX(fl.daily_close), 0) * 100,
            4
        )                                               AS daily_range_pct,
        -- Daily range as percentage of closing price
        -- More comparable across stocks of different price levels
        -- Formula: (daily_high - daily_low) / daily_close * 100

        ROUND(
            AVG(dc.volatility_pct),
            4
        )                                               AS avg_candle_volatility,
        -- Average intraday volatility across all candles
        -- Measures how volatile each individual minute was
        -- High avg_candle_volatility = choppy, unstable trading

        -- ── CANDLE STATISTICS ─────────────────────────────────

        COUNT(*)                                        AS total_candles,
        -- Total number of 1-minute candles for this day
        -- Should be approximately 390 for a full trading day
        -- (6.5 trading hours × 60 minutes = 390 candles)
        -- Less than 390 = partial day (early close or late start)

        SUM(CASE WHEN dc.is_bullish THEN 1 ELSE 0 END) AS bullish_candles,
        -- Count of candles where close > open
        -- Higher ratio = more buying pressure during the day

        SUM(CASE WHEN NOT dc.is_bullish THEN 1 ELSE 0 END) AS bearish_candles,
        -- Count of candles where close <= open
        -- Higher ratio = more selling pressure during the day

        ROUND(
            SUM(CASE WHEN dc.is_bullish THEN 1 ELSE 0 END)
            / NULLIF(COUNT(*), 0) * 100,
            2
        )                                               AS bullish_candle_pct,
        -- Percentage of candles that were bullish
        -- > 50% = more buying pressure than selling
        -- < 50% = more selling pressure than buying
        -- Example: 65% bullish candles on an up day

        ROUND(AVG(dc.volume), 0)                        AS avg_candle_volume,
        -- Average volume per candle for the day
        -- Useful for identifying high-activity time periods

        MAX(dc.volume)                                  AS max_candle_volume,
        -- Highest volume in a single candle for the day
        -- Usually occurs at market open and close
        -- Spikes in volume indicate significant events

        -- ── METADATA ──────────────────────────────────────────

        MAX(dc.ingestion_timestamp)                     AS last_ingestion_at,
        -- Most recent ingestion timestamp for this day's data
        -- Tells you when the last update to this day's data occurred

        CURRENT_TIMESTAMP()                             AS dbt_updated_at
        -- When dbt last rebuilt this row

    FROM daily_candles dc

    LEFT JOIN first_last_candle fl
        ON dc.ticker = fl.ticker
        AND dc.trade_date = fl.trade_date
        -- Join to get daily_open and daily_close
        -- LEFT JOIN preserves all candle records

    GROUP BY
        dc.ticker,
        dc.trade_date,
        dc.company_name,
        dc.sector,
        dc.industry,
        dc.market_cap_category,
        dc.pe_category,
        dc.has_dividend,
        dc.year,
        dc.quarter,
        dc.month_number,
        dc.month_name,
        dc.day_name,
        dc.year_month,
        dc.year_quarter,
        dc.season,
        dc.is_trading_day
    -- GROUP BY ticker + date + all dimension attributes
    -- Aggregates 390 candle rows into 1 summary row per ticker per day

)

SELECT * FROM aggregated
ORDER BY trade_date DESC, ticker ASC
-- Most recent dates first, tickers alphabetically within each date

-- ############################################################################
-- SAMPLE OUTPUT (one row = one ticker on one day):
--
-- ticker               : AAPL
-- trade_date           : 2024-03-15
-- company_name         : Apple Inc.
-- sector               : Technology
-- market_cap_category  : MEGA_CAP
-- daily_open           : 189.45
-- daily_high           : 192.30
-- daily_low            : 188.10
-- daily_close          : 191.85
-- total_volume         : 45230000
-- total_dollar_volume  : 8674567000.00
-- daily_return_pct     : 1.2671
-- daily_return_abs     : 2.4000
-- daily_direction      : UP
-- daily_range          : 4.2000
-- daily_range_pct      : 2.1891
-- avg_candle_volatility: 0.3421
-- total_candles        : 390
-- bullish_candles      : 241
-- bearish_candles      : 149
-- bullish_candle_pct   : 61.79
-- avg_candle_volume    : 115974
-- max_candle_volume    : 892340
-- dbt_updated_at       : 2024-03-15 15:00:00.000
-- ############################################################################