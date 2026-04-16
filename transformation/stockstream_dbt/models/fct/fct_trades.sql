-- ############################################################################
-- FILE: transformation/stockstream/models/fct/fct_trades.sql
--
-- PURPOSE:
--   Creates the core fact table for OHLCV trade data.
--   Joins STG_TRADES with DIM_TICKER and DIM_DATE to produce
--   a fully enriched, analytically ready trades fact table.
--
-- SOURCE:
--   STAGING.STG_TRADES       cleaned OHLCV records
--   DIM.DIM_TICKER            company info per ticker
--   DIM.DIM_DATE              calendar attributes per date
--
-- DESTINATION:
--   STOCKSTREAM.FCT.FCT_TRADES
--
-- WHAT IS A FACT TABLE:
--   A fact table stores measurable events — things that happened.
--   In this case each row = one OHLCV candle for one ticker.
--   Facts are numeric measurements: open, high, low, close, volume.
--   Dimensions provide context: what company, what day of week, etc.
--
--   Without fact table:
--     You query STG_TRADES and JOIN DIM tables every time.
--     Repetitive, slow, easy to make mistakes.
--
--   With fact table:
--     Pre-joined, pre-enriched, ready for analysis.
--     MART models just query FCT_TRADES — no joins needed.
--
-- GRAIN:
--   One row per ticker per candle timestamp.
--   Grain = the most granular level of detail in this table.
--   Example: AAPL at 2024-03-15 14:30:00 = one row.
--
-- MATERIALIZATION:
--   table — physical table, data stored in Snowflake.
--   Rebuilt completely on every dbt run.
--   In production switch to incremental to avoid full rebuilds.
--
-- HOW TO RUN:
--   dbt run --select fct_trades
--
-- HOW TO TEST:
--   dbt test --select fct_trades
-- ############################################################################


{{ config(
    materialized='table',
    schema='FCT'
) }}


WITH trades AS (

    SELECT *
    FROM {{ ref('stg_trades') }}
    -- References STAGING.STG_TRADES
    -- dbt knows to run stg_trades before fct_trades

),

tickers AS (

    SELECT *
    FROM {{ ref('dim_ticker') }}
    -- References DIM.DIM_TICKER
    -- dbt knows to run dim_ticker before fct_trades

),

dates AS (

    SELECT *
    FROM {{ ref('dim_date') }}
    -- References DIM.DIM_DATE
    -- dbt knows to run dim_date before fct_trades

),

joined AS (

    SELECT

        -- ── IDENTIFIERS ───────────────────────────────────────

        t.ticker,
        -- Stock symbol
        -- Example: "AAPL"

        t.candle_timestamp,
        -- Exact timestamp when this candle opened
        -- Example: 2024-03-15 14:30:00 +0000

        t.trade_date,
        -- Date portion of candle_timestamp
        -- Used to join with DIM_DATE

        -- ── PRICE FACTS ───────────────────────────────────────

        t.open,
        -- Opening price at start of candle interval

        t.high,
        -- Highest price during candle interval

        t.low,
        -- Lowest price during candle interval

        t.close,
        -- Closing price at end of candle interval

        t.volume,
        -- Shares traded during candle interval

        -- ── DERIVED PRICE METRICS ─────────────────────────────

        t.is_bullish,
        -- TRUE if close > open

        t.price_range,
        -- high - low

        t.candle_return_pct,
        -- (close - open) / open * 100

        t.typical_price,
        -- (high + low + close) / 3

        -- ── COMPANY DIMENSION ATTRIBUTES ──────────────────────
        -- Brought in from DIM_TICKER via LEFT JOIN
        -- These enrich each trade record with company context

        tk.company_name,
        -- Full company name
        -- Example: "Apple Inc."

        tk.sector,
        -- Broad sector
        -- Example: "Technology"

        tk.industry,
        -- Specific industry
        -- Example: "Consumer Electronics"

        tk.market_cap_category,
        -- MEGA_CAP / LARGE_CAP / MID_CAP / SMALL_CAP / MICRO_CAP

        tk.pe_category,
        -- VALUE / FAIR_VALUE / GROWTH / EXPENSIVE / NO_PE

        tk.has_dividend,
        -- TRUE if company pays dividend

        -- ── DATE DIMENSION ATTRIBUTES ─────────────────────────
        -- Brought in from DIM_DATE via LEFT JOIN
        -- These enrich each trade record with calendar context

        d.year,
        -- 4-digit year: 2024

        d.quarter,
        -- Quarter: 1, 2, 3, 4

        d.month_number,
        -- Month: 1-12

        d.month_name,
        -- "January", "February", etc.

        d.day_of_week,
        -- 0=Sunday, 1=Monday, ..., 6=Saturday

        d.day_name,
        -- "Monday", "Tuesday", etc.

        d.week_of_year,
        -- Week number: 1-53

        d.year_month,
        -- "2024-03" for monthly aggregations

        d.year_quarter,
        -- "2024-1" for quarterly aggregations

        d.is_weekend,
        -- TRUE for Saturday and Sunday

        d.is_trading_day,
        -- TRUE if US markets were open

        d.season,
        -- WINTER / SPRING / SUMMER / FALL

        -- ── ADDITIONAL COMPUTED METRICS ───────────────────────
        -- Metrics that require both trade data and dimension context

        ROUND(
            t.volume * t.typical_price,
            2
        )                                               AS dollar_volume,
        -- Dollar Volume = volume × typical_price
        -- Measures the total dollar value of shares traded
        -- More meaningful than raw volume for cross-stock comparison
        -- Example: 2,300,000 shares × $189.63 = $436,149,000
        -- High dollar volume = highly liquid, active trading day

        ROUND(
            t.high - t.low,
            4
        ) / NULLIF(t.close, 0) * 100                   AS volatility_pct,
        -- Intraday volatility as percentage of closing price
        -- Formula: (high - low) / close * 100
        -- Example: high=190.12, low=188.90, close=189.87
        --          volatility = 1.22 / 189.87 * 100 = 0.643%
        -- High volatility_pct = big price swings during this candle

        -- ── METADATA ──────────────────────────────────────────

        t.source_file,
        -- S3 file this record came from

        t.loaded_at,
        -- When record entered RAW layer

        t.ingestion_timestamp,
        -- When FastAPI fetched this from yFinance

        CURRENT_TIMESTAMP()                             AS dbt_updated_at
        -- When dbt last updated this row

    FROM trades t

    LEFT JOIN tickers tk
        ON t.ticker = tk.ticker
        -- LEFT JOIN preserves all trade records
        -- even if a ticker has no entry in DIM_TICKER
        -- This happens if fundamentals were never fetched for a ticker

    LEFT JOIN dates d
        ON t.trade_date = d.date_day
        -- LEFT JOIN preserves all trade records
        -- even if trade_date has no entry in DIM_DATE
        -- This should not happen since DIM_DATE covers 2020-2030

)

SELECT * FROM joined

-- ############################################################################
-- SAMPLE OUTPUT (one row):
--
-- ticker              : AAPL
-- candle_timestamp    : 2024-03-15 14:30:00.000 +0000
-- trade_date          : 2024-03-15
-- open                : 189.45
-- high                : 190.12
-- low                 : 188.90
-- close               : 189.87
-- volume              : 2300000
-- is_bullish          : TRUE
-- price_range         : 1.22
-- candle_return_pct   : 0.2216
-- typical_price       : 189.6300
-- company_name        : Apple Inc.
-- sector              : Technology
-- industry            : Consumer Electronics
-- market_cap_category : MEGA_CAP
-- pe_category         : GROWTH
-- has_dividend        : TRUE
-- year                : 2024
-- quarter             : 1
-- month_number        : 3
-- month_name          : March
-- day_of_week         : 5
-- day_name            : Friday
-- week_of_year        : 11
-- year_month          : 2024-03
-- year_quarter        : 2024-1
-- is_weekend          : FALSE
-- is_trading_day      : TRUE
-- season              : SPRING
-- dollar_volume       : 436149000.00
-- volatility_pct      : 0.6426
-- source_file         : raw/trades/AAPL/2024-03-15.json
-- dbt_updated_at      : 2024-03-15 15:00:00.000
-- ############################################################################