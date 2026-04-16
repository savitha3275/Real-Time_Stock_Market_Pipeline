-- ############################################################################
-- FILE: transformation/stockstream/models/fct/fct_quotes.sql
--
-- PURPOSE:
--   Creates the fact table for real-time quote snapshots.
--   Joins STG_QUOTES with DIM_TICKER and DIM_DATE to produce
--   a fully enriched, analytically ready quotes fact table.
--
-- SOURCE:
--   STAGING.STG_QUOTES       cleaned quote snapshots
--   DIM.DIM_TICKER            company info per ticker
--   DIM.DIM_DATE              calendar attributes per date
--
-- DESTINATION:
--   STOCKSTREAM.FCT.FCT_QUOTES
--
-- DIFFERENCE FROM FCT_TRADES:
--   FCT_TRADES  one row per candle (390 rows per ticker per day)
--               historical price history
--               OHLCV data
--
--   FCT_QUOTES  one row per quote snapshot (fewer rows)
--               current market state at a point in time
--               bid, ask, spread, daily change
--
-- GRAIN:
--   One row per ticker per ingestion_timestamp.
--   Each row = one quote snapshot captured by our producer.
--
-- MATERIALIZATION:
--   table — physical table, data stored in Snowflake
--
-- HOW TO RUN:
--   dbt run --select fct_quotes
--
-- HOW TO TEST:
--   dbt test --select fct_quotes
-- ############################################################################


{{ config(
    materialized='table',
    schema='FCT'
) }}


WITH quotes AS (

    SELECT *
    FROM {{ ref('stg_quotes') }}
    -- References STAGING.STG_QUOTES
    -- dbt runs stg_quotes before fct_quotes automatically

),

tickers AS (

    SELECT *
    FROM {{ ref('dim_ticker') }}
    -- References DIM.DIM_TICKER

),

dates AS (

    SELECT *
    FROM {{ ref('dim_date') }}
    -- References DIM.DIM_DATE

),

joined AS (

    SELECT

        -- ── IDENTIFIERS ───────────────────────────────────────

        q.ticker,
        -- Stock symbol
        -- Example: "AAPL"

        q.ingestion_timestamp,
        -- Exact moment this quote snapshot was captured
        -- This is the grain of FCT_QUOTES
        -- Each producer poll creates one snapshot per ticker

        q.quote_date,
        -- Date portion of ingestion_timestamp
        -- Used to join with DIM_DATE

        -- ── PRICE FACTS ───────────────────────────────────────

        q.current_price,
        -- Most recent traded price at snapshot time

        q.previous_close,
        -- Yesterday's official closing price

        q.bid,
        -- Best buy offer at snapshot time
        -- 0.0 outside market hours

        q.ask,
        -- Best sell offer at snapshot time
        -- 0.0 outside market hours

        q.bid_size,
        -- Shares available at bid price
        -- NULL if not reported

        q.ask_size,
        -- Shares available at ask price
        -- NULL if not reported

        -- ── MARKET STATE ──────────────────────────────────────

        q.market_state,
        -- REGULAR / PRE / POST / CLOSED / UNKNOWN

        q.is_market_open,
        -- TRUE only during REGULAR trading hours

        -- ── DERIVED METRICS ───────────────────────────────────

        q.spread,
        -- ask - bid in dollars

        q.spread_pct,
        -- spread / current_price * 100

        q.daily_change_pct,
        -- (current_price - previous_close) / previous_close * 100

        q.daily_change_abs,
        -- current_price - previous_close in dollars

        q.price_direction,
        -- UP / DOWN / FLAT

        -- ── ADDITIONAL COMPUTED METRICS ───────────────────────

        ROUND(
            CASE
                WHEN q.previous_close > 0
                THEN ABS(q.daily_change_pct)
                ELSE NULL
            END,
            4
        )                                               AS abs_daily_change_pct,
        -- Absolute value of daily change percentage
        -- Used for volatility analysis regardless of direction
        -- Example: -2.5% and +2.5% both show as 2.5%
        -- Useful for identifying high-volatility days

        CASE
            WHEN q.current_price > 0
                 AND q.bid > 0
                 AND q.ask > 0
            THEN TRUE
            ELSE FALSE
        END                                             AS has_active_market,
        -- TRUE when we have valid price, bid, and ask
        -- FALSE outside market hours or for illiquid stocks
        -- Used to filter snapshots with meaningful market data

        ROUND(
            (q.bid + q.ask) / NULLIF(2, 0),
            4
        )                                               AS mid_price,
        -- Midpoint between bid and ask
        -- More accurate than current_price for illiquid stocks
        -- Formula: (bid + ask) / 2
        -- Example: bid=189.40, ask=189.50 → mid=189.45

        -- ── COMPANY DIMENSION ATTRIBUTES ──────────────────────

        tk.company_name,
        tk.sector,
        tk.industry,
        tk.market_cap_category,
        tk.pe_category,
        tk.has_dividend,
        tk.fifty_two_week_high,
        tk.fifty_two_week_low,

        -- ── DISTANCE FROM 52-WEEK RANGE ───────────────────────

        ROUND(
            CASE
                WHEN tk.fifty_two_week_high > 0
                THEN (
                    tk.fifty_two_week_high - q.current_price
                ) / tk.fifty_two_week_high * 100
                ELSE NULL
            END,
            2
        )                                               AS pct_below_52w_high,
        -- How far current price is below the 52-week high
        -- Formula: (52w_high - current_price) / 52w_high * 100
        -- 0% = trading at 52-week high
        -- 50% = trading at half of 52-week high (big drawdown)
        -- Negative = above 52-week high (new high being set)

        ROUND(
            CASE
                WHEN tk.fifty_two_week_low > 0
                THEN (
                    q.current_price - tk.fifty_two_week_low
                ) / tk.fifty_two_week_low * 100
                ELSE NULL
            END,
            2
        )                                               AS pct_above_52w_low,
        -- How far current price is above the 52-week low
        -- Formula: (current_price - 52w_low) / 52w_low * 100
        -- 0% = trading at 52-week low (very depressed)
        -- 100% = trading at double the 52-week low (strong recovery)

        -- ── DATE DIMENSION ATTRIBUTES ─────────────────────────

        d.year,
        d.quarter,
        d.month_number,
        d.month_name,
        d.day_of_week,
        d.day_name,
        d.year_month,
        d.year_quarter,
        d.is_weekend,
        d.is_trading_day,
        d.season,

        -- ── METADATA ──────────────────────────────────────────

        q.source_file,
        q.loaded_at,
        CURRENT_TIMESTAMP()                             AS dbt_updated_at

    FROM quotes q

    LEFT JOIN tickers tk
        ON q.ticker = tk.ticker
        -- LEFT JOIN preserves all quote records
        -- even if ticker has no DIM_TICKER entry

    LEFT JOIN dates d
        ON q.quote_date = d.date_day
        -- LEFT JOIN preserves all quote records
        -- even if date has no DIM_DATE entry

)

SELECT * FROM joined

-- ############################################################################
-- SAMPLE OUTPUT (one row):
--
-- ticker              : AAPL
-- ingestion_timestamp : 2024-03-15 14:32:11.123 +0000
-- quote_date          : 2024-03-15
-- current_price       : 189.45
-- previous_close      : 187.23
-- bid                 : 189.40
-- ask                 : 189.50
-- bid_size            : 500
-- ask_size            : 300
-- market_state        : REGULAR
-- is_market_open      : TRUE
-- spread              : 0.1000
-- spread_pct          : 0.0528
-- daily_change_pct    : 1.1859
-- daily_change_abs    : 2.2200
-- price_direction     : UP
-- abs_daily_change_pct: 1.1859
-- has_active_market   : TRUE
-- mid_price           : 189.4500
-- company_name        : Apple Inc.
-- sector              : Technology
-- market_cap_category : MEGA_CAP
-- pe_category         : GROWTH
-- has_dividend        : TRUE
-- fifty_two_week_high : 198.23
-- fifty_two_week_low  : 124.17
-- pct_below_52w_high  : 4.43
-- pct_above_52w_low   : 52.67
-- year                : 2024
-- quarter             : 1
-- month_name          : March
-- day_name            : Friday
-- is_trading_day      : TRUE
-- season              : SPRING
-- dbt_updated_at      : 2024-03-15 15:00:00.000
-- ############################################################################