-- ############################################################################
-- FILE: transformation/stockstream/models/staging/stg_quotes.sql
--
-- PURPOSE:
--   Cleans and types the raw quote snapshot data from RAW.QUOTES.
--   Extracts individual fields from the VARIANT raw_data column.
--
-- SOURCE:
--   RAW.QUOTES — raw JSON loaded from S3
--   Each row = one quote snapshot for one ticker at one moment
--
-- DESTINATION:
--   STOCKSTREAM.STAGING.STG_QUOTES
--
-- WHAT THIS MODEL DOES:
--   1. Extracts fields from VARIANT raw_data column
--   2. Casts each field to correct data type
--   3. Handles nulls with sensible defaults
--   4. Adds derived fields:
--        spread            = ask - bid
--        spread_pct        = spread / current_price * 100
--        daily_change_pct  = (current_price - previous_close) / previous_close * 100
--        is_market_open    = market_state == REGULAR
--   5. Filters out records with null ticker or price
--
-- MATERIALIZATION:
--   view — lightweight, no storage cost
--   Always reflects latest RAW.QUOTES data
--
-- HOW TO RUN:
--   dbt run --select stg_quotes
--
-- HOW TO TEST:
--   dbt test --select stg_quotes
-- ############################################################################


{{ config(
    materialized='view',
    schema='STAGING'
) }}


WITH raw_quotes AS (

    SELECT
        raw_data,
        source_file,
        loaded_at
    FROM {{ source('raw', 'quotes') }}
    -- References STOCKSTREAM.RAW.QUOTES
    -- Defined in models/staging/sources.yml

),

cleaned AS (

    SELECT

        -- ── IDENTIFIERS ───────────────────────────────────────

        raw_data:ticker::VARCHAR                        AS ticker,
        -- Stock symbol
        -- Example: "AAPL", "GOOGL", "MSFT"

        -- ── TIMESTAMPS ────────────────────────────────────────

        raw_data:ingestion_timestamp::TIMESTAMP_TZ      AS ingestion_timestamp,
        -- When our FastAPI fetched this quote snapshot
        -- Quotes do not have a market timestamp like trades do
        -- The ingestion_timestamp IS the snapshot time

        TRY_TO_DATE(
            raw_data:ingestion_timestamp::VARCHAR,
            'YYYY-MM-DD"T"HH24:MI:SS'
        )                                               AS quote_date,
        -- Date portion of the snapshot
        -- Used for daily aggregations in fct and mart models

        -- ── PRICE DATA ────────────────────────────────────────

        raw_data:current_price::FLOAT                   AS current_price,
        -- Most recent traded price at the time of snapshot
        -- This is what most people mean by "the stock price"

        raw_data:previous_close::FLOAT                  AS previous_close,
        -- Official closing price from the previous trading day
        -- Used to calculate daily change percentage

        COALESCE(raw_data:bid::FLOAT, 0.0)              AS bid,
        -- Highest price a buyer is willing to pay right now
        -- COALESCE replaces NULL with 0.0
        -- NULL happens outside market hours when no active bids exist

        COALESCE(raw_data:ask::FLOAT, 0.0)              AS ask,
        -- Lowest price a seller is willing to accept right now
        -- COALESCE replaces NULL with 0.0
        -- NULL happens outside market hours when no active asks exist

        raw_data:bid_size::INTEGER                      AS bid_size,
        -- Number of shares available at the bid price
        -- NULL if not reported by Yahoo Finance

        raw_data:ask_size::INTEGER                      AS ask_size,
        -- Number of shares available at the ask price
        -- NULL if not reported by Yahoo Finance

        COALESCE(
            raw_data:market_state::VARCHAR,
            'UNKNOWN'
        )                                               AS market_state,
        -- Current trading session state
        -- REGULAR  = normal trading hours 9:30 AM - 4:00 PM ET
        -- PRE      = pre-market trading
        -- POST     = after-hours trading
        -- CLOSED   = market is closed
        -- UNKNOWN  = not reported by Yahoo Finance (our default)

        -- ── DERIVED FIELDS ────────────────────────────────────

        ROUND(
            COALESCE(raw_data:ask::FLOAT, 0.0)
            - COALESCE(raw_data:bid::FLOAT, 0.0),
            4
        )                                               AS spread,
        -- Bid-ask spread = ask - bid
        -- The cost of executing an immediate trade
        -- Wide spread = illiquid stock or volatile market
        -- Narrow spread = liquid stock, tight market
        -- Example: ask=189.50, bid=189.40 → spread=0.10

        ROUND(
            CASE
                WHEN raw_data:current_price::FLOAT > 0
                THEN (
                    COALESCE(raw_data:ask::FLOAT, 0.0)
                    - COALESCE(raw_data:bid::FLOAT, 0.0)
                ) / raw_data:current_price::FLOAT * 100
                ELSE NULL
            END,
            4
        )                                               AS spread_pct,
        -- Spread as a percentage of current price
        -- More meaningful than raw spread for comparing stocks
        -- spread_pct = spread / current_price * 100
        -- Example: spread=0.10, price=189.45
        --          spread_pct = 0.10 / 189.45 * 100 = 0.053%
        -- < 0.1% = very liquid
        -- > 1.0% = illiquid or volatile

        ROUND(
            CASE
                WHEN raw_data:previous_close::FLOAT > 0
                THEN (
                    raw_data:current_price::FLOAT
                    - raw_data:previous_close::FLOAT
                ) / raw_data:previous_close::FLOAT * 100
                ELSE NULL
            END,
            4
        )                                               AS daily_change_pct,
        -- Daily price change as a percentage
        -- Formula: (current_price - previous_close) / previous_close * 100
        -- Example: current=189.45, previous_close=187.23
        --          daily_change_pct = (189.45-187.23)/187.23*100 = 1.186%
        -- Positive = stock is up today
        -- Negative = stock is down today

        ROUND(
            raw_data:current_price::FLOAT
            - raw_data:previous_close::FLOAT,
            4
        )                                               AS daily_change_abs,
        -- Absolute daily price change in dollars
        -- Formula: current_price - previous_close
        -- Example: 189.45 - 187.23 = 2.22
        -- Used alongside daily_change_pct for full picture

        CASE
            WHEN raw_data:market_state::VARCHAR = 'REGULAR'
            THEN TRUE
            ELSE FALSE
        END                                             AS is_market_open,
        -- TRUE only during regular trading hours
        -- FALSE during pre-market, after-hours, or closed
        -- Used to filter out non-regular-hours data in analysis

        CASE
            WHEN raw_data:current_price::FLOAT
                 > raw_data:previous_close::FLOAT
            THEN 'UP'
            WHEN raw_data:current_price::FLOAT
                 < raw_data:previous_close::FLOAT
            THEN 'DOWN'
            ELSE 'FLAT'
        END                                             AS price_direction,
        -- Simple directional indicator for the day
        -- UP   = trading above yesterday's close
        -- DOWN = trading below yesterday's close
        -- FLAT = exactly at yesterday's close (rare)

        -- ── METADATA ──────────────────────────────────────────

        source_file,
        loaded_at

    FROM raw_quotes

),

filtered AS (

    SELECT *
    FROM cleaned
    WHERE
        ticker IS NOT NULL
        -- Remove records where ticker could not be extracted

        AND current_price IS NOT NULL
        -- Remove records with no price data
        -- A quote without a price is meaningless

        AND current_price > 0
        -- Remove records with zero or negative price
        -- Physically impossible for a stock price

        AND ingestion_timestamp IS NOT NULL
        -- Remove records with no timestamp

)

SELECT * FROM filtered

-- ############################################################################
-- SAMPLE OUTPUT:
--
-- ticker            : AAPL
-- ingestion_timestamp: 2024-03-15 14:32:11.123 +0000
-- quote_date        : 2024-03-15
-- current_price     : 189.45
-- previous_close    : 187.23
-- bid               : 189.40
-- ask               : 189.50
-- bid_size          : 500
-- ask_size          : 300
-- market_state      : REGULAR
-- spread            : 0.1000
-- spread_pct        : 0.0528
-- daily_change_pct  : 1.1859
-- daily_change_abs  : 2.2200
-- is_market_open    : TRUE
-- price_direction   : UP
-- source_file       : raw/quotes/AAPL/2024-03-15.json
-- loaded_at         : 2024-03-15 14:32:11.123
-- ############################################################################