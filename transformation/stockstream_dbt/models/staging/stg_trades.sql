-- ############################################################################
-- FILE: transformation/stockstream/models/staging/stg_trades.sql
--
-- PURPOSE:
--   Cleans and types the raw OHLCV trade data from RAW.TRADES.
--   This is the first transformation layer after raw ingestion.
--
-- SOURCE:
--   RAW.TRADES — contains raw JSON loaded from S3
--   Each row has a VARIANT column (raw_data) with the full JSON object
--
-- DESTINATION:
--   STOCKSTREAM.STAGING.STG_TRADES
--   Created automatically by dbt when you run: dbt run
--
-- WHAT THIS MODEL DOES:
--   1. Extracts individual fields from the VARIANT raw_data column
--   2. Casts each field to the correct data type
--   3. Handles nulls with sensible defaults
--   4. Renames fields to snake_case convention
--   5. Adds derived fields (trade_date, is_bullish, price_range)
--   6. Filters out records with null ticker or timestamp
--
-- MATERIALIZATION:
--   view — defined in dbt_project.yml
--   This model is a SQL view — no data is physically stored.
--   Every time you query STG_TRADES, this SQL runs against RAW.TRADES.
--   Fast to rebuild, always reflects the latest raw data.
--
-- HOW TO RUN THIS MODEL ONLY:
--   cd transformation/stockstream
--   dbt run --select stg_trades
--
-- HOW TO RUN ALL STAGING MODELS:
--   dbt run --select staging
--
-- HOW TO RUN EVERYTHING:
--   dbt run
--
-- HOW TO TEST THIS MODEL:
--   dbt test --select stg_trades
--
-- EXPECTED OUTPUT:
--   Created view STOCKSTREAM.STAGING.STG_TRADES
-- ############################################################################


-- ─────────────────────────────────────────────────────────────
-- MODEL CONFIGURATION
--
-- This block overrides the default materialization set in
-- dbt_project.yml for this specific model.
-- We keep it as view here — lightweight, no storage cost.
-- ─────────────────────────────────────────────────────────────

{{ config(
    materialized='view',
    schema='STAGING'
) }}


-- ─────────────────────────────────────────────────────────────
-- MAIN QUERY
--
-- Reads from RAW.TRADES and extracts typed fields
-- from the raw_data VARIANT column.
--
-- Snowflake VARIANT extraction syntax:
--   raw_data:field_name::TYPE
--   raw_data = the VARIANT column
--   :field_name = extract this key from the JSON
--   ::TYPE = cast to this Snowflake data type
--
-- Example:
--   raw_data:ticker::VARCHAR  extracts "ticker" key as string
--   raw_data:open::FLOAT      extracts "open" key as float
-- ─────────────────────────────────────────────────────────────

WITH raw_trades AS (

    SELECT
        raw_data,
        -- The full JSON object from S3
        -- Example: {"ticker":"AAPL","open":189.45,"high":190.12,...}

        source_file,
        -- S3 file path this record came from
        -- Example: raw/trades/AAPL/2024-03-15.json

        loaded_at
        -- When this record was loaded into Snowflake RAW layer

    FROM {{ source('raw', 'trades') }}
    -- {{ source('raw', 'trades') }} is a dbt reference to RAW.TRADES
    -- 'raw' = source name defined in sources.yml (we create this next)
    -- 'trades' = table name inside that source
    -- dbt resolves this to: STOCKSTREAM.RAW.TRADES
    -- Using source() instead of hardcoding the table name allows
    -- dbt to track lineage and run source freshness checks

),

cleaned AS (

    SELECT

        -- ── IDENTIFIERS ───────────────────────────────────────

        raw_data:ticker::VARCHAR                        AS ticker,
        -- Stock symbol extracted from JSON
        -- Example: "AAPL", "GOOGL", "MSFT"
        -- VARCHAR allows any string length

        -- ── TIMESTAMPS ────────────────────────────────────────

        raw_data:timestamp::TIMESTAMP_TZ                AS candle_timestamp,
        -- When this candle opened — the market timestamp
        -- TIMESTAMP_TZ preserves timezone information
        -- Example: 2024-03-15T14:30:00+00:00

        raw_data:ingestion_timestamp::TIMESTAMP_TZ      AS ingestion_timestamp,
        -- When our FastAPI fetched this data from yFinance
        -- Different from candle_timestamp — this is our pipeline time

        TRY_TO_DATE(
            raw_data:timestamp::VARCHAR, 'YYYY-MM-DD"T"HH24:MI:SS'
        )                                               AS trade_date,
        -- Extracts just the date part from the candle timestamp
        -- Used for daily aggregations in fct and mart models
        -- TRY_TO_DATE returns NULL instead of error on bad input
        -- Example: 2024-03-15T14:30:00+00:00 → 2024-03-15

        -- ── PRICE DATA ────────────────────────────────────────

        raw_data:open::FLOAT                            AS open,
        -- Opening price at the start of the candle interval
        -- FLOAT allows decimal precision for stock prices

        raw_data:high::FLOAT                            AS high,
        -- Highest price reached during the candle interval

        raw_data:low::FLOAT                             AS low,
        -- Lowest price reached during the candle interval

        raw_data:close::FLOAT                           AS close,
        -- Closing price at the end of the candle interval
        -- This is the most referenced price in analysis

        raw_data:volume::INTEGER                        AS volume,
        -- Total shares traded during the candle interval
        -- INTEGER because shares are always whole numbers

        -- ── DERIVED FIELDS ────────────────────────────────────
        -- Fields computed from raw data — not in the original JSON
        -- These add analytical value without extra API calls

        CASE
            WHEN raw_data:close::FLOAT > raw_data:open::FLOAT
            THEN TRUE
            ELSE FALSE
        END                                             AS is_bullish,
        -- TRUE if the candle closed higher than it opened
        -- A bullish candle = buyers won during this interval
        -- A bearish candle = sellers won during this interval
        -- Used in mart models for momentum analysis

        ROUND(
            raw_data:high::FLOAT - raw_data:low::FLOAT,
            4
        )                                               AS price_range,
        -- High minus Low = the price range of this candle
        -- Measures volatility within the interval
        -- Wide range = high volatility
        -- Narrow range = low volatility, consolidation

        ROUND(
            (raw_data:close::FLOAT - raw_data:open::FLOAT)
            / NULLIF(raw_data:open::FLOAT, 0) * 100,
            4
        )                                               AS candle_return_pct,
        -- Percentage return within this single candle
        -- Formula: (close - open) / open * 100
        -- NULLIF(open, 0) prevents division by zero
        -- Example: open=189.45, close=190.12
        --          return = (190.12 - 189.45) / 189.45 * 100 = 0.35%
        -- Positive = bullish candle
        -- Negative = bearish candle

        ROUND(
            (raw_data:high::FLOAT + raw_data:low::FLOAT + raw_data:close::FLOAT)
            / 3,
            4
        )                                               AS typical_price,
        -- Typical Price = (High + Low + Close) / 3
        -- A common approximation for the average price of a candle
        -- Used in technical indicators like VWAP approximation

        -- ── METADATA ──────────────────────────────────────────

        source_file,
        -- S3 file path for data lineage tracking
        -- Allows tracing any row back to its source file

        loaded_at
        -- When this record entered the RAW layer
        -- Useful for monitoring pipeline freshness

    FROM raw_trades

),

filtered AS (

    SELECT *
    FROM cleaned
    WHERE
        ticker IS NOT NULL
        -- Remove records where ticker could not be extracted
        -- This should never happen but defensive filtering is good practice

        AND candle_timestamp IS NOT NULL
        -- Remove records with no timestamp
        -- A trade record without a timestamp is not useful

        AND open IS NOT NULL
        AND close IS NOT NULL
        -- Remove records missing price data
        -- Incomplete OHLCV records cannot be used in analysis

        AND volume IS NOT NULL
        AND volume >= 0
        -- Remove records with null or negative volume
        -- Negative volume is physically impossible

)

SELECT * FROM filtered
-- Final output — cleaned, typed, filtered trade records
-- This view is the foundation for fct_trades and mart models


-- ############################################################################
-- SAMPLE OUTPUT (what a row looks like after transformation):
--
-- ticker            : AAPL
-- candle_timestamp  : 2024-03-15 14:30:00.000 +0000
-- ingestion_timestamp: 2024-03-15 14:32:11.123 +0000
-- trade_date        : 2024-03-15
-- open              : 189.45
-- high              : 190.12
-- low               : 188.90
-- close             : 189.87
-- volume            : 2300000
-- is_bullish        : TRUE
-- price_range       : 1.22
-- candle_return_pct : 0.2216
-- typical_price     : 189.6300
-- source_file       : raw/trades/AAPL/2024-03-15.json
-- loaded_at         : 2024-03-15 14:32:11.123
-- ############################################################################