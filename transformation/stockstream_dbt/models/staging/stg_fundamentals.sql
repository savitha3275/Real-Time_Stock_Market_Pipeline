-- ############################################################################
-- FILE: transformation/stockstream/models/staging/stg_fundamentals.sql
--
-- PURPOSE:
--   Cleans and types the raw company fundamentals from RAW.FUNDAMENTALS.
--   Extracts individual fields from the VARIANT raw_data column.
--
-- SOURCE:
--   RAW.FUNDAMENTALS — raw JSON loaded from S3
--   Each row = one fundamentals snapshot for one ticker
--
-- DESTINATION:
--   STOCKSTREAM.STAGING.STG_FUNDAMENTALS
--
-- WHAT THIS MODEL DOES:
--   1. Extracts fields from VARIANT raw_data column
--   2. Casts each field to correct data type
--   3. Handles nulls — many fundamental fields are optional
--   4. Adds derived fields:
--        market_cap_category  large/mid/small cap classification
--        pe_category          value/growth/expensive classification
--        has_dividend         boolean flag for dividend payers
--   5. Filters out records with null ticker
--
-- MATERIALIZATION:
--   view — lightweight, no storage cost
--
-- HOW TO RUN:
--   dbt run --select stg_fundamentals
--
-- HOW TO TEST:
--   dbt test --select stg_fundamentals
-- ############################################################################


{{ config(
    materialized='view',
    schema='STAGING'
) }}


WITH raw_fundamentals AS (

    SELECT
        raw_data,
        source_file,
        loaded_at
    FROM {{ source('raw', 'fundamentals') }}
    -- References STOCKSTREAM.RAW.FUNDAMENTALS
    -- Defined in models/staging/sources.yml

),

cleaned AS (

    SELECT

        -- ── IDENTIFIERS ───────────────────────────────────────

        raw_data:ticker::VARCHAR                        AS ticker,
        -- Stock symbol
        -- Example: "AAPL", "GOOGL", "MSFT"

        COALESCE(
            raw_data:company_name::VARCHAR,
            raw_data:ticker::VARCHAR
        )                                               AS company_name,
        -- Full company name
        -- Example: "Apple Inc.", "Alphabet Inc."
        -- Falls back to ticker if company name is missing

        -- ── TIMESTAMPS ────────────────────────────────────────

        raw_data:ingestion_timestamp::TIMESTAMP_TZ      AS ingestion_timestamp,
        -- When our FastAPI fetched this fundamentals snapshot

        TRY_TO_DATE(
            raw_data:ingestion_timestamp::VARCHAR,
            'YYYY-MM-DD"T"HH24:MI:SS'
        )                                               AS snapshot_date,
        -- Date of this fundamentals snapshot
        -- Fundamentals change slowly — one snapshot per day is enough

        -- ── CLASSIFICATION ────────────────────────────────────

        COALESCE(
            raw_data:sector::VARCHAR,
            'Unknown'
        )                                               AS sector,
        -- Broad economic sector
        -- Example: "Technology", "Healthcare", "Financial Services"
        -- COALESCE replaces NULL with 'Unknown'
        -- NULL for ETFs and indices which span multiple sectors

        COALESCE(
            raw_data:industry::VARCHAR,
            'Unknown'
        )                                               AS industry,
        -- Specific industry within the sector
        -- Example: "Consumer Electronics", "Software—Application"
        -- More granular than sector

        -- ── VALUATION METRICS ─────────────────────────────────

        raw_data:market_cap::FLOAT                      AS market_cap,
        -- Total market value of all outstanding shares in USD
        -- market_cap = current_price × shares_outstanding
        -- NULL for newly listed or thinly traded companies

        raw_data:pe_ratio::FLOAT                        AS pe_ratio,
        -- Trailing Price-to-Earnings ratio
        -- pe = current_price / earnings_per_share
        -- NULL for companies with negative earnings
        -- Higher PE = more expensive or higher growth expected

        raw_data:forward_pe::FLOAT                      AS forward_pe,
        -- Forward PE based on projected future earnings
        -- forward_pe < pe_ratio = earnings expected to grow
        -- forward_pe > pe_ratio = earnings expected to shrink

        raw_data:eps::FLOAT                             AS eps,
        -- Earnings Per Share over trailing 12 months
        -- eps = total_net_profit / shares_outstanding
        -- Negative EPS = company is losing money

        raw_data:dividend_yield::FLOAT                  AS dividend_yield,
        -- Annual dividend as fraction of current price
        -- 0.0052 = 0.52% yield
        -- NULL for growth stocks that pay no dividend

        raw_data:fifty_two_week_high::FLOAT             AS fifty_two_week_high,
        -- Highest traded price in the last 52 weeks
        -- Used to gauge how far stock is from yearly peak

        raw_data:fifty_two_week_low::FLOAT              AS fifty_two_week_low,
        -- Lowest traded price in the last 52 weeks
        -- Large gap between high and low = high volatility stock

        -- ── DERIVED FIELDS ────────────────────────────────────

        CASE
            WHEN raw_data:market_cap::FLOAT >= 200000000000
            THEN 'MEGA_CAP'
            -- >= $200 billion: Apple, Microsoft, Google
            WHEN raw_data:market_cap::FLOAT >= 10000000000
            THEN 'LARGE_CAP'
            -- $10B - $200B: most S&P 500 companies
            WHEN raw_data:market_cap::FLOAT >= 2000000000
            THEN 'MID_CAP'
            -- $2B - $10B: mid-size companies
            WHEN raw_data:market_cap::FLOAT >= 300000000
            THEN 'SMALL_CAP'
            -- $300M - $2B: smaller companies
            WHEN raw_data:market_cap::FLOAT IS NOT NULL
            THEN 'MICRO_CAP'
            -- < $300M: very small companies
            ELSE 'UNKNOWN'
        END                                             AS market_cap_category,
        -- Classifies company by market capitalization size
        -- Used in mart_sector_performance for size-based analysis
        -- Standard Wall Street classification system

        CASE
            WHEN raw_data:pe_ratio::FLOAT IS NULL
            THEN 'NO_PE'
            -- Company has negative earnings — no meaningful PE
            WHEN raw_data:pe_ratio::FLOAT < 15
            THEN 'VALUE'
            -- PE < 15: considered cheap relative to earnings
            -- Traditional value investing territory
            WHEN raw_data:pe_ratio::FLOAT < 25
            THEN 'FAIR_VALUE'
            -- PE 15-25: fairly valued by historical standards
            WHEN raw_data:pe_ratio::FLOAT < 40
            THEN 'GROWTH'
            -- PE 25-40: investors paying premium for growth
            ELSE 'EXPENSIVE'
            -- PE > 40: very expensive, high growth expectations
        END                                             AS pe_category,
        -- Classifies stock valuation based on PE ratio
        -- Used in mart models for valuation analysis
        -- These thresholds are approximate — vary by sector

        CASE
            WHEN raw_data:dividend_yield::FLOAT IS NOT NULL
                 AND raw_data:dividend_yield::FLOAT > 0
            THEN TRUE
            ELSE FALSE
        END                                             AS has_dividend,
        -- TRUE if the company pays a dividend
        -- FALSE for growth stocks like TSLA, META (historically)
        -- Used to segment income stocks from growth stocks

        ROUND(
            COALESCE(raw_data:fifty_two_week_high::FLOAT, 0)
            - COALESCE(raw_data:fifty_two_week_low::FLOAT, 0),
            4
        )                                               AS fifty_two_week_range,
        -- 52-week high minus 52-week low
        -- Measures annual price volatility in dollar terms
        -- Wide range = highly volatile stock
        -- Narrow range = stable, low-volatility stock

        ROUND(
            CASE
                WHEN raw_data:fifty_two_week_low::FLOAT > 0
                THEN (
                    raw_data:fifty_two_week_high::FLOAT
                    - raw_data:fifty_two_week_low::FLOAT
                ) / raw_data:fifty_two_week_low::FLOAT * 100
                ELSE NULL
            END,
            2
        )                                               AS fifty_two_week_range_pct,
        -- 52-week range as percentage of the 52-week low
        -- More comparable across stocks of different price levels
        -- Formula: (high - low) / low * 100
        -- Example: high=200, low=150
        --          range_pct = (200-150)/150*100 = 33.33%

        -- ── METADATA ──────────────────────────────────────────

        source_file,
        loaded_at

    FROM raw_fundamentals

),

filtered AS (

    SELECT *
    FROM cleaned
    WHERE
        ticker IS NOT NULL
        -- Remove records where ticker could not be extracted

        AND ingestion_timestamp IS NOT NULL
        -- Remove records with no timestamp

)

SELECT * FROM filtered

-- ############################################################################
-- SAMPLE OUTPUT:
--
-- ticker                 : AAPL
-- company_name           : Apple Inc.
-- ingestion_timestamp    : 2024-03-15 14:32:11.123 +0000
-- snapshot_date          : 2024-03-15
-- sector                 : Technology
-- industry               : Consumer Electronics
-- market_cap             : 2950000000000.0
-- pe_ratio               : 28.5
-- forward_pe             : 25.2
-- eps                    : 6.43
-- dividend_yield         : 0.0052
-- fifty_two_week_high    : 198.23
-- fifty_two_week_low     : 124.17
-- market_cap_category    : MEGA_CAP
-- pe_category            : GROWTH
-- has_dividend           : TRUE
-- fifty_two_week_range   : 74.06
-- fifty_two_week_range_pct: 59.72
-- source_file            : raw/fundamentals/AAPL/2024-03-15.json
-- loaded_at              : 2024-03-15 14:32:11.123
-- ############################################################################