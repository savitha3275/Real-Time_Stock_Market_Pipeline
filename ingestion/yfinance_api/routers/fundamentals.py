##############################################################################
# ingestion/yfinance_api/routers/fundamentals.py
#
# PURPOSE:
#   Defines the GET /fundamentals/{ticker} endpoint.
#   Returns key financial metrics for a company:
#   PE ratio, market cap, EPS, dividend yield, 52-week range,
#   sector, and industry.
#
# DIFFERENCE FROM TRADES AND QUOTES:
#   trades.py       → price HISTORY    → changes every minute
#   quotes.py       → price RIGHT NOW  → changes every second
#   fundamentals.py → company METRICS  → changes every quarter
#
# POLLING FREQUENCY:
#   Because fundamentals change slowly, the Kafka producer
#   calls this endpoint much less frequently than trades or quotes.
#   Once per day per ticker is sufficient.
#   Calling it every minute would waste API calls and return
#   identical data 99% of the time.
#
# EXAMPLE REQUEST:
#   GET http://localhost:8000/fundamentals/AAPL
#
# EXAMPLE RESPONSE:
#   {
#     "ticker": "AAPL",
#     "company_name": "Apple Inc.",
#     "sector": "Technology",
#     "industry": "Consumer Electronics",
#     "market_cap": 2950000000000.0,
#     "pe_ratio": 28.5,
#     "forward_pe": 25.2,
#     "eps": 6.43,
#     "dividend_yield": 0.0052,
#     "fifty_two_week_high": 198.23,
#     "fifty_two_week_low": 124.17,
#     "ingestion_timestamp": "2024-03-15T14:32:11.123456+00:00"
#   }
#
# HOW KAFKA PRODUCER USES THIS:
#   Producer calls this endpoint once per day per ticker.
#   Each response is ONE record published to
#   stocks.fundamentals Kafka topic.
##############################################################################


# ─────────────────────────────────────────────────────────────
# IMPORTS
# ─────────────────────────────────────────────────────────────

from fastapi import APIRouter, HTTPException
# APIRouter     — groups all /fundamentals endpoints together
# HTTPException — returns proper HTTP error responses

from datetime import datetime, timezone
# Used to stamp exactly when we fetched this data from yFinance
# Always UTC — critical for consistent timestamps across pipeline

import yfinance as yf
# Same approach as quotes.py — uses yf.Ticker(ticker).info
# The info dictionary contains both quote AND fundamental data.
# We extract only the fundamental keys here.
# quotes.py extracts the price/bid/ask keys from the same dictionary.

from models.schemas import FundamentalsRecord
# Pydantic model that defines and validates the fundamentals response.

from core.config import VALID_TICKERS
# Set of allowed ticker symbols for input validation.


# ─────────────────────────────────────────────────────────────
# ROUTER SETUP
# ─────────────────────────────────────────────────────────────

router = APIRouter(
    prefix="/fundamentals",
    # All endpoints prefixed with /fundamentals
    # @router.get("/{ticker}") → GET /fundamentals/{ticker}

    tags=["Fundamentals"],
    # Groups all fundamentals endpoints under "Fundamentals"
    # in the Swagger UI at /docs
)


# ─────────────────────────────────────────────────────────────
# ENDPOINT: GET /fundamentals/{ticker}
#
# Returns ONE FundamentalsRecord for the requested ticker.
# response_model=FundamentalsRecord (not a list) because
# this endpoint always returns exactly one record per ticker.
# ─────────────────────────────────────────────────────────────

@router.get(
    "/{ticker}",
    response_model=FundamentalsRecord,
    summary="Fetch fundamental financial metrics for a ticker",
    description="""
    Returns key fundamental metrics for the requested ticker.
    Includes PE ratio, market cap, EPS, dividend yield, sector,
    and industry. These values change quarterly — the Kafka producer
    calls this endpoint once per day and publishes to
    the stocks.fundamentals Kafka topic.
    """,
)
def get_fundamentals(ticker: str):

    ##########################################################################
    # STEP 1 — NORMALIZE AND VALIDATE TICKER
    ##########################################################################

    ticker = ticker.upper()
    # Normalize: "aapl" → "AAPL", "Tsla" → "TSLA"

    if ticker not in VALID_TICKERS:
        raise HTTPException(
            status_code=404,
            detail=(
                f"Ticker '{ticker}' is not supported. "
                f"Valid tickers: {sorted(VALID_TICKERS)}"
            ),
        )


    ##########################################################################
    # STEP 2 — FETCH FUNDAMENTALS FROM YFINANCE
    #
    # We use yf.Ticker(ticker).info — same as quotes.py.
    # The difference is WHICH keys we extract from that dictionary.
    #
    # quotes.py extracts:
    #   currentPrice, bid, ask, bidSize, askSize, marketState
    #
    # fundamentals.py extracts:
    #   longName, sector, industry, marketCap, trailingPE,
    #   forwardPE, trailingEps, dividendYield,
    #   fiftyTwoWeekHigh, fiftyTwoWeekLow
    #
    # Both come from the SAME .info call.
    # Yahoo Finance returns everything in one large dictionary.
    ##########################################################################

    try:
        ticker_obj = yf.Ticker(ticker)
        # Lazy initialization — no network call yet.

        info = ticker_obj.info
        # Network call happens here.
        # Returns a dictionary with 100+ keys.

    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"yFinance error while fetching fundamentals for {ticker}: {str(e)}",
        )


    ##########################################################################
    # STEP 3 — VALIDATE RESPONSE
    #
    # info can be empty or incomplete when:
    #   - Yahoo Finance is rate limiting requests
    #   - The ticker is an ETF or index with no fundamental data
    #   - Yahoo Finance API is temporarily unavailable
    ##########################################################################

    if not info:
        raise HTTPException(
            status_code=404,
            detail=(
                f"No fundamental data returned for '{ticker}'. "
                f"Yahoo Finance may be rate limiting."
            ),
        )

    # Check for the most basic identifier.
    # If even the company name is missing, the response is not useful.
    if not info.get("longName") and not info.get("shortName"):
        raise HTTPException(
            status_code=404,
            detail=f"Could not retrieve company information for '{ticker}'.",
        )


    ##########################################################################
    # STEP 4 — SAFE FLOAT CONVERSION HELPER
    #
    # Many fundamental fields can be None in the info dictionary.
    # Examples:
    #   - Companies with negative earnings have no PE ratio
    #   - Growth stocks that pay no dividend have no dividend_yield
    #   - Newly listed companies may have incomplete data
    #
    # We define a helper function to safely convert these values
    # to float without crashing when the value is None or invalid.
    #
    # Why define it inside the function:
    #   It is only used here — no need to expose it globally.
    #   Keeping it local makes the code easier to read and test.
    ##########################################################################

    def safe_float(value) -> float | None:
        """
        Safely converts a value to float rounded to 4 decimal places.
        Returns None if the value is None or cannot be converted.

        Args:
            value: Any value from the yFinance info dictionary.

        Returns:
            float: Rounded to 4 decimal places.
            None:  If value is None, empty, or not a number.

        Examples:
            safe_float(28.5)    → 28.5
            safe_float(None)    → None
            safe_float("N/A")   → None
            safe_float(0)       → 0.0
        """
        if value is None:
            return None
        try:
            return round(float(value), 4)
        except (TypeError, ValueError):
            # TypeError  — value cannot be converted to float
            #              e.g. a list or dict was passed
            # ValueError — value is a string that is not a number
            #              e.g. "N/A" or "—"
            return None


    ##########################################################################
    # STEP 5 — BUILD AND RETURN FUNDAMENTALSRECORD
    #
    # Extract specific fields from the info dictionary.
    # Use safe_float() for all numeric optional fields.
    # Use .get(key) for string optional fields — returns None if missing.
    ##########################################################################

    return FundamentalsRecord(
        ticker=ticker,

        company_name=info.get("longName") or info.get("shortName"),
        # Try longName first ("Apple Inc.").
        # Fall back to shortName ("Apple") if longName is missing.
        # or operator returns the first truthy value.

        sector=info.get("sector"),
        # "Technology", "Healthcare", "Financial Services", etc.
        # None for ETFs and indices — they span multiple sectors.

        industry=info.get("industry"),
        # More specific than sector.
        # AAPL: Sector=Technology, Industry=Consumer Electronics
        # MSFT: Sector=Technology, Industry=Software—Application

        market_cap=safe_float(info.get("marketCap")),
        # Total market value = current_price × shares_outstanding
        # Apple ≈ $2.95 trillion = 2950000000000.0
        # Use safe_float because marketCap can be None for small companies.

        pe_ratio=safe_float(info.get("trailingPE")),
        # Price-to-Earnings ratio based on trailing 12 months.
        # pe = current_price / earnings_per_share
        # None for companies with negative earnings.
        # yFinance key is "trailingPE" not "pe_ratio".

        forward_pe=safe_float(info.get("forwardPE")),
        # PE based on projected future earnings.
        # forward_pe < trailing_pe → earnings expected to grow.
        # yFinance key is "forwardPE".

        eps=safe_float(info.get("trailingEps")),
        # Earnings Per Share over trailing 12 months.
        # eps = total_net_profit / shares_outstanding
        # yFinance key is "trailingEps".

        dividend_yield=safe_float(info.get("dividendYield")),
        # Annual dividend as fraction of current price.
        # 0.0052 = 0.52% yield.
        # None for stocks that pay no dividend.
        # yFinance key is "dividendYield".

        fifty_two_week_high=safe_float(info.get("fiftyTwoWeekHigh")),
        # Highest price in the last 52 weeks.
        # yFinance key is "fiftyTwoWeekHigh" (camelCase).

        fifty_two_week_low=safe_float(info.get("fiftyTwoWeekLow")),
        # Lowest price in the last 52 weeks.
        # yFinance key is "fiftyTwoWeekLow" (camelCase).

        ingestion_timestamp=datetime.now(timezone.utc).isoformat(),
        # Exact UTC moment we fetched this data.
        # Used for data lineage — when did we ingest this record.
    )