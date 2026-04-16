##############################################################################
# ingestion/yfinance_api/routers/quotes.py
#
# PURPOSE:
#   Defines the GET /quotes/{ticker} endpoint.
#   Returns a real-time snapshot of a stock's current price,
#   bid, ask, and market state at the exact moment of the API call.
#
# DIFFERENCE FROM TRADES:
#   trades.py → returns HISTORICAL candles (list of OHLCV records)
#               multiple records per call
#               each record = one time interval in the past
#
#   quotes.py → returns CURRENT market state (one snapshot)
#               one record per call
#               the record = right now, this exact moment
#
# EXAMPLE REQUEST:
#   GET http://localhost:8000/quotes/AAPL
#
# EXAMPLE RESPONSE:
#   {
#     "ticker": "AAPL",
#     "current_price": 189.45,
#     "previous_close": 187.23,
#     "bid": 189.40,
#     "ask": 189.50,
#     "bid_size": 500,
#     "ask_size": 300,
#     "market_state": "REGULAR",
#     "ingestion_timestamp": "2024-03-15T14:32:11.123456+00:00"
#   }
#
# HOW KAFKA PRODUCER USES THIS:
#   Producer calls this endpoint every 60 seconds per ticker.
#   Each response is ONE record published directly to
#   stocks.quotes Kafka topic — no splitting needed.
#   Unlike trades, this is already a single record not a list.
##############################################################################


# ─────────────────────────────────────────────────────────────
# IMPORTS
# ─────────────────────────────────────────────────────────────

from fastapi import APIRouter, HTTPException
# APIRouter     — groups all /quotes endpoints together
# HTTPException — returns proper HTTP error responses

from datetime import datetime, timezone
# Used to stamp exactly when we fetched this quote from yFinance
# Always UTC — never local time in data pipelines

import yfinance as yf
# yf.Ticker(ticker).info returns a dictionary of current market data.
# This is different from yf.download() used in trades.py:
#   yf.download()      → historical OHLCV DataFrame (multiple rows)
#   yf.Ticker().info   → current snapshot dictionary (one record)
# Both are free, no API key required.

from models.schemas import QuoteRecord
# Pydantic model that defines and validates the quote response shape.
# FastAPI uses this to validate and serialize the response.

from core.config import VALID_TICKERS
# Set of allowed ticker symbols for input validation.
# Imported directly — we don't need the full settings object here.


# ─────────────────────────────────────────────────────────────
# ROUTER SETUP
# ─────────────────────────────────────────────────────────────

router = APIRouter(
    prefix="/quotes",
    # All endpoints in this file are prefixed with /quotes
    # @router.get("/{ticker}") → GET /quotes/{ticker}

    tags=["Quotes"],
    # Groups all quote endpoints under "Quotes" in Swagger UI
)


# ─────────────────────────────────────────────────────────────
# ENDPOINT: GET /quotes/{ticker}
#
# Returns ONE QuoteRecord — a snapshot of current market state.
# response_model=QuoteRecord (not a list) because this endpoint
# always returns exactly one record per ticker per call.
# ─────────────────────────────────────────────────────────────

@router.get(
    "/{ticker}",
    response_model=QuoteRecord,
    summary="Fetch real-time quote snapshot for a ticker",
    description="""
    Returns current bid, ask, price, and market state for the
    requested ticker at the exact moment of the API call.
    The Kafka producer calls this endpoint on a schedule and
    publishes the result to the stocks.quotes Kafka topic.
    """,
)
def get_quote(ticker: str):
    # No Query parameters here — unlike trades, quotes have no
    # period or interval. A quote is always "right now".

    ##########################################################################
    # STEP 1 — NORMALIZE AND VALIDATE TICKER
    ##########################################################################

    ticker = ticker.upper()
    # Normalize: "aapl" → "AAPL"

    if ticker not in VALID_TICKERS:
        raise HTTPException(
            status_code=404,
            detail=(
                f"Ticker '{ticker}' is not supported. "
                f"Valid tickers: {sorted(VALID_TICKERS)}"
            ),
        )


    ##########################################################################
    # STEP 2 — FETCH QUOTE DATA FROM YFINANCE
    #
    # yf.Ticker(ticker).info returns a large Python dictionary.
    # It contains 100+ keys covering both current market data
    # AND fundamental data (PE ratio, market cap, etc.).
    #
    # We extract only the quote-related keys here.
    # The fundamentals router extracts the fundamental keys separately.
    #
    # Keys we use for quotes:
    #   currentPrice      → last traded price
    #   regularMarketPrice → fallback for currentPrice
    #   previousClose     → yesterday's closing price
    #   bid               → best buy offer
    #   ask               → best sell offer
    #   bidSize           → shares available at bid
    #   askSize           → shares available at ask
    #   marketState       → REGULAR / PRE / POST / CLOSED
    ##########################################################################

    try:
        ticker_obj = yf.Ticker(ticker)
        # Creates a Ticker object for the requested symbol.
        # No network call happens here — this is lazy initialization.
        # The object just holds the ticker symbol for now.

        info = ticker_obj.info
        # THIS is where the network call happens.
        # Fetches the full info dictionary from Yahoo Finance.
        # Can be slow (1-3 seconds) depending on Yahoo Finance load.

    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"yFinance error while fetching quote for {ticker}: {str(e)}",
        )


    ##########################################################################
    # STEP 3 — VALIDATE RESPONSE
    #
    # info can be empty or missing currentPrice when:
    #   - Yahoo Finance is rate limiting our requests
    #   - The ticker exists but has no active trading data
    #   - Yahoo Finance API is temporarily unavailable
    #   - Market is closed and Yahoo returns limited data
    ##########################################################################

    if not info:
        raise HTTPException(
            status_code=404,
            detail=(
                f"No quote data returned for '{ticker}'. "
                f"Yahoo Finance may be rate limiting or market is closed."
            ),
        )

    # Try currentPrice first, fall back to regularMarketPrice.
    # Yahoo Finance uses different keys depending on:
    #   - Whether the market is currently open
    #   - The type of security (stock vs ETF vs index)
    current_price = info.get("currentPrice") or info.get("regularMarketPrice")

    if not current_price:
        raise HTTPException(
            status_code=404,
            detail=(
                f"Could not determine current price for '{ticker}'. "
                f"Market may be closed or data unavailable."
            ),
        )


    ##########################################################################
    # STEP 4 — BUILD AND RETURN QUOTERECORD
    #
    # Extract specific fields from the info dictionary.
    # Use .get(key, default) for all optional fields so we never
    # crash if Yahoo Finance omits a field in their response.
    ##########################################################################

    return QuoteRecord(
        ticker=ticker,

        current_price=round(float(current_price), 4),
        # The last traded price — most important field.
        # round to 4 decimal places for consistency.

        previous_close=round(float(info.get("previousClose", 0.0)), 4),
        # Yesterday's closing price.
        # Default 0.0 if not available — consumer handles this.

        bid=round(float(info.get("bid", 0.0)), 4),
        # Best buy offer right now.
        # 0.0 when market is closed — no active bids.

        ask=round(float(info.get("ask", 0.0)), 4),
        # Best sell offer right now.
        # 0.0 when market is closed — no active asks.

        bid_size=info.get("bidSize"),
        # Shares at bid price — None if not reported.
        # No conversion needed — already int or None.

        ask_size=info.get("askSize"),
        # Shares at ask price — None if not reported.

        market_state=info.get("marketState"),
        # REGULAR / PRE / POST / CLOSED — None if not reported.
        # Downstream consumers use this to filter non-regular hours.

        ingestion_timestamp=datetime.now(timezone.utc).isoformat(),
        # Exact UTC moment we fetched this quote.
        # Each call produces a unique timestamp — not shared
        # across tickers like in trades.py (each quote is independent).
    )