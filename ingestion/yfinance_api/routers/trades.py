##############################################################################
# ingestion/yfinance_api/routers/trades.py
#
# PURPOSE:
#   Defines the GET /trades/{ticker} endpoint.
#   Fetches OHLCV candlestick data from yFinance and returns it
#   as a JSON list of TradeRecord objects.
#
# WHAT IS OHLCV:
#   O — Open   price at the START of the time interval
#   H — High   HIGHEST price during the interval
#   L — Low    LOWEST price during the interval
#   C — Close  price at the END of the interval
#   V — Volume total shares traded during the interval
#
# EXAMPLE REQUEST:
#   GET http://localhost:8000/trades/AAPL
#   GET http://localhost:8000/trades/AAPL?period=5d&interval=5m
#
# EXAMPLE RESPONSE:
#   [
#     {
#       "ticker": "AAPL",
#       "timestamp": "2024-03-15T14:30:00+00:00",
#       "open": 189.45,
#       "high": 190.12,
#       "low": 188.90,
#       "close": 189.87,
#       "volume": 2300000,
#       "ingestion_timestamp": "2024-03-15T14:32:11.123456+00:00"
#     },
#     ... one item per minute ...
#   ]
#
# HOW KAFKA PRODUCER USES THIS:
#   The producer calls this endpoint every 60 seconds per ticker.
#   It receives the JSON list and publishes each item as a separate
#   Kafka message to the stocks.trades topic.
##############################################################################


# ─────────────────────────────────────────────────────────────
# IMPORTS
# ─────────────────────────────────────────────────────────────

from fastapi import APIRouter, HTTPException, Query
# APIRouter     — creates a mini router for this file
#                 groups all /trades endpoints together
#                 registered in main.py via app.include_router()
#
# HTTPException — raises HTTP error responses with correct status codes
#                 404 = not found (bad ticker, no data)
#                 500 = internal server error (yFinance failed)
#
# Query         — defines optional query parameters with defaults
#                 allows ?period=1d&interval=1m in the URL

from datetime import datetime, timezone
# datetime  — creates timestamp objects
# timezone  — ensures all timestamps are in UTC
#             ALWAYS use UTC in data pipelines
#             Never use local time — servers in different regions
#             would produce inconsistent timestamps

import yfinance as yf
# yfinance wraps the Yahoo Finance API.
# yf.download() fetches historical OHLCV data as a Pandas DataFrame.
# Free to use, no API key required.

import pandas
# pandas is used to detect MultiIndex columns returned by
# newer versions of yfinance (>= 0.2.38)

from models.schemas import TradeRecord
# Our Pydantic model — defines and validates the response shape.
# FastAPI uses this to serialize and validate the response.

from core.config import settings, VALID_TICKERS
# settings      — global config object
# VALID_TICKERS — set of allowed ticker symbols


# ─────────────────────────────────────────────────────────────
# ROUTER SETUP
#
# APIRouter groups all endpoints in this file under /trades.
# In main.py:
#   app.include_router(trades.router)
# After that, all endpoints here are at /trades/...
# ─────────────────────────────────────────────────────────────

router = APIRouter(
    prefix="/trades",
    # All endpoints in this file are prefixed with /trades
    # @router.get("/{ticker}") → GET /trades/{ticker}

    tags=["Trades"],
    # Groups all trade endpoints under "Trades" in Swagger UI
    # Visible at http://localhost:8000/docs
)


# ─────────────────────────────────────────────────────────────
# ENDPOINT: GET /trades/{ticker}
#
# {ticker} is a PATH PARAMETER — part of the URL itself.
#   GET /trades/AAPL  → ticker = "AAPL"
#   GET /trades/googl → ticker = "googl" (normalized to "GOOGL" below)
#
# period and interval are QUERY PARAMETERS — appended with ?
#   GET /trades/AAPL?period=5d&interval=5m
#
# response_model=list[TradeRecord] tells FastAPI:
#   This endpoint returns a LIST of TradeRecord objects.
#   Validate every item against TradeRecord schema.
#   Serialize the list to JSON automatically.
# ─────────────────────────────────────────────────────────────

@router.get(
    "/{ticker}",
    response_model=list[TradeRecord],
    summary="Fetch OHLCV trade data for a ticker",
    description="""
    Returns a list of OHLCV candlestick records for the requested ticker.
    Each record represents one time interval of trading activity.
    The Kafka producer calls this endpoint on a schedule and publishes
    each record as a separate message to the stocks.trades Kafka topic.
    """,
)
def get_trades(
    ticker: str,
    # PATH PARAMETER — extracted directly from the URL
    # GET /trades/AAPL → ticker = "AAPL"

    period: str = Query(
        default=settings.trades_period,
        # Default from config.py (trades_period = "1d")
        # Kafka producer can override: ?period=5d
        description="Lookback period for OHLCV data",
        examples=["1d", "5d", "1mo", "3mo"],
    ),

    interval: str = Query(
        default=settings.trades_interval,
        # Default from config.py (trades_interval = "1m")
        # Kafka producer can override: ?interval=5m
        description="Candle interval — granularity of each OHLCV record",
        examples=["1m", "5m", "15m", "1h", "1d"],
    ),
):

    ##########################################################################
    # STEP 1 — NORMALIZE AND VALIDATE THE TICKER
    #
    # Convert to uppercase so "aapl", "Aapl", "AAPL" all work.
    # Check against VALID_TICKERS — if not supported, return 404.
    # This prevents yFinance from being called with garbage input.
    ##########################################################################

    ticker = ticker.upper()
    # "aapl" → "AAPL", "Googl" → "GOOGL"
    # Consistent uppercase before any processing.

    if ticker not in VALID_TICKERS:
        raise HTTPException(
            status_code=404,
            detail=(
                f"Ticker '{ticker}' is not supported. "
                f"Valid tickers: {sorted(VALID_TICKERS)}"
            ),
        )
    # Return 404 immediately without hitting yFinance.
    # Protects against invalid requests and wasted API calls.
    # VALID_TICKERS is a set → O(1) lookup, very fast.


    ##########################################################################
    # STEP 2 — FETCH OHLCV DATA FROM YFINANCE
    #
    # yf.download() returns a Pandas DataFrame with columns:
    #   Open | High | Low | Close | Volume
    # Each row is one time interval (one candle).
    # The DataFrame index is the timestamp of each candle open.
    ##########################################################################

    try:
        df = yf.download(
            tickers=ticker,
            # Which stock to fetch — e.g. "AAPL"

            period=period,
            # How far back — e.g. "1d" = last trading day

            interval=interval,
            # Granularity — e.g. "1m" = one row per minute

            progress=False,
            # Suppress the download progress bar in terminal logs.
            # We don't want yFinance printing to our API server logs.

            auto_adjust=True,
            # Automatically adjusts prices for stock splits and dividends.
            # Without this, a 4-for-1 stock split would show a sudden
            # 75% price drop that is NOT a real price drop.
            # auto_adjust=True corrects for this automatically.
        )

    except Exception as e:
        # yFinance raised an unexpected error:
        # network issue, Yahoo Finance down, rate limit hit, etc.
        raise HTTPException(
            status_code=500,
            detail=f"yFinance error while fetching trades for {ticker}: {str(e)}",
        )


    ##########################################################################
    # STEP 3 — HANDLE EMPTY RESPONSE
    #
    # yFinance returns an empty DataFrame when:
    #   - The market is closed and no data exists for the period
    #   - The ticker is valid but has no recent activity
    #   - Yahoo Finance is temporarily unavailable
    ##########################################################################

    if df.empty:
        raise HTTPException(
            status_code=404,
            detail=(
                f"No trade data found for '{ticker}' "
                f"with period='{period}' and interval='{interval}'. "
                f"Market may be closed or data unavailable."
            ),
        )


    ##########################################################################
    # STEP 4 — FIX MULTIINDEX COLUMNS
    #
    # yfinance >= 0.2.38 returns MultiIndex columns for single tickers:
    #   ("Open", "AAPL"), ("High", "AAPL"), ("Low", "AAPL") ...
    # Instead of simple columns:
    #   "Open", "High", "Low", "Close", "Volume"
    #
    # row["Open"] on a MultiIndex returns a Series, not a scalar.
    # float(Series) raises TypeError — this was our earlier bug.
    #
    # Fix: drop the second level of the MultiIndex (the ticker name).
    # Result: simple column names "Open", "High", "Low", "Close", "Volume"
    ##########################################################################

    if isinstance(df.columns, pandas.MultiIndex):
        df.columns = df.columns.droplevel(1)
        # droplevel(1) removes the second level (ticker name).
        # ("Open", "AAPL") → "Open"
        # ("High", "AAPL") → "High"
        # Now row["Open"] returns a scalar float as expected.


    ##########################################################################
    # STEP 5 — CAPTURE INGESTION TIMESTAMP
    #
    # Record the exact moment WE fetched this data.
    # Captured ONCE before the loop so all records in this batch
    # share the same ingestion timestamp — they came from one API call.
    ##########################################################################

    ingestion_ts = datetime.now(timezone.utc).isoformat()
    # datetime.now(timezone.utc) → current UTC time as datetime object
    # .isoformat() → "2024-03-15T14:32:11.123456+00:00" as string


    ##########################################################################
    # STEP 6 — CONVERT DATAFRAME ROWS TO TRADERECORD OBJECTS
    #
    # Iterate over each DataFrame row and create a TradeRecord.
    # Pydantic validates each field during construction.
    # FastAPI serializes the list of TradeRecord objects to JSON.
    ##########################################################################

    records = []
    # Empty list — we append one TradeRecord per DataFrame row.

    for timestamp, row in df.iterrows():
        # df.iterrows() yields (index, row) pairs.
        # index = candle open timestamp (Pandas Timestamp object)
        # row   = Series with Open, High, Low, Close, Volume values

        records.append(
            TradeRecord(
                ticker=ticker,
                # Same for all rows — the ticker we fetched.

                timestamp=timestamp.isoformat(),
                # Convert Pandas Timestamp → ISO 8601 string.
                # "2024-03-15T14:30:00+00:00"

                open=round(float(row["Open"]), 4),
                # row["Open"] is a NumPy float64.
                # float() converts to Python float.
                # round(..., 4) keeps 4 decimal places.
                # $189.4512 → sufficient precision for stock prices.

                high=round(float(row["High"]), 4),
                low=round(float(row["Low"]), 4),
                close=round(float(row["Close"]), 4),

                volume=int(row["Volume"]),
                # Volume is always a whole number.
                # NumPy stores it as float64 internally → cast to int.

                ingestion_timestamp=ingestion_ts,
                # Same for all records in this batch.
            )
        )

    ##########################################################################
    # STEP 7 — RETURN THE LIST
    #
    # FastAPI automatically:
    #   1. Validates each TradeRecord against the schema
    #   2. Serializes the list to a JSON array
    #   3. Sets Content-Type: application/json header
    #   4. Sends the response back to the caller
    ##########################################################################

    return records
    # Response shape:
    # [
    #   {
    #     "ticker": "AAPL",
    #     "timestamp": "2024-03-15T14:30:00+00:00",
    #     "open": 189.45,
    #     "high": 190.12,
    #     "low": 188.90,
    #     "close": 189.87,
    #     "volume": 2300000,
    #     "ingestion_timestamp": "2024-03-15T14:32:11.123456+00:00"
    #   },
    #   ...
    # ]
    