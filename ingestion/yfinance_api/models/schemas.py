##############################################################################
# ingestion/yfinance_api/models/schemas.py
#
# PURPOSE:
#   Defines the exact shape of data this API returns.
#   Every endpoint has a response model defined here.
#
# WHY PYDANTIC MODELS:
#   Without models, your API can return anything:
#     - Inconsistent field names ("ticker" vs "symbol" vs "stock")
#     - Wrong types (price as string instead of float)
#     - Missing fields (volume missing for some tickers)
#
#   With Pydantic models:
#     - Every response is guaranteed to have the exact same fields
#     - Every field has the correct type — always
#     - FastAPI validates automatically before sending response
#     - If data does not match the model → clear error, not silent bug
#
# HOW IT WORKS:
#   1. Router fetches raw data from yFinance (messy, untyped dict)
#   2. Router creates an instance of the Pydantic model
#   3. Pydantic validates every field automatically
#   4. FastAPI serializes the model to clean JSON
#   5. Kafka producer receives consistent, predictable JSON
#
# THREE MODELS:
#   TradeRecord        → OHLCV data        → stocks.trades topic
#   QuoteRecord        → bid/ask/price     → stocks.quotes topic
#   FundamentalsRecord → PE, market cap    → stocks.fundamentals topic
##############################################################################


# ─────────────────────────────────────────────────────────────
# IMPORTS
# ─────────────────────────────────────────────────────────────

from pydantic import BaseModel, Field
# BaseModel — base class all our models inherit from
#             provides automatic validation and serialization
#
# Field     — adds metadata to individual fields:
#             description → shown in /docs Swagger UI
#             examples    → shown in /docs as example values
#             default     → value used when field is not provided

from typing import Optional
# Optional[X] means the field can be type X or None
# Used for fields yFinance sometimes does not return
# Example: not all stocks pay dividends → dividend_yield can be None


# ─────────────────────────────────────────────────────────────
# MODEL 1 — TradeRecord
#
# Represents one OHLCV candlestick for a stock ticker.
#
# OHLCV explained:
#   O — Open   price at the START of the time interval
#   H — High   HIGHEST price reached during the interval
#   L — Low    LOWEST price reached during the interval
#   C — Close  price at the END of the interval
#   V — Volume total shares traded during the interval
#
# One call to GET /trades/AAPL returns a LIST of these.
# Each item = one time interval (e.g. one minute of trading).
# For a full trading day with 1m interval = ~390 records.
#
# Published to: stocks.trades Kafka topic
# ─────────────────────────────────────────────────────────────

class TradeRecord(BaseModel):
    """
    One OHLCV candlestick record for a single ticker
    over a single time interval.
    """

    ticker: str = Field(
        ...,
        # ... means REQUIRED — this field must always be present
        # Pydantic raises ValidationError if it is missing or None
        description="Stock ticker symbol in uppercase",
        examples=["AAPL", "GOOGL", "MSFT"],
    )
    # The stock symbol identifying which company this record is for.
    # Always uppercase — we normalize in the router before creating model.
    # Used by Kafka consumer to route records to correct S3 prefix.

    timestamp: str = Field(
        ...,
        description="ISO 8601 timestamp of when this candle opened",
        examples=["2024-03-15T14:30:00+00:00"],
    )
    # When this candle started — the open time of the interval.
    # Stored as ISO 8601 string for easy JSON serialization.
    # Example: "2024-03-15T14:30:00+00:00" = March 15, 2:30 PM UTC
    # The +00:00 suffix confirms this is UTC — always use UTC in pipelines.

    open: float = Field(
        ...,
        description="Price of the first trade at the start of the interval",
        examples=[189.45],
    )
    # The price at which the first trade occurred in this interval.
    # If you see a candle on a chart, this is where it opened.

    high: float = Field(
        ...,
        description="Highest price reached during the interval",
        examples=[190.12],
    )
    # The peak price during this candle.
    # Buyers pushed the price up to this level before sellers resisted.

    low: float = Field(
        ...,
        description="Lowest price reached during the interval",
        examples=[188.90],
    )
    # The trough price during this candle.
    # Sellers pushed the price down to this level before buyers stepped in.

    close: float = Field(
        ...,
        description="Price of the last trade at the end of the interval",
        examples=[189.87],
    )
    # The price at which the last trade occurred in this interval.
    # This is the most referenced price — "AAPL closed at $189.87"

    volume: int = Field(
        ...,
        description="Total number of shares traded during the interval",
        examples=[2300000],
    )
    # How many shares changed hands during this candle.
    # High volume on a price move = strong conviction.
    # Low volume on a price move = weak, likely to reverse.
    # Always a whole number — you cannot trade half a share.

    ingestion_timestamp: str = Field(
        ...,
        description="UTC timestamp when this record was fetched by our API",
        examples=["2024-03-15T14:32:11.123456+00:00"],
    )
    # When OUR API fetched this data from yFinance.
    # Different from timestamp above:
    #   timestamp           = when the candle opened (market time)
    #   ingestion_timestamp = when we fetched it (our pipeline time)
    #
    # Why this matters:
    #   If our API fetches at 2:32 PM, it returns candles from 9:30 AM
    #   to 2:31 PM. The ingestion_timestamp tells us WHEN we ran the fetch.
    #   Critical for debugging pipeline delays and data freshness.


# ─────────────────────────────────────────────────────────────
# MODEL 2 — QuoteRecord
#
# Represents a real-time snapshot of a stock's current state.
# Unlike trades (historical candles), this is the CURRENT moment.
#
# One call to GET /quotes/AAPL returns ONE of these — not a list.
# It captures the market state at the exact moment of the API call.
#
# Published to: stocks.quotes Kafka topic
# ─────────────────────────────────────────────────────────────

class QuoteRecord(BaseModel):
    """
    Real-time quote snapshot for a single ticker.
    Captures current bid, ask, price, and market state
    at the exact moment the API is called.
    """

    ticker: str = Field(
        ...,
        description="Stock ticker symbol in uppercase",
        examples=["AAPL"],
    )

    current_price: float = Field(
        ...,
        description="Most recent traded price",
        examples=[189.45],
    )
    # The last price at which this stock traded.
    # This is what most people mean by "the stock price".
    # Changes constantly during market hours.

    previous_close: float = Field(
        ...,
        description="Official closing price from the previous trading day",
        examples=[187.23],
    )
    # Yesterday's closing price.
    # Used to calculate daily price change:
    #   change_pct = (current_price - previous_close) / previous_close * 100
    # Example: (189.45 - 187.23) / 187.23 * 100 = +1.18% today

    bid: float = Field(
        default=0.0,
        description="Highest price a buyer is willing to pay right now",
        examples=[189.40],
    )
    # The best buy offer currently in the market.
    # If you want to sell immediately, you receive this price.
    # Default 0.0 because bid is unavailable outside market hours.

    ask: float = Field(
        default=0.0,
        description="Lowest price a seller is willing to accept right now",
        examples=[189.50],
    )
    # The best sell offer currently in the market.
    # If you want to buy immediately, you pay this price.
    # The difference between ask and bid is called the "spread".
    # Spread = 189.50 - 189.40 = $0.10 (cost of immediate execution)

    bid_size: Optional[int] = Field(
        default=None,
        description="Number of shares available at the bid price",
        examples=[500],
    )
    # How many shares are available at the bid price.
    # Optional — not always reported by Yahoo Finance.

    ask_size: Optional[int] = Field(
        default=None,
        description="Number of shares available at the ask price",
        examples=[300],
    )
    # How many shares are available at the ask price.
    # Optional — not always reported by Yahoo Finance.

    market_state: Optional[str] = Field(
        default=None,
        description="Current trading session state",
        examples=["REGULAR", "PRE", "POST", "CLOSED"],
    )
    # REGULAR = normal trading hours (9:30 AM - 4:00 PM ET)
    # PRE     = pre-market trading (4:00 AM - 9:30 AM ET)
    # POST    = after-hours trading (4:00 PM - 8:00 PM ET)
    # CLOSED  = market is closed (weekends, holidays)
    # Used by downstream systems to filter out non-regular-hours data.

    ingestion_timestamp: str = Field(
        ...,
        description="UTC timestamp when this record was fetched by our API",
        examples=["2024-03-15T14:32:11.123456+00:00"],
    )


# ─────────────────────────────────────────────────────────────
# MODEL 3 — FundamentalsRecord
#
# Represents key financial metrics for a company.
# These values change slowly — PE ratio and market cap
# update quarterly, not every minute.
#
# One call to GET /fundamentals/AAPL returns ONE of these.
#
# Published to: stocks.fundamentals Kafka topic
# ─────────────────────────────────────────────────────────────

class FundamentalsRecord(BaseModel):
    """
    Key fundamental financial metrics for a single company.
    Used for valuation analysis and sector classification.
    Changes quarterly — poll once per day is sufficient.
    """

    ticker: str = Field(
        ...,
        description="Stock ticker symbol in uppercase",
        examples=["AAPL"],
    )

    company_name: Optional[str] = Field(
        default=None,
        description="Full legal name of the company",
        examples=["Apple Inc."],
    )

    sector: Optional[str] = Field(
        default=None,
        description="Broad economic sector the company operates in",
        examples=["Technology", "Healthcare", "Financial Services"],
    )
    # High-level business category.
    # Used in Snowflake for sector-level analysis:
    #   "Which sector performed best this quarter?"

    industry: Optional[str] = Field(
        default=None,
        description="Specific industry within the sector",
        examples=["Consumer Electronics", "Software—Application"],
    )
    # More specific than sector.
    # AAPL: Sector=Technology, Industry=Consumer Electronics
    # MSFT: Sector=Technology, Industry=Software—Application

    market_cap: Optional[float] = Field(
        default=None,
        description="Total market value of all outstanding shares in USD",
        examples=[2950000000000.0],
    )
    # market_cap = current_price × total_shares_outstanding
    # Apple ≈ $2.95 trillion
    # Tells you the total size of the company in dollar terms.
    # Used to classify: Large cap > $10B, Mid cap $2-10B, Small cap < $2B

    pe_ratio: Optional[float] = Field(
        default=None,
        description="Trailing Price-to-Earnings ratio",
        examples=[28.5],
    )
    # pe_ratio = current_price / earnings_per_share
    # Measures how much investors pay per $1 of earnings.
    # pe=28.5 → investors pay $28.50 for every $1 Apple earns.
    # None for companies with negative earnings (no meaningful PE).
    # High PE = expensive or high growth expected.
    # Low PE  = cheap or low growth expected.

    forward_pe: Optional[float] = Field(
        default=None,
        description="Forward Price-to-Earnings based on projected earnings",
        examples=[25.2],
    )
    # Same as pe_ratio but uses PROJECTED future earnings.
    # forward_pe < trailing_pe → analysts expect earnings to grow.
    # forward_pe > trailing_pe → analysts expect earnings to shrink.

    eps: Optional[float] = Field(
        default=None,
        description="Earnings Per Share over the trailing 12 months",
        examples=[6.43],
    )
    # eps = total_net_profit / total_shares_outstanding
    # How much profit the company generated per share.
    # Higher EPS = more profitable per share.
    # Apple EPS ≈ $6.43 means Apple earned $6.43 per share last year.

    dividend_yield: Optional[float] = Field(
        default=None,
        description="Annual dividend as a fraction of current price",
        examples=[0.0052],
    )
    # dividend_yield = annual_dividend_per_share / current_price
    # 0.0052 = 0.52% — Apple pays $0.52 per $100 of stock value annually.
    # None for stocks that pay no dividend (TSLA, META historically).
    # Income investors look for high dividend yield stocks.

    fifty_two_week_high: Optional[float] = Field(
        default=None,
        description="Highest traded price over the last 52 weeks",
        examples=[198.23],
    )
    # Peak price over the past year.
    # If current price is near 52w high → stock near yearly peak.
    # If current price is far below 52w high → stock has pulled back.

    fifty_two_week_low: Optional[float] = Field(
        default=None,
        description="Lowest traded price over the last 52 weeks",
        examples=[124.17],
    )
    # Trough price over the past year.
    # Large gap between 52w high and low = volatile stock.
    # Small gap = stable, low-volatility stock.

    ingestion_timestamp: str = Field(
        ...,
        description="UTC timestamp when this record was fetched by our API",
        examples=["2024-03-15T14:32:11.123456+00:00"],
    )


# ─────────────────────────────────────────────────────────────
# QUICK REFERENCE
#
# Model                 Endpoint                     Kafka Topic
# ─────────────────────────────────────────────────────────────
# TradeRecord           GET /trades/{ticker}          stocks.trades
# QuoteRecord           GET /quotes/{ticker}          stocks.quotes
# FundamentalsRecord    GET /fundamentals/{ticker}    stocks.fundamentals
# ─────────────────────────────────────────────────────────────