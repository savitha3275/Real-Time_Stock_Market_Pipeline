# make sure you have created STREAMING SCHEMA in snowflake before this

##############################################################################
# processing/streaming/enrichments.py
#
# PURPOSE:
#   Contains pure functions that enrich raw Kafka messages
#   with derived fields and computed metrics.
#
# WHAT "PURE FUNCTION" MEANS:
#   A pure function:
#     - Takes input
#     - Returns output
#     - Has no side effects (does not write to DB, does not call APIs)
#     - Same input always produces same output
#
#   This makes enrichment functions:
#     - Easy to test independently
#     - Easy to reuse across different processors
#     - Easy to understand and teach
#
# HOW IT IS USED:
#   stream_processor.py imports these functions and calls them
#   for each message received from Kafka.
#
# THREE ENRICHMENT FUNCTIONS:
#   enrich_trade()        adds derived fields to OHLCV records
#   enrich_quote()        adds derived fields to quote records
#   enrich_fundamental()  adds derived fields to fundamental records
##############################################################################


# ─────────────────────────────────────────────────────────────
# IMPORTS
# ─────────────────────────────────────────────────────────────

from datetime import datetime, timezone
# datetime.now(timezone.utc) — current UTC timestamp
# Used to stamp when each record was processed by the streaming script

from typing import Optional
# Optional[float] means the value can be float or None
# Used for fields that might not exist in all records


# ─────────────────────────────────────────────────────────────
# HELPER: SAFE DIVIDE
#
# Division in financial calculations frequently risks
# dividing by zero — price of 0, volume of 0 etc.
# This helper returns None instead of crashing.
# ─────────────────────────────────────────────────────────────

def safe_divide(
    numerator: Optional[float],
    denominator: Optional[float],
    decimal_places: int = 4
) -> Optional[float]:
    """
    Safely divides two numbers and rounds the result.
    Returns None if either value is None or denominator is zero.

    Args:
        numerator:      The top number in the division.
        denominator:    The bottom number in the division.
        decimal_places: How many decimal places to round to.

    Returns:
        float: Rounded result of numerator / denominator.
        None:  If division is not possible.

    Examples:
        safe_divide(1.22, 189.45)  → 0.006441
        safe_divide(1.22, 0)       → None
        safe_divide(None, 189.45)  → None
    """
    if numerator is None or denominator is None:
        return None
    if denominator == 0:
        return None
    return round(numerator / denominator, decimal_places)


# ─────────────────────────────────────────────────────────────
# FUNCTION 1: ENRICH TRADE
#
# Takes a raw OHLCV record from the stocks.trades Kafka topic
# and adds derived fields that are useful for analysis.
#
# INPUT (raw from Kafka):
#   {
#     "ticker": "AAPL",
#     "open": 189.45,
#     "high": 190.12,
#     "low": 188.90,
#     "close": 189.87,
#     "volume": 2300000,
#     "timestamp": "2024-03-15T14:30:00+00:00",
#     "ingestion_timestamp": "2024-03-15T14:32:11+00:00"
#   }
#
# OUTPUT (enriched):
#   Same fields PLUS derived fields added below.
# ─────────────────────────────────────────────────────────────

def enrich_trade(record: dict) -> dict:
    """
    Enriches a raw OHLCV trade record with derived metrics.

    Args:
        record: Raw trade record dict from Kafka message.

    Returns:
        dict: Original record with additional derived fields added.
              Original fields are never modified — only new ones added.
    """

    # Extract raw values with safe defaults
    open_price  = record.get("open")
    high        = record.get("high")
    low         = record.get("low")
    close       = record.get("close")
    volume      = record.get("volume")

    # ── BOOLEAN FLAGS ──────────────────────────────────────

    is_bullish = None
    if close is not None and open_price is not None:
        is_bullish = close > open_price
    # TRUE  = candle closed higher than it opened (buyers won)
    # FALSE = candle closed lower than it opened (sellers won)
    # None  = cannot determine (missing price data)

    # ── PRICE RANGE ────────────────────────────────────────

    price_range = None
    if high is not None and low is not None:
        price_range = round(high - low, 4)
    # High minus Low = total price movement during the candle
    # Example: high=190.12, low=188.90 → price_range=1.22
    # Wide range = volatile candle
    # Narrow range = quiet, consolidating candle

    # ── CANDLE RETURN PERCENTAGE ───────────────────────────

    candle_return_pct = safe_divide(
        (close - open_price) if (close is not None and open_price is not None) else None,
        open_price,
        4
    )
    if candle_return_pct is not None:
        candle_return_pct = round(candle_return_pct * 100, 4)
    # Percentage return within this single candle
    # Formula: (close - open) / open * 100
    # Example: open=189.45, close=189.87
    #          return = (189.87 - 189.45) / 189.45 * 100 = 0.2216%
    # Positive = bullish candle
    # Negative = bearish candle

    # ── TYPICAL PRICE ──────────────────────────────────────

    typical_price = None
    if high is not None and low is not None and close is not None:
        typical_price = round((high + low + close) / 3, 4)
    # Typical Price = (High + Low + Close) / 3
    # A common approximation for the average price of a candle
    # Used in technical analysis indicators like VWAP

    # ── DOLLAR VOLUME ──────────────────────────────────────

    dollar_volume = None
    if volume is not None and typical_price is not None:
        dollar_volume = round(volume * typical_price, 2)
    # Dollar Volume = shares traded × typical price
    # Measures the total dollar value of trading activity
    # Example: 2,300,000 shares × $189.63 = $436,149,000
    # More meaningful than raw volume for comparing stocks
    # A $10 stock trading 1M shares = $10M dollar volume
    # A $200 stock trading 1M shares = $200M dollar volume

    # ── VOLATILITY PERCENTAGE ──────────────────────────────

    volatility_pct = safe_divide(price_range, close, 4)
    if volatility_pct is not None:
        volatility_pct = round(volatility_pct * 100, 4)
    # Intraday volatility as percentage of closing price
    # Formula: (high - low) / close * 100
    # Normalizes volatility across stocks of different price levels
    # Example: range=1.22, close=189.87 → volatility=0.643%
    # > 1% = highly volatile candle
    # < 0.1% = very quiet, consolidating candle

    # ── BUILD ENRICHED RECORD ──────────────────────────────

    enriched = {
        **record,
        # ** unpacks all original fields into the new dict
        # This preserves ticker, open, high, low, close, volume, timestamp
        # We never modify original fields — only add new ones

        # New derived fields
        "is_bullish"        : is_bullish,
        "price_range"       : price_range,
        "candle_return_pct" : candle_return_pct,
        "typical_price"     : typical_price,
        "dollar_volume"     : dollar_volume,
        "volatility_pct"    : volatility_pct,
        "processed_at"      : datetime.now(timezone.utc).isoformat(),
        # processed_at = when the streaming script processed this record
        # Different from ingestion_timestamp (when FastAPI fetched it)
        # and timestamp (when the candle opened in the market)
        # Used to measure streaming pipeline latency:
        #   latency = processed_at - ingestion_timestamp
    }

    return enriched


# ─────────────────────────────────────────────────────────────
# FUNCTION 2: ENRICH QUOTE
#
# Takes a raw quote snapshot from the stocks.quotes Kafka topic
# and adds derived fields.
#
# INPUT (raw from Kafka):
#   {
#     "ticker": "AAPL",
#     "current_price": 189.45,
#     "previous_close": 187.23,
#     "bid": 189.40,
#     "ask": 189.50,
#     "market_state": "REGULAR",
#     "ingestion_timestamp": "2024-03-15T14:32:11+00:00"
#   }
# ─────────────────────────────────────────────────────────────

def enrich_quote(record: dict) -> dict:
    """
    Enriches a raw quote snapshot record with derived metrics.

    Args:
        record: Raw quote record dict from Kafka message.

    Returns:
        dict: Original record with additional derived fields added.
    """

    current_price   = record.get("current_price")
    previous_close  = record.get("previous_close")
    bid             = record.get("bid", 0.0)
    ask             = record.get("ask", 0.0)
    market_state    = record.get("market_state", "UNKNOWN")

    # ── SPREAD ─────────────────────────────────────────────

    spread = None
    if bid is not None and ask is not None:
        spread = round(ask - bid, 4)
    # Bid-ask spread in dollars
    # The cost of executing an immediate trade
    # Example: ask=189.50, bid=189.40 → spread=0.10
    # Wide spread = illiquid or volatile
    # Narrow spread = liquid, efficient market

    # ── SPREAD PERCENTAGE ──────────────────────────────────

    spread_pct = safe_divide(spread, current_price, 4)
    if spread_pct is not None:
        spread_pct = round(spread_pct * 100, 4)
    # Spread as percentage of current price
    # More comparable across stocks of different price levels
    # Example: spread=0.10, price=189.45 → spread_pct=0.0528%
    # < 0.1% = very liquid stock
    # > 1.0% = illiquid or highly volatile stock

    # ── DAILY CHANGE ───────────────────────────────────────

    daily_change_abs = None
    daily_change_pct = None
    if current_price is not None and previous_close is not None:
        daily_change_abs = round(current_price - previous_close, 4)
        daily_change_pct = safe_divide(
            daily_change_abs,
            previous_close,
            4
        )
        if daily_change_pct is not None:
            daily_change_pct = round(daily_change_pct * 100, 4)
    # Daily change = current_price - previous_close
    # daily_change_pct = (current_price - previous_close) / previous_close * 100
    # Example: current=189.45, previous_close=187.23
    #          daily_change_abs = 2.22
    #          daily_change_pct = 1.186%

    # ── MID PRICE ──────────────────────────────────────────

    mid_price = None
    if bid is not None and ask is not None and bid > 0 and ask > 0:
        mid_price = round((bid + ask) / 2, 4)
    # Midpoint between bid and ask
    # More accurate than current_price for illiquid stocks
    # Example: bid=189.40, ask=189.50 → mid=189.45

    # ── PRICE DIRECTION ────────────────────────────────────

    price_direction = "UNKNOWN"
    if current_price is not None and previous_close is not None:
        if current_price > previous_close:
            price_direction = "UP"
        elif current_price < previous_close:
            price_direction = "DOWN"
        else:
            price_direction = "FLAT"
    # UP   = trading above yesterday's close
    # DOWN = trading below yesterday's close
    # FLAT = exactly at yesterday's close

    # ── IS MARKET OPEN ─────────────────────────────────────

    is_market_open = market_state == "REGULAR"
    # TRUE only during regular trading hours 9:30 AM - 4:00 PM ET
    # FALSE during pre-market, after-hours, or closed

    # ── BUILD ENRICHED RECORD ──────────────────────────────

    enriched = {
        **record,
        "spread"            : spread,
        "spread_pct"        : spread_pct,
        "daily_change_abs"  : daily_change_abs,
        "daily_change_pct"  : daily_change_pct,
        "mid_price"         : mid_price,
        "price_direction"   : price_direction,
        "is_market_open"    : is_market_open,
        "processed_at"      : datetime.now(timezone.utc).isoformat(),
    }

    return enriched


# ─────────────────────────────────────────────────────────────
# FUNCTION 3: ENRICH FUNDAMENTAL
#
# Takes a raw fundamentals record from stocks.fundamentals
# and adds classification fields.
# ─────────────────────────────────────────────────────────────

def enrich_fundamental(record: dict) -> dict:
    """
    Enriches a raw fundamentals record with classification fields.

    Args:
        record: Raw fundamentals record dict from Kafka message.

    Returns:
        dict: Original record with additional derived fields added.
    """

    market_cap = record.get("market_cap")
    pe_ratio   = record.get("pe_ratio")
    div_yield  = record.get("dividend_yield")

    # ── MARKET CAP CATEGORY ────────────────────────────────

    market_cap_category = "UNKNOWN"
    if market_cap is not None:
        if market_cap >= 200_000_000_000:
            market_cap_category = "MEGA_CAP"
        elif market_cap >= 10_000_000_000:
            market_cap_category = "LARGE_CAP"
        elif market_cap >= 2_000_000_000:
            market_cap_category = "MID_CAP"
        elif market_cap >= 300_000_000:
            market_cap_category = "SMALL_CAP"
        else:
            market_cap_category = "MICRO_CAP"
    # Same classification as dbt stg_fundamentals model
    # Consistent categories across batch and streaming layers

    # ── PE CATEGORY ────────────────────────────────────────

    pe_category = "NO_PE"
    if pe_ratio is not None:
        if pe_ratio < 15:
            pe_category = "VALUE"
        elif pe_ratio < 25:
            pe_category = "FAIR_VALUE"
        elif pe_ratio < 40:
            pe_category = "GROWTH"
        else:
            pe_category = "EXPENSIVE"

    # ── HAS DIVIDEND ───────────────────────────────────────

    has_dividend = (
        div_yield is not None
        and div_yield > 0
    )
    # TRUE if company pays a dividend

    # ── BUILD ENRICHED RECORD ──────────────────────────────

    enriched = {
        **record,
        "market_cap_category"   : market_cap_category,
        "pe_category"           : pe_category,
        "has_dividend"          : has_dividend,
        "processed_at"          : datetime.now(timezone.utc).isoformat(),
    }

    return enriched