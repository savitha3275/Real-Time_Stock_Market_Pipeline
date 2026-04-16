##############################################################################
# processing/streaming/anomaly_detector.py
#
# PURPOSE:
#   Detects unusual patterns in stock data in real time.
#   Called by stream_processor.py after enrichment.
#   Returns a list of ALERT records for any anomalies found.
#
# WHAT IS AN ANOMALY:
#   An anomaly is a data point that deviates significantly
#   from what is considered normal or expected.
#
#   In stock market context:
#     Price spike   = stock moves more than X% in one candle
#     Volume surge  = volume is much higher than usual
#     Wide spread   = bid-ask spread is unusually wide
#     Market closed = receiving data outside market hours
#
# WHY DETECT ANOMALIES IN STREAMING:
#   Batch processing (dbt) runs once per day.
#   By the time dbt detects an anomaly, it is too late to act.
#   Streaming detects anomalies within seconds of occurrence.
#   Alerts are written to STREAMING.ALERTS in Snowflake immediately.
#
# HOW IT WORKS:
#   Each detector function:
#     1. Takes an enriched record as input
#     2. Checks if a condition is met (threshold exceeded)
#     3. Returns an ALERT dict if anomaly detected
#     4. Returns None if everything is normal
#
# ALERT SEVERITY LEVELS:
#   LOW      informational — worth noting but not urgent
#   MEDIUM   moderate concern — monitor closely
#   HIGH     significant event — investigate immediately
#   CRITICAL extreme event — immediate action required
##############################################################################


# ─────────────────────────────────────────────────────────────
# IMPORTS
# ─────────────────────────────────────────────────────────────

import uuid
# uuid.uuid4() generates a unique ID for each alert
# Every alert needs a unique identifier for tracking

from datetime import datetime, timezone
# Used to timestamp when the anomaly was detected

from typing import Optional
# Optional[dict] means the function returns either a dict or None


# ─────────────────────────────────────────────────────────────
# ALERT THRESHOLDS
#
# These constants define what counts as "anomalous".
# Defined here so they are easy to find and adjust.
# In production these would come from a config file or database.
# ─────────────────────────────────────────────────────────────

# Trades thresholds
PRICE_SPIKE_HIGH_PCT        = 2.0
# Candle return > +2% in one minute = high severity price spike
# Example: AAPL jumps from $189 to $193 in one minute

PRICE_SPIKE_MEDIUM_PCT      = 1.0
# Candle return > +1% = medium severity price spike

PRICE_DROP_HIGH_PCT         = -2.0
# Candle return < -2% = high severity price drop

PRICE_DROP_MEDIUM_PCT       = -1.0
# Candle return < -1% = medium severity price drop

VOLUME_SURGE_MULTIPLIER     = 3.0
# Volume 3x higher than average = volume surge
# We use a rolling average of recent candles to define "average"
# For simplicity in this script we use a fixed threshold

HIGH_VOLUME_THRESHOLD       = 5_000_000
# Volume > 5 million shares in one candle = high volume alert
# Absolute threshold for when we have no rolling average yet

HIGH_VOLATILITY_PCT         = 1.5
# Intraday volatility > 1.5% in one candle = high volatility alert
# Formula: (high - low) / close * 100

# Quotes thresholds
WIDE_SPREAD_PCT             = 0.5
# Spread > 0.5% of price = wide spread alert
# Indicates illiquidity or high uncertainty

LARGE_DAILY_CHANGE_HIGH_PCT = 3.0
# Daily change > +3% or < -3% = large daily move alert

LARGE_DAILY_CHANGE_MED_PCT  = 2.0
# Daily change > +2% or < -2% = medium daily move alert


# ─────────────────────────────────────────────────────────────
# HELPER: BUILD ALERT
#
# Creates a standardized alert dictionary.
# All alerts have the same structure for easy storage in Snowflake.
# ─────────────────────────────────────────────────────────────

def build_alert(
    ticker: str,
    alert_type: str,
    alert_message: str,
    severity: str,
    metric_value: float,
    threshold_value: float,
    source_topic: str,
) -> dict:
    """
    Creates a standardized alert dictionary.

    Args:
        ticker:          Stock symbol e.g. "AAPL"
        alert_type:      Category of alert e.g. "PRICE_SPIKE"
        alert_message:   Human readable description of the anomaly
        severity:        LOW / MEDIUM / HIGH / CRITICAL
        metric_value:    The actual value that triggered the alert
        threshold_value: The threshold that was exceeded
        source_topic:    Which Kafka topic the record came from

    Returns:
        dict: Standardized alert record ready for Snowflake insert.
    """
    return {
        "alert_id"        : str(uuid.uuid4()),
        # Unique ID for this alert — uuid4 generates random UUID
        # Example: "550e8400-e29b-41d4-a716-446655440000"
        # Used to deduplicate alerts in downstream queries

        "ticker"          : ticker,
        "alert_type"      : alert_type,
        "alert_message"   : alert_message,
        "severity"        : severity,
        "metric_value"    : metric_value,
        "threshold_value" : threshold_value,
        "detected_at"     : datetime.now(timezone.utc).isoformat(),
        # When the streaming script detected this anomaly
        "source_topic"    : source_topic,
    }


# ─────────────────────────────────────────────────────────────
# DETECTOR 1: PRICE SPIKE
#
# Detects when a stock moves too much in a single candle.
# Uses candle_return_pct from the enriched trade record.
# ─────────────────────────────────────────────────────────────

def detect_price_spike(
    record: dict,
    source_topic: str,
) -> Optional[dict]:
    """
    Detects price spikes or drops in a single candle.

    Args:
        record:       Enriched trade record from enrichments.py
        source_topic: Kafka topic name for the alert record

    Returns:
        dict:  Alert record if price spike detected.
        None:  If price movement is within normal range.
    """
    ticker             = record.get("ticker", "UNKNOWN")
    candle_return_pct  = record.get("candle_return_pct")

    if candle_return_pct is None:
        return None
    # Cannot detect spike without return percentage

    # Check for upward spike
    if candle_return_pct >= PRICE_SPIKE_HIGH_PCT:
        return build_alert(
            ticker          = ticker,
            alert_type      = "PRICE_SPIKE_UP",
            alert_message   = (
                f"{ticker} surged {candle_return_pct:.2f}% in one candle. "
                f"Threshold: +{PRICE_SPIKE_HIGH_PCT}%"
            ),
            severity        = "HIGH",
            metric_value    = candle_return_pct,
            threshold_value = PRICE_SPIKE_HIGH_PCT,
            source_topic    = source_topic,
        )

    if candle_return_pct >= PRICE_SPIKE_MEDIUM_PCT:
        return build_alert(
            ticker          = ticker,
            alert_type      = "PRICE_SPIKE_UP",
            alert_message   = (
                f"{ticker} rose {candle_return_pct:.2f}% in one candle. "
                f"Threshold: +{PRICE_SPIKE_MEDIUM_PCT}%"
            ),
            severity        = "MEDIUM",
            metric_value    = candle_return_pct,
            threshold_value = PRICE_SPIKE_MEDIUM_PCT,
            source_topic    = source_topic,
        )

    # Check for downward spike
    if candle_return_pct <= PRICE_DROP_HIGH_PCT:
        return build_alert(
            ticker          = ticker,
            alert_type      = "PRICE_DROP",
            alert_message   = (
                f"{ticker} dropped {candle_return_pct:.2f}% in one candle. "
                f"Threshold: {PRICE_DROP_HIGH_PCT}%"
            ),
            severity        = "HIGH",
            metric_value    = candle_return_pct,
            threshold_value = PRICE_DROP_HIGH_PCT,
            source_topic    = source_topic,
        )

    if candle_return_pct <= PRICE_DROP_MEDIUM_PCT:
        return build_alert(
            ticker          = ticker,
            alert_type      = "PRICE_DROP",
            alert_message   = (
                f"{ticker} fell {candle_return_pct:.2f}% in one candle. "
                f"Threshold: {PRICE_DROP_MEDIUM_PCT}%"
            ),
            severity        = "MEDIUM",
            metric_value    = candle_return_pct,
            threshold_value = PRICE_DROP_MEDIUM_PCT,
            source_topic    = source_topic,
        )

    return None
    # No anomaly detected — price movement is within normal range


# ─────────────────────────────────────────────────────────────
# DETECTOR 2: VOLUME SURGE
#
# Detects when trading volume is abnormally high.
# High volume on a price move = strong conviction.
# High volume with no price move = distribution/accumulation.
# ─────────────────────────────────────────────────────────────

def detect_volume_surge(
    record: dict,
    source_topic: str,
) -> Optional[dict]:
    """
    Detects abnormally high trading volume in a single candle.

    Args:
        record:       Enriched trade record from enrichments.py
        source_topic: Kafka topic name for the alert record

    Returns:
        dict:  Alert record if volume surge detected.
        None:  If volume is within normal range.
    """
    ticker  = record.get("ticker", "UNKNOWN")
    volume  = record.get("volume")

    if volume is None:
        return None

    if volume >= HIGH_VOLUME_THRESHOLD:
        severity = "HIGH" if volume >= HIGH_VOLUME_THRESHOLD * 2 else "MEDIUM"
        # CRITICAL if volume is 2x the high threshold
        # HIGH if volume exceeds threshold once

        return build_alert(
            ticker          = ticker,
            alert_type      = "VOLUME_SURGE",
            alert_message   = (
                f"{ticker} volume {volume:,} exceeds threshold "
                f"{HIGH_VOLUME_THRESHOLD:,} shares in one candle."
            ),
            severity        = severity,
            metric_value    = float(volume),
            threshold_value = float(HIGH_VOLUME_THRESHOLD),
            source_topic    = source_topic,
        )

    return None


# ─────────────────────────────────────────────────────────────
# DETECTOR 3: HIGH VOLATILITY
#
# Detects when intraday price range is unusually wide.
# ─────────────────────────────────────────────────────────────

def detect_high_volatility(
    record: dict,
    source_topic: str,
) -> Optional[dict]:
    """
    Detects unusually high intraday volatility in a single candle.

    Args:
        record:       Enriched trade record from enrichments.py
        source_topic: Kafka topic name for the alert record

    Returns:
        dict:  Alert record if high volatility detected.
        None:  If volatility is within normal range.
    """
    ticker          = record.get("ticker", "UNKNOWN")
    volatility_pct  = record.get("volatility_pct")

    if volatility_pct is None:
        return None

    if volatility_pct >= HIGH_VOLATILITY_PCT:
        severity = "HIGH" if volatility_pct >= HIGH_VOLATILITY_PCT * 2 else "MEDIUM"

        return build_alert(
            ticker          = ticker,
            alert_type      = "HIGH_VOLATILITY",
            alert_message   = (
                f"{ticker} intraday volatility {volatility_pct:.2f}% "
                f"exceeds threshold {HIGH_VOLATILITY_PCT}%."
            ),
            severity        = severity,
            metric_value    = volatility_pct,
            threshold_value = HIGH_VOLATILITY_PCT,
            source_topic    = source_topic,
        )

    return None


# ─────────────────────────────────────────────────────────────
# DETECTOR 4: WIDE SPREAD
#
# Detects when bid-ask spread is unusually wide.
# Wide spread = illiquidity or market stress.
# ─────────────────────────────────────────────────────────────

def detect_wide_spread(
    record: dict,
    source_topic: str,
) -> Optional[dict]:
    """
    Detects unusually wide bid-ask spread in a quote snapshot.

    Args:
        record:       Enriched quote record from enrichments.py
        source_topic: Kafka topic name for the alert record

    Returns:
        dict:  Alert record if wide spread detected.
        None:  If spread is within normal range.
    """
    ticker      = record.get("ticker", "UNKNOWN")
    spread_pct  = record.get("spread_pct")
    is_market_open = record.get("is_market_open", False)

    if spread_pct is None:
        return None

    if not is_market_open:
        return None
    # Only alert on wide spreads during market hours
    # Wide spreads outside market hours are normal

    if spread_pct >= WIDE_SPREAD_PCT:
        return build_alert(
            ticker          = ticker,
            alert_type      = "WIDE_SPREAD",
            alert_message   = (
                f"{ticker} bid-ask spread {spread_pct:.4f}% "
                f"exceeds threshold {WIDE_SPREAD_PCT}%."
            ),
            severity        = "MEDIUM",
            metric_value    = spread_pct,
            threshold_value = WIDE_SPREAD_PCT,
            source_topic    = source_topic,
        )

    return None


# ─────────────────────────────────────────────────────────────
# DETECTOR 5: LARGE DAILY MOVE
#
# Detects when a stock has moved significantly from
# yesterday's closing price.
# ─────────────────────────────────────────────────────────────

def detect_large_daily_move(
    record: dict,
    source_topic: str,
) -> Optional[dict]:
    """
    Detects large daily price moves in a quote snapshot.

    Args:
        record:       Enriched quote record from enrichments.py
        source_topic: Kafka topic name for the alert record

    Returns:
        dict:  Alert record if large daily move detected.
        None:  If daily move is within normal range.
    """
    ticker           = record.get("ticker", "UNKNOWN")
    daily_change_pct = record.get("daily_change_pct")

    if daily_change_pct is None:
        return None

    abs_change = abs(daily_change_pct)
    direction  = "UP" if daily_change_pct > 0 else "DOWN"

    if abs_change >= LARGE_DAILY_CHANGE_HIGH_PCT:
        return build_alert(
            ticker          = ticker,
            alert_type      = f"LARGE_DAILY_MOVE_{direction}",
            alert_message   = (
                f"{ticker} is {direction} {abs_change:.2f}% today. "
                f"Threshold: {LARGE_DAILY_CHANGE_HIGH_PCT}%"
            ),
            severity        = "HIGH",
            metric_value    = daily_change_pct,
            threshold_value = LARGE_DAILY_CHANGE_HIGH_PCT,
            source_topic    = source_topic,
        )

    if abs_change >= LARGE_DAILY_CHANGE_MED_PCT:
        return build_alert(
            ticker          = ticker,
            alert_type      = f"LARGE_DAILY_MOVE_{direction}",
            alert_message   = (
                f"{ticker} is {direction} {abs_change:.2f}% today. "
                f"Threshold: {LARGE_DAILY_CHANGE_MED_PCT}%"
            ),
            severity        = "MEDIUM",
            metric_value    = daily_change_pct,
            threshold_value = LARGE_DAILY_CHANGE_MED_PCT,
            source_topic    = source_topic,
        )

    return None


# ─────────────────────────────────────────────────────────────
# MAIN FUNCTION: RUN ALL DETECTORS
#
# Convenience function that runs all relevant detectors
# for a given record and returns all alerts found.
# Called by stream_processor.py for each message.
# ─────────────────────────────────────────────────────────────

def detect_anomalies(
    record: dict,
    record_type: str,
    source_topic: str,
) -> list:
    """
    Runs all relevant anomaly detectors for a given record.

    Args:
        record:       Enriched record from enrichments.py
        record_type:  "trade", "quote", or "fundamental"
        source_topic: Kafka topic name

    Returns:
        list: List of alert dicts for any anomalies detected.
              Empty list if no anomalies found.
    """
    alerts = []

    if record_type == "trade":
        # Run all trade-specific detectors
        for detector in [
            detect_price_spike,
            detect_volume_surge,
            detect_high_volatility,
        ]:
            alert = detector(record, source_topic)
            if alert is not None:
                alerts.append(alert)
                # Only append if detector found an anomaly
                # None means no anomaly — skip it

    elif record_type == "quote":
        # Run all quote-specific detectors
        for detector in [
            detect_wide_spread,
            detect_large_daily_move,
        ]:
            alert = detector(record, source_topic)
            if alert is not None:
                alerts.append(alert)

    # Fundamentals have no real-time anomaly detection
    # Their values change slowly — anomalies detected in dbt instead

    return alerts
    # Returns empty list if no anomalies
    # Returns list of alert dicts if anomalies found