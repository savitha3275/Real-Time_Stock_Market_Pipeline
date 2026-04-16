##############################################################################
# ingestion/yfinance_api/core/config.py
#
# PURPOSE:
#   Central configuration file for the entire yFinance FastAPI application.
#   Every setting, constant, and environment variable is defined here.
#   Every other file imports from this single file.
#
# WHY A SEPARATE CONFIG FILE:
#   Imagine you have 10 files all hardcoding the same ticker list or
#   the same Kafka topic name. If you want to add a new ticker, you
#   would have to find and update all 10 files.
#
#   With a central config file:
#   - Add a ticker here → it reflects everywhere automatically
#   - Change a topic name here → all files pick it up instantly
#   - One place to look when something is misconfigured
#
# HOW IT WORKS:
#   1. pydantic-settings reads your .env file automatically
#   2. It maps each .env key to a class attribute
#   3. If a key is missing from .env, it uses the default defined here
#   4. All other files do: from core.config import settings
#
# EXAMPLE:
#   .env has:  API_PORT=9000
#   Result:    settings.api_port = 9000  (overrides default of 8000)
##############################################################################


# ─────────────────────────────────────────────────────────────
# IMPORTS
# ─────────────────────────────────────────────────────────────

from pydantic_settings import BaseSettings
# BaseSettings is a special Pydantic class that:
#   - Reads environment variables from .env file automatically
#   - Maps .env keys to Python class attributes
#   - Validates types automatically (string, int, bool, list)
#   - Raises clear errors if a required value is missing

from typing import List
# List is used to type-hint that TICKERS is a list of strings
# e.g. ["AAPL", "GOOGL", "MSFT"]


# ─────────────────────────────────────────────────────────────
# SETTINGS CLASS
#
# Each attribute is one configuration value.
# The value on the right side is the DEFAULT.
# If the .env file defines the same key, it overrides the default.
#
# Type annotations are enforced:
#   api_port: int = 8000
#   If .env has API_PORT=abc → Pydantic raises a validation error
#   If .env has API_PORT=9000 → settings.api_port = 9000 (int)
# ─────────────────────────────────────────────────────────────

class Settings(BaseSettings):

    # ── APPLICATION SETTINGS ──────────────────────────────────

    app_name: str = "StockStream yFinance API"
    # Name shown in the auto-generated API docs at /docs
    # Also shown in health check response and startup logs

    app_version: str = "1.0.0"
    # Version of this API
    # Increment this when you make breaking changes

    app_description: str = (
        "Real-time stock market data API powered by yFinance. "
        "Exposes OHLCV trades, quotes, and fundamentals as REST endpoints. "
        "Consumed by the Kafka producer to stream data into Confluent Cloud."
    )
    # Shown in the Swagger UI at /docs
    # Helps anyone reading the docs understand what this API does

    api_host: str = "0.0.0.0"
    # Host the FastAPI server binds to.
    # 0.0.0.0 means accept connections from ANY IP address.
    # This is required so other services can reach the API.
    # If you use 127.0.0.1, only the same machine can reach it.

    api_port: int = 8000
    # Port the server listens on.
    # The Kafka producer will call: http://localhost:8000/trades/AAPL

    debug: bool = False
    # When True: FastAPI shows detailed error tracebacks in responses
    # When False: only shows generic error messages
    # Always False in production — detailed errors expose internals

    environment: str = "development"
    # Marks which environment this instance is running in
    # "development" → your local Mac
    # "staging"     → test server
    # "production"  → live server
    # Used in logs and health check response


    # ── STOCK TICKERS ─────────────────────────────────────────

    tickers: List[str] = [
        "AAPL",   # Apple Inc.
        "GOOGL",  # Alphabet Inc. (Google)
        "MSFT",   # Microsoft Corporation
        "AMZN",   # Amazon.com Inc.
        "TSLA",   # Tesla Inc.
        "META",   # Meta Platforms Inc. (Facebook)
        "NVDA",   # NVIDIA Corporation
        "NFLX",   # Netflix Inc.
    ]
    # List of stock tickers this API serves data for.
    # The Kafka producer loops through this list and calls
    # /trades/{ticker}, /quotes/{ticker}, /fundamentals/{ticker}
    # for each one on every polling cycle.
    #
    # To add a new ticker: add it here and restart the API.
    # To remove a ticker: remove it here and restart.
    #
    # Override in .env as:
    # TICKERS=["AAPL","GOOGL","MSFT"]


    # ── YFINANCE DATA SETTINGS ────────────────────────────────

    trades_period: str = "1d"
    # How far back to fetch OHLCV trade data.
    # "1d"  = last 1 trading day  ← use this for real-time pipelines
    # "5d"  = last 5 trading days
    # "1mo" = last 1 month
    # "3mo" = last 3 months
    #
    # Keep this short (1d) for real-time pipelines.
    # Longer periods fetch more data per call — slower and wasteful
    # when you are polling every 60 seconds anyway.

    trades_interval: str = "1m"
    # Granularity of each OHLCV candle.
    # "1m"  = one candle per minute   ← best for real-time
    # "5m"  = one candle per 5 minutes
    # "15m" = one candle per 15 minutes
    # "1h"  = one candle per hour
    # "1d"  = one candle per day
    #
    # Important: yFinance only supports "1m" interval
    # for data from the last 7 days. For older data use "5m" or larger.

    request_timeout: int = 30
    # Seconds to wait for yFinance to respond before giving up.
    # yFinance can be slow during market open when Yahoo Finance
    # is under heavy load. 30 seconds is a safe value.


    # ── KAFKA TOPIC NAMES ─────────────────────────────────────

    kafka_topic_trades: str = "stocks.trades"
    # Kafka topic for OHLCV candlestick data
    # Must exist in Confluent Cloud before the producer runs
    # Created manually in Confluent UI → Topics → Add Topic

    kafka_topic_quotes: str = "stocks.quotes"
    # Kafka topic for real-time bid/ask/price snapshots
    # Must exist in Confluent Cloud before the producer runs

    kafka_topic_fundamentals: str = "stocks.fundamentals"
    # Kafka topic for company fundamentals (PE, market cap, etc.)
    # Must exist in Confluent Cloud before the producer runs


    # ── PYDANTIC SETTINGS CONFIGURATION ──────────────────────
    #
    # Tells Pydantic where to find the .env file and how to read it.
    # Without this block, Pydantic only reads system environment
    # variables — not the .env file.
    # ─────────────────────────────────────────────────────────

    model_config = {
        "env_file": "../../.env",
        # Path to .env file relative to where you RUN the app from.
        # If you run uvicorn from ingestion/yfinance_api/:
        #   ../../.env points to stockstream/.env
        # If you run from stockstream/:
        #   adjust this path accordingly

        "env_file_encoding": "utf-8",
        # Encoding of the .env file
        # utf-8 handles all standard characters

        "case_sensitive": False,
        # .env keys are case-insensitive
        # API_PORT and api_port both map to the same setting

        "extra": "ignore",
        # If .env has keys not defined in this class, ignore them
        # Without this, Pydantic raises an error for unknown keys
        # Useful because .env also has Kafka and AWS keys that
        # belong to other modules — we don't want errors here
    }


# ─────────────────────────────────────────────────────────────
# INSTANTIATE SETTINGS — SINGLETON PATTERN
#
# Creates ONE instance of the Settings class.
# This instance is shared across the entire application.
#
# All other files import this single instance:
#   from core.config import settings
#
# Why singleton:
#   .env is read only ONCE when the app starts — not on every request.
#   All modules share the same config object — no inconsistency.
#   Memory efficient — one object, not one per request.
# ─────────────────────────────────────────────────────────────

settings = Settings()


# ─────────────────────────────────────────────────────────────
# CONVENIENCE EXPORTS
#
# Pre-computed values derived from settings.
# Imported directly by modules that need them.
# Avoids repetitive settings.xxx chains across the codebase.
# ─────────────────────────────────────────────────────────────

VALID_TICKERS = set(ticker.upper() for ticker in settings.tickers)
# A Python SET of valid ticker symbols in uppercase.
# Used by routers to validate incoming ticker path parameters.
#
# Why a set instead of a list:
#   Checking "AAPL" in VALID_TICKERS is O(1) for a set
#   Checking "AAPL" in list is O(n) — slower for large lists
#
# Example usage in a router:
#   if ticker not in VALID_TICKERS:
#       raise HTTPException(status_code=404, detail="Not supported")

TOPIC_TRADES       = settings.kafka_topic_trades
TOPIC_QUOTES       = settings.kafka_topic_quotes
TOPIC_FUNDAMENTALS = settings.kafka_topic_fundamentals
# Direct references to Kafka topic names.
# Imported by the Kafka producer:
#   from core.config import TOPIC_TRADES
# Cleaner than: settings.kafka_topic_trades everywhere