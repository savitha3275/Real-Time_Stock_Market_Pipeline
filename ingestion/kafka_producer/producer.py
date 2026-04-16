##############################################################################
# ingestion/kafka_producer/producer.py
#
# PURPOSE:
#   Polls the yFinance FastAPI every 60 seconds for all tickers.
#   Publishes each record as a Kafka message to Confluent Cloud.
#
# WHAT IT DOES:
#   1. Reads tickers and config from .env
#   2. Calls FastAPI endpoints for each ticker:
#        GET /trades/{ticker}        → list of OHLCV records
#        GET /quotes/{ticker}        → one quote snapshot
#        GET /fundamentals/{ticker}  → one fundamentals record
#   3. Publishes each record to the correct Kafka topic:
#        stocks.trades
#        stocks.quotes
#        stocks.fundamentals
#   4. Sleeps 60 seconds and repeats forever
#
# HOW TO RUN:
#   Open a NEW terminal tab (keep FastAPI running in the other tab)
#   cd ingestion/kafka_producer
#   pip install -r requirements.txt
#   python producer.py
#
# EXPECTED OUTPUT:
#   2024-03-15 14:32:11 | INFO | Starting StockStream Kafka Producer
#   2024-03-15 14:32:11 | INFO | Tickers : AAPL, GOOGL, MSFT...
#   2024-03-15 14:32:11 | INFO | API URL : http://localhost:8000
#   2024-03-15 14:32:11 | INFO | ─────────────────────────────
#   2024-03-15 14:32:11 | INFO | [TRADES] Fetching AAPL...
#   2024-03-15 14:32:13 | INFO | [TRADES] AAPL → 390 records → published to stocks.trades
#   2024-03-15 14:32:13 | INFO | [QUOTES] Fetching AAPL...
#   2024-03-15 14:32:14 | INFO | [QUOTES] AAPL → published to stocks.quotes
#   2024-03-15 14:32:14 | INFO | [FUNDAMENTALS] Fetching AAPL...
#   2024-03-15 14:32:15 | INFO | [FUNDAMENTALS] AAPL → published to stocks.fundamentals
#   ... repeats for GOOGL, MSFT, AMZN, TSLA, META, NVDA, NFLX ...
#   2024-03-15 14:32:45 | INFO | Cycle complete. Sleeping 60 seconds...
#
# PREREQUISITES:
#   1. FastAPI must be running: uvicorn main:app --port 8000
#   2. .env must have KAFKA_* and API_* values filled in
#   3. Confluent topics must exist: stocks.trades, stocks.quotes, stocks.fundamentals
##############################################################################


# ─────────────────────────────────────────────────────────────
# IMPORTS
# ─────────────────────────────────────────────────────────────

import os
# os.getenv() reads environment variables.
# We use this to read credentials from .env file.

import json
# json.dumps() converts Python dicts to JSON strings.
# Kafka messages must be bytes or strings — not Python objects.
# We serialize each record to JSON string before publishing.

import time
# time.sleep(60) pauses the producer for 60 seconds between cycles.
# This controls how frequently we poll the FastAPI.

import logging
# Built-in Python logging — same as FastAPI setup.
# Gives us timestamps and log levels on every message.

import requests
# HTTP client library for calling the FastAPI endpoints.
# requests.get(url) makes a GET request and returns the response.
# Much simpler than urllib — the industry standard for HTTP in Python.

from datetime import datetime, timezone
# Used to timestamp each polling cycle in the logs.

from dotenv import load_dotenv
load_dotenv(override=True)
# Reads the .env file and loads all key=value pairs
# into the system environment so os.getenv() can find them.
# Without this, os.getenv() only reads system environment variables.

from confluent_kafka import Producer, KafkaException
# Producer    — Confluent Kafka producer client
#               connects to Confluent Cloud and publishes messages
#
# KafkaException — raised when Kafka operations fail
#                  connection refused, auth failure, topic not found


# ─────────────────────────────────────────────────────────────
# LOAD ENVIRONMENT VARIABLES
#
# load_dotenv() reads the .env file from the project root.
# After this call, os.getenv("KAFKA_BOOTSTRAP_SERVER") works.
# ─────────────────────────────────────────────────────────────
from pathlib import Path
load_dotenv(Path(__file__).parent.parent.parent / ".env")
# Path is relative to where producer.py lives:
# ingestion/kafka_producer/producer.py
# ../../.env = stockstream/.env


# ─────────────────────────────────────────────────────────────
# LOGGING CONFIGURATION
# ─────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    # datefmt controls how the timestamp looks:
    # 2024-03-15 14:32:11 (no milliseconds — cleaner for producers)
)

logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────────
# CONFIGURATION
#
# Read all settings from environment variables.
# Every value comes from .env — nothing is hardcoded here.
# ─────────────────────────────────────────────────────────────

# FastAPI base URL — where the producer calls to get stock data
API_BASE_URL = os.getenv("API_BASE_URL", "http://localhost:8000")
# Default: http://localhost:8000
# FastAPI is running locally so localhost is correct here.
# Unlike NiFi (which ran in Docker), this producer runs locally
# so it uses localhost not the Docker service name.

# List of tickers to fetch — read from .env
# .env has: TICKERS=["AAPL","GOOGL","MSFT","AMZN","TSLA","META","NVDA","NFLX"]
# os.getenv returns it as a string — we parse it to a Python list
_tickers_raw = os.getenv("TICKERS", '["AAPL","GOOGL","MSFT"]')
TICKERS = json.loads(_tickers_raw)
# json.loads converts the JSON string to a Python list:
# '["AAPL","GOOGL"]' → ["AAPL", "GOOGL"]

# Kafka topic names — must match what was created in Confluent UI
TOPIC_TRADES       = os.getenv("KAFKA_TOPIC_TRADES",       "stocks.trades")
TOPIC_QUOTES       = os.getenv("KAFKA_TOPIC_QUOTES",       "stocks.quotes")
TOPIC_FUNDAMENTALS = os.getenv("KAFKA_TOPIC_FUNDAMENTALS", "stocks.fundamentals")

# How long to sleep between polling cycles (seconds)
POLL_INTERVAL_SECONDS = int(os.getenv("POLL_INTERVAL_SECONDS", "60"))
# Default: 60 seconds
# Reduce to 10 for testing, increase to 300 for slow-moving data

# How long to wait for FastAPI to respond (seconds)
REQUEST_TIMEOUT_SECONDS = int(os.getenv("REQUEST_TIMEOUT_SECONDS", "30"))


# ─────────────────────────────────────────────────────────────
# KAFKA PRODUCER CONFIGURATION
#
# These settings tell the Confluent Kafka client how to connect
# to Confluent Cloud and authenticate.
#
# SASL_SSL explanation:
#   SASL = Simple Authentication and Security Layer
#          uses username (API key) and password (API secret)
#   SSL  = Secure Sockets Layer — encrypts the connection
#   Together: authenticated + encrypted = required by Confluent Cloud
# ─────────────────────────────────────────────────────────────

KAFKA_CONFIG = {
    "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVER"),
    # The Confluent Cloud broker URL.
    # Example: pkc-l7pr2.ap-south-1.aws.confluent.cloud:9092
    # The producer connects to this to publish messages.

    "security.protocol": "SASL_SSL",
    # Use authenticated + encrypted connection.
    # Required by Confluent Cloud — plain connections are rejected.

    "sasl.mechanisms": "PLAIN",
    # Authentication mechanism.
    # PLAIN = send username and password.
    # Despite the name, PLAIN over SSL is secure — credentials are encrypted.

    "sasl.username": os.getenv("KAFKA_API_KEY"),
    # Your Confluent Cloud API key — acts as the username.
    # Read from .env: KAFKA_API_KEY=OJ5AQLSEAINKMWKZ

    "sasl.password": os.getenv("KAFKA_API_SECRET"),
    # Your Confluent Cloud API secret — acts as the password.
    # Read from .env: KAFKA_API_SECRET=your_secret

    "acks": "all",
    # Durability setting.
    # "all" = wait for ALL Kafka replicas to acknowledge the message
    #         before considering the publish successful.
    # Strongest guarantee — no data loss even if a broker fails.
    # Slightly slower than acks="1" but worth it for reliability.

    "retries": 3,
    # How many times to retry a failed publish before giving up.
    # Handles transient network blips automatically.

    "retry.backoff.ms": 1000,
    # Wait 1000ms (1 second) between retries.
    # Prevents hammering Confluent Cloud during a brief outage.
}


# ─────────────────────────────────────────────────────────────
# DELIVERY REPORT CALLBACK
#
# Confluent Kafka calls this function after every message publish.
# If the message was delivered successfully → err is None.
# If the message failed → err contains the error details.
#
# This is asynchronous — Kafka delivers messages in batches
# and calls this callback for each one when done.
# ─────────────────────────────────────────────────────────────

def delivery_report(err, msg):
    """
    Callback function called by Confluent Kafka after each message
    is delivered (or fails to deliver) to the broker.

    Args:
        err: None if successful, KafkaError object if failed.
        msg: The Message object that was delivered or failed.
    """
    if err is not None:
        logger.error(
            f"Delivery failed | "
            f"topic={msg.topic()} | "
            f"error={err}"
        )
        # Log the error but do not crash the producer.
        # One failed message should not stop the entire pipeline.
        # The producer will continue with the next record.
    else:
        logger.debug(
            f"Delivered | "
            f"topic={msg.topic()} | "
            f"partition={msg.partition()} | "
            f"offset={msg.offset()}"
        )
        # Log at DEBUG level — too verbose for INFO.
        # Each cycle publishes hundreds of messages.
        # Change logging level to DEBUG to see individual deliveries.


# ─────────────────────────────────────────────────────────────
# HELPER: FETCH FROM FASTAPI
#
# Makes a GET request to the FastAPI endpoint.
# Returns the parsed JSON response or None on failure.
# ─────────────────────────────────────────────────────────────

def fetch_from_api(endpoint: str) -> dict | list | None:
    """
    Makes a GET request to the yFinance FastAPI.

    Args:
        endpoint: The URL path to call.
                  Example: "/trades/AAPL"

    Returns:
        dict or list: Parsed JSON response from FastAPI.
        None: If the request failed for any reason.
    """
    url = f"{API_BASE_URL}{endpoint}"
    # Construct full URL:
    # API_BASE_URL = "http://localhost:8000"
    # endpoint     = "/trades/AAPL"
    # url          = "http://localhost:8000/trades/AAPL"

    try:
        response = requests.get(url, timeout=REQUEST_TIMEOUT_SECONDS)
        # timeout=30 → raise exception if no response in 30 seconds.
        # Prevents the producer from hanging indefinitely on a slow API.

        response.raise_for_status()
        # Raises HTTPError for 4xx and 5xx status codes.
        # 200 OK  → no exception raised → proceed
        # 404 Not Found → raises HTTPError → caught below
        # 500 Server Error → raises HTTPError → caught below

        return response.json()
        # Parse the JSON response body into a Python dict or list.
        # FastAPI returns JSON — this converts it to Python objects.

    except requests.exceptions.Timeout:
        logger.warning(f" Timeout fetching {url} after {REQUEST_TIMEOUT_SECONDS}s")
        return None

    except requests.exceptions.ConnectionError:
        logger.error(f"Connection error — is FastAPI running at {API_BASE_URL}?")
        return None

    except requests.exceptions.HTTPError as e:
        logger.warning(f"  HTTP error fetching {url}: {e}")
        return None

    except Exception as e:
        logger.error(f" Unexpected error fetching {url}: {e}")
        return None


# ─────────────────────────────────────────────────────────────
# HELPER: PUBLISH TO KAFKA
#
# Serializes a Python dict to JSON bytes and publishes
# it as one Kafka message to the specified topic.
# ─────────────────────────────────────────────────────────────

def publish_to_kafka(producer: Producer, topic: str, record: dict) -> bool:
    """
    Publishes one record as a Kafka message.

    Args:
        producer: The Confluent Kafka Producer instance.
        topic:    The Kafka topic name to publish to.
        record:   The Python dict to publish as a JSON message.

    Returns:
        True  if the message was queued successfully.
        False if serialization or queuing failed.
    """
    try:
        message_bytes = json.dumps(record).encode("utf-8")
        # json.dumps(record) → converts dict to JSON string
        # Example: {"ticker": "AAPL", "open": 189.45, ...}
        #
        # .encode("utf-8") → converts string to bytes
        # Kafka messages must be bytes — not Python strings or dicts.

        producer.produce(
            topic=topic,
            # Which Kafka topic to publish to.
            # Must exist in Confluent Cloud before running.

            value=message_bytes,
            # The message content — our JSON record as bytes.

            key=record.get("ticker", "unknown").encode("utf-8"),
            # Optional message key — used by Kafka for partitioning.
            # Records with the same key go to the same partition.
            # Using ticker as key means all AAPL records go to
            # the same partition — maintains order per ticker.

            callback=delivery_report,
            # Called when Kafka confirms delivery (or failure).
            # Asynchronous — does not block the producer.
        )

        producer.poll(0)
        # poll(0) = check for delivery callbacks without blocking.
        # 0 means return immediately — do not wait.
        # This triggers any pending delivery_report callbacks.
        # Call this frequently to prevent the internal queue from filling up.

        return True

    except BufferError:
        # Kafka's internal queue is full — too many undelivered messages.
        # This happens when Confluent Cloud is slow to accept messages.
        logger.warning(f" Kafka buffer full for topic={topic}. Flushing...")
        producer.flush(timeout=10)
        # flush() waits for all queued messages to be delivered.
        # timeout=10 → wait at most 10 seconds before giving up.
        return False

    except Exception as e:
        logger.error(f"Failed to publish to {topic}: {e}")
        return False


# ─────────────────────────────────────────────────────────────
# CORE FUNCTION: PROCESS ONE TICKER
#
# For a given ticker, fetches all three data types from FastAPI
# and publishes each to the correct Kafka topic.
# ─────────────────────────────────────────────────────────────

def process_ticker(producer: Producer, ticker: str) -> dict:
    """
    Fetches trades, quotes, and fundamentals for one ticker
    and publishes each to the correct Kafka topic.

    Args:
        producer: The Confluent Kafka Producer instance.
        ticker:   Stock ticker symbol e.g. "AAPL"

    Returns:
        dict: Summary of how many records were published.
              Example: {"trades": 390, "quotes": 1, "fundamentals": 1}
    """
    results = {"trades": 0, "quotes": 0, "fundamentals": 0}

    # ── TRADES ────────────────────────────────────────────────
    logger.info(f"  [TRADES]       Fetching {ticker}...")

    trades_data = fetch_from_api(f"/trades/{ticker}")
    # Returns a list of OHLCV records — one per minute candle.
    # Example: 390 records for a full trading day.

    if trades_data and isinstance(trades_data, list):
        for record in trades_data:
            # Each record is one candle — publish as separate Kafka message.
            # One candle = one Kafka message = one event in the stream.
            if publish_to_kafka(producer, TOPIC_TRADES, record):
                results["trades"] += 1

        logger.info(
            f"  [TRADES]       {ticker} → "
            f"{results['trades']} records → {TOPIC_TRADES}"
        )
    else:
        logger.warning(f"  [TRADES]       {ticker} → no data returned")


    # ── QUOTES ────────────────────────────────────────────────
    logger.info(f"  [QUOTES]       Fetching {ticker}...")

    quotes_data = fetch_from_api(f"/quotes/{ticker}")
    # Returns ONE quote snapshot — not a list.
    # Publish it as a single Kafka message.

    if quotes_data and isinstance(quotes_data, dict):
        if publish_to_kafka(producer, TOPIC_QUOTES, quotes_data):
            results["quotes"] = 1
            logger.info(
                f"  [QUOTES]       {ticker} → "
                f"1 record → {TOPIC_QUOTES}"
            )
    else:
        logger.warning(f"  [QUOTES]       {ticker} → no data returned")


    # ── FUNDAMENTALS ──────────────────────────────────────────
    logger.info(f"  [FUNDAMENTALS] Fetching {ticker}...")

    fundamentals_data = fetch_from_api(f"/fundamentals/{ticker}")
    # Returns ONE fundamentals record — not a list.
    # Publish it as a single Kafka message.

    if fundamentals_data and isinstance(fundamentals_data, dict):
        if publish_to_kafka(producer, TOPIC_FUNDAMENTALS, fundamentals_data):
            results["fundamentals"] = 1
            logger.info(
                f"  [FUNDAMENTALS] {ticker} → "
                f"1 record → {TOPIC_FUNDAMENTALS}"
            )
    else:
        logger.warning(f"  [FUNDAMENTALS] {ticker} → no data returned")

    return results


# ─────────────────────────────────────────────────────────────
# MAIN FUNCTION
#
# Entry point of the producer script.
# Creates the Kafka producer, then runs an infinite loop:
#   1. For each ticker → fetch and publish all data types
#   2. Flush Kafka buffer → ensure all messages are delivered
#   3. Sleep 60 seconds
#   4. Repeat
# ─────────────────────────────────────────────────────────────

def main():
    """
    Main entry point for the Kafka producer.
    Runs indefinitely until interrupted with CTRL+C.
    """

    # ── STARTUP LOGS ──────────────────────────────────────────
    logger.info("=" * 60)
    logger.info("Starting StockStream Kafka Producer")
    logger.info(f"   Tickers        : {', '.join(TICKERS)}")
    logger.info(f"   API URL        : {API_BASE_URL}")
    logger.info(f"   Kafka Server   : {os.getenv('KAFKA_BOOTSTRAP_SERVER')}")
    logger.info(f"   Topic Trades   : {TOPIC_TRADES}")
    logger.info(f"   Topic Quotes   : {TOPIC_QUOTES}")
    logger.info(f"   Topic Fundam.  : {TOPIC_FUNDAMENTALS}")
    logger.info(f"   Poll Interval  : {POLL_INTERVAL_SECONDS} seconds")
    logger.info("=" * 60)


    # ── VALIDATE CONFIGURATION ────────────────────────────────
    # Check that required environment variables are set.
    # Fail fast with a clear message rather than a cryptic Kafka error.

    if not os.getenv("KAFKA_BOOTSTRAP_SERVER"):
        logger.error("KAFKA_BOOTSTRAP_SERVER not set in .env")
        return

    if not os.getenv("KAFKA_API_KEY"):
        logger.error("KAFKA_API_KEY not set in .env")
        return

    if not os.getenv("KAFKA_API_SECRET"):
        logger.error("KAFKA_API_SECRET not set in .env")
        return


    # ── CREATE KAFKA PRODUCER ─────────────────────────────────
    try:
        producer = Producer(KAFKA_CONFIG)
        logger.info("Kafka producer connected to Confluent Cloud")

    except KafkaException as e:
        logger.error(f" Failed to create Kafka producer: {e}")
        return


    # ── VERIFY FASTAPI IS RUNNING ─────────────────────────────
    logger.info(f"🔍 Checking FastAPI health at {API_BASE_URL}/health...")

    health = fetch_from_api("/health")
    if not health:
        logger.error(
            f"FastAPI is not responding at {API_BASE_URL}. "
            f"Start it first: uvicorn main:app --port 8000"
        )
        return

    logger.info(f" FastAPI is healthy — {health.get('app', 'unknown')}")


    # ── MAIN POLLING LOOP ─────────────────────────────────────
    # Runs forever until CTRL+C is pressed.
    # Each iteration = one full cycle across all tickers.

    cycle = 0
    # Tracks how many cycles have completed.
    # Useful for debugging — "it failed on cycle 3".

    while True:
        cycle += 1
        cycle_start = datetime.now(timezone.utc)

        logger.info(f"")
        logger.info(f"{'─' * 60}")
        logger.info(f" Cycle #{cycle} started at {cycle_start.strftime('%Y-%m-%d %H:%M:%S UTC')}")
        logger.info(f"{'─' * 60}")

        total_trades       = 0
        total_quotes       = 0
        total_fundamentals = 0

        for ticker in TICKERS:
            # Process each ticker one by one.
            # For each ticker we fetch trades, quotes, fundamentals.
            logger.info(f"")
            logger.info(f"   Processing {ticker}...")

            results = process_ticker(producer, ticker)

            total_trades       += results["trades"]
            total_quotes       += results["quotes"]
            total_fundamentals += results["fundamentals"]

        # ── FLUSH KAFKA BUFFER ────────────────────────────────
        # After processing all tickers, flush the Kafka producer.
        # flush() waits until ALL queued messages are delivered.
        # Without this, some messages might not reach Confluent Cloud
        # before the producer sleeps or exits.

        logger.info("")
        logger.info("  Flushing Kafka buffer...")
        producer.flush(timeout=30)
        # timeout=30 → wait at most 30 seconds for all messages to deliver.
        # If not delivered in 30s, logs a warning via delivery_report callback.

        # ── CYCLE SUMMARY ─────────────────────────────────────
        cycle_duration = (datetime.now(timezone.utc) - cycle_start).seconds

        logger.info("")
        logger.info(f"{'─' * 60}")
        logger.info(f"Cycle #{cycle} complete in {cycle_duration}s")
        logger.info(f"   Trades published       : {total_trades}")
        logger.info(f"   Quotes published       : {total_quotes}")
        logger.info(f"   Fundamentals published : {total_fundamentals}")
        logger.info(f"   Total messages         : {total_trades + total_quotes + total_fundamentals}")
        logger.info(f"   Next cycle in          : {POLL_INTERVAL_SECONDS} seconds")
        logger.info(f"{'─' * 60}")

        # ── SLEEP ─────────────────────────────────────────────
        time.sleep(POLL_INTERVAL_SECONDS)
        # Sleep for 60 seconds before the next cycle.
        # During this time the producer does nothing.
        # FastAPI continues running and serving requests.
        # Confluent Kafka continues storing messages.


# ─────────────────────────────────────────────────────────────
# ENTRY POINT
#
# if __name__ == "__main__" ensures main() only runs when
# this file is executed directly:
#   python producer.py   → main() runs
#
# If this file is imported by another module:
#   import producer      → main() does NOT run automatically
# ─────────────────────────────────────────────────────────────

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        # CTRL+C pressed — shut down cleanly.
        logger.info("")
        logger.info("Producer stopped by user (CTRL+C)")
        logger.info("   Goodbye.")