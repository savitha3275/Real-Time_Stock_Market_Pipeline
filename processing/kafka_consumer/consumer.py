##############################################################################
# processing/kafka_consumer/consumer.py
#
# PURPOSE:
#   Reads messages from all three Confluent Kafka topics and writes
#   them as JSON files to AWS S3.
#
# WHAT IT DOES:
#   1. Subscribes to all three Kafka topics simultaneously:
#        stock.trades
#        stock.quotes
#        stock.fundamentals
#   2. Reads messages as they arrive from Confluent Cloud
#   3. Batches messages by ticker and date
#   4. Writes batches to S3 as JSON files:
#        s3://stockstream-data/raw/trades/AAPL/2024-03-15.json
#        s3://stockstream-data/raw/quotes/AAPL/2024-03-15.json
#        s3://stockstream-data/raw/fundamentals/AAPL/2024-03-15.json
#
# S3 FOLDER STRUCTURE:
#   stockstream-data/
#   └── raw/
#       ├── trades/
#       │   ├── AAPL/
#       │   │   └── 2024-03-15.json
#       │   └── GOOGL/
#       │       └── 2024-03-15.json
#       ├── quotes/
#       │   └── AAPL/
#       │       └── 2024-03-15.json
#       └── fundamentals/
#           └── AAPL/
#               └── 2024-03-15.json
#
# FILE FORMAT:
#   JSONL (JSON Lines) — one JSON object per line.
#   Easy to read line by line, Athena compatible,
#   no schema required upfront.
#
# HOW TO RUN:
#   Open a new terminal tab
#   cd processing/kafka_consumer
#   pip install -r requirements.txt
#   python consumer.py
#
# PREREQUISITES:
#   1. Producer must be running and publishing to Kafka
#   2. .env must have KAFKA_* and AWS_* values filled in
#   3. S3 bucket must exist: stockstream-data
##############################################################################


# ─────────────────────────────────────────────────────────────
# IMPORTS
# ─────────────────────────────────────────────────────────────

import os
# os.getenv() reads environment variables loaded from .env

import json
# json.loads()  converts Kafka message bytes to Python dict
# json.dumps()  converts Python dict to JSON string for S3

import logging
# Built-in logging — timestamps and log levels on every message

import time
# time.time()  returns current time as float (seconds since epoch)
# time.sleep() not used here but available for future use

from pathlib import Path
# Path(__file__) gives absolute path to this file
# Used to construct correct path to .env regardless of
# where the script is run from

from datetime import datetime, timezone
# datetime.now(timezone.utc) gives current UTC time
# Used to name S3 files by date: 2024-03-15.json

from collections import defaultdict
# defaultdict(list) creates a dictionary that auto-initializes
# missing keys with empty lists
# Used to batch messages by ticker:
#   batches["AAPL"] = [record1, record2, ...]

from dotenv import load_dotenv
# Reads .env file and loads all key=value pairs into environment
# Must be called before any os.getenv() calls

import boto3
# AWS SDK for Python
# boto3.client("s3") creates an S3 client
# client.put_object() uploads content to S3

from botocore.exceptions import ClientError, NoCredentialsError
# ClientError       raised when S3 operation fails
#                   bucket not found, permission denied, etc.
# NoCredentialsError raised when AWS credentials are missing

from confluent_kafka import Consumer, KafkaException, KafkaError
# Consumer       Confluent Kafka consumer client
#                connects to Confluent Cloud and reads messages
# KafkaException raised when Kafka operations fail
# KafkaError     error object attached to failed messages


# ─────────────────────────────────────────────────────────────
# LOAD ENVIRONMENT VARIABLES
# ─────────────────────────────────────────────────────────────

load_dotenv(Path(__file__).parent.parent.parent / ".env")
# Path(__file__)                = absolute path to consumer.py
# .parent                       = processing/kafka_consumer/
# .parent.parent                = processing/
# .parent.parent.parent         = stockstream/
# / ".env"                      = stockstream/.env
#
# This resolves correctly regardless of which directory
# you run the script from.


# ─────────────────────────────────────────────────────────────
# LOGGING CONFIGURATION
# ─────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    # Format: 2024-03-15 14:32:11 | INFO     | message here
)

logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────────
# CONFIGURATION
#
# All settings read from .env file.
# Defaults provided in case .env is missing a value.
# ─────────────────────────────────────────────────────────────

# Kafka topic names — must match exactly what exists in Confluent
TOPIC_TRADES       = os.getenv("KAFKA_TOPIC_TRADES",       "stock.trades")
TOPIC_QUOTES       = os.getenv("KAFKA_TOPIC_QUOTES",       "stock.quotes")
TOPIC_FUNDAMENTALS = os.getenv("KAFKA_TOPIC_FUNDAMENTALS", "stock.fundamentals")

# List of all topics this consumer subscribes to
ALL_TOPICS = [TOPIC_TRADES, TOPIC_QUOTES, TOPIC_FUNDAMENTALS]

# AWS S3 settings
S3_BUCKET  = os.getenv("S3_BUCKET",   "stockstream-data")
AWS_REGION = os.getenv("AWS_REGION",  "ap-south-1")

# How many total messages to accumulate before flushing to S3.
# Lower value = more frequent S3 writes, smaller files.
# Higher value = less frequent S3 writes, larger files.
# 100 is a good balance for development.
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "100"))

# How many seconds to wait before flushing even if batch is not full.
# Prevents messages from sitting in memory too long.
# Example: if only 10 messages arrive in 30 seconds, still write to S3.
FLUSH_INTERVAL_SECONDS = int(os.getenv("FLUSH_INTERVAL_SECONDS", "30"))

# Maps Kafka topic name to S3 folder prefix
# This determines the S3 folder structure
TOPIC_TO_S3_PREFIX = {
    TOPIC_TRADES      : "raw/trades",
    TOPIC_QUOTES      : "raw/quotes",
    TOPIC_FUNDAMENTALS: "raw/fundamentals",
}
# Example:
#   stock.trades → s3://stockstream-data/raw/trades/AAPL/2024-03-15.json


# ─────────────────────────────────────────────────────────────
# KAFKA CONSUMER CONFIGURATION
#
# Settings for connecting to Confluent Cloud.
# Same authentication pattern as the producer (SASL_SSL + PLAIN).
# ─────────────────────────────────────────────────────────────

KAFKA_CONFIG = {
    "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVER"),
    # Confluent Cloud broker URL
    # Example: pkc-l7pr2.ap-south-1.aws.confluent.cloud:9092

    "security.protocol": "SASL_SSL",
    # Authenticated and encrypted connection.
    # Required by Confluent Cloud — plain connections rejected.

    "sasl.mechanisms": "PLAIN",
    # Send API key as username and API secret as password.
    # PLAIN over SSL is secure — credentials are encrypted in transit.

    "sasl.username": os.getenv("KAFKA_API_KEY"),
    # Confluent Cloud API key

    "sasl.password": os.getenv("KAFKA_API_SECRET"),
    # Confluent Cloud API secret

    "group.id": "stockstream-consumer-group",
    # Consumer group identifier.
    #
    # What this means:
    # All consumers with the same group.id form one logical consumer.
    # Kafka divides partitions between them automatically.
    # If you run two instances of this script with the same group.id,
    # Kafka splits the work — each instance handles different partitions.
    #
    # What happens if you change group.id:
    # Kafka treats it as a brand new consumer with no history.
    # Starts reading from auto.offset.reset position (earliest).

    "auto.offset.reset": "earliest",
    # Where to start reading when this group has no committed offset.
    #
    # "earliest" = read from the very first message ever published.
    #              Use this to ensure no messages are missed.
    #
    # "latest"   = read only new messages published after consumer starts.
    #              Use this when old messages are not needed.
    #
    # We use "earliest" so we never miss any data.
    # On subsequent runs, Kafka remembers our position and picks up
    # from where we left off — not from the beginning again.

    "enable.auto.commit": False,
    # We manually commit offsets AFTER successfully writing to S3.
    #
    # Why this matters:
    # If auto.commit=True and we crash after Kafka commits but
    # before we write to S3 → that message is lost forever.
    #
    # With auto.commit=False:
    #   Read message from Kafka
    #   Write to S3 successfully
    #   Then commit offset to Kafka
    #
    # If we crash after S3 write but before commit:
    #   Kafka replays the message on restart
    #   We write it to S3 again (duplicate entry — acceptable)
    #   Data loss is never acceptable, duplicates are acceptable.

    "max.poll.interval.ms": 300000,
    # Maximum milliseconds between poll() calls before Kafka
    # considers this consumer dead and reassigns its partitions.
    # 300000ms = 5 minutes.
    # S3 writes can be slow — give plenty of time.
}


# ─────────────────────────────────────────────────────────────
# FUNCTION: CREATE S3 CLIENT
#
# Creates a boto3 S3 client using credentials from .env.
# Verifies the bucket exists before returning.
# ─────────────────────────────────────────────────────────────

def create_s3_client():
    """
    Creates and returns a boto3 S3 client.
    Verifies credentials and bucket access before returning.

    Returns:
        boto3 S3 client if successful.
        None if credentials are missing or bucket is inaccessible.
    """
    try:
        client = boto3.client(
            "s3",
            region_name=AWS_REGION,
            aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
            aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
        )

        # Verify the bucket exists and we have access.
        # head_bucket() makes a real API call — lightweight check.
        # If this succeeds, credentials are valid and bucket exists.
        client.head_bucket(Bucket=S3_BUCKET)
        logger.info(f"S3 connected successfully — bucket: s3://{S3_BUCKET}")
        return client

    except NoCredentialsError:
        logger.error(
            "AWS credentials not found. "
            "Check AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY in .env"
        )
        return None

    except ClientError as e:
        error_code = e.response["Error"]["Code"]
        if error_code == "404":
            logger.error(
                f"S3 bucket '{S3_BUCKET}' does not exist. "
                f"Create it in AWS Console first."
            )
        elif error_code == "403":
            logger.error(
                f"Access denied to S3 bucket '{S3_BUCKET}'. "
                f"Check IAM permissions for this user."
            )
        else:
            logger.error(f"S3 connection error: {e}")
        return None


# ─────────────────────────────────────────────────────────────
# FUNCTION: BUILD S3 KEY
#
# Constructs the S3 object key (file path inside the bucket)
# for a given topic, ticker, and date.
# ─────────────────────────────────────────────────────────────

def build_s3_key(topic: str, ticker: str, date_str: str) -> str:
    """
    Builds the S3 object key for a batch of records.

    Args:
        topic:    Kafka topic name e.g. "stock.trades"
        ticker:   Stock ticker symbol e.g. "AAPL"
        date_str: Date string e.g. "2024-03-15"

    Returns:
        S3 key string e.g. "raw/trades/AAPL/2024-03-15.json"

    Examples:
        build_s3_key("stock.trades", "AAPL", "2024-03-15")
        returns "raw/trades/AAPL/2024-03-15.json"

        build_s3_key("stock.quotes", "GOOGL", "2024-03-15")
        returns "raw/quotes/GOOGL/2024-03-15.json"
    """
    prefix = TOPIC_TO_S3_PREFIX.get(topic, "raw/unknown")
    # Get S3 folder prefix for this topic.
    # stock.trades       -> "raw/trades"
    # stock.quotes       -> "raw/quotes"
    # stock.fundamentals -> "raw/fundamentals"
    # unknown topic      -> "raw/unknown" (fallback)

    return f"{prefix}/{ticker}/{date_str}.json"
    # Final S3 key: "raw/trades/AAPL/2024-03-15.json"
    # In S3 console this appears as nested folders:
    #   raw/
    #     trades/
    #       AAPL/
    #         2024-03-15.json


# ─────────────────────────────────────────────────────────────
# FUNCTION: WRITE BATCH TO S3
#
# Serializes a list of records to JSONL format and uploads
# the result to S3 as a single file.
# ─────────────────────────────────────────────────────────────

def write_batch_to_s3(
    s3_client,
    topic: str,
    ticker: str,
    records: list,
) -> bool:
    """
    Writes a batch of records to S3 as a JSONL file.

    JSONL format explanation:
        Each record occupies exactly one line.
        No commas between records, no wrapping array.
        This format is:
          - Easy to append new records
          - Easy to read line by line in Python or Spark
          - Compatible with AWS Athena and Glue
          - More robust than CSV for nested data

        Example file content:
            {"ticker":"AAPL","open":189.45,"close":189.87,...}
            {"ticker":"AAPL","open":190.12,"close":190.55,...}
            {"ticker":"AAPL","open":188.90,"close":189.01,...}

    Args:
        s3_client: boto3 S3 client created by create_s3_client()
        topic:     Kafka topic name the records came from
        ticker:    Stock ticker symbol e.g. "AAPL"
        records:   List of Python dicts to write

    Returns:
        True  if written successfully to S3.
        False if S3 write failed for any reason.
    """
    if not records:
        # Nothing to write — not a failure, just skip.
        return True

    # Build today's date string for the S3 filename
    date_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    # strftime("%Y-%m-%d") formats as "2024-03-15"
    # Using UTC date for consistency across time zones.
    # All servers regardless of location will use the same date.

    s3_key = build_s3_key(topic, ticker, date_str)
    # Example: "raw/trades/AAPL/2024-03-15.json"

    # Convert all records to JSONL format
    jsonl_content = "\n".join(json.dumps(record) for record in records)
    # json.dumps(record) converts each dict to a JSON string.
    # "\n".join(...) places each JSON string on its own line.
    #
    # For 3 records the result looks like:
    # {"ticker":"AAPL","open":189.45,...}
    # {"ticker":"AAPL","open":190.12,...}
    # {"ticker":"AAPL","open":188.90,...}

    jsonl_bytes = jsonl_content.encode("utf-8")
    # S3 put_object requires bytes not string.
    # encode("utf-8") converts the string to bytes.

    try:
        s3_client.put_object(
            Bucket=S3_BUCKET,
            # Target S3 bucket from .env

            Key=s3_key,
            # File path inside the bucket
            # "raw/trades/AAPL/2024-03-15.json"

            Body=jsonl_bytes,
            # File content as bytes

            ContentType="application/json",
            # Metadata telling S3 this is JSON content.
            # Useful when accessing files via HTTP or S3 console.
        )

        logger.info(
            f"S3 write complete | "
            f"topic={topic} | "
            f"ticker={ticker} | "
            f"records={len(records)} | "
            f"key=s3://{S3_BUCKET}/{s3_key}"
        )
        return True

    except ClientError as e:
        logger.error(
            f"S3 write failed | "
            f"topic={topic} | "
            f"ticker={ticker} | "
            f"error={e}"
        )
        return False


# ─────────────────────────────────────────────────────────────
# FUNCTION: FLUSH ALL BATCHES TO S3
#
# Iterates over all accumulated batches and writes each to S3.
# Commits Kafka offsets after all S3 writes succeed.
# ─────────────────────────────────────────────────────────────

def flush_batches(s3_client, batches: dict, consumer: Consumer) -> int:
    """
    Writes all accumulated message batches to S3.
    Commits Kafka consumer offsets after successful writes.

    Why commit after S3 write and not before:
        Committing offset tells Kafka "I have processed this message".
        If we commit before writing to S3 and then crash,
        the message is marked as processed but never reached S3.
        That is data loss — unacceptable.
        By committing after S3 write, the worst case is a duplicate
        write to S3 on restart — duplicates are acceptable.

    Args:
        s3_client: boto3 S3 client
        batches:   Nested dict of {topic: {ticker: [records]}}
        consumer:  Confluent Kafka Consumer for offset commit

    Returns:
        Total number of records successfully written to S3.
    """
    total_written = 0

    for topic, ticker_batches in batches.items():
        for ticker, records in ticker_batches.items():
            if not records:
                continue

            logger.info(
                f"Flushing | "
                f"topic={topic} | "
                f"ticker={ticker} | "
                f"records={len(records)}"
            )

            success = write_batch_to_s3(s3_client, topic, ticker, records)

            if success:
                total_written += len(records)

    # Commit offsets to Kafka after all S3 writes complete.
    # asynchronous=False means wait for Kafka to confirm the commit
    # before proceeding. Slower but guarantees the commit happened.
    consumer.commit(asynchronous=False)

    return total_written


# ─────────────────────────────────────────────────────────────
# MAIN FUNCTION
# ─────────────────────────────────────────────────────────────

def main():
    """
    Main entry point for the Kafka consumer.
    Runs indefinitely until interrupted with CTRL+C.
    Reads from Kafka, batches records, writes to S3.
    """

    # ── STARTUP LOGS ──────────────────────────────────────────
    logger.info("=" * 60)
    logger.info("Starting StockStream Kafka Consumer")
    logger.info(f"Topics         : {', '.join(ALL_TOPICS)}")
    logger.info(f"Kafka Server   : {os.getenv('KAFKA_BOOTSTRAP_SERVER')}")
    logger.info(f"S3 Bucket      : s3://{S3_BUCKET}")
    logger.info(f"Batch Size     : {BATCH_SIZE} messages")
    logger.info(f"Flush Interval : {FLUSH_INTERVAL_SECONDS} seconds")
    logger.info("=" * 60)


    # ── VALIDATE CONFIGURATION ────────────────────────────────
    # Check required environment variables are set.
    # Fail immediately with a clear message rather than a cryptic error later.

    required_vars = [
        "KAFKA_BOOTSTRAP_SERVER",
        "KAFKA_API_KEY",
        "KAFKA_API_SECRET",
        "AWS_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
    ]

    for var in required_vars:
        if not os.getenv(var):
            logger.error(f"{var} not set in .env — cannot start consumer")
            return
    # Loop through all required variables.
    # If any are missing, log which one and exit cleanly.


    # ── CREATE S3 CLIENT ──────────────────────────────────────
    s3_client = create_s3_client()
    if not s3_client:
        logger.error("Could not connect to S3. Check credentials and bucket name.")
        return


    # ── CREATE KAFKA CONSUMER ─────────────────────────────────
    try:
        consumer = Consumer(KAFKA_CONFIG)
        consumer.subscribe(ALL_TOPICS)
        # subscribe() registers interest in these topics.
        # Kafka assigns partitions to this consumer.
        # Multiple topics subscribed simultaneously.

        logger.info(f"Subscribed to topics: {', '.join(ALL_TOPICS)}")

    except KafkaException as e:
        logger.error(f"Failed to create Kafka consumer: {e}")
        return


    # ── INITIALIZE BATCH STORAGE ──────────────────────────────
    batches = defaultdict(lambda: defaultdict(list))
    # batches["stock.trades"]["AAPL"] = [record1, record2, ...]
    # batches["stock.quotes"]["MSFT"] = [record1]
    # defaultdict creates missing keys automatically.

    total_consumed = 0
    # Tracks total messages consumed since startup.

    last_flush_time = time.time()
    # Records when we last flushed to S3.
    # Used for time-based flush triggering.


    # ── MAIN CONSUMPTION LOOP ─────────────────────────────────
    logger.info("Listening for messages from Confluent Kafka...")
    logger.info(
        f"Will flush to S3 every {BATCH_SIZE} messages "
        f"or every {FLUSH_INTERVAL_SECONDS} seconds"
    )

    try:
        while True:

            # ── POLL KAFKA FOR MESSAGES ────────────────────────
            msg = consumer.poll(timeout=1.0)
            # poll(timeout=1.0) waits up to 1 second for a message.
            # Returns immediately if a message is available.
            # Returns None if no message arrives in 1 second.
            # Non-blocking — lets us check flush conditions regularly.

            if msg is None:
                # No message in the last 1 second — check flush timer.
                pass

            elif msg.error():
                # Kafka reported an error on this message.
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    # Reached end of partition — not a real error.
                    # Consumer has caught up to the latest message.
                    # Will keep polling for new messages as they arrive.
                    logger.debug(
                        f"End of partition reached | "
                        f"topic={msg.topic()} | "
                        f"partition={msg.partition()}"
                    )
                else:
                    logger.error(f"Kafka error: {msg.error()}")

            else:
                # Valid message received — process it.

                topic       = msg.topic()
                key_bytes   = msg.key()
                value_bytes = msg.value()

                # Decode the message key (ticker symbol)
                ticker = key_bytes.decode("utf-8") if key_bytes else "UNKNOWN"
                # Producer set the key to the ticker name when publishing.
                # Decoding bytes to string gives us "AAPL", "GOOGL", etc.

                # Parse the message value (JSON record)
                try:
                    record = json.loads(value_bytes.decode("utf-8"))
                    # value_bytes.decode("utf-8") converts bytes to string
                    # json.loads() converts JSON string to Python dict
                except json.JSONDecodeError as e:
                    logger.warning(f"Could not parse Kafka message as JSON: {e}")
                    continue
                # Skip unparseable messages — log and move on.

                # Add to the batch for this topic and ticker
                batches[topic][ticker].append(record)
                total_consumed += 1

                # Log progress every 100 messages
                if total_consumed % 100 == 0:
                    logger.info(
                        f"{total_consumed} total messages consumed | "
                        f"latest: topic={topic} | ticker={ticker}"
                    )


            # ── EVALUATE FLUSH CONDITIONS ──────────────────────
            # Count total records currently in memory across all batches.
            total_batched = sum(
                len(records)
                for ticker_batches in batches.values()
                for records in ticker_batches.values()
            )

            time_since_flush = time.time() - last_flush_time

            # Determine if we should flush now
            batch_full     = total_batched >= BATCH_SIZE
            interval_passed = (
                time_since_flush >= FLUSH_INTERVAL_SECONDS
                and total_batched > 0
            )

            if batch_full or interval_passed:
                flush_reason = "batch_full" if batch_full else "interval"

                logger.info(
                    f"{'─' * 60}\n"
                    f"Flushing {total_batched} records to S3 | "
                    f"reason={flush_reason}"
                )

                written = flush_batches(s3_client, batches, consumer)

                # Reset batch storage after flush
                batches = defaultdict(lambda: defaultdict(list))
                last_flush_time = time.time()

                logger.info(
                    f"Flush complete | "
                    f"{written} records written to S3\n"
                    f"{'─' * 60}"
                )

    except KeyboardInterrupt:
        # CTRL+C pressed — flush remaining messages before exiting.
        logger.info("Consumer stopped by user")
        logger.info("Flushing remaining messages to S3 before exit...")

        total_batched = sum(
            len(records)
            for ticker_batches in batches.values()
            for records in ticker_batches.values()
        )

        if total_batched > 0:
            written = flush_batches(s3_client, batches, consumer)
            logger.info(f"Flushed {written} remaining records to S3")
        else:
            logger.info("No remaining records to flush")

    finally:
        # Always close the consumer on exit.
        # Releases partition assignments back to Kafka immediately.
        # Without this, Kafka waits for session timeout (30s to 3min)
        # before reassigning partitions to other consumers.
        consumer.close()
        logger.info("Kafka consumer closed. Goodbye.")


# ─────────────────────────────────────────────────────────────
# ENTRY POINT
# ─────────────────────────────────────────────────────────────

if __name__ == "__main__":
    main()