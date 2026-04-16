##############################################################################
# processing/streaming/stream_processor.py
#
# PURPOSE:
#   Main entry point for the real-time streaming pipeline.
#   Reads messages from Confluent Kafka continuously,
#   enriches each message, detects anomalies,
#   and writes results to Snowflake STREAMING schema.
#
# THIS FILE TIES EVERYTHING TOGETHER:
#   enrichments.py      provides enrich_trade(), enrich_quote()
#   anomaly_detector.py provides detect_anomalies()
#   snowflake_writer.py provides SnowflakeWriter class
#
# FLOW FOR EACH MESSAGE:
#   1. Poll Confluent Kafka for new message
#   2. Parse JSON payload
#   3. Enrich with derived fields
#   4. Detect anomalies
#   5. Write enriched record to correct Snowflake table
#   6. Write any alerts to STREAMING.ALERTS
#   7. Commit Kafka offset
#   8. Repeat
#
# HOW TO RUN:
#   Make sure FastAPI and producer are running first.
#   Open a new terminal tab.
#   cd processing/streaming
#   pip3 install -r requirements.txt
#   python3 stream_processor.py
#
# PREREQUISITES:
#   1. Confluent Kafka topics must exist and have messages
#   2. Snowflake STREAMING schema and tables must exist
#   3. .env must have KAFKA_* and SNOWFLAKE_* credentials
#
# EXPECTED OUTPUT:
#   Starting StockStream Streaming Processor
#   Snowflake connected
#   Subscribed to: stock.trades, stock.quotes, stock.fundamentals
#   Listening for messages...
#   [stock.trades]       AAPL enriched and written to Snowflake
#   [stock.quotes]       AAPL enriched and written to Snowflake
#   [stock.trades]       TSLA ALERT: PRICE_SPIKE_UP +2.3% HIGH severity
##############################################################################


# ─────────────────────────────────────────────────────────────
# IMPORTS
# ─────────────────────────────────────────────────────────────

import os
import json
import logging
import time

from pathlib import Path
from datetime import datetime, timezone
from dotenv import load_dotenv
from confluent_kafka import Consumer, KafkaError, KafkaException

from enrichments import enrich_trade, enrich_quote, enrich_fundamental
# Import enrichment functions from enrichments.py
# Each function takes a raw record dict and returns enriched dict

from anomaly_detector import detect_anomalies
# Import anomaly detection function from anomaly_detector.py
# Takes enriched record and returns list of alert dicts

from snowflake_writer import SnowflakeWriter
# Import Snowflake writer class from snowflake_writer.py
# Handles all database write operations


# ─────────────────────────────────────────────────────────────
# LOAD ENVIRONMENT VARIABLES
# ─────────────────────────────────────────────────────────────

load_dotenv(Path(__file__).parent.parent.parent / ".env")
# Path(__file__)            = processing/streaming/stream_processor.py
# .parent.parent.parent     = stockstream/
# / ".env"                  = stockstream/.env


# ─────────────────────────────────────────────────────────────
# LOGGING CONFIGURATION
# ─────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)

logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────────
# CONFIGURATION
# ─────────────────────────────────────────────────────────────

TOPIC_TRADES        = os.getenv("KAFKA_TOPIC_TRADES",       "stock.trades")
TOPIC_QUOTES        = os.getenv("KAFKA_TOPIC_QUOTES",       "stock.quotes")
TOPIC_FUNDAMENTALS  = os.getenv("KAFKA_TOPIC_FUNDAMENTALS", "stock.fundamentals")
ALL_TOPICS          = [TOPIC_TRADES, TOPIC_QUOTES, TOPIC_FUNDAMENTALS]

# Kafka consumer configuration
KAFKA_CONFIG = {
    "bootstrap.servers" : os.getenv("KAFKA_BOOTSTRAP_SERVER"),
    # Confluent Cloud broker URL

    "security.protocol" : "SASL_SSL",
    # Authenticated and encrypted connection

    "sasl.mechanisms"   : "PLAIN",
    # API key as username, secret as password

    "sasl.username"     : os.getenv("KAFKA_API_KEY"),
    "sasl.password"     : os.getenv("KAFKA_API_SECRET"),

    "group.id"          : "stockstream-streaming-processor-v2",
    # Different group.id from kafka_consumer.py
    # This is critical — each consumer group tracks its own offset
    # independently.
    #
    # kafka_consumer.py uses:     "stockstream-consumer-group"
    # stream_processor.py uses:   "stockstream-streaming-processor"
    #
    # Because they have different group IDs, both can read the
    # same Kafka topics independently without interfering.
    # kafka_consumer reads for S3 batch path
    # stream_processor reads for real-time Snowflake path
    # Same messages — two independent consumers

    "auto.offset.reset" : "earliest",
    # "latest" = only read NEW messages published after this
    # consumer starts.
    # We use "latest" here (not "earliest") because:
    #   - We want real-time processing of new data
    #   - Historical data is handled by the batch pipeline
    #   - Processing old messages would flood Snowflake STREAMING
    #     with historical records that belong in the batch path

    "enable.auto.commit": False,
    # Manual offset commit — same reason as kafka_consumer.py
    # Commit AFTER successfully writing to Snowflake
    # Prevents data loss if we crash between reading and writing
}


# ─────────────────────────────────────────────────────────────
# VALIDATE CONFIGURATION
#
# Check all required environment variables are set
# before attempting any connections.
# Fail fast with clear error messages.
# ─────────────────────────────────────────────────────────────

def validate_config() -> bool:
    """
    Validates that all required environment variables are set.

    Returns:
        True  if all required variables are present.
        False if any required variable is missing.
    """
    required = [
        "KAFKA_BOOTSTRAP_SERVER",
        "KAFKA_API_KEY",
        "KAFKA_API_SECRET",
        "SNOWFLAKE_USER",
        "SNOWFLAKE_PASSWORD",
    ]

    all_present = True
    for var in required:
        if not os.getenv(var):
            logger.error(f"{var} not set in .env")
            all_present = False

    return all_present


# ─────────────────────────────────────────────────────────────
# PROCESS TRADE MESSAGE
#
# Handles one message from stock.trades topic.
# Enriches the raw record and writes to Snowflake.
# Detects anomalies and writes alerts.
# ─────────────────────────────────────────────────────────────

def process_trade(
    record: dict,
    writer: SnowflakeWriter,
    source_topic: str,
) -> dict:
    """
    Processes one raw trade record end to end.

    Steps:
        1. Enrich with derived fields
        2. Detect anomalies
        3. Write enriched record to STREAMING.TRADES_ENRICHED
        4. Write any alerts to STREAMING.ALERTS

    Args:
        record:       Raw trade dict parsed from Kafka message.
        writer:       SnowflakeWriter instance for database writes.
        source_topic: Kafka topic name for alert records.

    Returns:
        dict: Summary of what was processed.
              {"enriched": True, "alerts": 2}
    """
    ticker = record.get("ticker", "UNKNOWN")

    # ── STEP 1: ENRICH ────────────────────────────────────
    enriched = enrich_trade(record)
    # Adds: is_bullish, price_range, candle_return_pct,
    #       typical_price, dollar_volume, volatility_pct,
    #       processed_at

    # ── STEP 2: DETECT ANOMALIES ──────────────────────────
    alerts = detect_anomalies(
        record      = enriched,
        record_type = "trade",
        source_topic= source_topic,
    )
    # Returns list of alert dicts
    # Empty list if no anomalies detected

    # ── STEP 3: WRITE ENRICHED RECORD TO SNOWFLAKE ────────
    success = writer.insert_trade(enriched)

    if success:
        logger.info(
            f"[{source_topic}] {ticker} enriched "
            f"return={enriched.get('candle_return_pct')}% "
            f"vol={enriched.get('volume'):,}"
        )

    # ── STEP 4: WRITE ALERTS TO SNOWFLAKE ─────────────────
    alerts_inserted = 0
    if alerts:
        alerts_inserted = writer.insert_alerts(alerts)

        for alert in alerts:
            logger.warning(
                f"ALERT | {ticker} | "
                f"type={alert['alert_type']} | "
                f"severity={alert['severity']} | "
                f"{alert['alert_message']}"
            )
            # Log every alert so it is visible in the terminal
            # WARNING level so it stands out from INFO messages

    return {
        "enriched" : success,
        "alerts"   : alerts_inserted,
    }


# ─────────────────────────────────────────────────────────────
# PROCESS QUOTE MESSAGE
#
# Handles one message from stock.quotes topic.
# ─────────────────────────────────────────────────────────────

def process_quote(
    record: dict,
    writer: SnowflakeWriter,
    source_topic: str,
) -> dict:
    """
    Processes one raw quote record end to end.

    Steps:
        1. Enrich with derived fields
        2. Detect anomalies
        3. Write enriched record to STREAMING.QUOTES_ENRICHED
        4. Write any alerts to STREAMING.ALERTS

    Args:
        record:       Raw quote dict parsed from Kafka message.
        writer:       SnowflakeWriter instance.
        source_topic: Kafka topic name.

    Returns:
        dict: Summary of what was processed.
    """
    ticker = record.get("ticker", "UNKNOWN")

    # ── STEP 1: ENRICH ────────────────────────────────────
    enriched = enrich_quote(record)
    # Adds: spread, spread_pct, daily_change_abs,
    #       daily_change_pct, mid_price, price_direction,
    #       is_market_open, processed_at

    # ── STEP 2: DETECT ANOMALIES ──────────────────────────
    alerts = detect_anomalies(
        record      = enriched,
        record_type = "quote",
        source_topic= source_topic,
    )

    # ── STEP 3: WRITE ENRICHED RECORD TO SNOWFLAKE ────────
    success = writer.insert_quote(enriched)

    if success:
        logger.info(
            f"[{source_topic}] {ticker} enriched "
            f"price={enriched.get('current_price')} "
            f"change={enriched.get('daily_change_pct')}% "
            f"direction={enriched.get('price_direction')}"
        )

    # ── STEP 4: WRITE ALERTS TO SNOWFLAKE ─────────────────
    alerts_inserted = 0
    if alerts:
        alerts_inserted = writer.insert_alerts(alerts)

        for alert in alerts:
            logger.warning(
                f"ALERT | {ticker} | "
                f"type={alert['alert_type']} | "
                f"severity={alert['severity']} | "
                f"{alert['alert_message']}"
            )

    return {
        "enriched" : success,
        "alerts"   : alerts_inserted,
    }


# ─────────────────────────────────────────────────────────────
# PROCESS FUNDAMENTAL MESSAGE
#
# Handles one message from stock.fundamentals topic.
# Fundamentals have no anomaly detection — just enrich and store.
# ─────────────────────────────────────────────────────────────

def process_fundamental(
    record: dict,
    writer: SnowflakeWriter,
    source_topic: str,
) -> dict:
    """
    Processes one raw fundamentals record.
    Enriches with classification fields.
    Note: Fundamentals are not written to Snowflake STREAMING
    because they change slowly and are better handled by dbt.
    We log them for visibility but skip the Snowflake write.

    Args:
        record:       Raw fundamentals dict from Kafka.
        writer:       SnowflakeWriter instance (not used here).
        source_topic: Kafka topic name.

    Returns:
        dict: Summary of what was processed.
    """
    ticker  = record.get("ticker", "UNKNOWN")
    enriched = enrich_fundamental(record)
    # Adds: market_cap_category, pe_category, has_dividend

    logger.info(
        f"[{source_topic}] {ticker} | "
        f"sector={enriched.get('sector')} | "
        f"cap_cat={enriched.get('market_cap_category')} | "
        f"pe_cat={enriched.get('pe_category')}"
    )
    # Log fundamentals for visibility
    # Not written to Snowflake — dbt handles fundamentals in batch

    return {"enriched": True, "alerts": 0}


# ─────────────────────────────────────────────────────────────
# MAIN FUNCTION
# ─────────────────────────────────────────────────────────────

def main():
    """
    Main entry point for the streaming processor.
    Runs indefinitely until interrupted with CTRL+C.
    """

    # ── STARTUP LOGS ──────────────────────────────────────
    logger.info("=" * 60)
    logger.info("Starting StockStream Streaming Processor")
    logger.info(f"Topics        : {', '.join(ALL_TOPICS)}")
    logger.info(f"Kafka Server  : {os.getenv('KAFKA_BOOTSTRAP_SERVER')}")
    logger.info(f"Snowflake     : {os.getenv('SNOWFLAKE_ACCOUNT', 'PAIRYSX-QZ86162')}")
    logger.info(f"Consumer Group: stockstream-streaming-processor")
    logger.info("=" * 60)


    # ── VALIDATE CONFIGURATION ────────────────────────────
    if not validate_config():
        logger.error("Missing required environment variables. Exiting.")
        return


    # ── CONNECT TO SNOWFLAKE ──────────────────────────────
    try:
        writer = SnowflakeWriter()
    except Exception as e:
        logger.error(f"Could not connect to Snowflake: {e}")
        return


    # ── CREATE KAFKA CONSUMER ─────────────────────────────
    try:
        consumer = Consumer(KAFKA_CONFIG)
        consumer.subscribe(ALL_TOPICS)
        logger.info(f"Subscribed to Kafka topics: {', '.join(ALL_TOPICS)}")

    except KafkaException as e:
        logger.error(f"Failed to create Kafka consumer: {e}")
        writer.close()
        return


    # ── STATISTICS TRACKING ───────────────────────────────
    stats = {
        "trades_processed"      : 0,
        "quotes_processed"      : 0,
        "fundamentals_processed": 0,
        "alerts_generated"      : 0,
        "errors"                : 0,
        "start_time"            : time.time(),
    }
    # Tracks cumulative statistics since startup
    # Printed every 100 messages for visibility

    logger.info("Listening for messages...")
    logger.info("Messages will be enriched and written to Snowflake STREAMING schema")
    logger.info("")


    # ── MAIN CONSUMPTION LOOP ─────────────────────────────
    try:
        while True:

            # Poll Kafka for new message
            msg = consumer.poll(timeout=1.0)
            # timeout=1.0 = wait up to 1 second for a message
            # Returns None if no message in 1 second

            if msg is None:
                continue
                # No message — loop back and poll again

            elif msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    # Reached end of partition — caught up to latest
                    # Will resume when new messages arrive
                    continue
                else:
                    logger.error(f"Kafka error: {msg.error()}")
                    stats["errors"] += 1
                    continue

            else:
                # Valid message received
                topic       = msg.topic()
                value_bytes = msg.value()

                # Parse JSON payload
                try:
                    record = json.loads(value_bytes.decode("utf-8"))
                except json.JSONDecodeError as e:
                    logger.warning(f"Could not parse message as JSON: {e}")
                    stats["errors"] += 1
                    continue

                # Route to correct processor based on topic
                try:
                    if topic == TOPIC_TRADES:
                        result = process_trade(record, writer, topic)
                        stats["trades_processed"] += 1
                        stats["alerts_generated"] += result["alerts"]

                    elif topic == TOPIC_QUOTES:
                        result = process_quote(record, writer, topic)
                        stats["quotes_processed"] += 1
                        stats["alerts_generated"] += result["alerts"]

                    elif topic == TOPIC_FUNDAMENTALS:
                        result = process_fundamental(record, writer, topic)
                        stats["fundamentals_processed"] += 1

                    # Commit offset after successful processing
                    consumer.commit(asynchronous=False)
                    # Tell Kafka this message has been processed
                    # Only called after successful Snowflake write

                except Exception as e:
                    logger.error(
                        f"Error processing message from {topic}: {e}"
                    )
                    stats["errors"] += 1
                    continue
                    # Skip this message and continue
                    # Do not commit offset — message will be reprocessed

                # Print statistics every 100 trades
                total = (
                    stats["trades_processed"]
                    + stats["quotes_processed"]
                    + stats["fundamentals_processed"]
                )

                if total > 0 and total % 100 == 0:
                    elapsed = round(time.time() - stats["start_time"], 1)
                    logger.info("")
                    logger.info(f"{'─' * 60}")
                    logger.info(f"Stats after {elapsed}s runtime:")
                    logger.info(f"  Trades processed      : {stats['trades_processed']}")
                    logger.info(f"  Quotes processed      : {stats['quotes_processed']}")
                    logger.info(f"  Fundamentals processed: {stats['fundamentals_processed']}")
                    logger.info(f"  Alerts generated      : {stats['alerts_generated']}")
                    logger.info(f"  Errors                : {stats['errors']}")
                    logger.info(f"{'─' * 60}")
                    logger.info("")

    except KeyboardInterrupt:
        # CTRL+C pressed — shut down cleanly
        logger.info("")
        logger.info("Streaming processor stopped by user")
        elapsed = round(time.time() - stats["start_time"], 1)
        logger.info(f"Runtime: {elapsed} seconds")
        logger.info(f"Trades processed      : {stats['trades_processed']}")
        logger.info(f"Quotes processed      : {stats['quotes_processed']}")
        logger.info(f"Alerts generated      : {stats['alerts_generated']}")

    finally:
        # Always clean up connections on exit
        consumer.close()
        writer.close()
        logger.info("All connections closed. Goodbye.")


# ─────────────────────────────────────────────────────────────
# ENTRY POINT
# ─────────────────────────────────────────────────────────────

if __name__ == "__main__":
    main()
    
# run this : python3 stream_processor.py
# once the streaming processor has started and connected
# then start the producer in another terminal 