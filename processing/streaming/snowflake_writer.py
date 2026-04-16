##############################################################################
# processing/streaming/snowflake_writer.py
#
# PURPOSE:
#   Handles all writes to Snowflake from the streaming pipeline.
#   Provides a clean interface for inserting enriched records
#   and alerts into Snowflake STREAMING schema tables.
#
# WHY A SEPARATE FILE:
#   Keeps database logic separate from business logic.
#   stream_processor.py focuses on reading and routing.
#   enrichments.py focuses on computing derived fields.
#   anomaly_detector.py focuses on detecting anomalies.
#   This file focuses only on writing to Snowflake.
#   Each file has one job — easier to test and maintain.
#
# HOW IT WORKS:
#   1. Creates a Snowflake connection using credentials from .env
#   2. Provides insert functions for each STREAMING table
#   3. Uses parameterized queries to prevent SQL injection
#   4. Handles connection errors gracefully
#   5. Closes connections cleanly on exit
#
# TABLES WRITTEN TO:
#   STREAMING.TRADES_ENRICHED    enriched OHLCV records
#   STREAMING.QUOTES_ENRICHED    enriched quote snapshots
#   STREAMING.ALERTS             anomaly alert records
##############################################################################


# ─────────────────────────────────────────────────────────────
# IMPORTS
# ─────────────────────────────────────────────────────────────

import os
# os.getenv() reads credentials from environment variables

import logging
# logging for connection status and error messages

from pathlib import Path
# Path(__file__) for locating .env file

from dotenv import load_dotenv
# Reads .env file into environment

import snowflake.connector
# Official Snowflake Python connector
# snowflake.connector.connect() creates a database connection
# cursor.execute() runs SQL queries
# cursor.executemany() inserts multiple rows efficiently


# ─────────────────────────────────────────────────────────────
# LOAD ENVIRONMENT VARIABLES
# ─────────────────────────────────────────────────────────────

load_dotenv(Path(__file__).parent.parent.parent / ".env")
# Path(__file__)              = processing/streaming/snowflake_writer.py
# .parent                     = processing/streaming/
# .parent.parent              = processing/
# .parent.parent.parent       = stockstream/
# / ".env"                    = stockstream/.env


# ─────────────────────────────────────────────────────────────
# LOGGING CONFIGURATION
# ─────────────────────────────────────────────────────────────

logger = logging.getLogger(__name__)
# Uses the logger configured in stream_processor.py
# __name__ = "snowflake_writer" — identifies this module in logs


# ─────────────────────────────────────────────────────────────
# SNOWFLAKE CONNECTION CONFIGURATION
# ─────────────────────────────────────────────────────────────

SNOWFLAKE_CONFIG = {
    "account"   : os.getenv("SNOWFLAKE_ACCOUNT",   "PAIRYSX-QZ86162"),
    # Snowflake account identifier
    # Format: organization_name-account_name

    "user"      : os.getenv("SNOWFLAKE_USER"),
    # Snowflake username
    # Read from .env: SNOWFLAKE_USER=CHIRANTAN

    "password"  : os.getenv("SNOWFLAKE_PASSWORD"),
    # Snowflake password
    # Read from .env: SNOWFLAKE_PASSWORD=your_password

    "role"      : os.getenv("SNOWFLAKE_ROLE",      "ACCOUNTADMIN"),
    # Snowflake role used for all operations
    # ACCOUNTADMIN has full permissions

    "database"  : os.getenv("SNOWFLAKE_DATABASE",  "STOCKSTREAM"),
    # Target database

    "schema"    : os.getenv("SNOWFLAKE_STREAMING_SCHEMA", "STREAMING"),
    # Target schema — all tables are in STREAMING schema

    "warehouse" : os.getenv("SNOWFLAKE_WAREHOUSE", "STOCKSTREAM_WH"),
    # Warehouse that executes the insert queries
}


# ─────────────────────────────────────────────────────────────
# CLASS: SNOWFLAKE WRITER
#
# Encapsulates all Snowflake write operations.
# Using a class allows us to:
#   - Hold the connection as an instance variable
#   - Reuse the same connection across multiple inserts
#   - Clean up resources properly with close()
# ─────────────────────────────────────────────────────────────

class SnowflakeWriter:
    """
    Manages Snowflake connection and provides insert methods
    for all STREAMING schema tables.

    Usage:
        writer = SnowflakeWriter()
        writer.insert_trade(enriched_trade_record)
        writer.insert_quote(enriched_quote_record)
        writer.insert_alerts([alert1, alert2])
        writer.close()
    """

    def __init__(self):
        """
        Initializes the SnowflakeWriter and establishes connection.
        Raises an exception if connection fails.
        """
        self.connection = None
        self.cursor     = None
        self._connect()


    def _connect(self):
        """
        Creates Snowflake connection and cursor.
        Called once during initialization.
        """
        try:
            self.connection = snowflake.connector.connect(
                **SNOWFLAKE_CONFIG
                # ** unpacks the dict as keyword arguments
                # Same as: connect(account=..., user=..., password=...)
            )

            self.cursor = self.connection.cursor()
            # cursor is used to execute SQL statements
            # One cursor per connection is sufficient for our use case

            logger.info(
                f"Snowflake connected | "
                f"account={SNOWFLAKE_CONFIG['account']} | "
                f"database={SNOWFLAKE_CONFIG['database']} | "
                f"schema={SNOWFLAKE_CONFIG['schema']}"
            )

        except snowflake.connector.errors.DatabaseError as e:
            logger.error(f"Snowflake connection failed: {e}")
            raise
            # Re-raise the exception so stream_processor.py
            # knows the connection failed and can exit cleanly


    def _reconnect_if_needed(self):
        """
        Checks if connection is alive and reconnects if not.
        Called before every insert operation.
        Long-running streaming scripts can lose their connection
        after periods of inactivity — this handles that gracefully.
        """
        try:
            self.cursor.execute("SELECT 1")
            # Simple query to test if connection is still alive
            # Returns immediately — very lightweight check

        except Exception:
            logger.warning("Snowflake connection lost. Reconnecting...")
            self._connect()
            # Recreate the connection and cursor


    # ─────────────────────────────────────────────────────────
    # INSERT: TRADES ENRICHED
    # ─────────────────────────────────────────────────────────

    def insert_trade(self, record: dict) -> bool:
        """
        Inserts one enriched trade record into STREAMING.TRADES_ENRICHED.

        Args:
            record: Enriched trade dict from enrichments.enrich_trade()

        Returns:
            True  if insert succeeded.
            False if insert failed.
        """
        self._reconnect_if_needed()

        sql = """
            INSERT INTO STREAMING.TRADES_ENRICHED (
                ticker,
                candle_timestamp,
                trade_date,
                open,
                high,
                low,
                close,
                volume,
                is_bullish,
                price_range,
                candle_return_pct,
                typical_price,
                dollar_volume,
                volatility_pct,
                processed_at,
                ingestion_timestamp
            ) VALUES (
                %(ticker)s,
                %(timestamp)s,
                %(timestamp)s,
                %(open)s,
                %(high)s,
                %(low)s,
                %(close)s,
                %(volume)s,
                %(is_bullish)s,
                %(price_range)s,
                %(candle_return_pct)s,
                %(typical_price)s,
                %(dollar_volume)s,
                %(volatility_pct)s,
                %(processed_at)s,
                %(ingestion_timestamp)s
            )
        """
        # Parameterized query — %(field_name)s is replaced by
        # the corresponding value from the record dict.
        # This prevents SQL injection attacks.
        # Never use f-strings or string concatenation for SQL.

        try:
            self.cursor.execute(sql, record)
            # execute(sql, params) replaces %(field)s with record values
            # Snowflake handles type conversion automatically

            self.connection.commit()
            # Commit the transaction to make the insert permanent
            # Without commit, the insert is rolled back on disconnect

            return True

        except Exception as e:
            logger.error(
                f"Failed to insert trade | "
                f"ticker={record.get('ticker')} | "
                f"error={e}"
            )
            return False


    # ─────────────────────────────────────────────────────────
    # INSERT: QUOTES ENRICHED
    # ─────────────────────────────────────────────────────────

    def insert_quote(self, record: dict) -> bool:
        """
        Inserts one enriched quote record into STREAMING.QUOTES_ENRICHED.

        Args:
            record: Enriched quote dict from enrichments.enrich_quote()

        Returns:
            True  if insert succeeded.
            False if insert failed.
        """
        self._reconnect_if_needed()

        sql = """
            INSERT INTO STREAMING.QUOTES_ENRICHED (
                ticker,
                ingestion_timestamp,
                quote_date,
                current_price,
                previous_close,
                bid,
                ask,
                spread,
                spread_pct,
                daily_change_pct,
                daily_change_abs,
                mid_price,
                price_direction,
                is_market_open,
                market_state,
                processed_at
            ) VALUES (
                %(ticker)s,
                %(ingestion_timestamp)s,
                %(ingestion_timestamp)s,
                %(current_price)s,
                %(previous_close)s,
                %(bid)s,
                %(ask)s,
                %(spread)s,
                %(spread_pct)s,
                %(daily_change_pct)s,
                %(daily_change_abs)s,
                %(mid_price)s,
                %(price_direction)s,
                %(is_market_open)s,
                %(market_state)s,
                %(processed_at)s
            )
        """

        try:
            self.cursor.execute(sql, record)
            self.connection.commit()
            return True

        except Exception as e:
            logger.error(
                f"Failed to insert quote | "
                f"ticker={record.get('ticker')} | "
                f"error={e}"
            )
            return False


    # ─────────────────────────────────────────────────────────
    # INSERT: ALERTS (batch)
    #
    # Alerts are inserted in batches rather than one at a time.
    # A single message can trigger multiple alerts simultaneously.
    # Batch insert is more efficient than multiple single inserts.
    # ─────────────────────────────────────────────────────────

    def insert_alerts(self, alerts: list) -> int:
        """
        Inserts a batch of alert records into STREAMING.ALERTS.

        Args:
            alerts: List of alert dicts from anomaly_detector.detect_anomalies()

        Returns:
            int: Number of alerts successfully inserted.
        """
        if not alerts:
            return 0
        # Nothing to insert — return immediately

        self._reconnect_if_needed()

        sql = """
            INSERT INTO STREAMING.ALERTS (
                alert_id,
                ticker,
                alert_type,
                alert_message,
                severity,
                metric_value,
                threshold_value,
                detected_at,
                source_topic
            ) VALUES (
                %(alert_id)s,
                %(ticker)s,
                %(alert_type)s,
                %(alert_message)s,
                %(severity)s,
                %(metric_value)s,
                %(threshold_value)s,
                %(detected_at)s,
                %(source_topic)s
            )
        """

        inserted = 0
        for alert in alerts:
            try:
                self.cursor.execute(sql, alert)
                inserted += 1

            except Exception as e:
                logger.error(
                    f"Failed to insert alert | "
                    f"ticker={alert.get('ticker')} | "
                    f"type={alert.get('alert_type')} | "
                    f"error={e}"
                )
                # Continue inserting remaining alerts
                # One failed alert should not block the others

        if inserted > 0:
            self.connection.commit()
            # Commit all successfully inserted alerts in one transaction

        return inserted


    # ─────────────────────────────────────────────────────────
    # CLOSE CONNECTION
    # ─────────────────────────────────────────────────────────

    def close(self):
        """
        Closes the Snowflake cursor and connection cleanly.
        Always call this when the streaming script shuts down.
        Unclosed connections consume resources on both sides.
        """
        try:
            if self.cursor:
                self.cursor.close()
                logger.info("Snowflake cursor closed")

            if self.connection:
                self.connection.close()
                logger.info("Snowflake connection closed")

        except Exception as e:
            logger.error(f"Error closing Snowflake connection: {e}")