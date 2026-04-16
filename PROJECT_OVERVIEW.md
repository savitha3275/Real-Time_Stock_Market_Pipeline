# StockStream: End-to-End Data Engineering Pipeline

## Project Overview

This is a **production-ready, real-time data engineering pipeline** for stock market data using FastAPI, Kafka, Snowflake, and dbt. It ingests live stock data, processes it in real-time, and provides analytics-ready tables for business intelligence.

---

## Architecture Layers

### LAYER 1: DATA INGESTION 📥
**Location:** `ingestion/`

#### 1a. FastAPI Server (`yfinance_api/`)
**What:** RESTful API built with FastAPI that fetches real-time stock data from yFinance

**Features:**
- 3 routers (endpoints) for:
  - **Trades** — OHLCV candlestick data
  - **Quotes** — Bid/ask prices and market data
  - **Fundamentals** — PE ratio, market cap, dividend yield
- Pydantic models (`schemas.py`) that validate and serialize all responses with strict typing
- Configuration management (`core/config.py`) for centralized settings
- CORS middleware enabled so Kafka producer can call it from different ports
- Health check and root endpoints for monitoring

**How to run:**
```bash
cd ingestion/yfinance_api
pip install -r requirements.txt
uvicorn main:app --host 0.0.0.0 --port 8000 --reload
```

**API Endpoints:**
- `GET /health` — Health check
- `GET /trades/{ticker}` — OHLCV data (390 records for 1-day with 1-minute interval)
- `GET /quotes/{ticker}` — Current bid/ask snapshot
- `GET /fundamentals/{ticker}` — Company fundamentals

---

#### 1b. Kafka Producer (`kafka_producer/`)
**What:** Python script that continuously polls the FastAPI every 60 seconds

**Process:**
1. Fetches all ticker data from the 3 FastAPI endpoints
2. Publishes messages to 3 Confluent Kafka topics:
   - `stocks.trades` — OHLCV candlesticks
   - `stocks.quotes` — Current bid/ask
   - `stocks.fundamentals` — Company metrics
3. Sleeps 60 seconds and repeats forever

**How to run:**
```bash
cd ingestion/kafka_producer
pip install -r requirements.txt
python producer.py
```

**Prerequisites:**
- FastAPI must be running on port 8000
- `.env` file must contain `KAFKA_*` and `API_*` credentials
- Confluent Kafka topics must exist: `stocks.trades`, `stocks.quotes`, `stocks.fundamentals`

**Expected Output:**
```
2024-03-15 14:32:11 | INFO | [TRADES] AAPL → 390 records → published to stocks.trades
2024-03-15 14:32:13 | INFO | [QUOTES] AAPL → published to stocks.quotes
2024-03-15 14:32:14 | INFO | [FUNDAMENTALS] AAPL → published to stocks.fundamentals
... repeats for all tickers ...
2024-03-15 14:32:45 | INFO | Cycle complete. Sleeping 60 seconds...
```

---

### LAYER 2: REAL-TIME PROCESSING ⚡
**Location:** `processing/`

#### 2a. Streaming Processor (`streaming/`)

**stream_processor.py** — Main orchestrator that processes Kafka messages in real-time

**Flow for each message:**
1. **Poll** Confluent Kafka for new message
2. **Parse** JSON payload
3. **Enrich** with derived fields (calls `enrichments.py`)
4. **Detect** anomalies (calls `anomaly_detector.py`)
5. **Write** enriched record to correct Snowflake table
6. **Alert** — Write any anomalies to `STREAMING.ALERTS`
7. **Commit** Kafka offset
8. **Repeat**

**How to run:**
```bash
cd processing/streaming
pip install -r requirements.txt
python stream_processor.py
```

**Prerequisites:**
- Confluent Kafka topics must have messages
- Snowflake `STREAMING` schema and tables must exist
- `.env` must have `KAFKA_*` and `SNOWFLAKE_*` credentials

---

#### 2b. Enrichments (`streaming/enrichments.py`)

**Purpose:** Pure functions that add derived fields to raw Kafka messages

**Why Pure Functions:**
- Easy to test independently
- Easy to reuse across different processors
- No side effects (no DB writes, no API calls)
- Same input always produces same output

**Three Enrichment Functions:**

1. **`enrich_trade(record)`**
   - Input: Raw OHLCV candlestick
   - Adds:
     - `candle_return_pct` — Percentage change from open to close
     - `hl_range` — High-low range
     - `price_change` — Absolute change
     - Technical indicators (if applicable)

2. **`enrich_quote(record)`**
   - Input: Raw bid/ask snapshot
   - Adds:
     - `bid_ask_spread` — Absolute difference between bid and ask
     - `spread_pct` — Spread as percentage
     - Mid price calculations

3. **`enrich_fundamental(record)`**
   - Input: Raw company fundamentals
   - Adds:
     - `peg_ratio` — PEG ratio calculation
     - Valuation metrics
     - Normalized ratios

**Helper Function:**

```python
safe_divide(numerator, denominator, decimal_places=4)
```
- Safely divides two numbers without crashing on zero
- Returns `None` if division is not possible
- Rounds result to specified decimal places

---

#### 2c. Anomaly Detection (`streaming/anomaly_detector.py`)

**Purpose:** Detects unusual patterns in stock data in real-time

**What is an Anomaly:**
- Price spike → Stock moves >2% in one candle
- Volume surge → Volume 3x higher than usual
- Wide spread → Bid-ask spread unusually wide
- Market closed → Data received outside market hours

**Why Detect in Streaming:**
- Batch processing (dbt) runs once per day → Too late to act
- Streaming detects anomalies within seconds
- Alerts written immediately to `STREAMING.ALERTS`

**Alert Severity Levels:**
- `LOW` — Informational, worth noting but not urgent
- `MEDIUM` — Moderate concern, monitor closely
- `HIGH` — Significant event, investigate immediately
- `CRITICAL` — Extreme event, immediate action required

**Detection Thresholds:**
```python
PRICE_SPIKE_HIGH_PCT        = 2.0   # >+2% = HIGH severity
PRICE_SPIKE_MEDIUM_PCT      = 1.0   # >+1% = MEDIUM severity
PRICE_DROP_HIGH_PCT         = -2.0  # <-2% = HIGH severity
PRICE_DROP_MEDIUM_PCT       = -1.0  # <-1% = MEDIUM severity
VOLUME_SURGE_MULTIPLIER     = 3.0   # 3x average volume
```

---

#### 2d. Snowflake Writer (`streaming/snowflake_writer.py`)

**Purpose:** Writes enriched data and alerts to Snowflake STREAMING schema

**Features:**
- Parameterized queries to prevent SQL injection
- Automatic connection pooling and retry logic
- Auto-reconnect on failure
- Handles multiple table writes per message

---

#### 2e. Kafka Consumer (`kafka_consumer/`)

**What:** Reads from all 3 Kafka topics and persists to AWS S3 data lake

**Process:**
1. Subscribe to all 3 Kafka topics simultaneously
2. Batch messages by ticker and date
3. Write batches to S3 as JSONL files

**S3 Folder Structure:**
```
s3://stockstream-data/
└── raw/
    ├── trades/
    │   ├── AAPL/
    │   │   └── 2024-03-15.json
    │   └── GOOGL/
    │       └── 2024-03-15.json
    ├── quotes/
    │   └── AAPL/
    │       └── 2024-03-15.json
    └── fundamentals/
        └── AAPL/
            └── 2024-03-15.json
```

**File Format:** JSONL (JSON Lines)
- One JSON object per line
- Easy to read line-by-line
- Athena compatible
- No schema required upfront

**How to run:**
```bash
cd processing/kafka_consumer
pip install -r requirements.txt
python consumer.py
```

**Prerequisites:**
- Producer must be running and publishing to Kafka
- `.env` must have `KAFKA_*` and `AWS_*` credentials
- S3 bucket must exist: `stockstream-data`

---

### LAYER 3: BATCH TRANSFORMATION 📊
**Location:** `transformation/stockstream_dbt/`

#### Purpose
Transform raw ingested data into analytics-ready tables using SQL and dbt

#### Directory Structure
```
models/
├── staging/          ← Clean and type raw data
├── dim/              ← Dimension tables (reference data)
├── fct/              ← Fact tables (core analytics tables)
└── mart/             ← Mart tables (business-facing reports)
```

#### 3a. Staging Models (`models/staging/`)

**stg_trades.sql**
- **Source:** `RAW.TRADES` (raw JSON from S3)
- **Destination:** `STOCKSTREAM.STAGING.STG_TRADES`
- **What it does:**
  1. Extracts fields from VARIANT raw_data column
  2. Casts each field to correct type
  3. Renames to snake_case convention
  4. Adds derived fields:
     - `trade_date` — Date extracted from timestamp
     - `is_bullish` — TRUE if close > open
     - `price_range` — High - Low
  5. Filters null ticker or timestamp
- **Materialization:** VIEW (lightweight, no storage)
- **How to run:**
  ```bash
  dbt run --select stg_trades
  ```

**stg_quotes.sql** & **stg_fundamentals.sql**
- Similar cleanup process for quotes and fundamentals data types

---

#### 3b. Dimension Models (`models/dim/`)

**dim_ticker.sql**
- **Grain:** One row per unique ticker
- **Contains:**
  - Ticker symbol
  - Company name
  - Sector
  - Industry
  - Market cap category

**dim_date.sql**
- **Grain:** One row per unique date
- **Contains:**
  - Calendar date
  - Day of week
  - Day of month
  - Month
  - Quarter
  - Year
  - Is holiday flag
  - Is trading day flag

---

#### 3c. Fact Models (`models/fct/`)

**fct_trades.sql**
- **Purpose:** Core fact table for OHLCV trade data
- **Source:** Joins STG_TRADES with DIM_TICKER and DIM_DATE
- **Destination:** `STOCKSTREAM.FCT.FCT_TRADES`
- **Grain:** One row per ticker per candle timestamp
- **Example row:**
  - Ticker: AAPL
  - Candle: 2024-03-15 14:30:00
  - Open: 189.50, High: 190.20, Low: 189.45, Close: 190.00
  - Volume: 2,500,000
  - Plus all enriched and dimensional fields

- **What is a Fact Table:**
  - Stores measurable events (candlesticks that happened)
  - Contains numeric metrics (open, high, low, close, volume)
  - Pre-joined with dimensions (no need to join every query)
  - Analytics-ready

- **Materialization:** TABLE (physical table, data stored in Snowflake)
- **How to run:**
  ```bash
  dbt run --select fct_trades
  ```

**fct_quotes.sql** & **fct_fundamentals.sql**
- Similar fact tables for quotes and fundamentals

---

#### 3d. Mart Models (`models/mart/`)

**Final, business-facing analytics tables**

**mart_daily_summary.sql**
- Aggregated daily statistics per ticker
- Contains: Daily high, low, close, volume, % change, etc.
- Materialized as TABLE

**mart_sector_performance.sql**
- Performance grouped by sector
- Contains: Sector-level OHLCV aggregations
- Used for sector analysis and rotation strategies

**mart_top_movers.sql**
- Top gainers and losers each day
- Contains: Top 10 up, Top 10 down with performance metrics
- Used for market news and analysis

---

#### dbt Project Configuration (`dbt_project.yml`)

```yaml
name: stockstream_dbt
version: '1.0.0'
profile: stockstream_dbt

model-paths:      ["models"]
test-paths:       ["tests"]
macro-paths:      ["macros"]
```

**Model Configurations:**
```yaml
models:
  stockstream_dbt:
    staging:
      +materialized: view      # Lightweight, no storage
    dim:
      +materialized: table     # Reference data
    fct:
      +materialized: table     # Core fact tables
    mart:
      +materialized: table     # Business-facing reports
```

---

#### How to Run dbt

**Run specific model:**
```bash
cd transformation/stockstream_dbt
dbt run --select stg_trades
```

**Run all staging models:**
```bash
dbt run --select staging
```

**Run everything:**
```bash
dbt run
```

**Test models:**
```bash
dbt test --select fct_trades
```

**Expected output:**
```
Created view STOCKSTREAM.STAGING.STG_TRADES
Created table STOCKSTREAM.FCT.FCT_TRADES
Created table STOCKSTREAM.MART.MART_DAILY_SUMMARY
...
```

---

### LAYER 4: ORCHESTRATION 🐬
**Location:** `orchestration/`

#### Components

**Dockerfile**
- Containerizes the entire pipeline
- Runs all services in isolated containers

**docker-compose.yml**
- Orchestrates all services:
  - FastAPI server
  - Kafka producer
  - Kafka consumer
  - Stream processor
  - dbt transformer

**dags/** — Airflow DAG Definitions
- `ingestion_dag.py` — Schedules FastAPI and producer
- `processing_dag.py` — Schedules daily dbt transformation runs
- Enables job monitoring and error handling
- (Currently empty, ready to be populated)

---

## Complete Data Flow

```
┌─────────────────────────────────────────────────────────────┐
│                    yFinance (live data)                     │
└──────────────────────────┬──────────────────────────────────┘
                           │
                           ↓
                    ┌──────────────────┐
                    │  FastAPI Server  │ (port 8000)
                    │  - /trades       │
                    │  - /quotes       │
                    │  - /fundamentals │
                    └──────────────────┘
                           │
                 HTTP (polls every 60s)
                           │
                           ↓
                    ┌──────────────────┐
                    │ Kafka Producer   │
                    │ (enrichment +    │
                    │  validation)     │
                    └──────────────────┘
                           │
              Publishes messages to Kafka
                           │
        ┌──────────────────┼──────────────────┐
        │                  │                  │
        ↓                  ↓                  ↓
   ┌─────────┐      ┌──────────────┐    ┌──────────┐
   │ TRADES  │      │ QUOTES       │    │FUNDAMENTALS│
   │ TOPIC   │      │ TOPIC        │    │ TOPIC    │
   └─────────┘      └──────────────┘    └──────────┘
        │                  │                  │
        └──────────────────┼──────────────────┘
                           │
        ┌──────────────────┴──────────────────┐
        │                                     │
        ↓                                     ↓
   ┌─────────────────┐           ┌─────────────────────┐
   │ Stream          │           │ Kafka Consumer      │
   │ Processor       │           │ (batching)          │
   │ - Enrich        │           └─────────────────────┘
   │ - Anomaly check │                     │
   │ - Write to SF   │                     ↓
   └─────────────────┘           ┌─────────────────────┐
        │                        │   S3 Data Lake      │
        │                        │ raw/trades/AAPL/... │
        ↓                        │ raw/quotes/AAPL/... │
   ┌─────────────────┐           └─────────────────────┘
   │ Snowflake       │
   │ STREAMING       │
   │ schema          │
   │ - TRADES        │
   │ - QUOTES        │
   │ - FUNDAMENTALS  │
   │ - ALERTS        │
   └─────────────────┘
             │
             ...
        (daily batch)
             ...
             │
             ↓
   ┌─────────────────────────────────────┐
   │  dbt Transformation Layer           │
   │  (Snowflake SQL)                    │
   │                                     │
   │  STAGING (views)                    │
   │  ├─ stg_trades                      │
   │  ├─ stg_quotes                      │
   │  └─ stg_fundamentals                │
   │                                     │
   │  DIMENSIONS (tables)                │
   │  ├─ dim_ticker                      │
   │  └─ dim_date                        │
   │                                     │
   │  FACTS (tables)                     │
   │  ├─ fct_trades                      │
   │  ├─ fct_quotes                      │
   │  └─ fct_fundamentals                │
   │                                     │
   │  MARTS (tables)                     │
   │  ├─ mart_daily_summary              │
   │  ├─ mart_sector_performance         │
   │  └─ mart_top_movers                 │
   └─────────────────────────────────────┘
             │
             ↓
   ┌─────────────────────────────────────┐
   │  BI Tools / Dashboards              │
   │  - Tableau                          │
   │  - Looker                           │
   │  - Power BI                         │
   └─────────────────────────────────────┘
```

---

## Key Technologies

| Component | Language | Purpose |
|-----------|----------|---------|
| **yFinance API** | Python + FastAPI | Real-time data ingestion with validation |
| **Kafka Producer** | Python + Confluent Kafka SDK | Message publishing to topics |
| **Stream Processor** | Python + Confluent Kafka Consumer | Real-time enrichment & anomaly detection |
| **Consumer** | Python + boto3 | S3 persistence for data lake |
| **Transformation** | SQL + dbt | Analytics-ready table creation |
| **Database** | Snowflake | Data warehouse & compute engine |
| **Orchestration** | Docker + docker-compose + Airflow | Service management & scheduling |
| **Monitoring** | Python logging | Error tracking & alerting |

---

## Key Design Patterns

### 1. Pydantic Validation
- All API responses validated against strict schemas
- Ensures data consistency upstream

### 2. Pure Functions
- Enrichment functions have no side effects
- Easy to test and reuse

### 3. Layered Architecture
- Ingestion → Real-time Processing → Batch Transformation
- Clear separation of concerns

### 4. Fact-Dimension Modeling
- Dimensional modeling (Kimball approach)
- Pre-joined facts ready for analysis
- Minimal query complexity

### 5. Real-time + Batch Approach
- Real-time: Stream processor for immediate alerts
- Batch: dbt for comprehensive daily analytics

---

## Environment Configuration

All services require a `.env` file with:

```env
# Kafka
KAFKA_BOOTSTRAP_SERVERS=<confluent-url>
KAFKA_SASL_USERNAME=<username>
KAFKA_SASL_PASSWORD=<password>
KAFKA_SASL_MECHANISM=PLAIN
KAFKA_SECURITY_PROTOCOL=SASL_SSL

# Snowflake
SNOWFLAKE_ACCOUNT=<account>
SNOWFLAKE_USER=<user>
SNOWFLAKE_PASSWORD=<password>
SNOWFLAKE_WAREHOUSE=<warehouse>
SNOWFLAKE_DATABASE=<database>

# AWS S3
AWS_ACCESS_KEY_ID=<key>
AWS_SECRET_ACCESS_KEY=<secret>
AWS_S3_BUCKET=stockstream-data

# API
API_HOST=localhost
API_PORT=8000
TICKERS=AAPL,GOOGL,MSFT,AMZN,TSLA,META,NVDA,NFLX

# Environment
ENVIRONMENT=development
```

---

## Getting Started

### Quick Start (Local Development)

**Terminal 1 — FastAPI Server:**
```bash
cd ingestion/yfinance_api
pip install -r requirements.txt
uvicorn main:app --port 8000 --reload
```

**Terminal 2 — Kafka Producer:**
```bash
cd ingestion/kafka_producer
pip install -r requirements.txt
python producer.py
```

**Terminal 3 — Kafka Consumer:**
```bash
cd processing/kafka_consumer
pip install -r requirements.txt
python consumer.py
```

**Terminal 4 — Stream Processor:**
```bash
cd processing/streaming
pip install -r requirements.txt
python stream_processor.py
```

**Terminal 5 — dbt (once per day):**
```bash
cd transformation/stockstream_dbt
pip install -r requirements.txt
dbt run
```

---

## Production Deployment

Use Docker Compose to run all services:

```bash
cd orchestration
docker-compose up -d
```

This will:
- Build and run FastAPI server
- Start Kafka producer
- Start Kafka consumer
- Start stream processor
- Mount dbt transformation

Monitor logs:
```bash
docker-compose logs -f
```

Stop all services:
```bash
docker-compose down
```

---

## Monitoring & Alerts

### Streaming Alerts
Real-time anomalies automatically written to `STREAMING.ALERTS`:
- Price spikes (>2%)
- Volume surges (3x average)
- Bid-ask spread anomalies
- Market closure alerts

### dbt Testing
Automated tests run with each dbt transformation:
```bash
dbt test
```

### Logging
All components log to stdout with timestamps and severity levels:
- INFO: Normal operations
- WARNING: Potential issues
- ERROR: Failed operations
- CRITICAL: System failures

---

## Summary

**StockStream** is a **complete, production-ready data pipeline** that:
✅ Ingests live stock data in real-time  
✅ Publishes to Kafka for decoupled processing  
✅ Enriches and validates all data  
✅ Detects anomalies immediately  
✅ Persists to S3 data lake  
✅ Transforms to analytics-ready tables daily  
✅ Serves BI tools and dashboards  

Every component is designed for **scalability, reliability, and maintainability**.
