### Both dbt and Spark can transform data. The question is  **what each should own** :


**Spark Streaming**         **dbt**
────────    ────────
Real-time                      Batch
Reads from Kafka         Reads from Snowflake
Processes in flight      Processes at rest
Writes to Snowflake      Writes to Snowflake
Sub-second latency       Minute/hour latency
Complex computations     SQL transformations
Anomaly detection        Aggregations
Enrichment                     Dimensional modeling


**Rather than duplicating work between Spark and dbt, give each a  distinct responsibility :**

KAFKA
  stock.trades
  stock.quotes
  stock.fundamentals
       ↓
       ├─────────────────────────────────────────►
       │                                                           │
SPARK STREAMING                            KAFKA CONSUMER
Real-time layer                                       Batch layer
       │                                                              │
       ▼                                                           ▼
Snowflake STREAMING schema              AWS S3 raw/
       │                                       
       │  writes enriched real-time data               │
       │  within seconds of event arrival              ▼
       │                                                          Snowflake RAW
       │                                                            (COPY INTO)
       │                                                                    │
       ▼                                                                  ▼
STREAMING.TRADES_ENRICHED              dbt models
STREAMING.QUOTES_ENRICHED              RAW → STAGING → DIM/FCT → MART
STREAMING.ALERTS                                         │
  price spike detected                                       ▼
  volume surge detected                        Snowflake MART
  market state change                               (reporting tables)


### What Spark Specifically Does


Spark Streaming job reads from Confluent Kafka
For each message it:

1. Validates the record
   missing fields → route to dead letter topic
   invalid types  → route to dead letter topic
2. Enriches trades records
   adds: daily_return_pct = (close - open) / open * 100
   adds: price_range      = high - low
   adds: is_bullish        = close > open
   adds: vwap_approx       = (high + low + close) / 3
   adds: processed_at      = current timestamp
3. Enriches quotes records
   adds: spread            = ask - bid
   adds: spread_pct        = spread / current_price * 100
   adds: daily_change_pct  = (current_price - previous_close) / previous_close * 100
   adds: is_market_open    = market_state == "REGULAR"
4. Detects anomalies
   price_spike   = abs(daily_return_pct) > 5%
   volume_surge  = volume > 2x average volume
   wide_spread   = spread_pct > 0.5%
5. Writes to Snowflake STREAMING schema
   STREAMING.TRADES_ENRICHED
   STREAMING.QUOTES_ENRICHED
   STREAMING.ALERTS


### What dbt Specifically Does

dbt reads from BOTH:
  Snowflake RAW schema      (from COPY INTO)
  Snowflake STREAMING schema (from Spark)

dbt models:

STAGING layer
  stg_trades        clean RAW.TRADES
  stg_quotes        clean RAW.QUOTES
  stg_fundamentals  clean RAW.FUNDAMENTALS
  stg_trades_enriched   clean STREAMING.TRADES_ENRICHED

DIM layer
  dim_ticker        one row per ticker with company info
  dim_date          calendar table with trading day flags

FCT layer
  fct_trades        OHLCV facts joined with dim_ticker and dim_date
  fct_quotes        quote snapshots with derived metrics
  fct_alerts        anomaly events from Spark

MART layer
  mart_daily_summary      daily OHLCV aggregated per ticker
  mart_top_movers         biggest % gainers and losers today
  mart_sector_performance average return per sector
  mart_volatility_index   price range / close per ticker
  mart_alert_summary      count of anomalies per ticker


### Updated Project Structure

stockstream
│
├── ingestion
│   ├── yfinance_api          done
│   └── kafka_producer        done
│
├── processing
│   ├── kafka_consumer        done
│   └── spark_streaming       new
│       ├── jobs
│       │   ├── trades_enrichment.py
│       │   ├── quotes_enrichment.py
│       │   └── anomaly_detection.py
│       ├── common
│       │   ├── spark_session.py
│       │   ├── kafka_config.py
│       │   └── snowflake_writer.py
│       └── requirements.txt
│
├── transformation
│   └── stockstream           new
│       ├── dbt_project.yml
│       ├── profiles.yml
│       └── models
│           ├── staging
│           │   ├── stg_trades.sql
│           │   ├── stg_quotes.sql
│           │   ├── stg_fundamentals.sql
│           │   └── stg_trades_enriched.sql
│           ├── dim
│           │   ├── dim_ticker.sql
│           │   └── dim_date.sql
│           ├── fct
│           │   ├── fct_trades.sql
│           │   ├── fct_quotes.sql
│           │   └── fct_alerts.sql
│           └── mart
│               ├── mart_daily_summary.sql
│               ├── mart_top_movers.sql
│               ├── mart_sector_performance.sql
│               └── mart_volatility_index.sql
│
└── orchestration
    ├── dags
    │   ├── ingestion_dag.py
    │   ├── spark_dag.py
    │   └── transformation_dag.py
    ├── Dockerfile
    └── docker-compose.yml

### Build Order

Step 1  Spark Streaming jobs     reads Kafka, enriches, writes Snowflake STREAMING
Step 2  dbt project setup          connect dbt to Snowflake
Step 3  dbt staging models       clean RAW and STREAMING data
Step 4  dbt dim models             dim_ticker, dim_date
Step 5  dbt fct models             fct_trades, fct_quotes, fct_alerts
Step 6  dbt mart models          reporting tables
Step 7  Airflow DAGs               orchestrate everything