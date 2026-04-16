##############################################################################
# ingestion/yfinance_api/main.py
#
# PURPOSE:
#   Entry point of the entire FastAPI application.
#   Does three things:
#     1. Creates the FastAPI application instance
#     2. Registers all three routers (trades, quotes, fundamentals)
#     3. Defines shared endpoints (health check, root)
#
# HOW UVICORN USES THIS FILE:
#   When you run:
#     uvicorn main:app --host 0.0.0.0 --port 8000
#   Uvicorn looks inside main.py for an object called "app".
#   That "app" object is the FastAPI instance created below.
#   Uvicorn then serves it — listening for incoming HTTP requests.
#
# HOW TO RUN:
#   cd ingestion/yfinance_api
#   pip install -r requirements.txt
#   uvicorn main:app --host 0.0.0.0 --port 8000 --reload
#
#   --reload flag watches for file changes and restarts automatically.
#   Use --reload during development only — not in production.
#
# EXPECTED OUTPUT WHEN STARTED:
#   ============================================================
#   Starting StockStream yFinance API v1.0.0
#   Environment : development
#   Host        : 0.0.0.0:8000
#   Tickers     : AAPL, GOOGL, MSFT, AMZN, TSLA, META, NVDA, NFLX
#   Trade Period: 1d
#   Interval    : 1m
#   ============================================================
#   yFinance FastAPI is ready to accept requests
#   INFO:     Uvicorn running on http://0.0.0.0:8000 (Press CTRL+C to quit)
#
# HOW TO TEST AFTER STARTING:
#   Browser : http://localhost:8000/docs     ← Swagger UI
#   Terminal: curl http://localhost:8000/health
#   Terminal: curl http://localhost:8000/trades/AAPL
#   Terminal: curl http://localhost:8000/quotes/AAPL
#   Terminal: curl http://localhost:8000/fundamentals/AAPL
##############################################################################


# ─────────────────────────────────────────────────────────────
# IMPORTS
# ─────────────────────────────────────────────────────────────

from fastapi import FastAPI
# FastAPI is the main class that creates the application.
# The app object created from this class is what Uvicorn serves.

from fastapi.middleware.cors import CORSMiddleware
# CORS = Cross-Origin Resource Sharing
# Middleware that runs on every request before it hits any endpoint.
# Adds headers that allow requests from different origins.
# Required when the Kafka producer (running on a different port)
# makes HTTP requests to this API.

from fastapi.responses import JSONResponse
# Allows returning custom JSON responses with specific HTTP status codes.
# Used in health check and root endpoints.

from contextlib import asynccontextmanager
# Used to define startup and shutdown logic.
# Code before yield → runs when application starts.
# Code after yield  → runs when application shuts down.

import logging
# Python's built-in logging module.
# We use this instead of print() for all messages.
# Advantages over print():
#   - Log levels (DEBUG, INFO, WARNING, ERROR, CRITICAL)
#   - Automatic timestamps on every message
#   - Can route logs to files, monitoring systems, etc.
#   - Can filter by level in production

from core.config import settings
# Our centralized settings object from config.py.
# Used to populate FastAPI app metadata and log startup info.

from routers import trades, quotes, fundamentals
# Import the three router modules.
# Each router contains the endpoints for one data type.
# We register them with app.include_router() below.


# ─────────────────────────────────────────────────────────────
# LOGGING CONFIGURATION
#
# Sets up logging format for the entire application.
# Every log line will include timestamp, level, module, message.
# ─────────────────────────────────────────────────────────────

logging.basicConfig(
    level=logging.INFO,
    # Show INFO and above: INFO, WARNING, ERROR, CRITICAL.
    # DEBUG messages are hidden — too verbose for normal operation.
    # Change to DEBUG when troubleshooting specific issues.

    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    # Format of each log line:
    # 2024-03-15 14:32:11,123 | INFO     | main | Application started
    # %(levelname)-8s pads the level to 8 chars for alignment:
    #   INFO     (8 chars)
    #   WARNING  (8 chars)
    #   ERROR    (8 chars)
)

logger = logging.getLogger(__name__)
# Creates a logger for this specific file.
# __name__ = "main" when this file runs.
# Using per-module loggers lets you trace exactly which file
# produced each log line in a large application.


# ─────────────────────────────────────────────────────────────
# LIFESPAN — STARTUP AND SHUTDOWN EVENTS
#
# The lifespan function defines what happens at two moments:
#   STARTUP  — before the API starts accepting any requests
#   SHUTDOWN — after the API stops accepting requests
#
# Use startup to:
#   - Log configuration so you can verify settings on boot
#   - Validate that required environment variables are present
#   - Pre-load any data or establish connections
#
# Use shutdown to:
#   - Close database connections
#   - Flush any buffered data
#   - Log that the service stopped cleanly
# ─────────────────────────────────────────────────────────────

@asynccontextmanager
async def lifespan(app: FastAPI):

    # ── STARTUP ───────────────────────────────────────────────
    # Everything before yield runs when the application starts.
    # Runs once — before any request is processed.

    logger.info("=" * 60)
    logger.info(f"Starting {settings.app_name} v{settings.app_version}")
    logger.info(f"Environment : {settings.environment}")
    logger.info(f"Host        : {settings.api_host}:{settings.api_port}")
    logger.info(f"Tickers     : {', '.join(settings.tickers)}")
    logger.info(f"Trade Period: {settings.trades_period}")
    logger.info(f"Interval    : {settings.trades_interval}")
    logger.info("=" * 60)
    # Log all key settings at startup.
    # If a ticker is missing or port is wrong, you see it immediately.
    # This is the first thing you check when something goes wrong.

    logger.info("✅ yFinance FastAPI is ready to accept requests")
    logger.info(f"📖 API docs available at http://localhost:{settings.api_port}/docs")

    yield
    # yield is the dividing line between startup and shutdown.
    # The application runs and serves requests while paused here.
    # When the server receives a shutdown signal (CTRL+C, docker stop),
    # execution resumes after yield.

    # ── SHUTDOWN ──────────────────────────────────────────────
    # Everything after yield runs when the application shuts down.

    logger.info("Shutting down yFinance FastAPI...")
    logger.info("All connections closed. Goodbye.")


# ─────────────────────────────────────────────────────────────
# CREATE FASTAPI APPLICATION INSTANCE
#
# This is the central object of the entire application.
# Uvicorn serves this object.
# All routers, middleware, and endpoints attach to this object.
# ─────────────────────────────────────────────────────────────

app = FastAPI(
    title=settings.app_name,
    # Shown as the title in Swagger UI at /docs

    version=settings.app_version,
    # Shown as the version in Swagger UI

    description=settings.app_description,
    # Shown as the description in Swagger UI

    lifespan=lifespan,
    # Attach the startup/shutdown logic defined above

    docs_url="/docs",
    # URL for Swagger UI: http://localhost:8000/docs
    # Interactive — you can test every endpoint from the browser

    redoc_url="/redoc",
    # URL for ReDoc UI: http://localhost:8000/redoc
    # Alternative documentation format — cleaner, read-only
)


# ─────────────────────────────────────────────────────────────
# MIDDLEWARE — CORS
#
# Middleware runs on EVERY request before it reaches any endpoint.
# Order matters — middleware added first runs first.
# ─────────────────────────────────────────────────────────────

app.add_middleware(
    CORSMiddleware,

    allow_origins=["*"],
    # Allow requests from any origin.
    # In production replace * with specific allowed origins:
    # ["http://kafka-producer:8001", "http://dashboard:3000"]
    # * is fine for local development.

    allow_credentials=True,
    # Allow cookies and auth headers in cross-origin requests.

    allow_methods=["*"],
    # Allow all HTTP methods: GET, POST, PUT, DELETE, etc.
    # We only use GET but * keeps it flexible.

    allow_headers=["*"],
    # Allow all HTTP headers in requests.
)


# ─────────────────────────────────────────────────────────────
# REGISTER ROUTERS
#
# include_router() attaches each router to the main app.
# After this, all routes defined in each router file are active.
#
# Order does not matter for routing — FastAPI matches by path.
# Convention: register in alphabetical order.
# ─────────────────────────────────────────────────────────────

app.include_router(fundamentals.router)
# Registers: GET /fundamentals/{ticker}

app.include_router(quotes.router)
# Registers: GET /quotes/{ticker}

app.include_router(trades.router)
# Registers: GET /trades/{ticker}


# ─────────────────────────────────────────────────────────────
# HEALTH CHECK ENDPOINT
#
# GET /health
#
# Returns 200 OK when the API is running correctly.
# Used by:
#   - Kafka producer to verify API is up before polling
#   - Monitoring systems to check service availability
#   - Load balancers to route traffic only to healthy instances
#
# Expected response:
#   {
#     "status": "healthy",
#     "app": "StockStream yFinance API",
#     "version": "1.0.0",
#     "environment": "development",
#     "tickers": ["AAPL", "GOOGL", ...]
#   }
# ─────────────────────────────────────────────────────────────

@app.get(
    "/health",
    tags=["Health"],
    summary="Health check",
    description="Returns 200 OK if the API is running correctly.",
)
def health_check():
    return JSONResponse(
        status_code=200,
        content={
            "status"      : "healthy",
            "app"         : settings.app_name,
            "version"     : settings.app_version,
            "environment" : settings.environment,
            "tickers"     : settings.tickers,
            "endpoints"   : {
                "trades"      : "/trades/{ticker}",
                "quotes"      : "/quotes/{ticker}",
                "fundamentals": "/fundamentals/{ticker}",
            },
        },
    )


# ─────────────────────────────────────────────────────────────
# ROOT ENDPOINT
#
# GET /
#
# Returns a welcome message with available routes.
# Useful for quickly confirming the API is running from a browser.
# First thing you see when you open http://localhost:8000
# ─────────────────────────────────────────────────────────────

@app.get(
    "/",
    tags=["Root"],
    summary="API root",
    description="Returns available endpoints and basic API info.",
)
def root():
    return JSONResponse(
        status_code=200,
        content={
            "app"              : settings.app_name,
            "version"          : settings.app_version,
            "environment"      : settings.environment,
            "docs"             : "/docs",
            "health"           : "/health",
            "supported_tickers": settings.tickers,
            "endpoints"        : {
                "trades"      : "/trades/{ticker}",
                "quotes"      : "/quotes/{ticker}",
                "fundamentals": "/fundamentals/{ticker}",
            },
        },
    )