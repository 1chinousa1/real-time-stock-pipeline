-- =====================================================================
-- schema.sql
-- ---------------------------------------------------------------------
-- This file defines the database structure for our real-time stock
-- pipeline. We use PostgreSQL because it's reliable, widely used in
-- industry, and handles time-series-like data well with proper indexing.
-- =====================================================================

-- Create a dedicated database for this project.
-- (Run this line separately if your Postgres user doesn't have
--  permission to create databases inside a script.)
-- CREATE DATABASE stock_pipeline;

-- Connect to the database before running the rest of this file:
-- \c stock_pipeline

-- ---------------------------------------------------------------------
-- Table: stock_prices
-- ---------------------------------------------------------------------
-- This table stores every processed price update we receive from the
-- Kafka consumer. Each row = one snapshot of a stock at a point in time.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS stock_prices (
    -- A unique auto-incrementing ID for each row (primary key).
    id SERIAL PRIMARY KEY,

    -- The stock ticker symbol, e.g. 'AAPL', 'TSLA'.
    -- VARCHAR(10) is plenty for any real-world ticker.
    symbol VARCHAR(10) NOT NULL,

    -- The price at the time this record was created.
    -- NUMERIC is used (instead of FLOAT) because it avoids
    -- floating-point rounding issues — important for financial data.
    price NUMERIC(10, 2) NOT NULL,

    -- The percentage change compared to the previous price we saw
    -- for this symbol. Calculated by the consumer, not the source API.
    percent_change NUMERIC(6, 3),

    -- A simple moving average (SMA) calculated by the consumer over
    -- the last N price points (we'll define N in the consumer code).
    moving_average NUMERIC(10, 2),

    -- The exact time this data point was processed and stored.
    -- TIMESTAMPTZ stores timezone info, which avoids headaches later.
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ---------------------------------------------------------------------
-- Index: speeds up queries that filter by symbol and sort by time.
-- This is exactly the kind of query our API will run a lot, e.g.
-- "give me the last 20 records for AAPL".
-- ---------------------------------------------------------------------
CREATE INDEX IF NOT EXISTS idx_stock_prices_symbol_time
    ON stock_prices (symbol, recorded_at DESC);
