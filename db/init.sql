-- Step 6 - PostgreSQL tables.
-- Spark writes its results here; the dashboard reads from here.
-- Each table has a PRIMARY KEY, so if Spark re-sends the same data after a
-- restart, the row is updated instead of duplicated ("upsert").

-- 1. Every cleaned transaction (personal data like names and street removed).
CREATE TABLE IF NOT EXISTS transactions_clean (
    trans_num     TEXT PRIMARY KEY,          -- unique transaction id
    event_time    TIMESTAMPTZ NOT NULL,      -- when it arrived in the stream
    trans_time    TIMESTAMP,                 -- original date in the dataset
    cc_num        TEXT,
    merchant      TEXT,
    category      TEXT,
    amt           NUMERIC(12, 2),
    gender        TEXT,
    city          TEXT,
    state         TEXT,
    city_pop      INTEGER,
    age           INTEGER,                   -- computed by Spark from dob
    hour          SMALLINT,                  -- hour of the original transaction
    day_of_week   SMALLINT,                  -- 1 = Sunday ... 7 = Saturday
    distance_km   NUMERIC(8, 2),             -- customer to merchant distance
    is_fraud      SMALLINT,                  -- real label (for checking only)
    ingested_at   TIMESTAMPTZ DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_tx_event_time ON transactions_clean (event_time);

-- 2. Totals per category for each 1-minute window.
CREATE TABLE IF NOT EXISTS kpi_category_minute (
    window_start  TIMESTAMPTZ NOT NULL,
    category      TEXT NOT NULL,
    tx_count      INTEGER,
    total_amount  NUMERIC(14, 2),
    fraud_count   INTEGER,
    updated_at    TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (window_start, category)
);

-- 3. Totals per US state for each 1-minute window.
CREATE TABLE IF NOT EXISTS kpi_state_minute (
    window_start  TIMESTAMPTZ NOT NULL,
    state         TEXT NOT NULL,
    tx_count      INTEGER,
    total_amount  NUMERIC(14, 2),
    fraud_count   INTEGER,
    updated_at    TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (window_start, state)
);

-- 4. Model predictions (filled later, in step 9).
CREATE TABLE IF NOT EXISTS fraud_predictions (
    trans_num          TEXT PRIMARY KEY,
    event_time         TIMESTAMPTZ,
    amt                NUMERIC(12, 2),
    category           TEXT,
    state              TEXT,
    fraud_probability  DOUBLE PRECISION,
    predicted          SMALLINT,
    actual             SMALLINT,
    scored_at          TIMESTAMPTZ DEFAULT now()
);
