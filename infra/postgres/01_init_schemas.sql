-- =============================================================================
-- NegaraBank Serving Data Warehouse — Schema & Table Initialization (PostgreSQL 16)
-- Medallion Layers: bronze (raw reference) -> silver (snapshots) -> gold (OJK/BI)
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

-- -----------------------------------------------------------------------------
-- BRONZE LAYER TABLES (Aligned with Shared Database Schema + Official CSVs)
-- -----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS bronze.customers (
    customer_id       VARCHAR(15)   PRIMARY KEY,
    full_name         VARCHAR(100)  NOT NULL,
    nik               VARCHAR(16)   NOT NULL,
    phone             VARCHAR(20),
    email             VARCHAR(80),
    city              VARCHAR(30),
    province          VARCHAR(30),
    registration_date DATE          NOT NULL,
    kyc_status        VARCHAR(15)   NOT NULL,
    risk_score        NUMERIC(5,2),
    segment           VARCHAR(20)   NOT NULL
);

CREATE TABLE IF NOT EXISTS bronze.accounts (
    account_id    VARCHAR(20)    PRIMARY KEY,
    customer_id   VARCHAR(15)    NOT NULL,
    account_type  VARCHAR(20)    NOT NULL,
    product_name  VARCHAR(50)    NOT NULL,
    opened_date   DATE           NOT NULL,
    status        VARCHAR(15)    NOT NULL,
    balance       NUMERIC(18,2)  NOT NULL DEFAULT 0.00,
    credit_limit  NUMERIC(18,2),
    interest_rate NUMERIC(5,4)
);

CREATE TABLE IF NOT EXISTS bronze.transactions (
    txn_id            VARCHAR(25)    PRIMARY KEY,
    account_id        VARCHAR(20)    NOT NULL,
    txn_date          TIMESTAMP      NOT NULL,
    txn_type          VARCHAR(20)    NOT NULL,
    amount            NUMERIC(18,2)  NOT NULL,
    merchant_category VARCHAR(30),
    channel           VARCHAR(20)    NOT NULL,
    reference_id      VARCHAR(30),
    status            VARCHAR(15)    NOT NULL
);

CREATE TABLE IF NOT EXISTS bronze.credit_scores (
    score_id               VARCHAR(20)   PRIMARY KEY,
    customer_id            VARCHAR(15)   NOT NULL,
    score_date             DATE          NOT NULL,
    model_version          VARCHAR(10)   NOT NULL,
    credit_score           INTEGER       NOT NULL,
    probability_of_default NUMERIC(5,4)  NOT NULL,
    features_used          JSONB
);

CREATE TABLE IF NOT EXISTS bronze.app_events (
    event_id        VARCHAR(30)  PRIMARY KEY,
    customer_id     VARCHAR(15)  NOT NULL,
    event_timestamp TIMESTAMP    NOT NULL,
    event_type      VARCHAR(30)  NOT NULL,
    screen_name     VARCHAR(50),
    session_id      VARCHAR(30),
    device_type     VARCHAR(15),
    app_version     VARCHAR(10)
);

CREATE TABLE IF NOT EXISTS bronze.support_tickets (
    ticket_id          VARCHAR(15)  PRIMARY KEY,
    customer_id        VARCHAR(15)  NOT NULL,
    created_at         TIMESTAMP    NOT NULL,
    resolved_at        TIMESTAMP,
    category           VARCHAR(30)  NOT NULL,
    priority           VARCHAR(10)  NOT NULL,
    satisfaction_score NUMERIC(3,1),
    channel            VARCHAR(15)  NOT NULL
);

CREATE TABLE IF NOT EXISTS bronze.acquisition_channels (
    customer_id      VARCHAR(15)  PRIMARY KEY,
    channel          VARCHAR(30)  NOT NULL,
    acquisition_date DATE         NOT NULL,
    campaign_id      VARCHAR(50)
);

-- Reference table for Question 2e (merchant city location join — derived deterministically)
CREATE TABLE IF NOT EXISTS bronze.merchant_locations (
    reference_id      VARCHAR(30)  PRIMARY KEY,
    merchant_category VARCHAR(30),
    merchant_city     VARCHAR(30)  NOT NULL,
    merchant_province VARCHAR(30)  NOT NULL
);

-- -----------------------------------------------------------------------------
-- SILVER LAYER TABLE (Published Downstream from MinIO S3 Parquet — Soal 1b)
-- -----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS silver.account_snapshots (
    snapshot_date         DATE           NOT NULL,
    account_id            VARCHAR(20)    NOT NULL,
    customer_id           VARCHAR(15)    NOT NULL,
    account_type          VARCHAR(20)    NOT NULL,
    status                VARCHAR(15)    NOT NULL,
    balance               NUMERIC(18,2)  NOT NULL,
    credit_limit          NUMERIC(18,2),
    daily_txn_count       INTEGER        NOT NULL DEFAULT 0,
    daily_txn_amount      NUMERIC(18,2)  NOT NULL DEFAULT 0.00,
    daily_credit_amount   NUMERIC(18,2)  NOT NULL DEFAULT 0.00,
    daily_debit_amount    NUMERIC(18,2)  NOT NULL DEFAULT 0.00,
    kyc_status            VARCHAR(15),
    dq_ojk_compliant      BOOLEAN        NOT NULL DEFAULT TRUE,
    _run_id               VARCHAR(64)    NOT NULL,
    _processed_at         TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    PRIMARY KEY (snapshot_date, account_id)
);

-- Core analytical indexes (aligned with Soal 2 join & filter patterns)
CREATE INDEX IF NOT EXISTS idx_bronze_accounts_customer
    ON bronze.accounts (customer_id);

CREATE INDEX IF NOT EXISTS idx_bronze_credit_scores_cust_date
    ON bronze.credit_scores (customer_id, score_date DESC);

CREATE INDEX IF NOT EXISTS idx_silver_snapshots_cust_date
    ON silver.account_snapshots (customer_id, snapshot_date DESC);
