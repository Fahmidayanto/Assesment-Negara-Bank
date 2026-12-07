-- =============================================================================
-- Gold Star Schema (06) — Transaction Fact: Granular Atomic Transactions
-- Grain  : 1 baris per txn_id
-- Update : Full TRUNCATE+INSERT (NULL) atau Incremental DELETE+INSERT per date_key
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS gold.fact_transactions (
    txn_id        VARCHAR(25)   PRIMARY KEY,
    date_key      INTEGER       NOT NULL REFERENCES gold.dim_date (date_key),
    account_sk    BIGINT        NOT NULL REFERENCES gold.dim_account (account_sk),
    customer_sk   BIGINT        NOT NULL REFERENCES gold.dim_customer (customer_sk),
    merchant_sk   BIGINT        REFERENCES gold.dim_merchant (merchant_sk),
    txn_timestamp TIMESTAMP     NOT NULL,
    txn_type      VARCHAR(20)   NOT NULL,
    txn_direction VARCHAR(5)    NOT NULL,
    channel       VARCHAR(20)   NOT NULL,
    status        VARCHAR(15)   NOT NULL,
    is_completed  BOOLEAN       NOT NULL,
    amount        NUMERIC(18,2) NOT NULL,
    amount_abs    NUMERIC(18,2) NOT NULL,
    _loaded_at    TIMESTAMPTZ   NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_gold_fact_txn_date_cust
    ON gold.fact_transactions (date_key, customer_sk);

CREATE INDEX IF NOT EXISTS idx_gold_fact_txn_account_ts
    ON gold.fact_transactions (account_sk, txn_timestamp);

CREATE INDEX IF NOT EXISTS idx_gold_fact_txn_customer
    ON gold.fact_transactions (customer_sk);

CREATE INDEX IF NOT EXISTS idx_gold_fact_txn_merchant
    ON gold.fact_transactions (merchant_sk);

CREATE OR REPLACE PROCEDURE gold.refresh_fact_transactions(p_as_of_date DATE DEFAULT NULL)
LANGUAGE plpgsql
AS $$
DECLARE
    v_date_key INTEGER;
    v_rows     BIGINT;
BEGIN
    SET LOCAL work_mem = '64MB';

    IF p_as_of_date IS NULL THEN
        TRUNCATE TABLE gold.fact_transactions;

        INSERT INTO gold.fact_transactions (
            txn_id, date_key, account_sk, customer_sk, merchant_sk,
            txn_timestamp, txn_type, txn_direction, channel,
            status, is_completed, amount, amount_abs
        )
        SELECT
            t.txn_id,
            TO_CHAR(t.txn_day, 'YYYYMMDD')::INTEGER AS date_key,
            da.account_sk, dc.customer_sk, dm.merchant_sk,
            t.txn_date AS txn_timestamp,
            t.txn_type, t.txn_direction, t.channel,
            t.status, t.is_completed, t.amount, t.amount_abs
        FROM silver.transactions t
        JOIN gold.dim_account da
          ON da.account_id = t.account_id
         AND t.txn_day BETWEEN da.effective_from AND da.effective_to
        JOIN gold.dim_customer dc
          ON dc.customer_id = da.customer_id
         AND t.txn_day BETWEEN dc.effective_from AND dc.effective_to
        LEFT JOIN gold.dim_merchant dm
          ON dm.reference_id = t.reference_id;
    ELSE
        v_date_key := TO_CHAR(p_as_of_date, 'YYYYMMDD')::INTEGER;

        DELETE FROM gold.fact_transactions
        WHERE date_key = v_date_key;

        INSERT INTO gold.fact_transactions (
            txn_id, date_key, account_sk, customer_sk, merchant_sk,
            txn_timestamp, txn_type, txn_direction, channel,
            status, is_completed, amount, amount_abs
        )
        SELECT
            t.txn_id,
            v_date_key AS date_key,
            da.account_sk, dc.customer_sk, dm.merchant_sk,
            t.txn_date AS txn_timestamp,
            t.txn_type, t.txn_direction, t.channel,
            t.status, t.is_completed, t.amount, t.amount_abs
        FROM silver.transactions t
        JOIN gold.dim_account da
          ON da.account_id = t.account_id
         AND t.txn_day BETWEEN da.effective_from AND da.effective_to
        JOIN gold.dim_customer dc
          ON dc.customer_id = da.customer_id
         AND t.txn_day BETWEEN dc.effective_from AND dc.effective_to
        LEFT JOIN gold.dim_merchant dm
          ON dm.reference_id = t.reference_id
        WHERE t.txn_day = p_as_of_date;
    END IF;

    GET DIAGNOSTICS v_rows = ROW_COUNT;
    RAISE NOTICE 'fact_transactions refreshed (as_of=%): % rows', p_as_of_date, v_rows;
END;
$$;
