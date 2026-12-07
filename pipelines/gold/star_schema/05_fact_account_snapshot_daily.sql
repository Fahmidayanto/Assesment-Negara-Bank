-- =============================================================================
-- Gold Star Schema (05) — Periodic Snapshot Fact: Daily Account Balance
-- Grain  : 1 baris per (date_key, account_sk)
-- Update : Full TRUNCATE+INSERT (NULL) atau Incremental DELETE+INSERT per date_key
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS gold.fact_account_snapshot_daily (
    date_key            INTEGER       NOT NULL REFERENCES gold.dim_date (date_key),
    account_sk          BIGINT        NOT NULL REFERENCES gold.dim_account (account_sk),
    customer_sk         BIGINT        NOT NULL REFERENCES gold.dim_customer (customer_sk),
    balance             NUMERIC(18,2) NOT NULL,
    credit_limit        NUMERIC(18,2),
    daily_txn_count     INTEGER       NOT NULL DEFAULT 0,
    daily_txn_amount    NUMERIC(18,2) NOT NULL DEFAULT 0.00,
    daily_credit_amount NUMERIC(18,2) NOT NULL DEFAULT 0.00,
    daily_debit_amount  NUMERIC(18,2) NOT NULL DEFAULT 0.00,
    dq_ojk_compliant    BOOLEAN       NOT NULL DEFAULT TRUE,
    _loaded_at          TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    PRIMARY KEY (date_key, account_sk)
);

CREATE INDEX IF NOT EXISTS idx_gold_fact_snap_date_cust
    ON gold.fact_account_snapshot_daily (date_key, customer_sk);

CREATE INDEX IF NOT EXISTS idx_gold_fact_snap_account
    ON gold.fact_account_snapshot_daily (account_sk);

CREATE INDEX IF NOT EXISTS idx_gold_fact_snap_customer
    ON gold.fact_account_snapshot_daily (customer_sk);

CREATE OR REPLACE PROCEDURE gold.refresh_fact_account_snapshot_daily(p_as_of_date DATE DEFAULT NULL)
LANGUAGE plpgsql
AS $$
DECLARE
    v_date_key INTEGER;
    v_rows     BIGINT;
BEGIN
    IF p_as_of_date IS NULL THEN
        TRUNCATE TABLE gold.fact_account_snapshot_daily;

        INSERT INTO gold.fact_account_snapshot_daily (
            date_key, account_sk, customer_sk, balance, credit_limit,
            daily_txn_count, daily_txn_amount, daily_credit_amount,
            daily_debit_amount, dq_ojk_compliant
        )
        SELECT
            TO_CHAR(s.snapshot_date, 'YYYYMMDD')::INTEGER AS date_key,
            da.account_sk, dc.customer_sk, s.balance, s.credit_limit,
            s.daily_txn_count, s.daily_txn_amount, s.daily_credit_amount,
            s.daily_debit_amount, s.dq_ojk_compliant
        FROM silver.account_snapshots s
        JOIN gold.dim_account da
          ON da.account_id = s.account_id
         AND s.snapshot_date BETWEEN da.effective_from AND da.effective_to
        JOIN gold.dim_customer dc
          ON dc.customer_id = s.customer_id
         AND s.snapshot_date BETWEEN dc.effective_from AND dc.effective_to;
    ELSE
        v_date_key := TO_CHAR(p_as_of_date, 'YYYYMMDD')::INTEGER;

        DELETE FROM gold.fact_account_snapshot_daily
        WHERE date_key = v_date_key;

        INSERT INTO gold.fact_account_snapshot_daily (
            date_key, account_sk, customer_sk, balance, credit_limit,
            daily_txn_count, daily_txn_amount, daily_credit_amount,
            daily_debit_amount, dq_ojk_compliant
        )
        SELECT
            v_date_key AS date_key,
            da.account_sk, dc.customer_sk, s.balance, s.credit_limit,
            s.daily_txn_count, s.daily_txn_amount, s.daily_credit_amount,
            s.daily_debit_amount, s.dq_ojk_compliant
        FROM silver.account_snapshots s
        JOIN gold.dim_account da
          ON da.account_id = s.account_id
         AND s.snapshot_date BETWEEN da.effective_from AND da.effective_to
        JOIN gold.dim_customer dc
          ON dc.customer_id = s.customer_id
         AND s.snapshot_date BETWEEN dc.effective_from AND dc.effective_to
        WHERE s.snapshot_date = p_as_of_date;
    END IF;

    GET DIAGNOSTICS v_rows = ROW_COUNT;
    RAISE NOTICE 'fact_account_snapshot_daily refreshed (as_of=%): % rows', p_as_of_date, v_rows;
END;
$$;
