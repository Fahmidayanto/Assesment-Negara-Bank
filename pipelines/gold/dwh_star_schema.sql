-- =============================================================================
-- Gold Data Warehouse — Kimball Star Schema DDL & Incremental Refresh Procedure
-- Sumber  : PostgreSQL silver.* (Selective Replica dari MinIO Silver Lakehouse)
-- Target  : PostgreSQL gold.dim_* (4 dimensi) & gold.fact_* (2 fact)
-- Pola    : Surrogate Keys, SCD Type 2 (dim_customer, dim_account),
--           SCD Type 1 (dim_merchant), Conformed dim_date, FK terindeks penuh,
--           dan refresh atomik idempotent (full initial + incremental harian).
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS gold;

-- -----------------------------------------------------------------------------
-- 1. Conformed Date Dimension
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gold.dim_date (
    date_key     INTEGER     PRIMARY KEY,
    full_date    DATE        NOT NULL UNIQUE,
    year         SMALLINT    NOT NULL,
    quarter      SMALLINT    NOT NULL,
    month        SMALLINT    NOT NULL,
    month_name   VARCHAR(12) NOT NULL,
    day_of_month SMALLINT    NOT NULL,
    day_of_week  SMALLINT    NOT NULL,
    is_weekend   BOOLEAN     NOT NULL,
    is_month_end BOOLEAN     NOT NULL
);

-- -----------------------------------------------------------------------------
-- 2. Customer Dimension (SCD Type 2 — Auditability Historis OJK)
--    Atribut tracked SCD2: city, province, kyc_status, segment, risk_score
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gold.dim_customer (
    customer_sk       BIGSERIAL     PRIMARY KEY,
    customer_id       VARCHAR(15)   NOT NULL,
    full_name         VARCHAR(100)  NOT NULL,
    nik_masked        VARCHAR(20)   NOT NULL,
    city              VARCHAR(30),
    province          VARCHAR(30),
    registration_date DATE          NOT NULL,
    kyc_status        VARCHAR(15)   NOT NULL,
    segment           VARCHAR(20)   NOT NULL,
    risk_score        NUMERIC(5,2),
    row_hash          CHAR(32)      NOT NULL,
    effective_from    DATE          NOT NULL,
    effective_to      DATE          NOT NULL,
    is_current        BOOLEAN       NOT NULL DEFAULT TRUE,
    _loaded_at        TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_dim_customer_dates CHECK (effective_to >= effective_from)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_gold_dim_customer_current
    ON gold.dim_customer (customer_id)
    WHERE is_current = TRUE;

CREATE INDEX IF NOT EXISTS idx_gold_dim_customer_nk_range
    ON gold.dim_customer (customer_id, effective_from, effective_to);

-- -----------------------------------------------------------------------------
-- 3. Account Dimension (SCD Type 2 — Lacak Perubahan Status & Credit Limit)
--    Atribut tracked SCD2: account_type, status, credit_limit
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gold.dim_account (
    account_sk     BIGSERIAL     PRIMARY KEY,
    account_id     VARCHAR(20)   NOT NULL,
    customer_id    VARCHAR(15)   NOT NULL,
    account_type   VARCHAR(20)   NOT NULL,
    status         VARCHAR(15)   NOT NULL,
    credit_limit   NUMERIC(18,2),
    row_hash       CHAR(32)      NOT NULL,
    effective_from DATE          NOT NULL,
    effective_to   DATE          NOT NULL,
    is_current     BOOLEAN       NOT NULL DEFAULT TRUE,
    _loaded_at     TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_dim_account_dates CHECK (effective_to >= effective_from)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_gold_dim_account_current
    ON gold.dim_account (account_id)
    WHERE is_current = TRUE;

CREATE INDEX IF NOT EXISTS idx_gold_dim_account_nk_range
    ON gold.dim_account (account_id, effective_from, effective_to);

-- -----------------------------------------------------------------------------
-- 4. Merchant Dimension (SCD Type 1 — Upsert Langsung)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS gold.dim_merchant (
    merchant_sk       BIGSERIAL    PRIMARY KEY,
    reference_id      VARCHAR(30)  NOT NULL UNIQUE,
    merchant_category VARCHAR(30),
    merchant_city     VARCHAR(30)  NOT NULL,
    merchant_province VARCHAR(30)  NOT NULL,
    _updated_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_gold_dim_merchant_city
    ON gold.dim_merchant (merchant_city);

-- -----------------------------------------------------------------------------
-- 5. Periodic Snapshot Fact: Daily Account Balance & Activity
--    Grain: 1 baris per (date_key, account_sk)
-- -----------------------------------------------------------------------------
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

-- -----------------------------------------------------------------------------
-- 6. Transaction Fact: Granular Atomic Transactions
--    Grain: 1 baris per txn_id
-- -----------------------------------------------------------------------------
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

-- -----------------------------------------------------------------------------
-- 7. Idempotent Refresh Procedure (Initial Full Load / Incremental per Tanggal)
--    CALL gold.refresh_dwh_star_schema();              -> Initial / full sync
--    CALL gold.refresh_dwh_star_schema('2026-02-28');  -> Incremental 1 hari
-- -----------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE gold.refresh_dwh_star_schema(p_as_of_date DATE DEFAULT NULL)
LANGUAGE plpgsql
AS $$
DECLARE
    v_as_of_date DATE;
    v_min_date   DATE;
    v_max_date   DATE;
    v_date_key   INTEGER;
    v_snap_rows  BIGINT;
    v_txn_rows   BIGINT;
BEGIN
    SET LOCAL work_mem = '64MB';

    SELECT COALESCE(p_as_of_date, MAX(snapshot_date), CURRENT_DATE)
    INTO v_as_of_date
    FROM silver.account_snapshots;

    v_date_key := TO_CHAR(v_as_of_date, 'YYYYMMDD')::INTEGER;

    -- 1) Populate gold.dim_date mencakup seluruh rentang snapshot & transaksi
    SELECT
        LEAST(
            COALESCE((SELECT MIN(snapshot_date) FROM silver.account_snapshots), v_as_of_date),
            COALESCE((SELECT MIN(txn_day) FROM silver.transactions), v_as_of_date),
            v_as_of_date
        ),
        GREATEST(
            COALESCE((SELECT MAX(snapshot_date) FROM silver.account_snapshots), v_as_of_date),
            COALESCE((SELECT MAX(txn_day) FROM silver.transactions), v_as_of_date),
            v_as_of_date
        )
    INTO v_min_date, v_max_date;

    INSERT INTO gold.dim_date (
        date_key, full_date, year, quarter, month, month_name,
        day_of_month, day_of_week, is_weekend, is_month_end
    )
    SELECT
        TO_CHAR(d, 'YYYYMMDD')::INTEGER                         AS date_key,
        d::DATE                                                 AS full_date,
        EXTRACT(YEAR FROM d)::SMALLINT                          AS year,
        EXTRACT(QUARTER FROM d)::SMALLINT                       AS quarter,
        EXTRACT(MONTH FROM d)::SMALLINT                         AS month,
        TRIM(TO_CHAR(d, 'Month'))                               AS month_name,
        EXTRACT(DAY FROM d)::SMALLINT                           AS day_of_month,
        EXTRACT(ISODOW FROM d)::SMALLINT                        AS day_of_week,
        (EXTRACT(ISODOW FROM d) IN (6, 7))                      AS is_weekend,
        (d = (DATE_TRUNC('month', d) + INTERVAL '1 month - 1 day')::DATE) AS is_month_end
    FROM GENERATE_SERIES(v_min_date, v_max_date, INTERVAL '1 day') AS d
    ON CONFLICT (date_key) DO NOTHING;

    -- 2) Sync gold.dim_customer (SCD Type 2 via MD5 row_hash)
    WITH src_customers AS (
        SELECT
            c.customer_id,
            c.full_name,
            c.nik_masked,
            c.city,
            c.province,
            c.registration_date,
            c.kyc_status,
            c.segment,
            c.risk_score,
            MD5(CONCAT_WS('|',
                COALESCE(c.city, ''),
                COALESCE(c.province, ''),
                c.kyc_status,
                c.segment,
                COALESCE(c.risk_score::TEXT, '')
            ))::CHAR(32) AS row_hash
        FROM silver.customers c
    )
    -- 2a) Update di tempat bila perubahan terjadi pada hari efektif yang sama
    UPDATE gold.dim_customer d
    SET
        full_name  = s.full_name,
        nik_masked = s.nik_masked,
        city       = s.city,
        province   = s.province,
        kyc_status = s.kyc_status,
        segment    = s.segment,
        risk_score = s.risk_score,
        row_hash   = s.row_hash,
        _loaded_at = NOW()
    FROM src_customers s
    WHERE d.customer_id = s.customer_id
      AND d.is_current = TRUE
      AND d.row_hash IS DISTINCT FROM s.row_hash
      AND d.effective_from >= v_as_of_date;

    WITH src_customers AS (
        SELECT
            c.customer_id,
            MD5(CONCAT_WS('|',
                COALESCE(c.city, ''),
                COALESCE(c.province, ''),
                c.kyc_status,
                c.segment,
                COALESCE(c.risk_score::TEXT, '')
            ))::CHAR(32) AS row_hash
        FROM silver.customers c
    )
    -- 2b) Tutup versi aktif lama bila atribut berubah pada tanggal baru
    UPDATE gold.dim_customer d
    SET
        effective_to = v_as_of_date - 1,
        is_current   = FALSE,
        _loaded_at   = NOW()
    FROM src_customers s
    WHERE d.customer_id = s.customer_id
      AND d.is_current = TRUE
      AND d.row_hash IS DISTINCT FROM s.row_hash
      AND d.effective_from < v_as_of_date;

    WITH src_customers AS (
        SELECT
            c.customer_id,
            c.full_name,
            c.nik_masked,
            c.city,
            c.province,
            c.registration_date,
            c.kyc_status,
            c.segment,
            c.risk_score,
            MD5(CONCAT_WS('|',
                COALESCE(c.city, ''),
                COALESCE(c.province, ''),
                c.kyc_status,
                c.segment,
                COALESCE(c.risk_score::TEXT, '')
            ))::CHAR(32) AS row_hash
        FROM silver.customers c
    )
    -- 2c) Insert nasabah baru (effective_from historis awal) atau versi baru (effective_from = v_as_of_date)
    INSERT INTO gold.dim_customer (
        customer_id, full_name, nik_masked, city, province,
        registration_date, kyc_status, segment, risk_score,
        row_hash, effective_from, effective_to, is_current
    )
    SELECT
        s.customer_id,
        s.full_name,
        s.nik_masked,
        s.city,
        s.province,
        s.registration_date,
        s.kyc_status,
        s.segment,
        s.risk_score,
        s.row_hash,
        CASE
            WHEN EXISTS (SELECT 1 FROM gold.dim_customer prev WHERE prev.customer_id = s.customer_id)
            THEN v_as_of_date
            ELSE LEAST(s.registration_date, v_min_date)
        END AS effective_from,
        DATE '9999-12-31' AS effective_to,
        TRUE AS is_current
    FROM src_customers s
    WHERE NOT EXISTS (
        SELECT 1
        FROM gold.dim_customer d
        WHERE d.customer_id = s.customer_id
          AND d.is_current = TRUE
    );

    -- 3) Sync gold.dim_account (SCD Type 2 dari snapshot terakhir per rekening <= v_as_of_date)
    WITH latest_accounts AS (
        SELECT DISTINCT ON (s.account_id)
            s.account_id,
            s.customer_id,
            s.account_type,
            s.status,
            s.credit_limit,
            MD5(CONCAT_WS('|',
                s.account_type,
                s.status,
                COALESCE(s.credit_limit::TEXT, '')
            ))::CHAR(32) AS row_hash
        FROM silver.account_snapshots s
        WHERE s.snapshot_date <= v_as_of_date
        ORDER BY s.account_id, s.snapshot_date DESC
    )
    UPDATE gold.dim_account d
    SET
        account_type = a.account_type,
        status       = a.status,
        credit_limit = a.credit_limit,
        row_hash     = a.row_hash,
        _loaded_at   = NOW()
    FROM latest_accounts a
    WHERE d.account_id = a.account_id
      AND d.is_current = TRUE
      AND d.row_hash IS DISTINCT FROM a.row_hash
      AND d.effective_from >= v_as_of_date;

    WITH latest_accounts AS (
        SELECT DISTINCT ON (s.account_id)
            s.account_id,
            MD5(CONCAT_WS('|',
                s.account_type,
                s.status,
                COALESCE(s.credit_limit::TEXT, '')
            ))::CHAR(32) AS row_hash
        FROM silver.account_snapshots s
        WHERE s.snapshot_date <= v_as_of_date
        ORDER BY s.account_id, s.snapshot_date DESC
    )
    UPDATE gold.dim_account d
    SET
        effective_to = v_as_of_date - 1,
        is_current   = FALSE,
        _loaded_at   = NOW()
    FROM latest_accounts a
    WHERE d.account_id = a.account_id
      AND d.is_current = TRUE
      AND d.row_hash IS DISTINCT FROM a.row_hash
      AND d.effective_from < v_as_of_date;

    WITH latest_accounts AS (
        SELECT DISTINCT ON (s.account_id)
            s.account_id,
            s.customer_id,
            s.account_type,
            s.status,
            s.credit_limit,
            MD5(CONCAT_WS('|',
                s.account_type,
                s.status,
                COALESCE(s.credit_limit::TEXT, '')
            ))::CHAR(32) AS row_hash
        FROM silver.account_snapshots s
        WHERE s.snapshot_date <= v_as_of_date
        ORDER BY s.account_id, s.snapshot_date DESC
    )
    INSERT INTO gold.dim_account (
        account_id, customer_id, account_type, status, credit_limit,
        row_hash, effective_from, effective_to, is_current
    )
    SELECT
        a.account_id,
        a.customer_id,
        a.account_type,
        a.status,
        a.credit_limit,
        a.row_hash,
        CASE
            WHEN EXISTS (SELECT 1 FROM gold.dim_account prev WHERE prev.account_id = a.account_id)
            THEN v_as_of_date
            ELSE v_min_date
        END AS effective_from,
        DATE '9999-12-31' AS effective_to,
        TRUE AS is_current
    FROM latest_accounts a
    WHERE NOT EXISTS (
        SELECT 1
        FROM gold.dim_account d
        WHERE d.account_id = a.account_id
          AND d.is_current = TRUE
    );

    -- 4) Sync gold.dim_merchant (SCD Type 1 — Full pada initial load, scoped ke transaksi v_as_of_date pada incremental)
    IF p_as_of_date IS NULL THEN
        INSERT INTO gold.dim_merchant (
            reference_id, merchant_category, merchant_city, merchant_province, _updated_at
        )
        SELECT
            m.reference_id,
            m.merchant_category,
            m.merchant_city,
            m.merchant_province,
            NOW()
        FROM silver.merchant_locations m
        ON CONFLICT (reference_id) DO UPDATE SET
            merchant_category = EXCLUDED.merchant_category,
            merchant_city     = EXCLUDED.merchant_city,
            merchant_province = EXCLUDED.merchant_province,
            _updated_at       = NOW()
        WHERE gold.dim_merchant.merchant_category IS DISTINCT FROM EXCLUDED.merchant_category
           OR gold.dim_merchant.merchant_city     IS DISTINCT FROM EXCLUDED.merchant_city
           OR gold.dim_merchant.merchant_province IS DISTINCT FROM EXCLUDED.merchant_province;
    ELSE
        INSERT INTO gold.dim_merchant (
            reference_id, merchant_category, merchant_city, merchant_province, _updated_at
        )
        SELECT DISTINCT
            m.reference_id,
            m.merchant_category,
            m.merchant_city,
            m.merchant_province,
            NOW()
        FROM silver.transactions t
        JOIN silver.merchant_locations m ON m.reference_id = t.reference_id
        WHERE t.txn_day = v_as_of_date
          AND t.reference_id IS NOT NULL
        ON CONFLICT (reference_id) DO UPDATE SET
            merchant_category = EXCLUDED.merchant_category,
            merchant_city     = EXCLUDED.merchant_city,
            merchant_province = EXCLUDED.merchant_province,
            _updated_at       = NOW()
        WHERE gold.dim_merchant.merchant_category IS DISTINCT FROM EXCLUDED.merchant_category
           OR gold.dim_merchant.merchant_city     IS DISTINCT FROM EXCLUDED.merchant_city
           OR gold.dim_merchant.merchant_province IS DISTINCT FROM EXCLUDED.merchant_province;
    END IF;

    -- 4b) Segarkan statistik planner untuk dimensi baru agar join fact memakai Hash Join (bukan Nested Loop)
    ANALYZE gold.dim_date, gold.dim_customer, gold.dim_account, gold.dim_merchant;

    -- 5) Load gold.fact_account_snapshot_daily (Full Initial atau Incremental 1 Hari)
    IF p_as_of_date IS NULL THEN
        TRUNCATE TABLE gold.fact_account_snapshot_daily;

        INSERT INTO gold.fact_account_snapshot_daily (
            date_key, account_sk, customer_sk, balance, credit_limit,
            daily_txn_count, daily_txn_amount, daily_credit_amount,
            daily_debit_amount, dq_ojk_compliant
        )
        SELECT
            TO_CHAR(s.snapshot_date, 'YYYYMMDD')::INTEGER AS date_key,
            da.account_sk,
            dc.customer_sk,
            s.balance,
            s.credit_limit,
            s.daily_txn_count,
            s.daily_txn_amount,
            s.daily_credit_amount,
            s.daily_debit_amount,
            s.dq_ojk_compliant
        FROM silver.account_snapshots s
        JOIN gold.dim_account da
          ON da.account_id = s.account_id
         AND s.snapshot_date BETWEEN da.effective_from AND da.effective_to
        JOIN gold.dim_customer dc
          ON dc.customer_id = s.customer_id
         AND s.snapshot_date BETWEEN dc.effective_from AND dc.effective_to;
    ELSE
        DELETE FROM gold.fact_account_snapshot_daily
        WHERE date_key = v_date_key;

        INSERT INTO gold.fact_account_snapshot_daily (
            date_key, account_sk, customer_sk, balance, credit_limit,
            daily_txn_count, daily_txn_amount, daily_credit_amount,
            daily_debit_amount, dq_ojk_compliant
        )
        SELECT
            v_date_key AS date_key,
            da.account_sk,
            dc.customer_sk,
            s.balance,
            s.credit_limit,
            s.daily_txn_count,
            s.daily_txn_amount,
            s.daily_credit_amount,
            s.daily_debit_amount,
            s.dq_ojk_compliant
        FROM silver.account_snapshots s
        JOIN gold.dim_account da
          ON da.account_id = s.account_id
         AND s.snapshot_date BETWEEN da.effective_from AND da.effective_to
        JOIN gold.dim_customer dc
          ON dc.customer_id = s.customer_id
         AND s.snapshot_date BETWEEN dc.effective_from AND dc.effective_to
        WHERE s.snapshot_date = v_as_of_date;
    END IF;
    GET DIAGNOSTICS v_snap_rows = ROW_COUNT;

    -- 6) Load gold.fact_transactions (Full Initial atau Incremental 1 Hari)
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
            da.account_sk,
            dc.customer_sk,
            dm.merchant_sk,
            t.txn_date AS txn_timestamp,
            t.txn_type,
            t.txn_direction,
            t.channel,
            t.status,
            t.is_completed,
            t.amount,
            t.amount_abs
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
            da.account_sk,
            dc.customer_sk,
            dm.merchant_sk,
            t.txn_date AS txn_timestamp,
            t.txn_type,
            t.txn_direction,
            t.channel,
            t.status,
            t.is_completed,
            t.amount,
            t.amount_abs
        FROM silver.transactions t
        JOIN gold.dim_account da
          ON da.account_id = t.account_id
         AND t.txn_day BETWEEN da.effective_from AND da.effective_to
        JOIN gold.dim_customer dc
          ON dc.customer_id = da.customer_id
         AND t.txn_day BETWEEN dc.effective_from AND dc.effective_to
        LEFT JOIN gold.dim_merchant dm
          ON dm.reference_id = t.reference_id
        WHERE t.txn_day = v_as_of_date;
    END IF;
    GET DIAGNOSTICS v_txn_rows = ROW_COUNT;

    RAISE NOTICE 'Star Schema refresh selesai (as_of=%, mode=%): fact_account_snapshot_daily=% rows, fact_transactions=% rows',
        v_as_of_date,
        CASE WHEN p_as_of_date IS NULL THEN 'FULL' ELSE 'INCREMENTAL' END,
        v_snap_rows,
        v_txn_rows;
END;
$$;
