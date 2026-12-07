-- =============================================================================
-- Gold Star Schema (02) — Customer Dimension (SCD Type 2)
-- Sumber : silver.customers (PII-masked OJK)
-- Tracked: city, province, kyc_status, segment, risk_score (via MD5 row_hash)
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS gold;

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

CREATE OR REPLACE PROCEDURE gold.refresh_dim_customer(p_as_of_date DATE DEFAULT NULL)
LANGUAGE plpgsql
AS $$
DECLARE
    v_as_of_date DATE;
    v_min_date   DATE;
BEGIN
    SELECT COALESCE(p_as_of_date, MAX(snapshot_date), CURRENT_DATE)
    INTO v_as_of_date
    FROM silver.account_snapshots;

    SELECT LEAST(
        COALESCE((SELECT MIN(snapshot_date) FROM silver.account_snapshots), v_as_of_date),
        COALESCE((SELECT MIN(txn_day) FROM silver.transactions), v_as_of_date),
        v_as_of_date
    )
    INTO v_min_date;

    -- 1) Update di tempat bila atribut berubah pada hari efektif yang sama
    WITH src_customers AS (
        SELECT
            c.customer_id, c.full_name, c.nik_masked, c.city, c.province,
            c.registration_date, c.kyc_status, c.segment, c.risk_score,
            MD5(CONCAT_WS('|',
                COALESCE(c.city, ''), COALESCE(c.province, ''),
                c.kyc_status, c.segment, COALESCE(c.risk_score::TEXT, '')
            ))::CHAR(32) AS row_hash
        FROM silver.customers c
    )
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

    -- 2) Tutup versi aktif lama bila atribut berubah pada tanggal baru
    WITH src_customers AS (
        SELECT
            c.customer_id,
            MD5(CONCAT_WS('|',
                COALESCE(c.city, ''), COALESCE(c.province, ''),
                c.kyc_status, c.segment, COALESCE(c.risk_score::TEXT, '')
            ))::CHAR(32) AS row_hash
        FROM silver.customers c
    )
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

    -- 3) Insert nasabah baru atau versi baru setelah close
    WITH src_customers AS (
        SELECT
            c.customer_id, c.full_name, c.nik_masked, c.city, c.province,
            c.registration_date, c.kyc_status, c.segment, c.risk_score,
            MD5(CONCAT_WS('|',
                COALESCE(c.city, ''), COALESCE(c.province, ''),
                c.kyc_status, c.segment, COALESCE(c.risk_score::TEXT, '')
            ))::CHAR(32) AS row_hash
        FROM silver.customers c
    )
    INSERT INTO gold.dim_customer (
        customer_id, full_name, nik_masked, city, province,
        registration_date, kyc_status, segment, risk_score,
        row_hash, effective_from, effective_to, is_current
    )
    SELECT
        s.customer_id, s.full_name, s.nik_masked, s.city, s.province,
        s.registration_date, s.kyc_status, s.segment, s.risk_score,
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
END;
$$;
