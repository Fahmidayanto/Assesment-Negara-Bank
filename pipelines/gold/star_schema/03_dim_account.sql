-- =============================================================================
-- Gold Star Schema (03) — Account Dimension (SCD Type 2)
-- Sumber : silver.account_snapshots (state terakhir <= as_of_date)
-- Tracked: account_type, status, credit_limit (via MD5 row_hash)
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS gold;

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

CREATE OR REPLACE PROCEDURE gold.refresh_dim_account(p_as_of_date DATE DEFAULT NULL)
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

    -- 1) Update di tempat bila perubahan terjadi pada hari efektif yang sama
    WITH latest_accounts AS (
        SELECT DISTINCT ON (s.account_id)
            s.account_id, s.customer_id, s.account_type, s.status, s.credit_limit,
            MD5(CONCAT_WS('|',
                s.account_type, s.status, COALESCE(s.credit_limit::TEXT, '')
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

    -- 2) Tutup versi aktif lama bila atribut berubah pada tanggal baru
    WITH latest_accounts AS (
        SELECT DISTINCT ON (s.account_id)
            s.account_id,
            MD5(CONCAT_WS('|',
                s.account_type, s.status, COALESCE(s.credit_limit::TEXT, '')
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

    -- 3) Insert rekening baru atau versi baru setelah close
    WITH latest_accounts AS (
        SELECT DISTINCT ON (s.account_id)
            s.account_id, s.customer_id, s.account_type, s.status, s.credit_limit,
            MD5(CONCAT_WS('|',
                s.account_type, s.status, COALESCE(s.credit_limit::TEXT, '')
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
        a.account_id, a.customer_id, a.account_type, a.status, a.credit_limit,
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
END;
$$;
