-- =============================================================================
-- Gold Star Schema (04) — Merchant Dimension (SCD Type 1)
-- Sumber : silver.merchant_locations (turunan reference_id transaksi di sandbox;
--          master merchant resmi di produksi)
-- Update : Upsert ON CONFLICT DO UPDATE (full saat initial, scoped per hari saat incremental)
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS gold;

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

CREATE OR REPLACE PROCEDURE gold.refresh_dim_merchant(p_as_of_date DATE DEFAULT NULL)
LANGUAGE plpgsql
AS $$
BEGIN
    IF p_as_of_date IS NULL THEN
        INSERT INTO gold.dim_merchant (
            reference_id, merchant_category, merchant_city, merchant_province, _updated_at
        )
        SELECT
            m.reference_id, m.merchant_category, m.merchant_city, m.merchant_province, NOW()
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
            m.reference_id, m.merchant_category, m.merchant_city, m.merchant_province, NOW()
        FROM silver.transactions t
        JOIN silver.merchant_locations m ON m.reference_id = t.reference_id
        WHERE t.txn_day = p_as_of_date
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
END;
$$;
