-- =============================================================================
-- Soal 2e — Gold Layer: Fraud Detection Alerts (PostgreSQL 16)
-- Source : STRICTLY silver.transactions + silver.account_snapshots + silver.merchant_locations
-- Note   : `silver.merchant_locations` diturunkan deterministik dari reference_id
--          karena dataset CSV resmi tidak menyertakan file merchants.csv terpisah.
-- Output : gold.fraud_detection_alerts (customer_id, alert_type, alert_date, details_json)
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS gold;

DROP MATERIALIZED VIEW IF EXISTS gold.fraud_detection_alerts;

CREATE MATERIALIZED VIEW gold.fraud_detection_alerts AS
WITH account_owner AS (
    SELECT DISTINCT ON (account_id)
        account_id,
        customer_id
    FROM silver.account_snapshots
    ORDER BY account_id, snapshot_date DESC
),
customer_txns AS (
    -- Batasi hanya transaksi COMPLETED & proyeksikan kolom yang dibutuhkan saja
    SELECT
        ao.customer_id,
        t.txn_id,
        t.account_id,
        t.txn_date,
        t.txn_day,
        t.txn_type,
        t.amount_abs,
        t.channel,
        t.reference_id
    FROM silver.transactions t
    JOIN account_owner ao
      ON t.account_id = ao.account_id
    WHERE t.is_completed = TRUE
),
-- -----------------------------------------------------------------------------
-- Pola 1: >= 5 transaksi dalam jendela waktu 1 jam (Window Function RANGE)
-- -----------------------------------------------------------------------------
velocity_1h AS (
    SELECT
        customer_id,
        txn_id,
        txn_date,
        txn_day,
        COUNT(*) OVER (
            PARTITION BY customer_id
            ORDER BY txn_date
            RANGE BETWEEN INTERVAL '1 hour' PRECEDING AND CURRENT ROW
        ) AS txns_in_1h
    FROM customer_txns
),
alerts_velocity AS (
    SELECT
        customer_id,
        'HIGH_VELOCITY_1H'::VARCHAR(30)                                         AS alert_type,
        txn_day                                                                 AS alert_date,
        jsonb_build_object(
            'max_txns_in_1h', MAX(txns_in_1h),
            'first_trigger_ts', MIN(txn_date),
            'last_trigger_ts', MAX(txn_date),
            'sample_txn_id', MIN(txn_id)
        )                                                                       AS details_json
    FROM velocity_1h
    WHERE txns_in_1h >= 5
    GROUP BY customer_id, txn_day
),
-- -----------------------------------------------------------------------------
-- Pola 2: Transaksi di >= 3 kota berbeda pada hari yang sama (join merchant_locations)
-- -----------------------------------------------------------------------------
alerts_multi_city AS (
    SELECT
        ct.customer_id,
        'MULTI_CITY_SAME_DAY'::VARCHAR(30)                                      AS alert_type,
        ct.txn_day                                                              AS alert_date,
        jsonb_build_object(
            'distinct_cities', COUNT(DISTINCT ml.merchant_city),
            'cities', jsonb_agg(DISTINCT ml.merchant_city),
            'txn_count', COUNT(*)
        )                                                                       AS details_json
    FROM customer_txns ct
    JOIN silver.merchant_locations ml
      ON ct.reference_id = ml.reference_id
    GROUP BY ct.customer_id, ct.txn_day
    HAVING COUNT(DISTINCT ml.merchant_city) >= 3
),
-- -----------------------------------------------------------------------------
-- Pola 3: 1 transaksi dengan nominal > 3x rata-rata transaksi 30 hari nasabah
-- -----------------------------------------------------------------------------
rolling_30d AS (
    SELECT
        customer_id,
        txn_id,
        txn_date,
        txn_day,
        amount_abs,
        AVG(amount_abs) OVER (
            PARTITION BY customer_id
            ORDER BY txn_date
            RANGE BETWEEN INTERVAL '30 days' PRECEDING AND INTERVAL '1 second' PRECEDING
        ) AS avg_30d_amount,
        COUNT(*) OVER (
            PARTITION BY customer_id
            ORDER BY txn_date
            RANGE BETWEEN INTERVAL '30 days' PRECEDING AND INTERVAL '1 second' PRECEDING
        ) AS prior_30d_txn_count
    FROM customer_txns
),
alerts_anomalous_amount AS (
    SELECT
        customer_id,
        'ANOMALOUS_AMOUNT_3X'::VARCHAR(30)                                      AS alert_type,
        txn_day                                                                 AS alert_date,
        jsonb_build_object(
            'txn_id', txn_id,
            'txn_ts', txn_date,
            'txn_amount', amount_abs,
            'avg_30d_amount', ROUND(avg_30d_amount, 2),
            'ratio_to_30d_avg', ROUND(amount_abs / NULLIF(avg_30d_amount, 0), 2),
            'prior_30d_txn_count', prior_30d_txn_count
        )                                                                       AS details_json
    FROM rolling_30d
    WHERE prior_30d_txn_count >= 5
      AND avg_30d_amount > 0
      AND amount_abs > (3.0 * avg_30d_amount)
)
SELECT customer_id, alert_type, alert_date, details_json FROM alerts_velocity
UNION ALL
SELECT customer_id, alert_type, alert_date, details_json FROM alerts_multi_city
UNION ALL
SELECT customer_id, alert_type, alert_date, details_json FROM alerts_anomalous_amount;

CREATE INDEX idx_gold_fraud_cust_date
    ON gold.fraud_detection_alerts (customer_id, alert_date DESC);

CREATE INDEX idx_gold_fraud_type_date
    ON gold.fraud_detection_alerts (alert_type, alert_date DESC);

ANALYZE gold.fraud_detection_alerts;
