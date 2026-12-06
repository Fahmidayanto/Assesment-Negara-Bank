-- =============================================================================
-- Soal 2d — Gold Layer: Monthly Customer Health Scorecard (PostgreSQL 16)
-- Source : STRICTLY silver.* (account_snapshots, transactions, credit_scores, customers)
-- Output : gold.monthly_customer_health_scorecard (Materialized View + Unique Index)
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS gold;

DROP MATERIALIZED VIEW IF EXISTS gold.monthly_customer_health_scorecard;

CREATE MATERIALIZED VIEW gold.monthly_customer_health_scorecard AS
WITH month_end_account_snapshots AS (
    -- 1a. Ambil HANYA snapshot terakhir yang valid per rekening per bulan (point-in-time balance)
    SELECT DISTINCT ON (s.account_id, DATE_TRUNC('month', s.snapshot_date)::DATE)
        s.account_id,
        s.customer_id,
        DATE_TRUNC('month', s.snapshot_date)::DATE                              AS report_month,
        s.snapshot_date,
        s.account_type,
        s.balance,
        s.credit_limit,
        s.dq_ojk_compliant
    FROM silver.account_snapshots s
    ORDER BY s.account_id, DATE_TRUNC('month', s.snapshot_date)::DATE, s.snapshot_date DESC
),
monthly_balances AS (
    -- 1b. Agregasi saldo akhir bulan & kredit per nasabah per bulan
    SELECT
        s.customer_id,
        s.report_month,
        MAX(s.snapshot_date)                                                    AS month_end_date,
        COUNT(DISTINCT s.account_id)                                            AS total_accounts,
        SUM(s.balance)                                                          AS total_balance,
        SUM(s.balance) FILTER (WHERE s.account_type = 'CREDIT_CARD')            AS cc_balance,
        SUM(s.credit_limit) FILTER (WHERE s.account_type = 'CREDIT_CARD')       AS cc_credit_limit,
        BOOL_AND(s.dq_ojk_compliant)                                            AS is_ojk_compliant
    FROM month_end_account_snapshots s
    GROUP BY s.customer_id, s.report_month
),
balances_lagged AS (
    -- 2a. Ambil saldo & bulan sebelumnya via LAG() untuk cek kontinuitas bulan kalender
    SELECT
        mb.*,
        LAG(mb.report_month) OVER (
            PARTITION BY mb.customer_id
            ORDER BY mb.report_month
        )                                                                       AS lag_report_month,
        LAG(mb.total_balance) OVER (
            PARTITION BY mb.customer_id
            ORDER BY mb.report_month
        )                                                                       AS lag_total_balance
    FROM monthly_balances mb
),
balances_with_mom AS (
    -- 2b. Hitung perubahan saldo Month-over-Month (MoM) hanya jika bulan sebelumnya tepat berurutan (1 bulan kalender)
    SELECT
        bl.customer_id,
        bl.report_month,
        bl.total_accounts,
        bl.total_balance,
        bl.cc_balance,
        bl.cc_credit_limit,
        bl.is_ojk_compliant,
        CASE
            WHEN bl.lag_report_month = (bl.report_month - INTERVAL '1 month')::DATE
            THEN bl.lag_total_balance
            ELSE NULL
        END                                                                     AS prev_month_balance,
        CASE
            WHEN bl.lag_report_month = (bl.report_month - INTERVAL '1 month')::DATE
            THEN bl.total_balance - bl.lag_total_balance
            ELSE NULL
        END                                                                     AS mom_balance_change,
        CASE
            WHEN bl.lag_report_month = (bl.report_month - INTERVAL '1 month')::DATE
            THEN ROUND(
                (bl.total_balance - bl.lag_total_balance) / NULLIF(bl.lag_total_balance, 0),
                4
            )
            ELSE NULL
        END                                                                     AS mom_balance_pct_change,
        ROUND(
            COALESCE(bl.cc_balance, 0) / NULLIF(bl.cc_credit_limit, 0),
            4
        )                                                                       AS credit_utilization_ratio
    FROM balances_lagged bl
),
account_owner AS (
    -- Mapping unik account_id -> customer_id dari snapshot terbaru
    SELECT DISTINCT ON (account_id)
        account_id,
        customer_id
    FROM silver.account_snapshots
    ORDER BY account_id, snapshot_date DESC
),
monthly_txns AS (
    -- 3. Conditional aggregation (PIVOT) jumlah transaksi per tipe & rata-rata nominal per channel
    --    Memakai amount_abs karena DEBIT/TRANSFER_OUT/FEE tersimpan bertanda negatif
    SELECT
        ao.customer_id,
        DATE_TRUNC('month', t.txn_date)::DATE                                   AS report_month,
        COUNT(*)                                                                AS total_completed_txns,
        COUNT(*) FILTER (WHERE t.txn_type = 'DEBIT')                            AS txn_cnt_debit,
        COUNT(*) FILTER (WHERE t.txn_type = 'CREDIT')                           AS txn_cnt_credit,
        COUNT(*) FILTER (WHERE t.txn_type = 'TRANSFER_IN')                      AS txn_cnt_transfer_in,
        COUNT(*) FILTER (WHERE t.txn_type = 'TRANSFER_OUT')                     AS txn_cnt_transfer_out,
        COUNT(*) FILTER (WHERE t.txn_type = 'PAYMENT')                          AS txn_cnt_payment,
        COUNT(*) FILTER (WHERE t.txn_type = 'FEE')                              AS txn_cnt_fee,
        ROUND(AVG(t.amount_abs) FILTER (WHERE t.channel = 'MOBILE_APP'), 2)     AS avg_amt_mobile_app,
        ROUND(AVG(t.amount_abs) FILTER (WHERE t.channel = 'WEB'), 2)            AS avg_amt_web,
        ROUND(AVG(t.amount_abs) FILTER (WHERE t.channel = 'QRIS'), 2)           AS avg_amt_qris,
        ROUND(AVG(t.amount_abs) FILTER (WHERE t.channel = 'ATM_NETWORK'), 2)    AS avg_amt_atm_network,
        ROUND(AVG(t.amount_abs) FILTER (WHERE t.channel = 'AUTO_DEBIT'), 2)     AS avg_amt_auto_debit
    FROM silver.transactions t
    JOIN account_owner ao
      ON t.account_id = ao.account_id
    WHERE t.is_completed = TRUE
    GROUP BY ao.customer_id, DATE_TRUNC('month', t.txn_date)::DATE
)
SELECT
    b.customer_id,
    c.segment,
    c.kyc_status,
    b.report_month,
    b.total_accounts,
    b.total_balance,
    b.prev_month_balance,
    b.mom_balance_change,
    b.mom_balance_pct_change,
    COALESCE(t.total_completed_txns, 0)                                         AS total_completed_txns,
    COALESCE(t.txn_cnt_debit, 0)                                                AS txn_cnt_debit,
    COALESCE(t.txn_cnt_credit, 0)                                               AS txn_cnt_credit,
    COALESCE(t.txn_cnt_transfer_in, 0)                                          AS txn_cnt_transfer_in,
    COALESCE(t.txn_cnt_transfer_out, 0)                                         AS txn_cnt_transfer_out,
    COALESCE(t.txn_cnt_payment, 0)                                              AS txn_cnt_payment,
    COALESCE(t.txn_cnt_fee, 0)                                                  AS txn_cnt_fee,
    t.avg_amt_mobile_app,
    t.avg_amt_web,
    t.avg_amt_qris,
    t.avg_amt_atm_network,
    t.avg_amt_auto_debit,
    b.credit_utilization_ratio,
    cs.credit_score,
    cs.probability_of_default,
    b.is_ojk_compliant,
    -- 5. Risk flag OJK: TRUE jika utilisasi > 80% ATAU PD > 0.3 ATAU saldo turun > 30% MoM
    (
        COALESCE(b.credit_utilization_ratio, 0) > 0.80
        OR COALESCE(cs.probability_of_default, 0) > 0.30
        OR COALESCE(b.mom_balance_pct_change, 0) < -0.30
    )                                                                           AS risk_flag
FROM balances_with_mom b
LEFT JOIN silver.customers c
  ON b.customer_id = c.customer_id
LEFT JOIN monthly_txns t
  ON b.customer_id = t.customer_id
 AND b.report_month = t.report_month
LEFT JOIN LATERAL (
    -- 4. Ambil credit score terbaru yang berlaku PADA/SEBELUM akhir bulan laporan (nol future leakage)
    SELECT
        cs_in.credit_score,
        cs_in.probability_of_default
    FROM silver.credit_scores cs_in
    WHERE cs_in.customer_id = b.customer_id
      AND cs_in.score_date < (b.report_month + INTERVAL '1 month')::DATE
    ORDER BY cs_in.score_date DESC, cs_in.score_id DESC
    LIMIT 1
) cs ON TRUE;

-- Unique index wajib agar mendukung REFRESH MATERIALIZED VIEW CONCURRENTLY (tanpa lock pembaca BI)
CREATE UNIQUE INDEX idx_gold_scorecard_pk
    ON gold.monthly_customer_health_scorecard (customer_id, report_month);

CREATE INDEX idx_gold_scorecard_risk_month
    ON gold.monthly_customer_health_scorecard (report_month, risk_flag);

ANALYZE gold.monthly_customer_health_scorecard;
