-- =============================================================================
-- Soal 2f — Incremental Refresh DDL & Procedure (PostgreSQL 16)
-- Menggantikan full nightly refresh (45 menit) menjadi incremental per bulan
-- dengan CREATE TABLE IF NOT EXISTS + DELETE/INSERT atomik per bulan & sinkronisasi MoM bulan berikutnya (idempotent).
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS gold.customer_health_scorecard_incremental (
    customer_id              VARCHAR(15)   NOT NULL,
    segment                  VARCHAR(20),
    kyc_status               VARCHAR(15),
    report_month             DATE          NOT NULL,
    total_accounts           INTEGER       NOT NULL,
    total_balance            NUMERIC(18,2) NOT NULL,
    prev_month_balance       NUMERIC(18,2),
    mom_balance_change       NUMERIC(18,2),
    mom_balance_pct_change   NUMERIC(10,4),
    total_completed_txns     INTEGER       NOT NULL DEFAULT 0,
    txn_cnt_debit            INTEGER       NOT NULL DEFAULT 0,
    txn_cnt_credit           INTEGER       NOT NULL DEFAULT 0,
    txn_cnt_transfer_in      INTEGER       NOT NULL DEFAULT 0,
    txn_cnt_transfer_out     INTEGER       NOT NULL DEFAULT 0,
    txn_cnt_payment          INTEGER       NOT NULL DEFAULT 0,
    txn_cnt_fee              INTEGER       NOT NULL DEFAULT 0,
    avg_amt_mobile_app       NUMERIC(18,2),
    avg_amt_web              NUMERIC(18,2),
    avg_amt_qris             NUMERIC(18,2),
    avg_amt_atm_network      NUMERIC(18,2),
    avg_amt_auto_debit       NUMERIC(18,2),
    credit_utilization_ratio NUMERIC(10,4),
    credit_score             INTEGER,
    probability_of_default   NUMERIC(5,4),
    is_ojk_compliant         BOOLEAN       NOT NULL DEFAULT TRUE,
    risk_flag                BOOLEAN       NOT NULL DEFAULT FALSE,
    _refreshed_at            TIMESTAMPTZ   NOT NULL DEFAULT NOW(),
    PRIMARY KEY (customer_id, report_month)
);

CREATE INDEX IF NOT EXISTS idx_gold_health_inc_month_risk
    ON gold.customer_health_scorecard_incremental (report_month, risk_flag);

-- -----------------------------------------------------------------------------
-- Incremental Refresh Procedure: hanya memproses 1 bulan target (`p_report_month`)
-- + membaca saldo bulan sebelumnya (1 bulan lookback) untuk menghitung MoM.
-- -----------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE gold.refresh_customer_health_incremental(p_report_month DATE)
LANGUAGE plpgsql
AS $$
DECLARE
    v_month_start   DATE := DATE_TRUNC('month', p_report_month)::DATE;
    v_month_end     DATE := (DATE_TRUNC('month', p_report_month) + INTERVAL '1 month')::DATE;
    v_prev_month    DATE := (DATE_TRUNC('month', p_report_month) - INTERVAL '1 month')::DATE;
    v_next_month    DATE := (DATE_TRUNC('month', p_report_month) + INTERVAL '1 month')::DATE;
    v_rows_inserted INTEGER;
BEGIN
    -- Atomik dalam 1 transaksi: hapus baris bulan target agar penghapusan nasabah di sumber tercermin
    DELETE FROM gold.customer_health_scorecard_incremental
    WHERE report_month = v_month_start;

    WITH curr_month_end_accounts AS (
        -- Ambil HANYA snapshot terakhir per rekening pada bulan target (point-in-time balance)
        SELECT DISTINCT ON (s.account_id)
            s.account_id,
            s.customer_id,
            s.account_type,
            s.balance,
            s.credit_limit,
            s.dq_ojk_compliant
        FROM silver.account_snapshots s
        WHERE s.snapshot_date >= v_month_start
          AND s.snapshot_date < v_month_end
        ORDER BY s.account_id, s.snapshot_date DESC
    ),
    curr_balances AS (
        SELECT
            s.customer_id,
            v_month_start                                                       AS report_month,
            COUNT(DISTINCT s.account_id)                                        AS total_accounts,
            SUM(s.balance)                                                      AS total_balance,
            SUM(s.balance) FILTER (WHERE s.account_type = 'CREDIT_CARD')        AS cc_balance,
            SUM(s.credit_limit) FILTER (WHERE s.account_type = 'CREDIT_CARD')   AS cc_credit_limit,
            BOOL_AND(s.dq_ojk_compliant)                                        AS is_ojk_compliant
        FROM curr_month_end_accounts s
        GROUP BY s.customer_id
    ),
    prev_month_end_accounts AS (
        -- Fallback point-in-time bulan sebelumnya dari Silver jika Gold belum terisi
        SELECT DISTINCT ON (s.account_id)
            s.account_id,
            s.customer_id,
            s.balance
        FROM silver.account_snapshots s
        WHERE s.snapshot_date >= v_prev_month
          AND s.snapshot_date < v_month_start
        ORDER BY s.account_id, s.snapshot_date DESC
    ),
    prev_balances AS (
        SELECT customer_id, total_balance AS prev_month_balance
        FROM gold.customer_health_scorecard_incremental
        WHERE report_month = v_prev_month
        UNION ALL
        SELECT s.customer_id, SUM(s.balance) AS prev_month_balance
        FROM prev_month_end_accounts s
        WHERE NOT EXISTS (
            SELECT 1
            FROM gold.customer_health_scorecard_incremental g
            WHERE g.report_month = v_prev_month
              AND g.customer_id = s.customer_id
        )
        GROUP BY s.customer_id
    ),
    account_owner AS (
        SELECT DISTINCT ON (account_id)
            account_id,
            customer_id
        FROM silver.account_snapshots
        ORDER BY account_id, snapshot_date DESC
    ),
    month_txns AS (
        -- Index range scan HANYA untuk 1 bulan target (bukan seluruh 60M+ histori)
        SELECT
            ao.customer_id,
            COUNT(*)                                                            AS total_completed_txns,
            COUNT(*) FILTER (WHERE t.txn_type = 'DEBIT')                        AS txn_cnt_debit,
            COUNT(*) FILTER (WHERE t.txn_type = 'CREDIT')                       AS txn_cnt_credit,
            COUNT(*) FILTER (WHERE t.txn_type = 'TRANSFER_IN')                  AS txn_cnt_transfer_in,
            COUNT(*) FILTER (WHERE t.txn_type = 'TRANSFER_OUT')                 AS txn_cnt_transfer_out,
            COUNT(*) FILTER (WHERE t.txn_type = 'PAYMENT')                      AS txn_cnt_payment,
            COUNT(*) FILTER (WHERE t.txn_type = 'FEE')                          AS txn_cnt_fee,
            ROUND(AVG(t.amount_abs) FILTER (WHERE t.channel = 'MOBILE_APP'), 2) AS avg_amt_mobile_app,
            ROUND(AVG(t.amount_abs) FILTER (WHERE t.channel = 'WEB'), 2)        AS avg_amt_web,
            ROUND(AVG(t.amount_abs) FILTER (WHERE t.channel = 'QRIS'), 2)       AS avg_amt_qris,
            ROUND(AVG(t.amount_abs) FILTER (WHERE t.channel = 'ATM_NETWORK'), 2) AS avg_amt_atm_network,
            ROUND(AVG(t.amount_abs) FILTER (WHERE t.channel = 'AUTO_DEBIT'), 2) AS avg_amt_auto_debit
        FROM silver.transactions t
        JOIN account_owner ao
          ON t.account_id = ao.account_id
        WHERE t.is_completed = TRUE
          AND t.txn_date >= v_month_start
          AND t.txn_date < v_month_end
        GROUP BY ao.customer_id
    ),
    latest_score AS (
        -- Credit score terbaru yang berlaku PADA/SEBELUM akhir bulan laporan (identik dengan MV 2d)
        SELECT DISTINCT ON (customer_id)
            customer_id,
            credit_score,
            probability_of_default
        FROM silver.credit_scores
        WHERE score_date < v_month_end
        ORDER BY customer_id, score_date DESC, score_id DESC
    ),
    staged AS (
        SELECT
            cb.customer_id,
            c.segment,
            c.kyc_status,
            cb.report_month,
            cb.total_accounts,
            cb.total_balance,
            pb.prev_month_balance,
            (cb.total_balance - pb.prev_month_balance)                          AS mom_balance_change,
            ROUND(
                (cb.total_balance - pb.prev_month_balance)
                / NULLIF(pb.prev_month_balance, 0),
                4
            )                                                                   AS mom_balance_pct_change,
            COALESCE(mt.total_completed_txns, 0)                                AS total_completed_txns,
            COALESCE(mt.txn_cnt_debit, 0)                                       AS txn_cnt_debit,
            COALESCE(mt.txn_cnt_credit, 0)                                      AS txn_cnt_credit,
            COALESCE(mt.txn_cnt_transfer_in, 0)                                 AS txn_cnt_transfer_in,
            COALESCE(mt.txn_cnt_transfer_out, 0)                                AS txn_cnt_transfer_out,
            COALESCE(mt.txn_cnt_payment, 0)                                     AS txn_cnt_payment,
            COALESCE(mt.txn_cnt_fee, 0)                                         AS txn_cnt_fee,
            mt.avg_amt_mobile_app,
            mt.avg_amt_web,
            mt.avg_amt_qris,
            mt.avg_amt_atm_network,
            mt.avg_amt_auto_debit,
            ROUND(COALESCE(cb.cc_balance, 0) / NULLIF(cb.cc_credit_limit, 0), 4) AS credit_utilization_ratio,
            ls.credit_score,
            ls.probability_of_default,
            cb.is_ojk_compliant
        FROM curr_balances cb
        LEFT JOIN prev_balances pb  ON cb.customer_id = pb.customer_id
        LEFT JOIN silver.customers c ON cb.customer_id = c.customer_id
        LEFT JOIN month_txns mt     ON cb.customer_id = mt.customer_id
        LEFT JOIN latest_score ls   ON cb.customer_id = ls.customer_id
    )
    INSERT INTO gold.customer_health_scorecard_incremental (
        customer_id, segment, kyc_status, report_month, total_accounts,
        total_balance, prev_month_balance, mom_balance_change, mom_balance_pct_change,
        total_completed_txns, txn_cnt_debit, txn_cnt_credit, txn_cnt_transfer_in,
        txn_cnt_transfer_out, txn_cnt_payment, txn_cnt_fee,
        avg_amt_mobile_app, avg_amt_web, avg_amt_qris, avg_amt_atm_network, avg_amt_auto_debit,
        credit_utilization_ratio, credit_score, probability_of_default,
        is_ojk_compliant, risk_flag, _refreshed_at
    )
    SELECT
        customer_id, segment, kyc_status, report_month, total_accounts,
        total_balance, prev_month_balance, mom_balance_change, mom_balance_pct_change,
        total_completed_txns, txn_cnt_debit, txn_cnt_credit, txn_cnt_transfer_in,
        txn_cnt_transfer_out, txn_cnt_payment, txn_cnt_fee,
        avg_amt_mobile_app, avg_amt_web, avg_amt_qris, avg_amt_atm_network, avg_amt_auto_debit,
        credit_utilization_ratio, credit_score, probability_of_default,
        is_ojk_compliant,
        (
            COALESCE(credit_utilization_ratio, 0) > 0.80
            OR COALESCE(probability_of_default, 0) > 0.30
            OR COALESCE(mom_balance_pct_change, 0) < -0.30
        )                                                                       AS risk_flag,
        NOW()                                                                   AS _refreshed_at
    FROM staged;

    GET DIAGNOSTICS v_rows_inserted = ROW_COUNT;

    -- Sinkronkan basis MoM bulan berikutnya jika bulan target dikoreksi/backfill
    UPDATE gold.customer_health_scorecard_incremental nxt
    SET
        prev_month_balance     = cur.total_balance,
        mom_balance_change     = nxt.total_balance - cur.total_balance,
        mom_balance_pct_change = ROUND(
            (nxt.total_balance - cur.total_balance) / NULLIF(cur.total_balance, 0),
            4
        ),
        risk_flag = (
            COALESCE(nxt.credit_utilization_ratio, 0) > 0.80
            OR COALESCE(nxt.probability_of_default, 0) > 0.30
            OR COALESCE(
                ROUND((nxt.total_balance - cur.total_balance) / NULLIF(cur.total_balance, 0), 4),
                0
            ) < -0.30
        ),
        _refreshed_at = NOW()
    FROM gold.customer_health_scorecard_incremental cur
    WHERE nxt.report_month = v_next_month
      AND cur.report_month = v_month_start
      AND nxt.customer_id  = cur.customer_id;

    RAISE NOTICE 'Incremental refresh selesai untuk report_month=% | rows_inserted=%', v_month_start, v_rows_inserted;
END;
$$;
