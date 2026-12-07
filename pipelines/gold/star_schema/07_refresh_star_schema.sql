-- =============================================================================
-- Gold Star Schema (07) — Orchestrator Wrapper Procedure
-- Menjalankan seluruh dimensi (01-04) -> ANALYZE dimensi -> seluruh fact (05-06)
-- dalam satu entry-point untuk Airflow DAG (`negarabank_gold_reporting`).
--
-- Pemakaian:
--   CALL gold.refresh_dwh_star_schema();              -> Initial / full sync
--   CALL gold.refresh_dwh_star_schema('2026-02-28');  -> Incremental 1 hari
-- =============================================================================

CREATE OR REPLACE PROCEDURE gold.refresh_dwh_star_schema(p_as_of_date DATE DEFAULT NULL)
LANGUAGE plpgsql
AS $$
BEGIN
    -- 1. Refresh seluruh dimensi terlebih dahulu
    CALL gold.refresh_dim_date(p_as_of_date);
    CALL gold.refresh_dim_customer(p_as_of_date);
    CALL gold.refresh_dim_account(p_as_of_date);
    CALL gold.refresh_dim_merchant(p_as_of_date);

    -- 2. Segarkan statistik planner dimensi agar join fact menggunakan Hash Join
    ANALYZE gold.dim_date, gold.dim_customer, gold.dim_account, gold.dim_merchant;

    -- 3. Refresh seluruh fact tables (Periodic Snapshot & Transaction Fact)
    CALL gold.refresh_fact_account_snapshot_daily(p_as_of_date);
    CALL gold.refresh_fact_transactions(p_as_of_date);
END;
$$;
