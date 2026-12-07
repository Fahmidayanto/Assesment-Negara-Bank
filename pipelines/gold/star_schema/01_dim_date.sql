-- =============================================================================
-- Gold Star Schema (01) — Conformed Date Dimension
-- Grain  : 1 baris per tanggal kalender (date_key INT YYYYMMDD)
-- Update : Idempotent Append (ON CONFLICT DO NOTHING)
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS gold;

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

CREATE OR REPLACE PROCEDURE gold.refresh_dim_date(p_as_of_date DATE DEFAULT NULL)
LANGUAGE plpgsql
AS $$
DECLARE
    v_as_of_date DATE;
    v_min_date   DATE;
    v_max_date   DATE;
BEGIN
    SELECT COALESCE(p_as_of_date, MAX(snapshot_date), CURRENT_DATE)
    INTO v_as_of_date
    FROM silver.account_snapshots;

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
        TO_CHAR(d, 'YYYYMMDD')::INTEGER                                  AS date_key,
        d::DATE                                                          AS full_date,
        EXTRACT(YEAR FROM d)::SMALLINT                                   AS year,
        EXTRACT(QUARTER FROM d)::SMALLINT                                AS quarter,
        EXTRACT(MONTH FROM d)::SMALLINT                                  AS month,
        TRIM(TO_CHAR(d, 'Month'))                                        AS month_name,
        EXTRACT(DAY FROM d)::SMALLINT                                    AS day_of_month,
        EXTRACT(ISODOW FROM d)::SMALLINT                                 AS day_of_week,
        (EXTRACT(ISODOW FROM d) IN (6, 7))                               AS is_weekend,
        (d = (DATE_TRUNC('month', d) + INTERVAL '1 month - 1 day')::DATE) AS is_month_end
    FROM GENERATE_SERIES(v_min_date, v_max_date, INTERVAL '1 day') AS d
    ON CONFLICT (date_key) DO NOTHING;
END;
$$;
