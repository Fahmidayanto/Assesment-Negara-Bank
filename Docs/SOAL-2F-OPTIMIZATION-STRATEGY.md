# Soal 2f — Strategi Optimasi Materialisasi View Regulasi OJK

> **Masalah Saat Ini:** Materialisasi malam hari seluruh regulatory views membutuhkan **45 menit** karena memindai ulang penuh 8 juta rekening dan 60 juta+ transaksi setiap malam.

---

## 1. Perbandingan 3 Opsi Strategi Optimasi

| Kriteria | **dbt Incremental Models (Rekomendasi Utama)** | Snowflake Dynamic Tables | PostgreSQL Materialized Views |
| :--- | :--- | :--- | :--- |
| **Kesesuaian Arsitektur NegaraBank** | **Sangat tinggi** — engine-agnostic, jalan native di **Databricks SQL/Delta Lake** (Soal 3) maupun **PostgreSQL** (Soal 2). | Hanya tersedia di Snowflake (vendor lock-in; NegaraBank sudah berinvestasi di Databricks). | Hanya di PostgreSQL; tidak skalabel untuk puluhan TB histori. |
| **Mekanisme Incremental** | `MERGE` / `insert_overwrite` hanya pada partisi bulan berjalan (`is_incremental()`), hemat > 90% compute. | Otomatis *incremental refresh* berbasis `TARGET_LAG`, tetapi mahal jika banyak window function kompleks (`LAG` + `RANGE 30d`). | **Full rebuild** tiap `REFRESH MATERIALIZED VIEW` (tidak ada incremental native); `CONCURRENTLY` hanya mencegah read lock, bukan mempercepat waktu rebuild. |
| **Governance & OJK Lineage (6 bulan)** | **Sangat kuat** — version control Git, schema contracts, `dbt test`, dan emit OpenLineage / `manifest.json` otomatis untuk column-level lineage (Soal 3i). | Lineage terbatas di internal Snowflake. | Tidak ada test suite atau metadata lineage bawaan. |
| **Estimasi Durasi Refresh Malam** | **2 - 5 menit** (turun > 85% dari 45 menit karena hanya memproses bulan aktif + 1 bulan lookback). | **5 - 10 menit** (bergantung kompleksitas window function yang dapat memicu full refresh diam-diam). | **30 - 45 menit** (tetap full scan seluruh histori). |

---

## 2. Keputusan & Alasan

**Pilihan Utama: `dbt Incremental Models` (di produksi Databricks SQL / Delta Lake)**, dengan pola implementasi **Incremental Upsert Procedure (`INSERT ... ON CONFLICT DO UPDATE`)** pada PostgreSQL di sandbox lokal ([incremental_refresh_strategy.sql](file:///D:/Learning-session/mini-project/INSIGNIA/pipelines/gold/incremental_refresh_strategy.sql)).

### Mengapa Pilihan Ini Paling Tepat untuk NegaraBank?
1. **Menghilangkan Full Scan 60 Juta+ Transaksi:** Data bulan-bulan yang sudah tutup buku (closed months) bersifat immutable dan tidak pernah dihitung ulang; job malam hanya memindai bulan aktif (`txn_date >= month_start AND txn_date < month_end`).
2. **Bebas Vendor Lock-In:** Selaras dengan Databricks ML yang sudah dimiliki NegaraBank dan tetap menjaga total biaya platform <= USD 50.000/bulan.
3. **Auditability OJK Out-of-the-Box:** Setiap perubahan formula metrik regulasi tercatat di Git PR, diuji otomatis via `dbt test`, dan menghasilkan artefak lineage tingkat kolom untuk tim DGQA.
4. **Optimasi Tambahan pada Layer Fisik:**
   - Di PostgreSQL: Partial index `WHERE is_completed = TRUE` + composite index `(account_id, txn_date)` + `ANALYZE` pasca-load.
   - Di Databricks Delta Lake: Partisi `txn_day` + Liquid Clustering `(customer_id, txn_date)` + Z-Order.
