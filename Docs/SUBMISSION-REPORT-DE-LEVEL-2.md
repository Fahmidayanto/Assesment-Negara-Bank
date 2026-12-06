# INSIGNIA Data Engineer Level 2 — Laporan Submission Teknis (NegaraBank)

> **Cakupan:** Seluruh 3 Soal (9 Sub-tugas: 1a, 1b, 1c, 2d, 2e, 2f, 3g, 3h, 3i)
> **Arsitektur Runnable:** Hybrid Medallion Lakehouse 1-Arah (`MinIO S3 + PySpark 3.5.3 Standalone Cluster + PostgreSQL 16 + Apache Airflow 3.4.0`)
> **GitHub Repository:** https://github.com/Fahmidayanto/Assesment-Negara-Bank ([`README.md`](../README.md))

---

## Ringkasan Eksekutif

Solusi ini merancang dan mengimplementasikan platform data end-to-end untuk **NegaraBank** (4.2 juta nasabah, 8 juta rekening, > 60 juta transaksi, 50.000 clickstream events/detik, mandat audit OJK 6 bulan, batas anggaran USD 50.000/bulan):

1. **Soal 1 (Pipeline Optimization & Orchestration):** Mengidentifikasi **8 masalah kritis** pada kode legacy, menulis ulang pipeline PySpark Silver yang incremental, idempotent, tervalidasi DQ & OJK (`pytest` 3/3 PASSED), serta mengorkestrasinya dengan **Airflow 3.4 Data-Aware `Asset`**, `DockerOperator` ke **Spark Standalone Cluster**, dan `SQLExecuteQueryOperator`.
2. **Soal 2 (Advanced SQL & Regulatory Mart):** Membangun `gold.monthly_customer_health_scorecard` (`12.000` baris, `10.43 s`), `gold.fraud_detection_alerts` (`84.164` alerts, `28.42 s`), dan prosedur incremental refresh (`979.83 ms` vs `10.428.65 ms` full rebuild = **10.6x lebih cepat**).
3. **Soal 3 (Platform Architecture AWS):** Merancang platform AWS Lakehouse (`ap-southeast-3`) dengan estimasi biaya **USD 39.000/bulan** (buffer 22% di bawah batas USD 50.000/bulan), pipeline real-time Kafka 50.000 evt/s + Hot/Warm/Cold tiering, dan column-level lineage (OpenLineage + Unity Catalog + DataHub).

---

## Soal 1 — Pipeline Optimization: Daily Account Snapshot ELT

### 1a. Audit Masalah Kode Legacy (8 Masalah Kritis)
Referensi detail: [`Docs/SOAL-1A-PIPELINE-AUDIT.md`](SOAL-1A-PIPELINE-AUDIT.md)

| No | Kategori | Masalah pada Kode Legacy | Dampak Produksi | Solusi di Soal 1b |
| :---: | :--- | :--- | :--- | :--- |
| 1 | **Security** | Kredensial Oracle di-hardcode (`etl_user` / `etl_pass123`). | Kebocoran kredensial core banking via Git/log; pelanggaran audit OJK / ISO 27001. | Injeksi kredensial via AWS Secrets Manager / env (`require_env()` fail-fast). |
| 2 | **Reliability** | Read `TRANSACTIONS` lupa menyertakan `user` & `password`. | Gagal autentikasi Oracle (`ORA-01017`). | Helper koneksi terpusat atau baca dari Bronze S3 dengan konfigurasi konsisten. |
| 3 | **Performance** | JDBC read single-thread tanpa partitioning & full-scan > 60 juta transaksi. | Membebani Oracle OLTP produksi; durasi > 4 jam. | Incremental partition pruning (`txn_day = snapshot_date`) + AQE + broadcast join. |
| 4 | **Correctness** | Filter hardcoded `txn_date >= "2026-01-01"` tanpa batas atas. | Menjumlahkan kumulatif sejak 1 Jan tiap malam, bukan harian. | Parameter `--snapshot-date YYYY-MM-DD` dan filter eksplisit 1 hari. |
| 5 | **Correctness** | Tidak memfilter `status` transaksi (`FAILED`/`PENDING`/`REVERSED` ikut terhitung). | Metrik BI, ML Credit Scoring, dan laporan OJK overstated. | Filter eksplisit `status == 'COMPLETED'` + pisah `daily_credit_amount` dan `daily_debit_amount`. |
| 6 | **Idempotency** | `mode("overwrite")` di root S3 tanpa partisi `snapshot_date`. | Histori hari sebelumnya terhapus setiap malam; tidak bisa hitung MoM (`LAG`). | Kolom `snapshot_date` + `partitionOverwriteMode=dynamic` + `.partitionBy("snapshot_date")`. |
| 7 | **Governance** | Bypass Bronze langsung ke Oracle OLTP tanpa audit metadata/logging. | Risiko degradasi OLTP; tidak ada audit trail raw OJK. | Medallion 1-arah (`Bronze -> Silver`), kolom `_run_id` & `_processed_at`, OpenLineage hook. |
| 8 | **Data Quality** | Nol validasi sebelum write ke Silver. | Data duplikat/korup langsung masuk BI, ML, dan OJK. | DQ gate wajib: row count sanity, unique `account_id`, balance reconciliation, flag `dq_ojk_compliant`. |

### 1b. Rewrite Production-Grade PySpark & DRY Architecture
- **Kode Utama:** [`pipelines/silver/account_snapshots.py`](../pipelines/silver/account_snapshots.py)
- **Utilitas Terpusat (DRY):** [`pipelines/common/spark_utils.py`](../pipelines/common/spark_utils.py) dipakai oleh seluruh 11 script Bronze, Silver, dan Gold (mengelola `require_env()`, `configure_logging()`, `build_spark_session()`, AQE, S3A MinIO, dynamic overwrite, dan optional OpenLineage).
- **Unit & Integration Tests:** [`pipelines/silver/tests/test_account_snapshots.py`](../pipelines/silver/tests/test_account_snapshots.py)
  - Hasil verifikasi live (`pytest -v`): **3/3 PASSED** (`test_completed_filter_and_ojk_compliance`, `test_dq_fails_on_duplicate_account`, `test_idempotent_partition_overwrite`).

### 1c. Orkestrasi Airflow 3.4, SLA <= 30 Menit & Data-Aware Assets
- **Kode DAG:**
  - [`orchestration/dags/bronze_ingestion_dag.py`](../orchestration/dags/bronze_ingestion_dag.py) (7 tabel Bronze paralel, cron `00:30 WIB`, emit `Asset("s3://negarabank-bronze/ready")`).
  - [`orchestration/dags/silver_transformation_dag.py`](../orchestration/dags/silver_transformation_dag.py) (dipicu `BRONZE_READY_ASSET`, 7 tabel Silver paralel -> `verify_silver_dq_gate` -> `TriggerDagRunOperator` ke ML Credit Scoring SLA <= 30 menit, emit `Asset("s3://negarabank-silver/ready")`).
  - [`orchestration/dags/gold_reporting_dag.py`](../orchestration/dags/gold_reporting_dag.py) (dipicu `SILVER_READY_ASSET`, Hybrid Gold MinIO + PostgreSQL via `SQLExecuteQueryOperator`).
  - [`orchestration/dags/_spark_operator.py`](../orchestration/dags/_spark_operator.py) (`DockerOperator` submit ke `spark://spark-master:7077`, retry 3x exponential backoff, `alert_engineer_after_max_retries` hanya setelah percobaan ke-3 gagal).
- **Bukti Verifikasi Live:**
  - `airflow dags reserialize`: 3 DAG terdaftar, 0 import errors, 2 `Asset` aktif (`s3://negarabank-bronze/ready`, `s3://negarabank-silver/ready`).
  - Live run `ingest_bronze_customers` via `DockerOperator` ke Spark Standalone Cluster (`app-20261206060144-0000`): `FINISHED`, 2 cores, 5.000 baris ke MinIO Bronze, `new_state=success`.
  - Live run `refresh_gold_health_incremental` via `SQLExecuteQueryOperator`: `new_state=success` (~7.6 s).

---

## Soal 2 — Advanced SQL: Regulatory Reporting Views (PostgreSQL)

### 2d. Monthly Customer Health Scorecard
- **Kode SQL:** [`pipelines/gold/monthly_customer_health_scorecard.sql`](../pipelines/gold/monthly_customer_health_scorecard.sql)
- **Implementasi:** Materialized View di atas `silver.*` menghitung total saldo, perubahan saldo MoM (`LAG`), conditional aggregation per tipe transaksi, rata-rata `amount_abs` per `channel`, rasio utilisasi kredit (`credit_limit > 0`), dan `risk_flag` OJK.
- **Verifikasi Live:** `12.000` baris selesai dalam `10.43 s`.

### 2e. Fraud Detection Alerts
- **Kode SQL:** [`pipelines/gold/fraud_detection_alerts.sql`](../pipelines/gold/fraud_detection_alerts.sql)
- **Implementasi:** Mendeteksi 3 pola anomali transaksi:
  1. `HIGH_VELOCITY_1H` (window `RANGE BETWEEN INTERVAL '1 hour' PRECEDING AND CURRENT ROW`): `25` alerts.
  2. `MULTI_CITY_SAME_DAY` (3+ kota berbeda di hari yang sama): `83.936` alerts.
  3. `ANOMALOUS_AMOUNT_3X` (nominal > 3x rata-rata 30 hari nasabah): `203` alerts.
- **Verifikasi Live:** Total `84.164` alerts selesai dalam `28.42 s`.

### 2f. Strategi Optimasi Materialisasi & Incremental Refresh
- **Dokumen Analisis:** [`Docs/SOAL-2F-OPTIMIZATION-STRATEGY.md`](SOAL-2F-OPTIMIZATION-STRATEGY.md)
- **DDL & Procedure:** [`pipelines/gold/incremental_refresh_strategy.sql`](../pipelines/gold/incremental_refresh_strategy.sql)
- **Keputusan:** Memilih **dbt Incremental Models** (di produksi Databricks SQL / Delta Lake) dibandingkan Snowflake Dynamic Tables (vendor lock-in) dan PostgreSQL Materialized Views (full rebuild 30-45 menit).
- **Benchmark Live PostgreSQL:**
  - Full Rebuild: `10.428.65 ms`
  - Incremental Upsert (`CALL gold.refresh_customer_health_incremental('2026-01-01')`): `979.83 ms` (**10.6x lebih cepat**, 100% idempotent).

---

## Soal 3 — Platform Architecture: NegaraBank AWS Lakehouse

Referensi detail & diagram lengkap: [`Docs/ARSITEKTUR-END-TO-END.md`](ARSITEKTUR-END-TO-END.md)

### 3g. Arsitektur Produksi AWS & Estimasi Biaya (<= USD 50.000/bulan)

```text
[Sources]                  [Ingestion]            [AWS S3 Delta Lakehouse]         [Serving & Consumers]
Oracle Core (Read Rep.) -> AWS DMS (CDC)       -> Bronze (Raw + Audit)          -> Databricks SQL / RDS PG (OJK Mart)
Mobile App (50K evt/s)  -> Amazon MSK (Kafka)  -> Silver (Cleansed + OJK Mask)  -> Databricks ML (Credit Scoring <= 30m)
Zendesk / Braze / Ads   -> Airbyte on ECS      -> Gold (Clickstream + KPI)      -> BI Dashboard & DGQA Governance
```

| Komponen AWS (`ap-southeast-3`) | Spesifikasi Ringkas | Estimasi / Bulan |
| :--- | :--- | ---: |
| Amazon MSK (Kafka) | 3 broker `kafka.m5.2xlarge` Multi-AZ + 10 TB EBS | USD 4.200 |
| AWS DMS + Airbyte ECS | `dms.r5.large` Multi-AZ + 2 task Fargate | USD 800 |
| Amazon S3 + Lifecycle | ~80 TB Hot/Warm + ~150 TB Glacier (retensi OJK 5 thn) | USD 2.500 |
| Databricks Compute (ELT + Stream) | Streaming autoscaling + nightly Spot workers | USD 16.500 |
| Databricks ML Credit Scoring | Scheduled scoring (SLA <= 30m) + retraining | USD 5.500 |
| Serving SQL / Regulatory Mart | Databricks SQL Serverless / RDS PG + dbt incremental | USD 6.000 |
| Orchestration, Governance & Sec | MWAA, DataHub ECS, Secrets Manager, KMS, CloudWatch | USD 3.500 |
| **TOTAL ESTIMASI** | **Buffer 22% (USD 11.000/bln) di bawah USD 50.000/bln** | **USD 39.000 / bulan** |

### 3h. Real-Time Clickstream (50.000 evt/s) & Tiering Storage
1. **Ingestion & Stream-Static Join:** Amazon MSK 48 partisi (key=`customer_id`, Avro + Schema Registry) -> Spark Structured Streaming micro-batch 30 detik (`withWatermark("event_timestamp", "10 minutes")`, dedup `event_id`) -> join dengan `silver.account_snapshots` Soal 1 (implementasi batch ekuivalen terbukti di [`pipelines/gold/customer_engagement_metrics.py`](../pipelines/gold/customer_engagement_metrics.py)).
2. **Storage Tiering:**
   - **Hot (0-30 hari):** S3 Standard Delta Lake (compacted 128-256 MB, Liquid Clustering `event_date, customer_id`).
   - **Warm (31-365 hari):** S3 Intelligent-Tiering / Standard-IA (ZSTD).
   - **Cold (1-5 tahun, retensi OJK):** S3 Glacier Instant Retrieval / Deep Archive (hemat > 80% biaya storage).

### 3i. Column-Level Lineage (Mandat OJK 6 Bulan)
1. **Spark Layer:** Hook OpenLineage sudah terpasang langsung pada [`pipelines/common/spark_utils.py`](../pipelines/common/spark_utils.py) (`OPENLINEAGE_ENABLED=true` mengaktifkan `OpenLineageSparkListener`).
2. **SQL & Catalog Layer:** Digabungkan dengan **Databricks Unity Catalog** (RBAC + dynamic PII masking) + **dbt `manifest.json`** + **DataHub** sehingga tim DGQA dapat menelusuri setiap kolom end-to-end dari `Oracle -> Bronze -> Silver -> Gold -> BI Dashboard`.
