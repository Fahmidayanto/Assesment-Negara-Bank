# INSIGNIA Data Engineer Level 2 — Laporan Submission Teknis (NegaraBank)

> **Cakupan:** Seluruh 3 Soal (9 Sub-tugas: 1a, 1b, 1c, 2d, 2e, 2f, 3g, 3h, 3i)
> **Arsitektur Runnable:** Hybrid Medallion Lakehouse 1-Arah (`MinIO S3 + PySpark 3.5.3 Standalone Cluster + PostgreSQL 16 + Apache Airflow 3.4.0`)
> **GitHub Repository:** https://github.com/Fahmidayanto/Assesment-Negara-Bank ([`README.md`](../README.md))

---

## Ringkasan Eksekutif

Solusi ini merancang dan mengimplementasikan platform data end-to-end untuk **NegaraBank** (4.2 juta nasabah, 8 juta rekening, > 60 juta transaksi, 50.000 clickstream events/detik, mandat audit OJK 6 bulan, batas anggaran USD 50.000/bulan):

1. **Soal 1 (Pipeline Optimization & Orchestration):** Mengidentifikasi **8 masalah kritis** pada kode legacy, menulis ulang pipeline PySpark Silver yang incremental, idempotent, atomic staging publish (tanpa `collect()` ke driver), tervalidasi DQ & OJK (`pytest` 4/4 PASSED), serta mengorkestrasinya dengan **Airflow 3.4 Data-Aware `Asset`**, `retries=2` (alert tepat pada kegagalan ke-3), dan consumer DAG ML Credit Scoring (SLA <= 30 menit).
2. **Soal 2 (Advanced SQL & Regulatory Mart):** Membangun `gold.monthly_customer_health_scorecard` (point-in-time balance akhir bulan & credit score per periode, `12.000` baris, **0 diff rows** parity dengan incremental), `gold.fraud_detection_alerts` (`85.243` alerts pada dataset demo lokal), dan prosedur incremental refresh atomik (benchmark lokal `10.6x` lebih cepat untuk 1 bulan vs full rebuild).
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

### 1b. Rewrite Production-Grade PySpark, DRY Utils & Atomic Staging Publish
- **Kode Utama:** [`pipelines/silver/account_snapshots.py`](../pipelines/silver/account_snapshots.py) & [`pipelines/silver/publish_silver_to_postgres.py`](../pipelines/silver/publish_silver_to_postgres.py)
  - Job snapshot memvalidasi dan menulis partisi ke MinIO. Task publikasi membaca partisi `snapshot_date` yang sama, menulis melalui Spark JDBC ke staging per run, dan mengganti baris tanggal tersebut secara atomik di PostgreSQL.
- **Utilitas Terpusat (DRY):** [`pipelines/common/spark_utils.py`](../pipelines/common/spark_utils.py) dipakai seluruh 11 script Bronze, Silver, dan Gold (`require_env()`, `configure_logging()`, `build_spark_session()`, AQE, S3A MinIO, dynamic overwrite, dan optional OpenLineage).
- **Unit & Integration Tests:** [`pipelines/silver/tests/test_account_snapshots.py`](../pipelines/silver/tests/test_account_snapshots.py)
  - Tiga tes PySpark memeriksa filter transaksi, DQ rekening duplikat, dan overwrite partisi. Satu tes CLI memeriksa bahwa publikasi snapshot memerlukan tanggal eksplisit.

### 1c. Orkestrasi Airflow 3.4, Data-Aware Assets & SLA <= 30 Menit
- **Kode DAG (4 DAG Terverifikasi):**
  - [`orchestration/dags/bronze_ingestion_dag.py`](../orchestration/dags/bronze_ingestion_dag.py): 7 tabel Bronze paralel, cron `00:30 WIB`, emit `BRONZE_READY_ASSET` (`s3://negarabank-bronze/ready`) dengan metadata `snapshot_date` & `ready_at`.
  - [`orchestration/dags/silver_transformation_dag.py`](../orchestration/dags/silver_transformation_dag.py) membaca tanggal bisnis dari Asset Bronze. DAG memicu Credit Scoring setelah snapshot lolos DQ dan ditulis ke MinIO. Setelah semua job Silver selesai, DAG menerbitkan `SILVER_READY_ASSET`.
  - [`orchestration/dags/credit_scoring_ml_dag.py`](../orchestration/dags/credit_scoring_ml_dag.py) memeriksa file partisi di MinIO dan mengukur latensi dari `ready_at` ke intake dengan target `<= 1800 s`.
  - [`orchestration/dags/gold_reporting_dag.py`](../orchestration/dags/gold_reporting_dag.py) memakai tanggal dari `SILVER_READY_ASSET` untuk menjalankan Gold MinIO dan memublikasikan snapshot ke PostgreSQL. Refresh laporan SQL menunggu publikasi selesai.
  - [`orchestration/dags/_spark_operator.py`](../orchestration/dags/_spark_operator.py): `retries=2` (1 percobaan awal + 2 retry = 3 total percobaan sebelum `alert_engineer_after_max_retries` terpicu).
- **Bukti Verifikasi Live:**
  - `airflow dags reserialize`: 4 DAG terdaftar, 0 import errors, 2 `Asset` aktif.
  - Live run `ingest_bronze_customers` via `DockerOperator` ke Spark Standalone Cluster (`app-20261206060144-0000`): `FINISHED`, 2 cores, 5.000 baris ke MinIO Bronze, `new_state=success`.
  - Uji intake ML sebelum pemisahan publisher (`2026-02-28`) mencatat 7.954 baris di PostgreSQL. Bukti tersebut berasal dari jalur lama.
  - Setelah pemisahan, intake ML diuji langsung terhadap partisi MinIO. Partisi yang tersedia diterima dan tanggal yang tidak tersedia gagal. Di PostgreSQL terisolasi, 7.954 baris dipublikasikan dua kali dengan hasil identik. Kegagalan insert yang disimulasikan memicu rollback, mempertahankan data sebelumnya dan tanggal lain, serta membersihkan staging.

---

## Soal 2 — Advanced SQL: Regulatory Reporting Views (PostgreSQL)

### 2d. Monthly Customer Health Scorecard
- **Kode SQL:** [`pipelines/gold/monthly_customer_health_scorecard.sql`](../pipelines/gold/monthly_customer_health_scorecard.sql)
- **Definisi Metrik Akurat:**
  - Saldo bulanan mengambil **snapshot terakhir yang valid per rekening per bulan** (`DISTINCT ON (account_id, report_month) ORDER BY snapshot_date DESC`) agar beberapa snapshot harian dalam bulan yang sama tidak pernah terjumlah ganda.
  - Credit score menggunakan `LEFT JOIN LATERAL` dengan `score_date < report_month + 1 month` sehingga skor bulan depan tidak pernah bocor ke bulan laporan sebelumnya.
- **Verifikasi Live & Audit Fixture:**
  - Dataset demo lokal: `23.862` snapshot (3 tanggal) -> `12.000` baris scorecard, **0 diff rows** parity antara Materialized View dan Incremental.
  - Fixture uji (saldo `100` pada 30 Jan + `120` pada 31 Jan, skor Feb PD `0.50`): MV & Incremental keduanya menghasilkan `120.00`, `PD = 0.1000`, `risk_flag = false`.

### 2e. Fraud Detection Alerts
- **Kode SQL:** [`pipelines/gold/fraud_detection_alerts.sql`](../pipelines/gold/fraud_detection_alerts.sql)
- **Implementasi & Hasil Dataset Demo Lokal (`85.243` total alerts):**
  1. `HIGH_VELOCITY_1H` (window `RANGE` 1 jam, >= 5 transaksi): `25` alerts.
  2. `MULTI_CITY_SAME_DAY` (>= 3 kota berbeda di hari yang sama): `83.936` alerts. *Catatan transparansi demo:* karena dataset sumber tidak memiliki kolom kota merchant, `silver.merchant_locations` di sandbox lokal dipetakan deterministik dari hash `reference_id`; pada produksi digantikan master data lokasi merchant resmi.
  3. `ANOMALOUS_AMOUNT_3X` (nominal > 3x rata-rata 30 hari sebelumnya, `prior_30d_txn_count >= 1` sesuai ambang soal): `1.282` alerts. Terverifikasi pada fixture uji (transaksi `10` diikuti `40` menghasilkan `1` alert).

### 2f. Strategi Optimasi Materialisasi & Incremental Refresh
- **Dokumen Analisis:** [`Docs/SOAL-2F-OPTIMIZATION-STRATEGY.md`](SOAL-2F-OPTIMIZATION-STRATEGY.md)
- **DDL & Procedure:** [`pipelines/gold/incremental_refresh_strategy.sql`](../pipelines/gold/incremental_refresh_strategy.sql)
- **Keputusan & Trade-off:** Memilih **dbt Incremental Models** (di produksi Databricks SQL / Delta Lake `MERGE`) dibanding Snowflake Dynamic Tables dan PostgreSQL Materialized Views.
  - **Biaya & Latency:** Hanya memproses 1 bulan aktif + 1 bulan lookback (bukan full rebuild 8M rekening x 60M+ transaksi tiap malam yang memakan 45 menit), sehingga biaya compute turun drastis tanpa compute always-on.
  - **Vendor Lock-in:** dbt SQL + Delta Lake tetap portabel lintas engine (Databricks, Spark, PostgreSQL), sedangkan Snowflake Dynamic Tables mengikat ke satu vendor dan memaksa duplikasi storage di luar Databricks ML.
  - **Late-Arriving Data & Audit:** Strategi `DELETE` + `INSERT` (atau `MERGE` by `unique_key = (customer_id, report_month)`) + sinkronisasi MoM bulan berikutnya memastikan koreksi transaksi telat tetap konsisten dan reproducible untuk audit OJK.
- **Atomisitas & Benchmark Demo Lokal:**
  - Prosedur `gold.refresh_customer_health_incremental` melakukan `DELETE` + `INSERT` bulan target + sinkronisasi MoM bulan berikutnya dalam **1 transaksi atomik** (penghapusan nasabah di sumber tercermin bersih, `remaining_rows_after_delete = 0`).
  - Benchmark lokal (dataset demo `23.862` snapshot, `12.000` baris scorecard): Full Rebuild `10.428.65 ms` vs Incremental 1 bulan `979.83 ms` (**10.6x lebih cepat**, 0 diff rows parity).

---

## Soal 3 — Platform Architecture: NegaraBank AWS Lakehouse

Referensi detail & flow diagram: [`Docs/ARSITEKTUR-END-TO-END.md`](ARSITEKTUR-END-TO-END.md), [`Docs/arch-prod.md`](arch-prod.md), [`Docs/lokal-diagram.md`](lokal-diagram.md).

### 3g. Arsitektur Produksi AWS & Estimasi Biaya (<= USD 50.000/bulan)

![NegaraBank Hybrid Medallion Architecture](../picture/NegaraBank%20Hybrid%20Medallion%20Architecture.png)

```text
[Sources]                  [Ingestion]            [AWS S3 Landing -> Delta Lakehouse]     [Serving & Consumers]
Oracle Core (Read Rep.) -> AWS DMS (CDC Parquet)-> S3 Landing -> Databricks Bronze Delta -> Databricks SQL / RDS PG (OJK Mart)
Mobile App (50K evt/s)  -> Amazon MSK (Kafka)   -> Structured Streaming -> Silver Delta  -> Databricks ML (Credit Scoring <= 30m)
Zendesk / Braze / Ads   -> Airbyte on ECS       -> S3 Landing -> Gold Delta              -> BI Dashboard & Regulator OJK
                                                           |
[Governance & Security Cross-Cutting]                      v
Databricks Unity Catalog (RBAC, PII Masking NIK/Phone) + OpenLineage & DataHub (Catalog & Column Lineage) + AWS KMS / Secrets Manager
```

#### Justifikasi Pemilihan Komponen vs Alternatif

| Layer / Komponen | Dipilih | Alternatif | Alasan Pemilihan |
| :--- | :--- | :--- | :--- |
| **Batch CDC (Oracle)** | AWS DMS (Read Replica -> S3) | JDBC Spark langsung / Debezium self-hosted | Mengisolasi beban OLTP Oracle produksi, managed Multi-AZ, biaya rendah tanpa ops cluster Kafka Connect tambahan. |
| **Streaming Broker** | Amazon MSK (Kafka) | Amazon Kinesis Data Streams | Sudah dipakai mobile app NegaraBank (50K evt/s), ekosistem Avro + Schema Registry matang, tanpa biaya shard throttling mendadak. |
| **SaaS Ingestion** | Airbyte on ECS Fargate | Fivetran / custom Python | Konektor Zendesk, Braze, Google Ads siap pakai; biaya jauh lebih rendah dari Fivetran MAR pada skala 4.2M nasabah. |
| **Lakehouse Storage** | Amazon S3 + Delta Lake | Snowflake internal storage / raw Parquet | ACID + time-travel OJK + Hot/Warm/Cold S3 lifecycle tanpa vendor lock-in dan tanpa duplikasi data untuk Databricks ML. |
| **Compute Engine** | Databricks (Spot + Streaming) | AWS Glue / EMR self-managed | Tim ML Credit Scoring sudah di Databricks; unified batch + streaming + ML dengan autoscaling dan Photon. |
| **Serving & Mart** | Databricks SQL + dbt Incremental / RDS PG | Snowflake / PostgreSQL MV full rebuild | Menghindari full rebuild 45 menit, portabel, dan cocok untuk query BI + laporan regulasi OJK. |
| **Governance & Lineage** | Unity Catalog + DataHub + OpenLineage | AWS Lake Formation saja / Purview | Unity Catalog menutup RBAC & dynamic PII masking di Lakehouse; DataHub + OpenLineage menyatukan column-level lineage lintas Oracle, Spark, dbt, dan BI. |

| Komponen AWS (`ap-southeast-3`) | Spesifikasi & Asumsi Sizing | Estimasi / Bulan |
| :--- | :--- | ---: |
| Amazon MSK (Kafka) | 3x `kafka.m5.2xlarge` Multi-AZ, ~1 KB/evt, avg 15K / peak 50K evt/s, RF=3, retensi 7 hari | USD 4.200 |
| AWS DMS + Airbyte ECS | `dms.r5.large` Multi-AZ (CSV/Parquet ke S3 landing) + 2 Fargate tasks | USD 800 |
| Amazon S3 + Lifecycle | ~80 TB Hot/Warm + ~150 TB Glacier (retensi OJK 5 thn, lintas AZ minimal) | USD 2.500 |
| Databricks Compute (ELT + Stream) | Streaming 24x7 autoscaling + nightly Spot jobs (~450 DBU-jam/hari) | USD 16.500 |
| Databricks ML Credit Scoring | Scheduled scoring (SLA <= 30m) + weekly retraining | USD 5.500 |
| Serving SQL / Regulatory Mart | Databricks SQL Serverless / RDS PG + dbt incremental | USD 6.000 |
| Orchestration, Governance & Sec | MWAA, DataHub ECS, Secrets Manager, KMS, CloudWatch, VPC PrivateLink | USD 3.500 |
| **TOTAL ESTIMASI** | **Buffer 22% (USD 11.000/bln) di bawah batas USD 50.000/bln** | **USD 39.000 / bulan** |

### 3h. Real-Time Clickstream (50.000 evt/s), Replay & Tiering Storage
1. **Throughput Sizing, Dedup & Stream-Static Join:** Peak `50.000 evt/s x ~1 KB = ~50 MB/s` (~1.3 TB/hari pada rata-rata 15K evt/s) masuk ke Amazon MSK 48 partisi (key=`customer_id`, Avro + Schema Registry) -> mendarat di `bronze.app_events_stream` lalu diproses Spark Structured Streaming micro-batch 30 detik (`withWatermark("event_timestamp", "10 minutes")`, `dropDuplicates(["event_id"])` untuk toleransi late-arriving & at-least-once Kafka, checkpoint S3 untuk exactly-once sink ke Delta Lake dan replay deterministik pasca outage) -> stream-static join dengan versi `silver.account_snapshots` terakhir yang sudah lolos DQ (di-refresh tiap siklus harian; bukti join batch lokal pada [`pipelines/gold/customer_engagement_metrics.py`](../pipelines/gold/customer_engagement_metrics.py)).
2. **Tiering & Pemulihan Cold:**
   - **Hot (0-30 hari):** S3 Standard Delta Lake (compacted 128-256 MB, Liquid Clustering).
   - **Warm (31-365 hari):** S3 Intelligent-Tiering / Standard-IA (ZSTD).
   - **Cold (1-5 tahun, retensi OJK):** S3 Glacier Instant Retrieval / Deep Archive (pemulihan audit ad-hoc via S3 Restore Object API: Expedited 1-5 menit untuk Instant/Flexible atau Standard 3-5 jam ke temporary prefix untuk re-query Spark).

### 3i. Column-Level Lineage (Mandat OJK 6 Bulan)
1. **Jalur Kolom Konkret End-to-End:**
   `Oracle.accounts.balance` --(AWS DMS metadata)--> `bronze.accounts.balance` --(OpenLineage Spark Listener pada [`pipelines/common/spark_utils.py`](../pipelines/common/spark_utils.py))--> `silver.account_snapshots.balance` --(dbt `manifest.json` + Unity Catalog)--> `gold.monthly_customer_health_scorecard.total_balance` --(BI Connector)--> `Dashboard / Laporan Bulanan OJK`.
2. **Governance Portal:** Seluruh metadata disatukan ke **DataHub** dan dikontrol akses/masking PII-nya oleh **Databricks Unity Catalog** untuk tim DGQA.
