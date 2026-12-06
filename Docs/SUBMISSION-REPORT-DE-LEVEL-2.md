# INSIGNIA Data Engineer Level 2 — Laporan Submission Teknis (NegaraBank)

> **Cakupan:** Seluruh 3 Soal (9 Sub-tugas: 1a, 1b, 1c, 2d, 2e, 2f, 3g, 3h, 3i)
> **Arsitektur Runnable:** Hybrid Medallion Lakehouse 1-Arah (`MinIO S3 + PySpark 3.5.3 Standalone Cluster + PostgreSQL 16 + Apache Airflow 3.4.0`)
> **GitHub Repository:** https://github.com/Fahmidayanto/Assesment-Negara-Bank ([`README.md`](../README.md))

---

## Ringkasan Eksekutif

Solusi ini merancang dan mengimplementasikan platform data end-to-end untuk **NegaraBank** (4.2 juta nasabah, 8 juta rekening, > 60 juta transaksi, 50.000 clickstream events/detik, mandat audit OJK 6 bulan, batas anggaran USD 50.000/bulan):

1. **Soal 1 (Pipeline Optimization & Orchestration):** Mengidentifikasi **8 masalah kritis** pada kode legacy, menulis ulang pipeline PySpark Silver yang incremental, idempotent, atomic staging publish (tanpa `collect()` ke driver), tervalidasi DQ & OJK (`pytest` 4/4 PASSED), serta mengorkestrasinya dengan **Airflow 3.4 Data-Aware `Asset`**, `retries=2` (alert tepat pada kegagalan ke-3), dan consumer DAG ML Credit Scoring (SLA <= 30 menit).
2. **Soal 2 (Advanced SQL & Regulatory Mart):** Membangun `gold.monthly_customer_health_scorecard` (point-in-time balance akhir bulan & credit score per periode, `12.000` baris, **0 diff rows** parity dengan incremental), `gold.fraud_detection_alerts` (`85.243` alerts pada dataset demo lokal), dan prosedur incremental refresh atomik (benchmark lokal `10.6x` lebih cepat untuk 1 bulan vs full rebuild).
3. **Soal 3 (Platform Architecture AWS):** Merancang platform Hybrid Medallion AWS (`ap-southeast-3` Jakarta) dengan cost model transparan berbasis unit rate (**USD 38.610,58/bulan** base, buffer 22,8% di bawah batas USD 50.000/bulan, dilengkapi sensitivity analysis & kriteria go/no-go), capacity planning streaming Kafka 50.000 evt/s + grain-safe stream-static join + Hot/Warm/Cold tiering (749,56 TB 5 tahun), serta column-level lineage end-to-end dan roadmap audit OJK 6 bulan.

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

Referensi detail & diagram pendukung: [`Docs/ARSITEKTUR-END-TO-END.md`](ARSITEKTUR-END-TO-END.md), [`Docs/arch-prod.md`](arch-prod.md), [`Docs/lokal-diagram.md`](lokal-diagram.md).

### 3g. Arsitektur Produksi AWS End-to-End (`ap-southeast-3` Jakarta)

#### Diagram Sandbox Lokal Runnable (Referensi Implementasi)

![NegaraBank Hybrid Medallion Architecture](../picture/NegaraBank%20Hybrid%20Medallion%20Architecture.png)

#### Diagram Arsitektur Produksi AWS (Usulan Desain)

```text
+---------------------------------------------------------------------------------------------------+
| [Orchestration] Amazon MWAA / Apache Airflow                                                      |
|   Asset scheduling | Q1 snapshot & DQ | Q2 incremental refresh | ML trigger <= 30m | Alerting     |
+---------------------------------------------------------------------------------------------------+
                                                 |
[Sources & Ingestion]          [Processing]      v     [Medallion Lakehouse S3]      [Serving]
Oracle Core (Read Rep.)                                +------------------------+    +----------------------+
  -> AWS DMS CDC -> S3      +---------------------+    | Bronze Delta (S3)      |    | Databricks ML        |
                            | Databricks Spark    | -> | Raw / immutable        | -> | Credit Scoring <=30m |
Mobile App (50K evt/s)      | Auto Loader / Batch |    +-----------+------------+    +----------------------+
  -> Amazon MSK (Kafka)  -> | Structured Stream.  |                v                 +----------------------+
                            | CDC Apply + DQ      |    | Silver Delta (S3)      | -> | RDS PostgreSQL       |
SaaS (Zendesk/Braze/Ads)    | Secrets / IAM       |    | Validated / Snapshots  |    | Selective Silver ->  |
  -> Airbyte ECS -> S3      +---------------------+    +-----------+------------+    | dbt Gold Reg. Mart   |
                                                                   v                 +----------+-----------+
                                                       | Gold Delta (S3)        |               v
                                                       | Clickstream & Engage.  | -> [BI & Laporan OJK]
                                                       +------------------------+    Databricks SQL + PG
                                                                   |
+---------------------------------------------------------------------------------------------------+
| [Governance & Security Cross-Cutting]                                                             |
|   Databricks Unity Catalog (RBAC, PII Masking) | OpenLineage & DataHub | AWS KMS | IAM | CloudWatch |
+---------------------------------------------------------------------------------------------------+
```

#### Pemisahan Fungsi & Keputusan Gold
- **Bronze/Silver/Gold Delta pada S3** menyimpan histori penuh dan produk data analitik skala besar (`app_session_analytics`, `customer_engagement_metrics`).
- **RDS PostgreSQL** menyimpan selective Silver replica dan Gold regulatory mart (`monthly_customer_health_scorecard`, `fraud_detection_alerts`). Metrik yang sama tidak dihitung ulang di dua engine secara independen.
- **Pengurangan volume ke RDS:** Hanya memublikasikan month-end account snapshots, periode transaksi laporan + lookback fraud 30 hari, kolom nasabah terbatas, credit score as-of, dan merchant locations. Full daily snapshot `8 juta x 365 = 2,92 miliar baris/tahun`; month-end `8 juta x 12 = 96 juta baris/tahun` (**pengurangan 96,7%** record snapshot). Histori penuh tetap disimpan di Delta Lake.
- **Keputusan bersyarat (Go/No-Go RDS):** RDS dipertahankan hanya bila benchmark dataset penuh (8 juta rekening, 60 juta+ transaksi), concurrency BI, waktu refresh, dan biaya memenuhi target. Jika gagal, Gold regulatory dipindah ke Delta + Databricks SQL setelah adaptasi SQL dan uji parity (tidak menjalankan dua implementasi aktif sekaligus).

#### Justifikasi Pemilihan Teknologi & Trade-Off

| Komponen | Alasan Pemilihan & Trade-Off |
| :--- | :--- |
| **AWS DMS + S3 Landing** | CDC mengurangi full extraction Oracle; DMS menulis CSV/Parquet ke S3 lalu Auto Loader/Spark membentuk Bronze Delta [1]. Oracle standby CDC memerlukan Binary Reader dan prasyarat konfigurasi [2]. Alternatif JDBC incremental butuh watermark dan membebani OLTP. |
| **Amazon MSK** | Managed Kafka sesuai sumber clickstream existing; RF=3, Multi-AZ. Mengurangi beban operasi broker dibanding self-managed Kafka; alternatif Kinesis memerlukan adaptasi producer/consumer. |
| **Airbyte on ECS** | Konektor SaaS batch (Zendesk, Braze, Google Ads) mengurangi kode custom; perlu uji API limit, OAuth, dan schema drift. Alternatif Python custom bila konektor tidak sesuai. |
| **S3 + Delta / Databricks** | Object storage hemat biaya untuk histori + transaksi ACID/versioning Delta; unified batch, streaming, dan ML existing di Databricks. Alternatif Glue/EMR mengurangi ketergantungan DBU/vendor tetapi menambah beban integrasi lintas platform. |
| **MWAA / Airflow** | Mendukung Asset dependency dan retry seperti sandbox lokal (operator lokal `DockerOperator` diganti Databricks Jobs API/operator & ECS tasks) [3]. Alternatif Step Functions cocok untuk state machine terkelola tetapi menambah effort migrasi DAG. |
| **dbt + RDS / Databricks SQL** | PostgreSQL kompatibel penuh dengan SQL Q2 (selective replica, indexing, partitioning). Databricks SQL melayani Gold Delta (warehouse Pro/Classic sebagai baseline; Serverless hanya jika tersedia dan disetujui di region Jakarta). |
| **Unity Catalog + DataHub** | Unity Catalog mengatur privilege/masking dan lineage internal Databricks; DataHub + OpenLineage menyatukan metadata lintas sistem (Oracle, Spark, dbt, BI). Alternatif Lake Formation/OpenMetadata membutuhkan lebih banyak integrasi kustom. |

#### Correctness, Ketahanan & Validasi Region Jakarta
- **CDC Apply:** Simpan tipe operasi dan urutan sumber (SCN/commit sequence DMS), dedup berdasarkan key/sequence, apply update/delete ke Silver; gunakan checkpoint, audit counts, dan rekonsiliasi cut-off agar Q1 menghasilkan daily snapshot dari state as-of yang stabil.
- **Keamanan & Compute:** Kredensial di AWS Secrets Manager, IAM least privilege, enkripsi KMS/TLS, private subnets/VPC endpoints. Gunakan on-demand untuk driver dan kapasitas minimum streaming; Spot hanya untuk batch yang toleran interruption.
- **Validasi Region (`ap-southeast-3`):** MSK, DMS, MWAA, dan Databricks tercantum pada dokumentasi region Jakarta [3–5]; SKU, kuota, versi, dan ketersediaan fitur per akun wajib diverifikasi sebelum provisioning.

#### Cost Model Transparan (Estimasi Steady-State Tahun ke-5, 720 jam/bln)

> *Catatan:* Tarif di bawah adalah **planning assumptions** untuk pemodelan kapasitas (bukan quotation final AWS Jakarta). Dimensi billing mengikuti dokumentasi resmi AWS & Databricks [11–13]; harga aktual, diskon, SKU, dan biaya transfer jaringan wajib diekspor dari AWS/Databricks Pricing Calculator sebelum approval [18].

| Komponen | Rumus Biaya (Asumsi Unit Rate) | Estimasi (USD/bln) |
| :--- | :--- | ---: |
| **Amazon MSK** | `3 x 720 h x USD 1,10/h + 39.936 GiB x USD 0,12/GiB-bln + USD 600` I/O & network | 7.768,32 |
| **Amazon S3** | `29.440 GB x USD 0,030 + 227.080 GB x USD 0,018 + 493.040 GB x USD 0,003 + USD 800` request/restore | 7.249,76 |
| **DMS + Airbyte** | Allowance: DMS `USD 700` + ECS/Airbyte `USD 500` (replication instance & task-hours) | 1.200,00 |
| **Databricks ELT + Stream** | `450 DBU/hari x 30 x USD 0,25 + 6.750 node-hours x USD 0,65 + USD 1.200` EBS/extra (2 DBU/node-h) | 8.962,50 |
| **Databricks ML** | `6.000 DBU x USD 0,25 + 3.000 node-hours x USD 0,65 + USD 300` overhead | 3.750,00 |
| **RDS + SQL Serving** | `2 instance-eq x 720 h x USD 2/h + 4.000 GB x USD 0,15 + USD 700` I/O/backup + `USD 2.000` SQL | 6.180,00 |
| **Orchestration & Gov.** | MWAA `USD 900` + DataHub ECS/DB `USD 1.300` + network/security/logging `USD 1.300` | 3.500,00 |
| **TOTAL BASE** | **Buffer USD 11.389,42 (22,8%) terhadap batas USD 50.000/bulan** | **38.610,58** |

*Catatan pemodelan:* Contoh compute `8 node x 24 jam x 2 DBU + 11 node x 3 jam x 2 DBU = 450 DBU/hari` (classic compute: VM & DBU dihitung terpisah). Belum mencakup pajak, AWS Support Plan, dan DR lintas region.

#### Sensitivity Analysis & Keputusan Anggaran (Go / No-Go)

| Skenario | Estimasi (USD/bln) | Status terhadap Batas USD 50.000 |
| :--- | ---: | :--- |
| Base (kompresi 4:1, asumsi tarif di atas) | 38.610,58 | Sisa 11.389,42 |
| Kompresi 2:1 (storage Hot 48,88 TB, Warm 444,16 TB, Cold 966,08 TB; +USD 5.909,76) | 44.520,34 | Sisa 5.479,66 |
| Base + 30% biaya ELT/streaming (+USD 2.688,75) | 41.299,33 | Sisa 8.700,67 |
| Stress gabungan: 2:1 + 30% ELT + 20% seluruh subtotal | 56.650,91 | **Melebihi 6.650,91** |

**Checklist Go / No-Go Sebelum Produksi:**
1. Ambil sampel 7–14 hari: ukuran event aktual, rasio kompresi Kafka/Parquet, rasio dedup, dan retensi per domain.
2. Load test MSK + Spark (peak 50K/s + broker failover) serta benchmark RDS query plan, JDBC throughput, refresh Q2 (`< 15 menit` target), dan dashboard p95 (`< 5 detik`).
3. Masukkan SKU region Jakarta, EC2/DBU, RDS Multi-AZ, S3 requests, inter-AZ traffic, dan KMS ke AWS/Databricks Pricing Calculator untuk quotation final.
4. Aktifkan AWS Budgets alert (70% / 85% / 95%), cost tags per workload, dan autoscaling cap. Bila skenario stress melampaui budget: right-size cluster, optimalkan retensi/kompresi dengan persetujuan DGQA, atau konsolidasikan Gold regulatory ke Delta tanpa mengurangi kontrol audit.

---

### 3h. Real-Time Clickstream (50.000 evt/s), Stream-Static Join & Tiering Storage

#### Capacity Planning Streaming
Asumsi perencanaan: rata-rata `15.000 event/s`, peak `50.000 event/s` (dari skenario), ukuran payload `1 KB = 1.000 bytes`, `RF = 3`, retensi Kafka `7 hari`.

| Perhitungan | Hasil |
| :--- | :--- |
| Average ingress (`15.000 x 1.000`) | `15 MB/s` |
| Peak ingress (`50.000 x 1.000`) | `50 MB/s` |
| Peak per partisi (`48 partitions`) | `1.042 event/s/partition` (`1,04 MB/s` jika merata) |
| Micro-batch 30 detik pada peak | `1,5 juta event` (`1,5 GB` payload) |
| Daily raw (`15 MB/s x 86.400`) | `1,296 TB/hari` (`1,296 miliar event`) |
| Akumulasi 30 hari / 365 hari / 5 tahun | `38,88 TB` / `473,04 TB` / `2.365,20 TB` (raw) |
| Kafka 7 hari x RF=3 (tanpa kompresi) | `27,216 TB` total (`9,072 TB/broker` pada 3 broker) |
| Provisioned 3 broker x 13 TiB (`13.312 GiB`) | `39.936 GiB = 42,88 TB` (utilisasi payload ~63,5%, di bawah batas 16.384 GiB/broker [6]) |

- **Usulan awal & uji penerimaan:** `3 broker kafka.m5.2xlarge` (Multi-AZ), 48 partisi, `RF=3`, `min.insync.replicas=2`, producer `acks=all`. Wajib divalidasi via load test steady 15K/s + peak 50K/s minimal 60 menit + simulasi 1 broker outage [7]. Target: p95 end-to-end `<= 120 s`, batch processing `< 30 s`, consumer lag stabil, zero lost committed events, zero duplicate business key. Jika utilisasi disk berkelanjutan `> 70%`, tambah broker/partisi atau aktifkan kompresi producer.

#### Stream-Static Join (Grain-Safe) & Deterministik Replay

```text
[Amazon MSK]              [Bronze Delta]           [Spark Structured Streaming]         [Silver / Gold]
Avro / 48 partitions  --> Raw replay           --> DQ / dedup (10m watermark)       --> Enriched events
Key: customer_id          S3 checkpoint            Late/invalid -> Quarantine           Session & engagement
                                                              ^
                                                              | (versioned lookup: available_at <= event_timestamp)
                                                   [silver.customer_balance_daily]
                                                   Unique (customer_id, snapshot_date)
```

1. **Pipeline & State Management:** Avro + Schema Registry dengan key `customer_id`. Raw Bronze menyimpan `topic/partition/offset`, `event_id`, `event_timestamp`, ingestion time, dan schema version. Di Silver: validasi skema, watermark awal 10 menit, `dropDuplicates(["event_id"])` dalam horizon state; event invalid/terlambat dialihkan ke quarantine/reprocessing dari Bronze.
2. **Menjaga Grain & Point-in-Time Correctness:** Tabel Q1 `silver.account_snapshots` bergrain `(account_id, snapshot_date)`, sehingga **tidak boleh** di-join langsung ke clickstream hanya dengan `customer_id` (1 nasabah memiliki banyak rekening -> duplikasi event). Dibentuk lookup teragregasi `silver.customer_balance_daily` dengan key unik `(customer_id, snapshot_date)`, `SUM(balance)`, `account_count`, `available_at`, dan `source_version`. Setiap event di-left-join ke tepat satu snapshot terakhir yang sudah tersedia saat event time (`available_at <= event_timestamp`), disertai flag `missing_lookup`.
3. **Replay Deterministik:** Checkpoint Spark melacak offset stream, tetapi tabel lookup mutable dapat mengubah hasil saat replay [8]. Sebelum write tiap batch, simpan manifest berisi offset range, `lookup_version`/cut-off, dan `batch_id`; gunakan versi lookup yang sama saat retry/replay, dengan `MERGE` idempotent berdasarkan `event_id`. (Implementasi lokal saat ini membuktikan pola batch join pada [`pipelines/gold/customer_engagement_metrics.py`](../pipelines/gold/customer_engagement_metrics.py); desain versioned lookup & streaming 50K/s divalidasi pada PoC produksi.)

#### Strategi Storage Hot / Warm / Cold & Archival Workflow
Asumsi desain: raw Bronze dan enriched Silver disimpan 365 hari online; raw Bronze diarsipkan 4 tahun tambahan (total 5 tahun), asumsi kompresi `4:1`.

| Tier | Kebijakan & Volume Steady-State (Kompresi 4:1) |
| :--- | :--- |
| **Hot (0–30 hari)** | S3 Standard, Delta aktif. `2 x 1,296 TB x 30 / 4 = 19,44 TB` + `10 TB` allowance = **29,44 TB**. |
| **Warm (31–365 hari)** | S3 Standard-IA (atau Intelligent-Tiering tanpa async archive tier untuk tabel aktif). `2 x 1,296 x 335 / 4 = 217,08 TB` + `10 TB` = **227,08 TB**. |
| **Cold (tahun 2–5)** | Dedicated archive raw Bronze Parquet + manifest. `1,296 x 365 x 4 / 4 = 473,04 TB` + `20 TB` = **493,04 TB**. |
| **Total Fisik Model** | **749,56 TB** (termasuk allowance 40 TB; tidak termasuk storage Kafka). |

- **Archival Workflow:** Export partisi raw melewati masa retensi ke dedicated archive prefix/bucket bersama manifest, skema, checksum, dan row count -> validasi restore -> hapus partisi dari Delta aktif melalui transaksi + `VACUUM` sesuai retensi & legal hold (hindari memindahkan file yang masih direferensikan Delta log langsung ke Deep Archive tanpa archival support [9]). Terapkan `OPTIMIZE` compaction target 128–256 MB.
- **Pemulihan Audit (AWS Glacier Retrieval [10]):**
  - *Glacier Instant Retrieval:* akses GET langsung dalam milidetik.
  - *Glacier Flexible Retrieval:* Expedited 1–5 menit, Standard 3–5 jam, Bulk 5–12 jam.
  - *Glacier Deep Archive:* Standard 12 jam, Bulk 48 jam (tanpa Expedited). Data hasil restore disalin ke temporary prefix terkontrol, diverifikasi manifest-nya, lalu dihapus otomatis sesuai TTL.

---

### 3i. Column-Level Lineage & Auditability (Mandat OJK 6 Bulan)

```text
[Oracle: ACCOUNTS.BALANCE] --> [Bronze Delta: accounts.balance] --> [Silver Delta: account_snapshots.balance]
                                                                                     |
[BI Metric: Total Customer Balance] <-- [PG Gold: SUM(balance) -> total_balance] <-- [PG Silver: account_snapshots.balance]
                                                                                     |
                                         +-------------------------------------------+
                                         v
                              [DataHub Catalog & Audit Evidence]
```

#### Instrumentasi End-to-End (5 Titik Integrasi)

| Titik Integrasi | Bukti & Metadata yang Ditangkap |
| :--- | :--- |
| **Oracle -> DMS -> Bronze** | Source column mapping, source SCN/sequence, target URI, schema version, DMS task ID. Pemetaan landing -> Bronze dicatat oleh Spark lineage. |
| **Q1 Spark -> Silver -> PG** | `OpenLineageSparkListener` di [`pipelines/common/spark_utils.py`](../pipelines/common/spark_utils.py) mengirim `columnLineage` facet, `run_id`, Delta version, `snapshot_date`, dan status DQ ke endpoint DataHub [16]. Jalur JDBC publish mencatat mapping eksplisit staging -> target, commit ID, dan row counts. |
| **dbt / SQL -> Gold** | `manifest.json` + `catalog.json` / `run_results.json` serta compiled SQL untuk SQL parsing column-level (menguji `SUM(balance)` & filter month-end), karena `manifest.json` saja tidak menjamin column-level lineage otomatis [17]. |
| **BI -> Dashboard** | Metadata connector BI memetakan semantic metric dan filter ke kolom Gold beserta dataset/report ID dan versinya. |
| **Unity Catalog / DataHub** | Unity Catalog menangkap lineage query internal Databricks [14]; external lineage API/connector menyatukan sistem non-Databricks di DataHub sebagai katalog audit terpusat (enforcement akses tetap di masing-masing engine) [15]. |

#### Keamanan & Rencana Implementasi 6 Bulan (Mandat OJK)
- **Kontrol Akses:** Unity Catalog privilege + row filter & column masks (PII NIK/phone), S3 bucket policies & IAM anti-bypass, PostgreSQL roles/grants & curated views, enkripsi KMS/TLS, serta audit log CloudTrail/CloudWatch.
- **Roadmap 6 Bulan:**
  - *Bulan 1:* Inventaris seluruh customer-facing metrics & definisi bisnis bersama DGQA/BI.
  - *Bulan 2:* Instrumentasi metadata source & AWS DMS CDC.
  - *Bulan 3:* Aktivasi penuh OpenLineage pada pipeline Q1 (`account_snapshots` & Silver) + JDBC publish mapping.
  - *Bulan 4:* SQL column-level parsing untuk Gold (dbt/PostgreSQL) & integrasi BI connector.
  - *Bulan 5:* Coverage test lineage, access review, dan uji replay/audit restore.
  - *Bulan 6:* Paket audit evidence, gap register, dan sign-off DGQA (target 100% cakupan metrik terdaftar).

---

## Referensi Teknis

1. AWS DMS — Using Amazon S3 as a target (https://docs.aws.amazon.com/dms/latest/userguide/CHAP_Target.S3.html)
2. AWS DMS — Using an Oracle database as a source / standby CDC (https://docs.aws.amazon.com/dms/latest/userguide/CHAP_Source.Oracle.html)
3. AWS — Amazon MWAA supported Airflow versions & regional endpoints (https://docs.aws.amazon.com/mwaa/latest/userguide/airflow-versions.html)
4. AWS — Regional Services List (`ap-southeast-3` Jakarta) (https://aws.amazon.com/about-aws/global-infrastructure/regional-product-services/)
5. Databricks — AWS Regions & feature availability (https://docs.databricks.com/aws/en/resources/supported-regions)
6. AWS — Amazon MSK quotas & broker storage limits (https://docs.aws.amazon.com/msk/latest/developerguide/limits.html)
7. AWS — Right-sizing Amazon MSK clusters (https://docs.aws.amazon.com/msk/latest/developerguide/bestpractices.html)
8. Databricks — Stream-static joins in Structured Streaming (https://docs.databricks.com/aws/en/structured-streaming/stream-static-joins)
9. Databricks — Delta Lake archival & S3 Glacier support (https://docs.databricks.com/aws/en/delta/archival)
10. AWS — Amazon S3 Glacier retrieval options & restore times (https://docs.aws.amazon.com/AmazonS3/latest/userguide/restoring-objects-retrieval-options.html)
11. AWS — Amazon MSK pricing (https://aws.amazon.com/msk/pricing/)
12. AWS — Amazon S3 pricing (https://aws.amazon.com/s3/pricing/)
13. Databricks — Pricing & DBU billing dimensions (https://www.databricks.com/product/pricing)
14. Databricks — Capture & view data lineage using Unity Catalog (https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage)
15. Databricks — External lineage & DataHub integration (https://docs.databricks.com/aws/en/data-governance/unity-catalog/external-lineage)
16. OpenLineage — Spark integration & column-level lineage facet (https://openlineage.io/docs/integrations/spark/)
17. dbt — Manifest artifact specification (https://docs.getdbt.com/reference/artifacts/manifest-json)
18. AWS Pricing Calculator — Regional quotation (https://calculator.aws/)
