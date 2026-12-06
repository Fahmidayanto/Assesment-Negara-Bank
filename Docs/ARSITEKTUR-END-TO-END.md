# Arsitektur End-to-End — NegaraBank Hybrid Medallion Lakehouse (INSIGNIA DE Level 2)

> Dokumen ini merangkum arsitektur **Hybrid Medallion Lakehouse** yang telah diimplementasikan dan diverifikasi live pada sandbox Docker lokal, beserta pemetaannya 1-to-1 ke **Arsitektur Produksi AWS** (menjawab Soal 3g, 3h, 3i dalam batas anggaran <= USD 50.000/bulan).

---

## 1. Diagram Arsitektur Runnable Lokal (Hybrid Medallion 1-Arah)

```text
========================================================================================================
                         NEGARABANK DATA PLATFORM — LOCAL DOCKER SANDBOX
                              Network: negarabank_net (bridge)
========================================================================================================

[0. SOURCE DATA (Read-Only Mount: /opt/data/source)]
    Source/negarabank/negarabank_dataset/*.csv (7 file resmi, ~248 MB, Agt 2025 - Feb 2026)
                                           |
                                           |  Tahap 1 — Bronze (7 script per tabel + _common.py)
                                           |  pipelines/bronze/{customers,accounts,transactions,
                                           |    credit_scores,app_events,support_tickets,acquisition_channels}.py
                                           v
+------------------------------------------------------------------------------------------------------+
| [1. DATA LAKE STORAGE — MinIO S3 (`insignia-minio` | API 127.0.0.1:9000 | UI 127.0.0.1:9001)]        |
|                                                                                                      |
|   Bucket BRONZE: s3a://negarabank-bronze/  (Raw as-is Snappy Parquet + audit metadata)               |
|     - customers, accounts, credit_scores, support_tickets, acquisition_channels                      |
|     - transactions (partisi txn_day), app_events (partisi event_day)                                 |
|                                          |                                                           |
|                                          |  Tahap 2 — Silver (7 script modular, DQ + OJK PII Mask)   |
|                                          |  pipelines/silver/{account_snapshots,customers,           |
|                                          |    transactions,credit_scores,app_events,                 |
|                                          |    support_tickets,acquisition_channels}.py               |
|                                          v                                                           |
|   Bucket SILVER: s3a://negarabank-silver/  (Authoritative validated datasets, dynamic overwrite)     |
|     - account_snapshots/snapshot_date=YYYY-MM-DD/  (Soal 1b -> dibaca ML Credit Scoring <= 30m)      |
|     - customers/ (NIK & phone ter-mask OJK), credit_scores/ (cek lompatan > 100 poin OJK)            |
|     - transactions/txn_day=YYYY-MM-DD/ (dedup + amount_abs + is_completed)                           |
|     - app_events/event_day=YYYY-MM-DD/, support_tickets/, acquisition_channels/                      |
|                                          |                                                           |
|            +-----------------------------+-----------------------------+                             |
|            | Jalur A: Gold Lakehouse (Q3h)                             | Jalur B: Selective Publish  |
|            | pipelines/gold/app_session_analytics.py                   | (Hanya subset Q2 -> PG)     |
|            | pipelines/gold/customer_engagement_metrics.py             | publish_silver_to_postgres  |
|            v                                                           v                             |
|   Bucket GOLD: s3a://negarabank-gold/                       [2. SERVING DWH — PostgreSQL 16]         |
|     - app_session_analytics/ (partisi event_day)               `insignia-postgres` (127.0.0.1:5435)  |
|     - customer_engagement_metrics/ (join Q3h + Q1)             - Schema silver.* (Selective Replica) |
|       (Big Data Clickstream Analytics)                           account_snapshots (month-end only), |
|                                                                  customers, credit_scores,           |
|                                                                  transactions, merchant_locations    |
|                                                                - Schema gold.* (Soal 2d, 2e, 2f)     |
|                                                                  * monthly_customer_health_scorecard |
|                                                                  * fraud_detection_alerts            |
|                                                                  * customer_health_scorecard_inc.    |
+------------------------------------------------------------------------------------------------------+

+------------------------------------------------------------------------------------------------------+
| [3. ORCHESTRATION — Apache Airflow 3.4.0 (`--profile airflow` | UI 127.0.0.1:8085 | FabAuthManager)] |
|   CeleryExecutor (8 container: airflow-postgres, airflow-redis, airflow-init, airflow-webserver,     |
|   airflow-scheduler, airflow-dag-processor, airflow-worker, airflow-triggerer)                       |
|   - DAG 1: `negarabank_bronze_ingestion`      (7 tabel Bronze paralel)                               |
|   - DAG 2: `negarabank_silver_transformation` (7 tabel Silver paralel -> DQ Gate -> ML <= 30m)       |
|   - DAG 3: `negarabank_gold_reporting`        (Hybrid paralel: Jalur A Gold MinIO + Jalur B Gold PG) |
+------------------------------------------------------------------------------------------------------+
```

---

## 2. Pemetaan 1-to-1: Sandbox Lokal vs Produksi AWS (Soal 3g)

| Layer | Sandbox Lokal (Docker — 0 MB Base Download) | Produksi NegaraBank (AWS `ap-southeast-3`, <= USD 50.000/bln) |
| :--- | :--- | :--- |
| **Source Ingestion** | 7 CSV resmi (`Source/negarabank/`) | Oracle Read Replica via AWS DMS (CDC), Amazon MSK (Kafka 50K evt/s), Airbyte (Zendesk/Braze/Ads) |
| **Data Lake (Bronze/Silver/Gold)** | MinIO (`pgsty/silo:latest`) via `s3a://` + Snappy Parquet | Amazon S3 + **Delta Lake** (ACID, native time-travel OJK, Hot/Warm/Cold lifecycle) |
| **Batch & Stream Compute** | PySpark 3.5.3 (`negarabank-spark:3.5.3-py311`, `local[*]`) | Databricks Jobs (Spot Workers) & Spark Structured Streaming |
| **Gold Regulatory Mart** | PostgreSQL 16 (`postgres:16-alpine`, port `5435`) | Amazon RDS PostgreSQL / Redshift / Databricks SQL + dbt Incremental Models |
| **Orchestration** | Apache Airflow 3.4.0 CeleryExecutor (port `8085`) | Amazon MWAA (Airflow) / Databricks Workflows |
| **Governance & Lineage** | OpenLineage Spark listener hook + kolom audit `_run_id`, `_processed_at` | Databricks Unity Catalog (RBAC + PII Masking) + OpenLineage / DataHub |

---

## 3. Estimasi Anggaran Produksi AWS (Target <= USD 50.000/bulan — Soal 3g)

| Komponen | Spesifikasi Ringkas | Estimasi / Bulan |
| :--- | :--- | ---: |
| **Amazon MSK (Kafka)** | 3 broker `kafka.m5.2xlarge` Multi-AZ + 10 TB EBS (50.000 evt/s peak) | USD 4.200 |
| **AWS DMS + Airbyte ECS** | 1x `dms.r5.large` Multi-AZ (Oracle CDC) + 2 task Fargate (Zendesk/Braze/Ads) | USD 800 |
| **Amazon S3 + Lifecycle** | ~80 TB aktif (Hot/Warm) + ~150 TB Glacier (retensi audit OJK 5 tahun) | USD 2.500 |
| **Databricks Compute (ELT + Stream)** | Streaming autoscaling + nightly Spot jobs (Bronze/Silver/Gold Lakehouse) | USD 16.500 |
| **Databricks ML Credit Scoring** | Scheduled scoring jobs (SLA <= 30m pasca Silver) + retraining | USD 5.500 |
| **Serving SQL / Regulatory Mart** | Databricks SQL Serverless / RDS PostgreSQL + dbt incremental | USD 6.000 |
| **Orchestration, Governance & Sec** | MWAA, DataHub ECS, Secrets Manager, KMS, CloudWatch, VPC | USD 3.500 |
| **TOTAL ESTIMASI** | **Buffer 22% (USD 11.000/bulan) di bawah batas USD 50.000/bulan** | **USD 39.000 / bulan** |

---

## 4. Real-Time Clickstream 50.000 evt/s & Column-Level Lineage (Soal 3h & 3i)

1. **Real-Time Ingestion (3h):** Amazon MSK 48 partisi (key=`customer_id`, format Avro + Schema Registry) -> Spark Structured Streaming micro-batch 30 detik (`withWatermark("event_timestamp", "10 minutes")`, dedup `event_id`) -> stream-static join dengan `silver.account_snapshots` dari Soal 1 (terbukti di [customer_engagement_metrics.py](file:///D:/Learning-session/mini-project/INSIGNIA/pipelines/gold/customer_engagement_metrics.py)).
2. **Tiering Storage Hot / Warm / Cold (3h):**
   - **Hot (0 - 30 hari):** S3 Standard Delta Lake (file compacted 128-256 MB, Liquid Clustering `event_date, customer_id`).
   - **Warm (31 - 365 hari):** S3 Intelligent-Tiering / Standard-IA (kompresi ZSTD).
   - **Cold (> 1 - 5 tahun, retensi OJK):** S3 Glacier Instant Retrieval / Deep Archive (hemat > 80% biaya storage).
3. **Column-Level Lineage (3i):** Diintegrasikan langsung pada `SparkSession` di [account_snapshots.py](file:///D:/Learning-session/mini-project/INSIGNIA/pipelines/silver/account_snapshots.py) lewat `OPENLINEAGE_ENABLED=true` (`OpenLineageSparkListener`), digabungkan dengan Unity Catalog + dbt `manifest.json` + konektor DMS & BI untuk melacak setiap kolom dari `Oracle -> Bronze -> Silver -> Gold -> BI Dashboard`.

---

## 5. Struktur Direktori Proyek (Standar Global)

```text
INSIGNIA/
├── .env.example & .gitignore                    # Template konfigurasi aman (zero hardcoded secrets)
├── docker-compose.yml                           # Stack lokal: minio, minio-init, postgres, spark, airflow (profile)
├── README.md                                    # Peta 9 sub-tugas & runbook serial
├── Docs/
│   ├── DE-Level-2-Technical-Test.pdf            # Soal asli (EN)
│   ├── Insignia-DE-Level-2-Bahasa-Indonesia.pdf # Terjemahan (ID)
│   ├── RINGKASAN-ASESMEN-DE-LEVEL-2.md          # Checklist progres 9/9 sub-tugas
│   ├── ARSITEKTUR-END-TO-END.md                 # Dokumen ini
│   ├── NegaraBank-Hybrid-Medallion-Architecture.md # Keputusan desain Hybrid Medallion
│   ├── SOAL-1A-PIPELINE-AUDIT.md                # Jawaban Soal 1a (8 masalah + solusi)
│   └── SOAL-2F-OPTIMIZATION-STRATEGY.md         # Jawaban Soal 2f (perbandingan strategi optimasi)
├── Source/negarabank/negarabank_dataset/        # 7 CSV resmi (mounted read-only)
├── infra/
│   ├── postgres/01_init_schemas.sql             # DDL inisialisasi schema & tabel
│   └── spark/                                   # Dockerfile, requirements.txt, spark-defaults.conf
├── pipelines/
│   ├── bronze/                                  # _common.py + 7 script per tabel
│   ├── silver/                                  # 7 script per tabel + publish_silver_to_postgres.py + tests/
│   └── gold/                                    # 2 script Gold MinIO (.py) + 3 script Gold PostgreSQL (.sql)
└── orchestration/
    └── dags/                                    # bronze_ingestion_dag.py, silver_transformation_dag.py, gold_reporting_dag.py
```

---

## 6. Prinsip Arsitektur yang Ditegakkan

1. **Murni Medallion 1-Arah (Zero Bypass):** Gold selalu membaca dari Silver yang sudah divalidasi (`silver.*`), tidak pernah bypass ke raw CSV/Bronze.
2. **Selective Publishing ke PostgreSQL:** Hanya dataset & periode yang dibutuhkan pelaporan OJK (month-end snapshots -> reduksi ~96,7% vs daily 365 hari; `app_events` & `support_tickets` tetap di Lakehouse MinIO).
3. **Idempotency & Auditability OJK:** Dynamic partition overwrite di MinIO, transaksi atomik / `ON CONFLICT DO UPDATE` di PostgreSQL, PII masking (`nik_masked`, `phone_masked`), dan audit metadata (`_run_id`, `_processed_at`).
4. **Zero Hardcoded Credentials:** Seluruh rahasia disuntikkan melalui `.env` / AWS Secrets Manager dengan pemeriksaan fail-fast.
