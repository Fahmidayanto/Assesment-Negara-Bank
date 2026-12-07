# INSIGNIA Data Engineer Level 2 — NegaraBank End-to-End Platform

> Implementasi runnable **Hybrid Medallion Architecture 1-Arah** (`Source CSV -> MinIO Bronze -> MinIO Silver -> PostgreSQL silver.* -> PostgreSQL gold.*` + **Spark 3.5.3 Standalone Cluster** + **Apache Airflow 3.4.0 Data-Aware Assets**) untuk seluruh 9 sub-tugas asesmen teknis INSIGNIA AWS Business Unit.

**Dokumen Submission Lengkap (1 File Gabungan):** [`Docs/SUBMISSION-REPORT-DE-LEVEL-2.md`](Docs/SUBMISSION-REPORT-DE-LEVEL-2.md)

![NegaraBank Hybrid Medallion Architecture](picture/NegaraBank%20Hybrid%20Medallion%20Architecture.png)

---

## 1. Peta Deliverable per Soal

| Soal | Sub-tugas | Deliverable | Status |
| :--- | :--- | :--- | :--- |
| **Soal 1a** | Audit minimal 6 masalah kode legacy | [`Docs/SOAL-1A-PIPELINE-AUDIT.md`](Docs/SOAL-1A-PIPELINE-AUDIT.md) (8 masalah + dampak + solusi) | Selesai |
| **Soal 1b** | Rewrite PySpark Silver incremental, partisi, DQ, idempotent | [`pipelines/silver/account_snapshots.py`](pipelines/silver/account_snapshots.py), [`pipelines/common/spark_utils.py`](pipelines/common/spark_utils.py), [`pipelines/silver/tests/test_account_snapshots.py`](pipelines/silver/tests/test_account_snapshots.py) (`pytest` 4/4 PASSED) | Terverifikasi Live |
| **Soal 1c** | Orkestrasi SLA <= 30m, retry 3x, alert engineer, data-aware Assets | [`orchestration/dags/bronze_ingestion_dag.py`](orchestration/dags/bronze_ingestion_dag.py), [`orchestration/dags/silver_transformation_dag.py`](orchestration/dags/silver_transformation_dag.py), [`orchestration/dags/gold_reporting_dag.py`](orchestration/dags/gold_reporting_dag.py), [`orchestration/dags/_spark_operator.py`](orchestration/dags/_spark_operator.py) | Terverifikasi Live |
| **Soal 2d** | Monthly Customer Health Scorecard (PostgreSQL) | [`pipelines/gold/monthly_customer_health_scorecard.sql`](pipelines/gold/monthly_customer_health_scorecard.sql) (`12.000` baris, `10.43 s`) | Terverifikasi Live |
| **Soal 2e** | Fraud Detection Alerts (1h RANGE, 3+ kota, > 3x 30d) | [`pipelines/gold/fraud_detection_alerts.sql`](pipelines/gold/fraud_detection_alerts.sql) (`84.164` alerts, `28.42 s`) | Terverifikasi Live |
| **Soal 2f** | Strategi Optimasi + Incremental Refresh DDL | [`pipelines/gold/incremental_refresh_strategy.sql`](pipelines/gold/incremental_refresh_strategy.sql) (`979.83 ms` = **10.6x lebih cepat**) + [`Docs/SOAL-2F-OPTIMIZATION-STRATEGY.md`](Docs/SOAL-2F-OPTIMIZATION-STRATEGY.md) | Terverifikasi Live |
| **Soal 3g-i** | Arsitektur End-to-End <= USD 50K/bln, Kafka 50K/s, Lineage | [`Docs/ARSITEKTUR-END-TO-END.md`](Docs/ARSITEKTUR-END-TO-END.md) + [`Docs/SUBMISSION-REPORT-DE-LEVEL-2.md`](Docs/SUBMISSION-REPORT-DE-LEVEL-2.md) | Selesai |

---

## 2. Panduan Menjalankan Stack Lokal (Docker Compose)

### 2.1 Siapkan Environment & Nyalakan Infrastruktur
1. Salin template konfigurasi dan isi `HOST_PROJECT_DIR` sesuai path absolut lokal:
```bash
cp .env.example .env
```
2. Letakkan dataset CSV resmi NegaraBank pada `Source/negarabank/negarabank_dataset/`.
3. Nyalakan Storage, DWH, dan Spark Standalone Cluster (`spark-master` + `spark-worker`):
```bash
docker compose up -d --wait postgres minio
docker compose up --no-deps minio-init
docker compose build spark-master
docker compose up -d spark-master spark-worker
```
4. Opsional — nyalakan **Apache Airflow 3.4.0** (CeleryExecutor + Data-Aware `Asset` Scheduling):
```bash
docker compose --profile airflow up -d
```

### 2.2 Jalankan Pipeline via Airflow UI (Rekomendasi)
1. Buka Airflow UI di `http://127.0.0.1:8085` (login sesuai `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` di `.env`).
2. Trigger `negarabank_bronze_ingestion`. Setelah selesai, `BRONZE_READY_ASSET` (`s3://negarabank-bronze/ready`) otomatis memicu `negarabank_silver_transformation`, lalu `SILVER_READY_ASSET` (`s3://negarabank-silver/ready`) otomatis memicu `negarabank_gold_reporting`.
   Credit Scoring memeriksa partisi MinIO setelah snapshot lolos DQ. DAG Gold memublikasikan partisi tanggal yang sama ke PostgreSQL sebelum refresh laporan SQL dan bisa mengulang publikasi secara terpisah.
3. Pantau eksekusi executor Spark secara real-time di Spark Master UI `http://127.0.0.1:8083`.

### 2.3 Jalankan Pipeline Secara Manual (CLI) & Unit Test
```bash
# 1. Tes snapshot PySpark dan CLI publisher
docker compose exec -T spark-master bash -c 'export PYTHONPATH="/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*-src.zip):/opt/workspace"; pytest -v pipelines/silver/tests/test_account_snapshots.py'

# 2. Contoh submit job ke Spark Standalone Cluster (Bronze -> Silver)
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/workspace/pipelines/bronze/customers.py
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/workspace/pipelines/silver/account_snapshots.py --snapshot-date 2026-02-28

# 3. Publish Silver -> PostgreSQL & Jalankan Gold SQL (Soal 2d, 2e, 2f)
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/workspace/pipelines/silver/publish_silver_to_postgres.py --table account_snapshots --snapshot-date 2026-02-28
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/workspace/pipelines/silver/publish_silver_to_postgres.py --table customers
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U negarabank_etl -d negarabank_dwh -f /dev/stdin < pipelines/gold/monthly_customer_health_scorecard.sql
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U negarabank_etl -d negarabank_dwh -f /dev/stdin < pipelines/gold/fraud_detection_alerts.sql
docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U negarabank_etl -d negarabank_dwh -f /dev/stdin < pipelines/gold/incremental_refresh_strategy.sql
docker compose exec -T postgres psql -U negarabank_etl -d negarabank_dwh -c "CALL gold.refresh_customer_health_incremental('2026-01-01');"

# 4. Gold Star Schema DWH (Kimball 4 Dimensi SCD2/SCD1 + 2 Fact — modular per tabel)
for f in pipelines/gold/star_schema/*.sql; do
  docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U negarabank_etl -d negarabank_dwh -f /dev/stdin < "$f"
done
docker compose exec -T postgres psql -U negarabank_etl -d negarabank_dwh -c "CALL gold.refresh_dwh_star_schema();"
```

---

## 3. Akses Layanan Lokal
- **Apache Airflow 3.4.0 UI:** `http://127.0.0.1:8085`
- **Spark Master Web UI:** `http://127.0.0.1:8083` (`spark://spark-master:7077`)
- **Spark Worker Web UI:** `http://127.0.0.1:8081`
- **MinIO Console:** `http://127.0.0.1:9001` (S3 API: `http://127.0.0.1:9000`)
- **PostgreSQL 16 (DWH):** `127.0.0.1:5435` (DB: `negarabank_dwh`)
