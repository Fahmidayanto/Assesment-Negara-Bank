# Flow Diagram — Arsitektur Existing Lokal (NegaraBank Docker Sandbox)

> Dokumen ini berisi spesifikasi flow diagram untuk stack runnable lokal di `D:\Learning-session\mini-project\INSIGNIA` (siap di-render atau di-generate ke PNG/SVG menggunakan Mermaid Live Editor, GitHub, Draw.io, atau Eraser).

---

## 1. End-to-End Data & Container Flow (Lokal)

### 1.1 Diagram Mermaid (Siap Copy-Paste ke Generator)

```mermaid
flowchart LR
    subgraph SRC["0. Source Data (Read-Only Mount)"]
        CSV["7 File CSV Resmi\nSource/negarabank/negarabank_dataset\n(~248 MB)"]
    end

    subgraph ORCH["1. Orchestration (Apache Airflow 3.4.0 | UI :8085)"]
        AF_UI["insignia-airflow-webserver\n+ scheduler + dag-processor"]
        AF_WRK["insignia-airflow-worker\n(CeleryExecutor + docker.sock)"]
        DAG1["DAG 1: negarabank_bronze_ingestion\nCron 00:30 WIB | 7 tasks"]
        DAG2["DAG 2: negarabank_silver_transformation\nSchedule: BRONZE_READY_ASSET"]
        DAG3["DAG 3: negarabank_gold_reporting\nSchedule: SILVER_READY_ASSET"]
        AF_UI --> AF_WRK
        AF_WRK --> DAG1
        DAG1 -. "outlets: s3://negarabank-bronze/ready" .-> DAG2
        DAG2 -. "outlets: s3://negarabank-silver/ready" .-> DAG3
    end

    subgraph SPARK["2. Spark 3.5.3 Standalone Cluster (negarabank_net)"]
        DRV["Ephemeral Driver Container\n(DockerOperator | auto_remove)"]
        SM["insignia-spark-master\nspark://spark-master:7077 | UI :8083"]
        SW["insignia-spark-worker\n2 Cores, 2 GB RAM | UI :8081"]
        UTILS["pipelines/common/spark_utils.py\n(AQE, S3A, Dynamic Overwrite, OpenLineage)"]
        DRV --> SM
        SM --> SW
        UTILS -. "dipakai 11 script" .-> DRV
    end

    subgraph MINIO["3. Data Lake — MinIO S3 (insignia-minio | :9000 / :9001)"]
        BRZ["Bucket: negarabank-bronze\n7 tabel Raw Parquet + audit cols"]
        SLV["Bucket: negarabank-silver\n7 tabel Validated + OJK PII Mask"]
        GLD_S3["Bucket: negarabank-gold\napp_session_analytics &\ncustomer_engagement_metrics"]
    end

    subgraph PG["4. Serving DWH — PostgreSQL 16 (insignia-postgres | :5435)"]
        PG_SLV["Schema: silver.*\n(Selective Publish: customers,\ncredit_scores, transactions,\naccount_snapshots, merchant_locations)"]
        PG_GLD["Schema: gold.*\nmonthly_customer_health_scorecard\nfraud_detection_alerts\ncustomer_health_scorecard_incremental"]
        PG_SLV --> PG_GLD
    end

    DAG1 -- "DockerOperator (7 Bronze jobs)" --> DRV
    DAG2 -- "DockerOperator (7 Silver jobs)" --> DRV
    DAG3 -- "DockerOperator (Gold S3 + Publish PG)" --> DRV
    DAG3 -- "SQLExecuteQueryOperator\n(negarabank_postgres)" --> PG_GLD

    CSV --> SW
    SW -- "Tahap 1: Bronze" --> BRZ
    BRZ -- "Tahap 2: Silver + DQ Gate" --> SW
    SW -- "Write Silver" --> SLV
    SLV -- "Path A: Clickstream Gold (Q3h)" --> GLD_S3
    SLV -- "Path B: Selective Publish (JDBC)" --> PG_SLV
```

---

### 1.2 Flow Alur Data-Aware Scheduling (Airflow 3.4 Asset)

```mermaid
flowchart TD
    B_START["start_bronze_ingestion\n(Cron 00:30 WIB)"] --> B_TASKS["7 Parallel Bronze Tasks\n(DockerOperator -> spark-master)"]
    B_TASKS --> B_END["end_bronze_ingestion\noutlets: BRONZE_READY_ASSET"]

    B_END == "Asset Trigger\ns3://negarabank-bronze/ready" ==> S_START["resolve_business_date"]

    S_START --> S_SNAP["silver_account_snapshots\nDQ dan tulis partisi ke MinIO"]
    S_START --> S_OTHER["6 job Silver lainnya\ntransactions, customers, credit_scores,\napp_events, support_tickets, acquisition_channels"]

    S_SNAP --> S_READY["mark_snapshot_ready"]
    S_READY --> ML["trigger_credit_scoring_ml\nIntake membaca MinIO"]
    S_READY --> S_END["end_silver_elt\noutlets: SILVER_READY_ASSET"]
    S_OTHER --> S_END

    S_END == "Asset Trigger\ns3://negarabank-silver/ready" ==> G_START["resolve_business_date"]

    G_START --> G_A["Path A: Gold MinIO Lakehouse\napp_session_analytics &\ncustomer_engagement_metrics"]
    G_START --> G_B1["Path B1: Publish Silver -> PG\naccount_snapshots per tanggal,\ncustomers, credit_scores, transactions"]
    G_B1 --> G_B2["build_silver_merchant_locations"]
    G_B2 --> G_B3["Path B2: SQLExecuteQueryOperator\nrefresh_gold_health_incremental &\nrefresh_gold_fraud_alerts"]

    G_A --> G_END["end_gold_reporting"]
    G_B3 --> G_END
```

---

## 2. Visual Teks Terstruktur (Ringkasan Port & Container Lokal)

```text
+------------------------------------------------------------------------------+
|                  DOCKER BRIDGE NETWORK: negarabank_net                       |
+------------------------------------------------------------------------------+
|  [Airflow 3.4.0]          [Spark 3.5.3 Cluster]        [Storage & Serving]   |
|  - webserver (:8085)  --> - ephemeral driver       --> - minio (:9000/:9001) |
|  - scheduler              - spark-master (:7077)       - postgres (:5435)    |
|  - dag-processor            Web UI (:8083)                                   |
|  - worker (docker.sock)   - spark-worker (2c/2g)                             |
|  - triggerer                Web UI (:8081)                                   |
+------------------------------------------------------------------------------+
```

## 3. Daftar Node & Peran (Untuk Referensi Manual di Draw.io / Excalidraw)

| Layer | Node / Container | Port Lokal | Peran Utama |
| :--- | :--- | :--- | :--- |
| Orchestration | `insignia-airflow-webserver` | `127.0.0.1:8085` | Airflow 3.4 UI & Execution API |
| Orchestration | `insignia-airflow-worker` | Internal | Eksekusi `DockerOperator` & `SQLExecuteQueryOperator` |
| Compute | `insignia-spark-master` | `7077` / UI `8083` | Koordinator Spark Standalone Cluster |
| Compute | `insignia-spark-worker` | UI `8081` | Eksekusi executor PySpark (2 cores, 2g RAM) |
| Lake Storage | `insignia-minio` | API `9000` / UI `9001` | Object Storage S3-compatible (Bronze, Silver, Gold) |
| Serving DWH | `insignia-postgres` | `127.0.0.1:5435` | Selective `silver.*` & Regulatory `gold.*` (Soal 2) |
