# Flow Diagram — Arsitektur Produksi AWS NegaraBank (Soal 3g, 3h, 3i)

> Dokumen ini berisi spesifikasi flow diagram untuk **Jawaban Soal 3** (AWS Region `ap-southeast-3` Jakarta, target anggaran <= USD 50.000/bulan, estimasi aktual **USD 39.000/bulan**, kepatuhan audit & lineage OJK dalam 6 bulan). Siap di-generate ke PNG/SVG via Mermaid Live Editor, Draw.io, atau Eraser.

---

## 1. Soal 3g — Arsitektur End-to-End AWS Data Platform

### 1.1 Diagram Mermaid (End-to-End Platform)

```mermaid
flowchart LR
    subgraph SRC["1. Data Sources"]
        ORA["Oracle Core Banking\nRead Replica\n(> 2M txns/day)"]
        APP["Mobile Banking App\nClickstream\n(50.000 events/sec peak)"]
        EXT["SaaS Sources\nZendesk (15K tickets/mo)\nBraze & Google Ads"]
    end

    subgraph ING["2. Ingestion Layer"]
        DMS["AWS DMS (Multi-AZ)\nCDC Streaming"]
        MSK["Amazon MSK (Kafka)\n3x kafka.m5.2xlarge\n48 Partitions + Schema Registry"]
        AIRB["Airbyte on AWS ECS Fargate\nScheduled Batch Connectors"]
    end

    subgraph LAKE["3. AWS S3 + Delta Lakehouse (Medallion)"]
        BRZ["Bronze Layer (S3)\nRaw Immutable Delta\nAudit cols: _ingested_at, _source"]
        SLV["Silver Layer (S3)\nValidated, Deduplicated\nOJK PII Masking (NIK & Phone)\naccount_snapshots (partitioned)"]
        GLD["Gold Layer (S3)\nClickstream Analytics &\nCross-Domain Engagement Marts"]
        BRZ --> SLV
        SLV --> GLD
    end

    subgraph COMP["4. Compute & Orchestration"]
        DBX["Databricks Jobs &\nSpark Structured Streaming\n(Spot Workers + Autoscaling)"]
        MWAA["Amazon MWAA (Airflow 3)\nData-Aware Asset Scheduling\nSLA <= 30m | Retry 3x"]
        DBT["dbt Incremental Models\nMonthly Partition Upsert"]
    end

    subgraph SERVE["5. Serving & Consumers"]
        SQL["Databricks SQL Serverless /\nAmazon RDS PostgreSQL\n(OJK Regulatory Marts)"]
        ML["Databricks ML\nCredit Scoring Pipeline\n(Triggered <= 30m post-Silver)"]
        BI["BI Dashboards &\nOJK Regulatory Reports"]
    end

    subgraph GOV["6. Governance, Security & Lineage (OJK 6-Month Mandate)"]
        UC["Databricks Unity Catalog\nRBAC + Column PII Masking"]
        DH["DataHub + OpenLineage\nColumn-Level Lineage"]
        SEC["AWS Secrets Manager + KMS\nVPC PrivateLink + CloudWatch"]
    end

    ORA --> DMS --> BRZ
    APP --> MSK --> DBX
    EXT --> AIRB --> BRZ

    MWAA --> DBX
    MWAA --> DBT
    DBX --> BRZ
    DBX --> SLV
    DBX --> GLD
    SLV --> DBT --> SQL
    SLV -- "Event Trigger <= 30m" --> ML
    SQL --> BI
    GLD --> BI

    DBX -. "OpenLineage Events" .-> DH
    DBT -. "manifest.json" .-> DH
    SLV -. "Access Control" .-> UC
    UC -. "Metadata Sync" .-> DH
```

---

## 2. Soal 3h — Real-Time Clickstream (50.000 evt/s) & Hot/Warm/Cold Tiering

```mermaid
flowchart LR
    MOBILE["Mobile App\n50.000 evt/s Peak\n(Avro + Schema Registry)"] --> KAFKA["Amazon MSK\n48 Partitions\nKey: customer_id"]
    KAFKA --> STREAM["Spark Structured Streaming\nMicro-batch 30s\nWatermark: 10 min\nDedup: event_id"]

    SNAP["Silver Batch Table (Soal 1)\nsilver.account_snapshots\n(Static Lookup)"] --> JOIN["Stream-Static Join\nClickstream + Account Balance"]
    STREAM --> JOIN

    JOIN --> HOT["HOT Tier (0 - 30 hari)\nS3 Standard Delta Lake\nCompacted 128-256 MB\nLiquid Clustering"]
    HOT -- "Lifecycle Policy > 30 hari" --> WARM["WARM Tier (31 - 365 hari)\nS3 Intelligent-Tiering /\nStandard-IA (ZSTD)"]
    WARM -- "Lifecycle Policy > 1 tahun" --> COLD["COLD Tier (1 - 5 tahun)\nS3 Glacier Instant / Deep Archive\n(Retensi Audit OJK, hemat > 80%)"]
```

---

## 3. Soal 3i — End-to-End Column-Level Lineage (OJK Auditability)

```mermaid
flowchart LR
    S_ORA["Oracle Core\naccounts.balance\ntransactions.amount"] -- "AWS DMS Metadata" --> L_BRZ["Bronze Delta\nbronze.accounts\nbronze.transactions"]
    L_BRZ -- "OpenLineageSparkListener\n(pipelines/common/spark_utils.py)" --> L_SLV["Silver Delta\nsilver.account_snapshots\n(closing_balance, dq_ojk_compliant)"]
    L_SLV -- "dbt manifest.json +\nUnity Catalog Lineage" --> L_GLD["Gold Regulatory Mart\nmonthly_customer_health_scorecard\nfraud_detection_alerts"]
    L_GLD -- "BI Connector Metadata" --> L_BI["BI Dashboard &\nLaporan Bulanan OJK"]

    L_BRZ -. "Emit Lineage" .-> HUB["DataHub Catalog\n(Tim DGQA Audit Portal)"]
    L_SLV -. "Emit Lineage" .-> HUB
    L_GLD -. "Emit Lineage" .-> HUB
    L_BI -. "Emit Lineage" .-> HUB
```

---

## 4. Ringkasan Estimasi Biaya AWS (Target <= USD 50.000/bulan)

| Komponen | Spesifikasi Produksi | Estimasi / Bulan |
| :--- | :--- | ---: |
| Amazon MSK (Kafka) | 3x `kafka.m5.2xlarge` Multi-AZ + 10 TB EBS | USD 4.200 |
| AWS DMS + Airbyte ECS | `dms.r5.large` Multi-AZ + 2 Fargate tasks | USD 800 |
| Amazon S3 + Lifecycle | ~80 TB Hot/Warm + ~150 TB Glacier (OJK 5 thn) | USD 2.500 |
| Databricks Compute | Streaming autoscaling + nightly Spot jobs | USD 16.500 |
| Databricks ML | Credit Scoring (SLA <= 30m) + retraining | USD 5.500 |
| Serving SQL / OJK Mart | Databricks SQL Serverless / RDS PG + dbt | USD 6.000 |
| Orchestration & Governance | MWAA, DataHub ECS, Secrets Manager, KMS, VPC | USD 3.500 |
| **TOTAL** | **Buffer 22% (USD 11.000/bln) di bawah USD 50.000** | **USD 39.000 / bulan** |
