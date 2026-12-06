# NegaraBank — Hybrid Medallion Lakehouse Architecture

Setelah mempertimbangkan kembali keterkaitan Q1, Q2, dan Q3, aku merekomendasikan **Hybrid Medallion Lakehouse Architecture dengan Delta Lake sebagai penyimpanan utama dan PostgreSQL sebagai analytical data mart khusus regulatory reporting.**

Dengan demikian, kita tetap memiliki Gold MinIO dan Gold PostgreSQL, tetapi keduanya tidak harus menyimpan data yang sama.

## 1. Mengapa ketiga soal harus terintegrasi?

Pada halaman 2, dokumen secara eksplisit menyatakan:

> The context you build in Question 1 carries through to Questions 2 and 3.

Kemudian pada halaman 3:

> All three questions are set within the same company and dataset.

Artinya, ketiga soal harus memiliki kesinambungan konteks dan data. Bukan berarti seluruhnya wajib menggunakan teknologi penyimpanan yang sama. (Sumber: Insignia Data Engineer Take-Home Assessment Level 2, halaman 2–3.)

| Soal | Tanggung jawab |
|---|---|
| Q1 | Menghasilkan Silver dataset yang reliable |
| Q2 | Menggunakan dataset tersebut untuk regulatory reporting |
| Q3 | Mendesain platform yang mengakomodasi Q1, Q2, streaming, ML, dan governance |

Dengan demikian, aku tidak menyarankan PostgreSQL Q2 berdiri sendiri menggunakan dataset yang tidak terhubung dengan Q1.

## 2. Arsitektur yang aku rekomendasikan

### NegaraBank Hybrid Data Platform

```mermaid
flowchart TD
    AF["Apache Airflow<br/>Orchestration · Scheduling · Retry · Alerting"]
    O["Oracle<br/>Core Banking"]
    K["Kafka<br/>Clickstream"]
    A["REST API<br/>Zendesk, Braze"]
    I["Ingestion Layer<br/>Batch ingestion · CDC · Spark Structured Streaming"]
    O --> I
    K --> I
    A --> I
    subgraph L["MinIO + Delta Lake — Primary data storage · Lakehouse"]
        B["Bronze Layer<br/>accounts · transactions · customers<br/>credit_scores · app_events · support_tickets"]
        S["Silver Layer — Q1<br/>account_snapshots<br/>accounts · transactions · customers<br/>credit_scores · app_events · support_tickets<br/>Authoritative validated datasets"]
        G["Gold Layer — Delta — Q3.h<br/>app_session_analytics<br/>customer_engagement_metrics<br/>Large-scale clickstream analytics"]
        B -->|PySpark · Incremental Processing · DQ| S
        S -->|Spark SQL / PySpark| G
    end
    I --> B
    M["ML Scoring — Q1.c<br/>Direct Silver snapshot<br/>SLA 30 menit"]
    D["Big Data Analytics — Q3.h<br/>Gold Delta<br/>Spark SQL / Trino"]
    subgraph P["PostgreSQL — Q2"]
        R["Silver Replica"]
        PG["Gold Data Mart<br/>BI & OJK"]
        R -->|dbt / SQL| PG
    end
    S --> M
    S --> R
    G --> D
    AF -.-> I
    AF -.-> S
    AF -.-> R
    GOV["Cross-cutting Governance — Q3.i<br/>Data Catalog · Column-level Lineage · RBAC · Audit · Monitoring"]
    GOV -.- L
    GOV -.- P
    classDef bronze fill:#f4e3d4,stroke:#b77940,color:#39271a
    classDef silver fill:#e2e8f0,stroke:#94a3b8,color:#1e293b
    classDef gold fill:#fef3c7,stroke:#ca9a20,color:#422e08
    class B bronze
    class S,R silver
    class G,PG gold
```

*ML dan PostgreSQL mengambil data dari Silver Delta, sedangkan Big Data Analytics mengambil data dari Gold Delta.*

## 3. Isi masing-masing Gold layer

Aku akan membatasi isi Gold berdasarkan kebutuhan nyata dalam dokumen.

| Gold MinIO (Delta Lake) | Gold PostgreSQL |
|---|---|
| `app_session_analytics` | `monthly_customer_health_scorecard` |
| `customer_engagement_metrics` | `fraud_alerts` |
| Spark SQL / PySpark | PostgreSQL SQL / dbt |
| Mendukung Q3.h | Menjawab Q2.d, e, f |
| Clickstream analytics | Regulatory reporting |
| Distributed analytical workload | Targeted analytical data mart |

Nama tabel Gold MinIO merupakan usulan desain, sedangkan kedua output utama PostgreSQL secara substansi memang diminta dalam soal.

Tidak perlu membuat tabel ML features tambahan karena Q1.c sudah mengarahkan credit scoring untuk mengonsumsi daily account snapshot di Silver.

## 4. Bagaimana mengatasi masalah volume PostgreSQL?

Ini bagian yang menurutku paling penting dalam desain kita.

**Jangan mereplikasi seluruh isi Silver Delta ke PostgreSQL.** Gunakan selective incremental publishing berdasarkan kebutuhan Q2.

| Dataset | Silver Delta Lake | PostgreSQL replica |
|---|---|---|
| Account snapshots | Seluruh histori sesuai retention policy | Month-end snapshots dan periode yang dibutuhkan |
| Transactions | Seluruh histori sesuai retention policy | Periode reporting dan fraud detection yang diperlukan |
| Customers | Data lengkap dengan proteksi PII | Kolom yang diperlukan Q2 |
| Credit scores | Histori scoring | Histori yang relevan untuk reporting |
| App events | Seluruh histori sesuai retention policy | Tidak perlu |
| Support tickets | Seluruh histori sesuai retention policy | Tidak perlu |
| Merchant locations | Reference dataset | Reference dataset untuk fraud detection |

### Contoh pengurangan volume account snapshot

Asumsi 8 juta rekening dan satu tahun histori.

```mermaid
xychart-beta
    title "Volume account snapshots (juta rows)"
    x-axis ["Delta Lake — Daily", "PostgreSQL — Month-end"]
    y-axis "Juta rows" 0 --> 3000
    bar [2920, 96]
```

| Penyimpanan | Volume | Perhitungan |
|---|---:|---|
| Delta Lake — Daily snapshots | **2,92 miliar rows** | 8 juta × 365 hari |
| PostgreSQL — Month-end snapshots | **96 juta rows** | 8 juta × 12 bulan |

**Potensi pengurangan jumlah record yang direplikasi: 96,7%.**

*Proyeksi berdasarkan asumsi full daily snapshot dan kebutuhan month-end reporting, bukan benchmark aktual.*

Q2 membutuhkan perbandingan balance secara month-over-month. Artinya, kita tidak harus memindahkan setiap daily account snapshot ke PostgreSQL untuk menghitung metrik tersebut.

Untuk fraud detection, kita dapat menggunakan incremental publishing dengan rolling historical lookback minimal sesuai kebutuhan perhitungan 30 hari, ditambah mekanisme penanganan late-arriving transactions dan historical reprocessing.

Dengan demikian, PostgreSQL tidak menjadi tempat penyimpanan seluruh big data NegaraBank.

## 5. Keterkaitan Q1, Q2, dan Q3 secara langsung

```mermaid
flowchart TD
    Q1["QUESTION 1 — IMPLEMENTATION<br/>Build Reliable Data<br/>PySpark → Delta Lake Silver<br/>Output: silver.account_snapshots<br/>Incremental · Idempotent · Data Quality · Partitioning"]
    Q2["QUESTION 2 — IMPLEMENTATION<br/>Build Business Metrics<br/>PostgreSQL → Gold Data Mart<br/>Output: monthly_customer_health_scorecard<br/>Output: fraud_alerts<br/>Advanced SQL · Incremental refresh · Query optimization"]
    Q3["QUESTION 3 — SYSTEM DESIGN<br/>Scale & Govern the Platform<br/>Integrasi Q1 dan Q2 dengan Kafka, Spark Streaming,<br/>ML, governance, lineage, security, dan cost management"]
    Q1 -->|Selective incremental publishing| Q2
    Q2 -->|Integrate into enterprise architecture| Q3
```

Q3 bukan proyek baru. Q3 merupakan desain platform yang menaungi implementasi Q1 dan Q2 sekaligus menambahkan kebutuhan enterprise lainnya.

## 6. Mapping arsitektur local dan production

Agar konsisten, kita dapat mempertahankan pola hybrid pada kedua lingkungan, tetapi menyesuaikan kapasitas teknologinya.

| Komponen | Local | Production AWS |
|---|---|---|
| Object storage | MinIO | Amazon S3 |
| Table format | Delta Lake | Delta Lake |
| Batch processing | PySpark | Databricks Spark |
| Streaming | Kafka | Amazon MSK |
| Stream processing | Spark Structured Streaming | Databricks Streaming |
| Bronze | MinIO Delta | S3 Delta |
| Silver | MinIO Delta | S3 Delta |
| Gold Lakehouse | MinIO Delta | S3 Delta |
| Gold Regulatory Mart | PostgreSQL | Amazon RDS PostgreSQL atau Redshift |
| Transformation | dbt + SQL | dbt + SQL sesuai engine |
| Orchestration | Airflow | Amazon MWAA |
| Governance | OpenLineage + Catalog | Unity Catalog + Lineage |
| Infrastructure | Docker Compose | AWS Managed Services |

Untuk production, PostgreSQL bisa dipertahankan apabila targeted workload memenuhi SLA setelah benchmarking. Jika tidak, Redshift atau Databricks SQL menjadi alternatif.

Ini adalah keputusan yang perlu divalidasi, bukan keputusan yang dapat dipastikan hanya berdasarkan jumlah baris.

## 7. Perbandingan pilihan desain

Berikut penilaian subjektifku berdasarkan kebutuhan assessment, bukan hasil benchmark.

| Kriteria | Full Delta | Hybrid dua Gold | PostgreSQL Gold saja |
|---|:---:|:---:|:---:|
| Q1 PySpark | Baik | Baik | Baik |
| Q2 PostgreSQL | Perlu environment tambahan | Baik | Baik |
| Q3 Scalability | Baik | Baik | Perlu evaluasi |
| Integrasi antars Soal | Baik | Baik | Baik |
| Big Data Analytics | Baik | Baik | Terbatas oleh desain serving |
| Data duplication | Rendah | Sedang | Sedang |
| Operational complexity | Rendah–sedang | Lebih tinggi | Sedang |
| Kemudahan memenuhi seluruh requirement | Baik | Sangat baik | Baik |

## 8. Final decision

### Hybrid Medallion Lakehouse Architecture

| Layer / Komponen | Teknologi |
|---|---|
| Bronze | MinIO + Delta |
| Silver | MinIO + Delta |
| Gold — Big Data | MinIO + Delta |
| Gold — Regulatory | PostgreSQL |
| Primary source of truth | Delta Lake |
| Distributed processing | Spark |
| Regulatory SQL engine | PostgreSQL |
| Orchestration | Airflow |

**Aku akan memilih desain ini untuk assessment Insignia.** Alasannya bukan sekadar ingin memenuhi requirement setiap soal, melainkan karena setiap teknologi memiliki tanggung jawab yang jelas.

- Delta Lake menangani penyimpanan histori data berskala besar.
- Spark menangani distributed processing.
- PostgreSQL menangani targeted regulatory reporting.
- Airflow menjaga dependency antarpipeline.
- Governance memastikan seluruh data dapat ditelusuri.

Tetapi jangan mengklaim bahwa dua Gold layer diwajibkan oleh dokumen. Itu merupakan keputusan arsitektural kita, dengan konsekuensi tambahan berupa data movement, sinkronisasi, dan kompleksitas lineage yang harus dikelola.

Prinsip utama desain kita: **satu sumber data terverifikasi, dua jalur analytical workload, dan satu kesatuan arsitektur end-to-end.**
