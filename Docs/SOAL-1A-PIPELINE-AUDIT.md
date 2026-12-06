# Soal 1a — Audit Kode Legacy Daily Account Snapshot ELT

> **Objek Audit:** Pipeline PySpark malam hari (`account_snapshot`) untuk membangun `silver.account_snapshots`.
> **Gejala Produksi:** Gagal berkala, durasi > 4 jam (padahal hanya 8 juta rekening), dan menghasilkan data tidak konsisten untuk BI, ML Credit Scoring, serta pelaporan OJK.

---

## Ringkasan 8 Masalah Kritis (Melebihi Minimal 6)

| No | Kategori | Masalah pada Kode Legacy | Dampak Produksi | Perbaikan yang Diterapkan di Soal 1b |
| :--- | :--- | :--- | :--- | :--- |
| 1 | **Security** | Kredensial Oracle di-hardcode di source code (`user="etl_user"`, `password="etl_pass123"`). | Kebocoran kredensial core banking via Git/log; pelanggaran audit keamanan perbankan (OJK / ISO 27001). | Hapus total hardcode; injeksi kredensial via AWS Secrets Manager / environment variable (`require_env` fail-fast). |
| 2 | **Reliability / Bug** | Pembacaan tabel `TRANSACTIONS` lupa menyertakan `user` dan `password` pada `.option(...)`. | Job langsung gagal autentikasi Oracle (`ORA-01017` / missing credentials) atau bergantung pada state tidak deterministik. | Gunakan helper koneksi terpusat (`build_jdbc_options`) atau baca dari Bronze S3 dengan autentikasi konsisten. |
| 3 | **Performance** | JDBC read tanpa partitioning (`partitionColumn`, `lowerBound`, `upperBound`, `numPartitions`, `fetchsize`) dan full-scan tabel `TRANSACTIONS` (> 60 juta baris) lalu baru `.filter(...)` di Spark. | Single-thread JDBC read menarik seluruh histori transaksi tiap malam; membebani Oracle OLTP produksi dan membuat durasi > 4 jam. | Baca incremental per `snapshot_date` dari layer Bronze terpartisi (`txn_day = snapshot_date`) atau gunakan JDBC predicate pushdown + `numPartitions` + `fetchsize=10000` pada Read Replica. |
| 4 | **Correctness** | Tanggal filter di-hardcode `txns.txn_date >= "2026-01-01"` tanpa batas atas (`< snapshot_date + 1 day`). | Setiap malam pipeline menjumlahkan seluruh transaksi dari 1 Januari sampai hari ini (bukan transaksi harian), serta terus membengkak dan berubah jika di-rerun. | Parameterisasi `--snapshot-date YYYY-MM-DD` dan filter rentang eksplisit 1 hari (`txn_day == snapshot_date` atau `>= D AND < D+1`). |
| 5 | **Correctness** | Tidak memfilter `status` transaksi — transaksi `FAILED`, `PENDING`, dan `REVERSED` ikut dijumlahkan dalam `sum(amount)` dan `count(txn_id)`. | Metrik volume transaksi dan agregasi saldo pada BI, ML Credit Scoring, dan laporan OJK melenceng (overstated). | Filter eksplisit `status == 'COMPLETED'` sebelum agregasi, serta pisahkan `daily_credit_amount` dan `daily_debit_amount` untuk rekonsiliasi. |
| 6 | **Reliability / Idempotency** | `snapshot.write.mode("overwrite").parquet("s3://negarabank-silver/account_snapshots/")` menimpa seluruh direktori root tanpa partisi `snapshot_date`. | Seluruh histori snapshot hari-hari sebelumnya terhapus setiap malam; tidak bisa time-travel, tidak bisa hitung MoM (`LAG`) di Soal 2, dan merusak audit trail OJK. | Tambahkan kolom `snapshot_date`, aktifkan `spark.sql.sources.partitionOverwriteMode=dynamic`, dan tulis dengan `.partitionBy("snapshot_date")` sehingga rerun tanggal sama 100% idempotent tanpa menyentuh tanggal lain. |
| 7 | **Architecture / Governance** | Membaca langsung dari Oracle OLTP produksi dan melompati layer Bronze (tanpa raw landing, tanpa metadata lineage, tanpa logging/error handling). | Risiko degradasi performa transaksi nasabah live; tidak ada audit trail raw (melanggar mandat OJK 6 bulan); kegagalan diam-diam tanpa root-cause log. | Terapkan Medallion Architecture (`Oracle CDC Read Replica -> Bronze -> Silver`), tambah kolom audit (`_run_id`, `_processed_at`), structured logging, dan OpenLineage listener (Soal 3i). |
| 8 | **Data Quality** | Tidak ada Data Quality assertions sebelum menulis ke Silver (tidak ada cek row count, null check, balance reconciliation, maupun cek aturan KYC OJK). | Data korup, duplikat, atau hasil fan-out join langsung mengalir ke dashboard BI, model ML Credit Scoring, dan laporan regulasi OJK. | Tambahkan gerbang validasi wajib sebelum write: row count sanity check (`snapshot_count == accounts_count`), unique `account_id`, total balance reconciliation, serta flag kepatuhan KYC OJK (`dq_ojk_compliant`). |

---

## Bukti Dampak Performa (Estimasi Skala Produksi 8 Juta Rekening / 60 Juta+ Transaksi)
- **Kode Legacy:** Single-thread JDBC full-scan 60 juta+ baris -> durasi **> 4 jam** (bottleneck I/O Oracle + network).
- **Pipeline Baru (Soal 1b):** Incremental partition pruning (hanya ~2 juta transaksi/hari) + AQE + broadcast join `customers` + dynamic partition overwrite -> estimasi durasi turun menjadi **<= 10-15 menit** (peningkatan > 16x), memenuhi SLA Credit Scoring <= 30 menit dengan margin aman.
