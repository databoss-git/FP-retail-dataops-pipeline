# Operational Runbook & On-Call Incident Playbook (`daily_retail_ops_elt`)

Dokumen ini merupakan panduan standar operasional (SOP) bagi Data Engineer / DataOps yang bertugas melakukan pemantauan harian (*daily monitoring*) maupun penanganan insiden di luar jam kerja (*on-call*).

---

## 1. Jadwal Operasional & SLA
* **Jadwal DAG:** Setiap hari pukul **05:00 WIB** (`0 22 * * *` UTC).
* **Batas Waktu SLA:** **05:30 WIB** (durasi maksimal 30 menit).
* **Target Kesiapan Data:** Seluruh tabel pada dataset `retail_marts` harus tersedia dan lolos `dbt test` sebelum pukul **07:00 WIB** (jam operasional tim Finance & Operasional).

---

## 2. Skenario Insiden & Prosedur Pemulihan (*Root Cause Analysis & Rerun*)

### Skenario A: Task `extract_postgres_to_gcs` Gagal (Connection Timeout / DB Lock)
* **Gejala:** Alert masuk dengan status `FAILED` pada task `extract_postgres_to_gcs`.
* **Investigasi (RCA):**
  1. Buka log task di Airflow UI (`http://localhost:8080`).
  2. Periksa apakah error disebabkan oleh koneksi jaringan sementara (`OperationalError`) atau lonjakan beban di database sumber (`retail_oltp`).
  3. Pastikan kontainer/server PostgreSQL dalam status sehat (`docker ps` / `pg_isready`).
* **Langkah Pemulihan:**
  1. Karena proses ekstraksi bersifat *idempotent* (menimpa file Parquet pada partisi `dt=YYYY-MM-DD`), cukup klik **Clear Task** pada task `extract_postgres_to_gcs` di Airflow UI untuk memicu *rerun* otomatis beserta seluruh *downstream tasks*.

### Skenario B: Task `run_data_quality_gate` Gagal (Circuit Breaker Aktif)
* **Gejala:** Pipeline berhenti sebelum memuat data ke BigQuery dengan pesan `Data Quality Gate FAILED: Volume anomaly` atau `Integrity error`.
* **Investigasi (RCA):**
  1. Query tabel audit di BigQuery untuk melihat detail anomali:
     ```sql
     SELECT *
     FROM `retail_ops_meta.ops_pipeline_audit_log`
     WHERE status = 'FAILED'
     ORDER BY run_timestamp DESC
     LIMIT 5;
     ```
  2. Cek ke database sumber (`retail_oltp`) apakah proses transaksi harian aplikasi terlambat masuk atau terdapat bug aplikasi yang menghasilkan `NULL` pada Primary Key.
* **Langkah Pemulihan:**
  1. Koordinasikan dengan tim Backend/Aplikasi jika sumber data kosong atau rusak.
  2. Setelah data di sumber diperbaiki, jalankan ulang (`Clear`) mulai dari task `extract_postgres_to_gcs`.

### Skenario C: Permintaan Backfill / Rerun Tanggal Lampau (Misal: Update Status H-2)
* **Gejala:** Tim Finance melaporkan adanya perubahan status transaksi dari beberapa hari lalu yang perlu diperbarui di Data Warehouse.
* **Prosedur Aman (Tanpa Duplikasi Data):**
  1. Jalankan perintah CLI Airflow berikut untuk melakukan *backfill* pada rentang tanggal spesifik:
     ```bash
     docker exec -it retail_airflow_scheduler airflow dags backfill \
       --start-date 2026-12-21 \
       --end-date 2026-12-22 \
       --reset-dagruns \
       daily_retail_ops_elt
     ```
  2. Verifikasi bahwa partisi tanggal terkait di `retail_raw.orders` telah tertimpa (`WRITE_TRUNCATE`) dan angka pada `retail_marts.mart_daily_revenue` sudah sinkron dengan database OLTP.
