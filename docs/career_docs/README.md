Arsitektur BigQuery Sandbox — Retail DataOps Pipeline (FP-retail-dataops-pipeline)

Dokumen ini menjelaskan adaptasi arsitektur Retail DataOps Pipeline agar dapat berjalan sepenuhnya di lingkungan Google BigQuery Sandbox (tanpa akun penagihan/billing aktif), lengkap dengan penyesuaian data ingestion, data modeling dbt, batasan kuota, serta perbandingannya dengan standar produksi.

1. Gambaran Arsitektur BigQuery Sandbox

Pada mode BigQuery Sandbox, layanan Google Cloud Storage (GCS) berbayar dan BigQuery Streaming Inserts tidak tersedia. Oleh karena itu, alur data (pipeline) diadaptasi menggunakan penyimpanan staging lokal (Parquet) sebelum dimuat secara batch ke BigQuery:
Tampilkan Kode
Download diagram SVG

Komponen Utama

1. Source (PostgreSQL OLTP): Dihasilkan melalui src/generate_retail_data.py untuk mensimulasikan transaksi harian dan pembaruan status pesanan H-1.
2. Local Staging (Parquet Partitioned): Menggantikan GCS sebagai landing zone sementara (data/raw/<table>/dt=YYYY-MM-DD/*.parquet) agar proses ekstraksi tetap idempoten tanpa biaya penyimpanan cloud.
3. Data Quality Gate (src/data_quality_gate.py): Memvalidasi integritas Primary Key dan jumlah baris secara lokal, lalu memuat data valid serta log audit (retail_ops_meta.ops_pipeline_audit_log) menggunakan metode Batch Load (load_table_from_file) yang gratis di BigQuery Sandbox.
4. Transformation & Testing (dbt-bigquery): Membangun model staging (stg_orders) dan marts (mart_daily_revenue) menggunakan materialisasi table atau view yang kompatibel dengan batasan DML Sandbox.

2. Batasan BigQuery Sandbox & Strategi Adaptasi Pipeline

Untuk memastikan DAG Airflow (daily_retail_ops_elt.py) dan dbt build berjalan lancar tanpa memicu error penagihan (Billing Not Enabled), proyek ini menerapkan aturan berikut:

Fitur / Batasan	Limit BigQuery Sandbox	Adaptasi Teknis di Proyek Ini
Google Cloud Storage (GCS)
	Tidak tersedia (membutuhkan billing)	File Parquet disimpan di direktori lokal terpartisi (dt=YYYY-MM-DD/) sebelum diunggah langsung ke BigQuery.
Metode Ingesti Data
	Streaming inserts diblokir	Menggunakan Batch Load (bigquery.LoadJobConfig dengan WRITE_TRUNCATE) yang 100% gratis.
Operasi DML (MERGE/UPDATE/DELETE)
	Terbatas / sering diblokir di Sandbox	Menghindari materialisasi incremental (MERGE) pada dbt; menggunakan materialisasi table (CREATE OR REPLACE TABLE) dengan deduplikasi ROW_NUMBER().
Masa Berlaku Tabel & Partisi
	Kedaluwarsa otomatis setelah 60 hari	Pipeline bersifat 100% idempoten sehingga tabel dan partisi dapat direkonstruksi kapan saja melalui mekanisme backfill Airflow.
Kuota Penyimpanan & Kueri
	Maks. 10 GB storage & 1 TB/bulan kueri	Menggunakan format kompresi Parquet, partisi berbasis tanggal (dt), dan clustering pada kueri tiket ad-hoc (sql_adhoc_tickets/).

2. Batasan BigQuery Sandbox & Strategi Adaptasi PipelineEkspor ke Spreadsheet

3. Perbandingan Mode Sandbox vs. Mode Produksi (Full GCP)


Aspek Arsitektur	Mode BigQuery Sandbox (Portofolio / Dev)	Mode Produksi (Full GCP Billing)
Data Lake / Landing Zone
	Local Filesystem (data/raw/)	Google Cloud Storage (gs://<bucket>/raw/)
BigQuery Load Source
	client.load_table_from_file() (Lokal)	client.load_table_from_uri() (GCS URI)
Strategi Pembaruan Data
	Partition WRITE_TRUNCATE + Full Table Replace	Partition WRITE_TRUNCATE + dbt incremental (MERGE)
Retensi Data
	60 hari (default Sandbox)	Permanen (sesuai kebijakan retensi bisnis)
Biaya Operasional
	$0 (Gratis tanpa kartu kredit)	Pay-as-you-go (GCS + BigQuery Storage/Query)

3. Perbandingan Mode Sandbox vs. Mode Produksi (Full GCP)Ekspor ke Spreadsheet

4. Panduan Konfigurasi & Pemulihan (Sandbox Runbook)


Konfigurasi Environment (.env)

Pastikan variabel lingkungan di root repositori diarahkan ke proyek GCP Sandbox Anda:
bash
AIRFLOW_UID=50000
GCP_PROJECT_ID=your-sandbox-project-id
BIGQUERY_MODE=sandbox
LOCAL_STAGING_DIR=/opt/airflow/data/raw
Gunakan kode dengan hati-hati.

Pemulihan Tabel Kedaluwarsa (60-Day Expiration Recovery)

Karena tabel di BigQuery Sandbox terhapus otomatis setelah 60 hari tidak diperbarui, lakukan langkah berikut untuk membangun ulang seluruh Data Warehouse:
1. Pastikan dataset retail_ops_raw, retail_ops_marts, dan retail_ops_meta tersedia di BigQuery Console.
2. Jalankan generator data historis jika file lokal sudah dibersihkan:bash
python3 src/generate_retail_data.py --date 2026-12-23 --orders 40
Gunakan kode dengan hati-hati.
3. Picu backfill DAG Airflow untuk memuat ulang data ke BigQuery dan membangun ulang model dbt:bash
docker exec -it airflow-scheduler airflow dags backfill daily_retail_ops_elt -s 2026-12-20 -e 2026-12-23
Gunakan kode dengan hati-hati.
4. Verifikasi log eksekusi pada tabel retail_ops_meta.ops_pipeline_audit_log dan hasil pengujian dbt test.

5. Struktur Dokumentasi Terkait

• ../RUNBOOK.md — SOP penanganan insiden on-call, Root Cause Analysis (RCA), dan prosedur rerun.
• ../../dbt_retail_ops/models/ — Definisi transformasi SQL (stg_orders.sql, mart_daily_revenue.sql) dan kontrak data (schema.yml).
• ../../sql_adhoc_tickets/ — Kumpulan kueri penyelesaian tiket bisnis lintas divisi yang telah dioptimasi untuk batas kuota kueri BigQuery.
