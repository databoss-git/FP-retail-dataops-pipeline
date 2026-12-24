# Draf Summary & Deskripsi Proyek CV (ATS-Optimized)

## Professional Summary (English)
**Data Engineer** with a strong focus on **daily pipeline reliability (DataOps), automated data quality gates, and incident recovery**. Experienced in building end-to-end, idempotent ELT architectures using **SQL, Python, PostgreSQL, Apache Airflow, dbt, and Google BigQuery** within containerized Linux environments. Backed by a Diploma in Telecommunication Engineering and over 20 years of hands-on Linux system tinkering alongside proven operational execution discipline—bringing high attention to detail, systematic root-cause analysis (RCA), and readiness for mission-critical daily data operations and on-call support.

## Project Section Bullet Points (English - Quantified)
**Production-Grade Retail DataOps Pipeline** | *PostgreSQL, Python, Apache Airflow, dbt, BigQuery, Docker*
GitHub: `https://github.com`

* **Automated Daily ELT & SLA Compliance:** Engineered a scheduled daily ELT pipeline (05:00 WIB) across **4 relational tables** (~300 rows/batch) using Apache Airflow, enforcing a **30-minute SLA threshold**, **2x automated retries**, and instant failure webhook alerts to ensure 100% data readiness before business hours.
* **Zero-Duplication Idempotent Ingestion:** Implemented partitioned Parquet extraction and BigQuery `WRITE_TRUNCATE` partition loads (`table$YYYYMMDD`) combined with `ROW_NUMBER()` deduplication in dbt, achieving **0% duplicate records** across historical backfills and incident reruns.
* **Multi-Layer Data Quality & Observability:** Built a Python validation circuit breaker executing **4 pre-load integrity checks** (volume anomalies & primary-key nulls) logged to BigQuery (`ops_pipeline_audit_log`), followed by **9/9 passing dbt models and automated schema tests** (100% test pass rate).
* **Incident Runbook & Cross-Functional SQL Optimization:** Authored an operational playbook covering **3 critical on-call failure scenarios** (RCA & recovery) and resolved **3 cross-functional ad-hoc SQL tickets** (Finance, Operations, Product) using CTEs, window functions, and partition pruning to minimize BigQuery bytes processed.

## Deskripsi Proyek CV (Bahasa Indonesia - Terukur)
**Production-Grade Retail DataOps Pipeline** | *PostgreSQL, Python, Apache Airflow, dbt, BigQuery, Docker*
GitHub: `https://github.com`

* **Otomasi ELT Harian & Kepatuhan SLA:** Merancang *pipeline* ELT harian terjadwal pukul **05:00 WIB** untuk **4 tabel relasional** (~300 baris/batch) di Apache Airflow dengan batas **SLA 30 menit**, **2x *auto-retry***, dan *webhook alerting* otomatis guna menjamin ketersediaan data sebelum jam operasional dimulai.
* **Arsitektur Idempotent Tanpa Duplikasi (0% Duplikat):** Menerapkan ekstraksi Parquet terpartisi dan pemuatan partisi BigQuery (`WRITE_TRUNCATE` pada `table$YYYYMMDD`) beserta deduplikasi `ROW_NUMBER()` di dbt, memastikan **0 duplikasi data** saat eksekusi *rerun* maupun *backfill* historis.
* **Validasi Kualitas Data Berlapis & Audit Log:** Membangun *circuit breaker* Python dengan **4 pengecekan integritas awal** (anomali volume & *null primary key*) yang tercatat di tabel audit BigQuery (`ops_pipeline_audit_log`), dilanjutkan **9/9 model dan tes skema dbt lulus (100% *pass rate*)**.
* **SOP On-Call & Optimasi Query Lintas Divisi:** Menyusun *Incident Runbook* untuk **3 skenario kegagalan kritis** (RCA & pemulihan insiden) serta menyelesaikan **3 tiket analisis SQL *ad-hoc*** (Finance, Operasional, Produk) menggunakan CTE, *window functions*, dan *partition filtering* untuk menekan biaya pemindaian data di BigQuery.
