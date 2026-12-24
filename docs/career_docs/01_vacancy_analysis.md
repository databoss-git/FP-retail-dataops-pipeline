# Analisis Kebutuhan Lowongan & Pemetaan Solusi Teknis

Dokumen ini memetakan setiap tanggung jawab utama pada posisi **Data Engineer / Data Operations (DataOps)** dengan implementasi nyata di repositori `FP-retail-dataops-pipeline`.

## 1. Pemetaan Job Description vs. Implementasi Proyek

| Area Tanggung Jawab | Kebutuhan Pekerjaan | Implementasi di `FP-retail-dataops-pipeline` |
| :--- | :--- | :--- |
| **Operasional Data Harian** | Monitoring *scheduled* ETL/ELT *jobs* & ketersediaan data sebelum jam operasional. | DAG `daily_retail_ops_elt` terjadwal pukul **05:00 WIB** (`0 22 * * *` UTC) dengan batas **SLA 30 menit** dan *failure webhook alerting*. |
| **RCA, Debugging & Rerun** | Investigasi kegagalan *pipeline* dan eksekusi *rerun* yang aman. | Arsitektur **100% Idempotent** (Parquet terpartisi tanggal + BigQuery `WRITE_TRUNCATE` per partisi `table$YYYYMMDD` + deduplikasi `ROW_NUMBER()` di dbt) serta SOP di `docs/RUNBOOK.md`. |
| **Data Quality Checks** | Menjaga kualitas data dan membarui dokumentasi teknis berkala. | Validasi awal Python (`src/data_quality_gate.py`) yang mencatat log ke `retail_ops_meta.ops_pipeline_audit_log`, diikuti **9/9 tes & model `dbt build`**. |
| **Dukungan Data Ad-Hoc** | Menangani permintaan lintas divisi (Finance, Operasional, Produk, Marketing) dengan SQL efisien. | Kumpulan *query* teroptimasi (CTE, *window functions*, *partition pruning*) di folder `sql_adhoc_tickets/`. |
| **Kesiapan On-Call** | *Standby* menangani insiden kritis di luar jam kerja. | Panduan pemulihan insiden (*incident playbook*) siap pakai untuk 3 skenario kegagalan nyata di `docs/RUNBOOK.md`. |
