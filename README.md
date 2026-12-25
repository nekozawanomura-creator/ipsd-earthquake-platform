# IPSD Final Project — Time-Windowed Cloud Data Platform (Group X)

Platform data engineering *end-to-end* berbasis infrastruktur cloud gratis untuk akuisisi, validasi kualitas data, penyimpanan warehouse multidimensi, dan visualisasi analitik aktivitas seismik global berbasis *time window* UTC eksplisit.

**Arsitektur:** `USGS Earthquake REST API (UTC Chunked GeoJSON)` → `PySpark di Google Colab (Quality Gates & Aggregations)` → `Supabase PostgreSQL (IPv4 Session Pooler, Idempotent UPSERT & Run-Audit)` → `GitHub & Streamlit Community Cloud`

---

## Anggota Kelompok & Pembagian Role

| No | Nama Anggota | NIM | Role Utama | Tanggung Jawab Teknis |
|---|---|---|---|---|
| 1 | [Nama Anggota 1] | [NIM 1] | Role 1: Ingestion & Time-Window Engineer | Parameterisasi UTC ISO-8601, *adaptive chunking*, retry HTTP 429, flattening JSON, normalisasi tipe Python |
| 2 | [Nama Anggota 2] | [NIM 2] | Role 2: Spark & Warehouse Engineer | Explicit Spark schema, PySpark Quality Gates & Quarantine, *feature engineering*, agregasi 4 *summary tables*, DDL `schema.sql`, *idempotent UPSERT*, dan *run-audit* |
| 3 | [Nama Anggota 3] | [NIM 3] | Role 3: Dashboard & Cloud Deployment Engineer | Aplikasi `app.py` multi-filter & Plotly, manajemen repo GitHub, deployment Streamlit Cloud Secrets |
| 4 | Seluruh Anggota | — | Role 4: Architecture, QA & Reporting Lead | Diagram arsitektur, pengujian QA (*idempotency* & *boundary*), sintesis insight analitik, dan laporan akhir PDF |

---

## Link Deployment & Artefak

- **GitHub Repository:** `https://github.com/[username]/[nama-repo]`
- **Live Streamlit Cloud Dashboard:** `https://[nama-app].streamlit.app`
- **Time Window UTC Default:** `2026-12-01T00:00:00Z` s.d. `2026-12-12T23:59:59Z`

---

## Struktur Repository

- [`etl_pipeline.ipynb`](./etl_pipeline.ipynb) — Google Colab ETL Notebook (UTC Windowed Ingestion, PySpark Quality Gates, Multidimensional Aggregations, Idempotent UPSERT, Run-Audit & QA Verification).
- [`schema.sql`](./schema.sql) — Script DDL PostgreSQL Supabase untuk 7 tabel warehouse (`earthquakes_clean`, `earthquakes_quarantine`, `summary_magnitude`, `summary_depth`, `summary_temporal`, `summary_geography`, `pipeline_run_audit`) beserta indeks dan query verifikasi QA.
- [`app.py`](./app.py) — Aplikasi dashboard analitik Streamlit Cloud dengan filter multi-dimensi (tanggal/jam UTC, wilayah, magnitudo, kedalaman, tsunami, alert level, tipe event) dan 4 tab analitik interaktif.
- [`requirements.txt`](./requirements.txt) — Daftar dependensi Python untuk Streamlit Community Cloud.
- `Report_FinalProject_IPSD_GroupX.pdf` — Laporan arsitektur & analitik akhir (6 bagian wajib sesuai spesifikasi).

---

## Panduan Deployment Singkat

### 1. Setup Database di Supabase PostgreSQL
1. Buat project baru di [Supabase](https://supabase.com).
2. Buka **SQL Editor** → jalankan seluruh isi `schema.sql`.
3. Buka **Connect** → salin connection string **Session Pooler (IPv4, port 5432)**.

### 2. Jalankan ETL di Google Colab
1. Upload `etl_pipeline.ipynb` ke [Google Colab](https://colab.research.google.com).
2. Buka ikon **Secrets (🔑)** → tambahkan `SUPABASE_DB_URL` berisi connection string Session Pooler IPv4 → aktifkan akses notebook.
3. Jalankan seluruh cell (**Runtime → Run all**).
4. Untuk verifikasi *idempotency*, jalankan ulang Tahap 2–5 pada window yang sama dan pastikan `duplicate_count = 0`.

### 3. Deploy Dashboard di Streamlit Community Cloud
1. Push `app.py`, `requirements.txt`, `schema.sql`, dan `README.md` ke repository GitHub publik.
2. Buka [Streamlit Community Cloud](https://share.streamlit.io) → **Create app** → pilih repo & file `app.py`.
3. Pada **Advanced settings → Secrets**, tambahkan:
   ```toml
   SUPABASE_DB_URL = "postgresql://postgres.<project-ref>:<PASSWORD>@aws-0-<region>.pooler.supabase.com:5432/postgres"
   ```
4. Klik **Deploy**.
