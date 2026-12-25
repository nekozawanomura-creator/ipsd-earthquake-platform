-- ============================================================================
-- IPSD Final Project: Time-Windowed Cloud Data Platform (Group X)
-- Database Schema Script (Supabase PostgreSQL via IPv4 Session Pooler)
-- Author / Maintainer: Role 2 (Spark & Warehouse Engineer)
-- ============================================================================
-- Petunjuk Eksekusi:
-- 1. Buka Supabase Dashboard -> SQL Editor -> New Query.
-- 2. Paste seluruh script DDL di bawah ini lalu klik "Run".
-- 3. Seluruh tabel dibuat secara idempotent (CREATE TABLE IF NOT EXISTS).
-- ============================================================================

-- 1. Clean Fact Table (Level Event)
-- Menyimpan seluruh record gempa bumi yang lolos PySpark Data Quality Gates
-- beserta hasil feature engineering (temporal, severity, dan geografi).
CREATE TABLE IF NOT EXISTS earthquakes_clean (
    event_id            VARCHAR(64) PRIMARY KEY,
    event_time_utc      TIMESTAMPTZ NOT NULL,
    utc_date            DATE NOT NULL,
    utc_hour            SMALLINT NOT NULL CHECK (utc_hour BETWEEN 0 AND 23),
    day_of_week         VARCHAR(15) NOT NULL,
    magnitude           DOUBLE PRECISION NOT NULL CHECK (magnitude >= 0),
    magnitude_category  VARCHAR(20) NOT NULL CHECK (magnitude_category IN ('Minor', 'Light', 'Moderate', 'Strong')),
    depth_km            DOUBLE PRECISION NOT NULL CHECK (depth_km >= 0),
    depth_category      VARCHAR(20) NOT NULL CHECK (depth_category IN ('Shallow', 'Intermediate', 'Deep')),
    latitude            DOUBLE PRECISION NOT NULL CHECK (latitude BETWEEN -90 AND 90),
    longitude           DOUBLE PRECISION NOT NULL CHECK (longitude BETWEEN -180 AND 180),
    place_raw           TEXT,
    region              VARCHAR(120) NOT NULL,
    tsunami_flag        SMALLINT NOT NULL DEFAULT 0 CHECK (tsunami_flag IN (0, 1)),
    alert_level         VARCHAR(20) NOT NULL DEFAULT 'none',
    event_type          VARCHAR(50) NOT NULL DEFAULT 'unknown',
    significance        INT NOT NULL DEFAULT 0,
    ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Indeks untuk mempercepat filter dashboard & query analitik
CREATE INDEX IF NOT EXISTS idx_eq_time          ON earthquakes_clean (event_time_utc DESC);
CREATE INDEX IF NOT EXISTS idx_eq_utc_date_hour ON earthquakes_clean (utc_date, utc_hour);
CREATE INDEX IF NOT EXISTS idx_eq_region        ON earthquakes_clean (region);
CREATE INDEX IF NOT EXISTS idx_eq_mag_depth     ON earthquakes_clean (magnitude_category, depth_category);
CREATE INDEX IF NOT EXISTS idx_eq_domain_risk   ON earthquakes_clean (tsunami_flag, alert_level, event_type);


-- 2. Data Quality Quarantine Table
-- Menyimpan record anomali/tidak valid yang ditolak oleh PySpark Quality Gates
-- beserta alasan penolakan spesifik (rejection_reason) untuk audit kualitas data.
CREATE TABLE IF NOT EXISTS earthquakes_quarantine (
    quarantine_id    SERIAL PRIMARY KEY,
    run_id           VARCHAR(64) NOT NULL,
    event_id         VARCHAR(64),
    raw_payload      TEXT,
    rejection_reason TEXT NOT NULL,
    quarantined_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_quarantine_run_id ON earthquakes_quarantine (run_id);
CREATE INDEX IF NOT EXISTS idx_quarantine_reason ON earthquakes_quarantine (rejection_reason);


-- 3. Summary Table: Magnitude Category
-- Agregasi multidimensi berdasarkan tier magnitudo (Minor, Light, Moderate, Strong).
CREATE TABLE IF NOT EXISTS summary_magnitude (
    magnitude_category VARCHAR(20) PRIMARY KEY,
    event_count        INT NOT NULL,
    avg_magnitude      DOUBLE PRECISION,
    max_magnitude      DOUBLE PRECISION,
    avg_depth_km       DOUBLE PRECISION,
    tsunami_events     INT NOT NULL DEFAULT 0,
    avg_significance   DOUBLE PRECISION,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);


-- 4. Summary Table: Depth Category
-- Agregasi multidimensi berdasarkan zona kedalaman (Shallow, Intermediate, Deep).
CREATE TABLE IF NOT EXISTS summary_depth (
    depth_category   VARCHAR(20) PRIMARY KEY,
    event_count      INT NOT NULL,
    avg_magnitude    DOUBLE PRECISION,
    max_magnitude    DOUBLE PRECISION,
    avg_depth_km     DOUBLE PRECISION,
    tsunami_events   INT NOT NULL DEFAULT 0,
    avg_significance DOUBLE PRECISION,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);


-- 5. Summary Table: Temporal (Harian & Per Jam UTC)
-- Agregasi time-series berdasarkan tanggal UTC dan jam UTC (0-23).
CREATE TABLE IF NOT EXISTS summary_temporal (
    utc_date      DATE NOT NULL,
    utc_hour      SMALLINT NOT NULL CHECK (utc_hour BETWEEN 0 AND 23),
    event_count   INT NOT NULL,
    avg_magnitude DOUBLE PRECISION,
    max_magnitude DOUBLE PRECISION,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (utc_date, utc_hour)
);


-- 6. Summary Table: Geografi (Negara / Wilayah)
-- Agregasi spasial berdasarkan label negara/wilayah hasil ekstraksi & normalisasi.
CREATE TABLE IF NOT EXISTS summary_geography (
    region           VARCHAR(120) PRIMARY KEY,
    event_count      INT NOT NULL,
    avg_magnitude    DOUBLE PRECISION,
    max_magnitude    DOUBLE PRECISION,
    avg_depth_km     DOUBLE PRECISION,
    tsunami_events   INT NOT NULL DEFAULT 0,
    avg_significance DOUBLE PRECISION,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);


-- 7. Pipeline Run-Audit Table
-- Mencatat metadata setiap eksekusi ETL (window UTC, volume raw/clean/rejected,
-- durasi eksekusi, serta status SUCCESS/FAILED).
CREATE TABLE IF NOT EXISTS pipeline_run_audit (
    run_id                 VARCHAR(64) PRIMARY KEY,
    window_start_utc       TIMESTAMPTZ NOT NULL,
    window_end_utc         TIMESTAMPTZ NOT NULL,
    raw_count              INT NOT NULL,
    clean_count            INT NOT NULL,
    rejected_count         INT NOT NULL,
    execution_duration_sec DOUBLE PRECISION NOT NULL,
    status                 VARCHAR(20) NOT NULL CHECK (status IN ('SUCCESS', 'FAILED', 'RUNNING')),
    error_message          TEXT,
    executed_at            TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_audit_executed_at ON pipeline_run_audit (executed_at DESC);


-- ============================================================================
-- QUERY VERIFIKASI QA & IDEMPOTENCY (Jalankan di SQL Editor setelah ETL)
-- ============================================================================
/*
-- (A) Verifikasi Total Baris & Nol Duplikat Primary Key pada Fact Table:
SELECT
    COUNT(*)                                       AS total_rows,
    COUNT(DISTINCT event_id)                       AS unique_event_ids,
    COUNT(*) - COUNT(DISTINCT event_id)            AS duplicate_count,
    MIN(event_time_utc) AT TIME ZONE 'UTC'         AS min_event_utc,
    MAX(event_time_utc) AT TIME ZONE 'UTC'         AS max_event_utc
FROM earthquakes_clean;

-- (B) Ringkasan Jumlah Baris Seluruh Tabel Warehouse:
SELECT 'earthquakes_clean'      AS table_name, COUNT(*) AS row_count FROM earthquakes_clean
UNION ALL
SELECT 'earthquakes_quarantine' AS table_name, COUNT(*) AS row_count FROM earthquakes_quarantine
UNION ALL
SELECT 'summary_magnitude'      AS table_name, COUNT(*) AS row_count FROM summary_magnitude
UNION ALL
SELECT 'summary_depth'          AS table_name, COUNT(*) AS row_count FROM summary_depth
UNION ALL
SELECT 'summary_temporal'       AS table_name, COUNT(*) AS row_count FROM summary_temporal
UNION ALL
SELECT 'summary_geography'      AS table_name, COUNT(*) AS row_count FROM summary_geography
UNION ALL
SELECT 'pipeline_run_audit'     AS table_name, COUNT(*) AS row_count FROM pipeline_run_audit;

-- (C) Audit Riwayat Eksekusi Pipeline (termasuk bukti re-run):
SELECT run_id, window_start_utc, window_end_utc, raw_count, clean_count,
       rejected_count, execution_duration_sec, status, executed_at
FROM pipeline_run_audit
ORDER BY executed_at DESC;

-- (D) Breakdown Alasan Quarantine Data Quality:
SELECT rejection_reason, COUNT(*) AS rejected_rows
FROM earthquakes_quarantine
GROUP BY rejection_reason
ORDER BY rejected_rows DESC;
*/
