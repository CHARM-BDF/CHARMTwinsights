-- Cohort Tracking Tables for FHIR-to-OMOP ETL
-- These tables track cohorts imported from Synthea/FHIR and their OMOP mappings

SET search_path TO results;

-- Main cohort tracking table
-- Links FHIR cohort IDs to OMOP cohort definitions
CREATE TABLE IF NOT EXISTS cohort_tracking (
    id SERIAL PRIMARY KEY,
    fhir_cohort_id VARCHAR(64) NOT NULL UNIQUE,
    cohort_definition_id INTEGER,
    cohort_name VARCHAR(255),
    description TEXT,
    source VARCHAR(50) DEFAULT 'synthea',
    status VARCHAR(20) DEFAULT 'pending',  -- pending, running, completed, failed
    patient_count INTEGER DEFAULT 0,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    etl_started_at TIMESTAMP,
    etl_completed_at TIMESTAMP,
    achilles_run_at TIMESTAMP,
    error_message TEXT
);

-- Index for fast lookups by FHIR cohort ID
CREATE INDEX IF NOT EXISTS idx_cohort_tracking_fhir_id 
ON cohort_tracking (fhir_cohort_id);

-- Index for status queries
CREATE INDEX IF NOT EXISTS idx_cohort_tracking_status 
ON cohort_tracking (status);

-- FHIR to OMOP ID mapping table
-- Maps FHIR resource UUIDs to OMOP integer IDs
CREATE TABLE IF NOT EXISTS fhir_omop_id_map (
    id SERIAL PRIMARY KEY,
    fhir_id VARCHAR(64) NOT NULL,
    resource_type VARCHAR(50) NOT NULL,  -- Patient, Encounter, etc.
    omop_id INTEGER NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (fhir_id, resource_type)
);

-- Index for fast ID lookups
CREATE INDEX IF NOT EXISTS idx_fhir_omop_id_map_fhir 
ON fhir_omop_id_map (fhir_id, resource_type);

-- Index for reverse lookups (OMOP to FHIR)
CREATE INDEX IF NOT EXISTS idx_fhir_omop_id_map_omop 
ON fhir_omop_id_map (omop_id, resource_type);

-- ETL job history table
-- Tracks all ETL jobs for auditing
CREATE TABLE IF NOT EXISTS etl_job_history (
    id SERIAL PRIMARY KEY,
    job_id VARCHAR(64) NOT NULL UNIQUE,
    cohort_id VARCHAR(64),
    job_type VARCHAR(50) DEFAULT 'cohort_etl',  -- cohort_etl, bundle_etl, achilles
    status VARCHAR(20) DEFAULT 'queued',  -- queued, running, completed, failed, cancelled
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    started_at TIMESTAMP,
    completed_at TIMESTAMP,
    patients_processed INTEGER DEFAULT 0,
    records_inserted JSONB,  -- JSON with counts per table
    error_message TEXT
);

-- Index for job queries
CREATE INDEX IF NOT EXISTS idx_etl_job_history_status 
ON etl_job_history (status);

CREATE INDEX IF NOT EXISTS idx_etl_job_history_cohort 
ON etl_job_history (cohort_id);

-- ACHILLES results table (simplified version)
-- Full ACHILLES creates many tables; this is a basic summary table
CREATE TABLE IF NOT EXISTS achilles_results (
    analysis_id INTEGER,
    stratum_1 VARCHAR(255),
    stratum_2 VARCHAR(255),
    stratum_3 VARCHAR(255),
    stratum_4 VARCHAR(255),
    stratum_5 VARCHAR(255),
    count_value BIGINT
);

-- Index for ACHILLES result queries
CREATE INDEX IF NOT EXISTS idx_achilles_results_analysis 
ON achilles_results (analysis_id);

-- ACHILLES analysis descriptions
CREATE TABLE IF NOT EXISTS achilles_analysis (
    analysis_id INTEGER PRIMARY KEY,
    analysis_name VARCHAR(255),
    stratum_1_name VARCHAR(255),
    stratum_2_name VARCHAR(255),
    stratum_3_name VARCHAR(255),
    stratum_4_name VARCHAR(255),
    stratum_5_name VARCHAR(255),
    is_default BOOLEAN DEFAULT TRUE,
    category VARCHAR(255)
);

-- Insert common analysis definitions
INSERT INTO achilles_analysis (analysis_id, analysis_name, category) VALUES
    (0, 'Total person count', 'Person'),
    (1, 'Person count by gender', 'Person'),
    (2, 'Person count by year of birth', 'Person'),
    (3, 'Person count by race', 'Person'),
    (4, 'Person count by ethnicity', 'Person'),
    (101, 'Visit count by visit concept', 'Visit'),
    (200, 'Total condition occurrence count', 'Condition'),
    (400, 'Total drug exposure count', 'Drug'),
    (600, 'Total procedure occurrence count', 'Procedure'),
    (800, 'Total measurement count', 'Measurement'),
    (900, 'Total observation count', 'Observation')
ON CONFLICT (analysis_id) DO NOTHING;

-- Grant permissions
GRANT ALL ON TABLE cohort_tracking TO atlas_user;
GRANT ALL ON TABLE fhir_omop_id_map TO atlas_user;
GRANT ALL ON TABLE etl_job_history TO atlas_user;
GRANT ALL ON TABLE achilles_results TO atlas_user;
GRANT ALL ON TABLE achilles_analysis TO atlas_user;

GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA results TO atlas_user;

-- Reset search path
SET search_path TO cdm_schema, vocabulary, results, temp, webapi, public;



