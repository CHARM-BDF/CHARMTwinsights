-- ACHILLES tables and analysis definitions for ATLAS
-- These tables are required for ATLAS Data Sources and Search record counts

SET search_path TO results;

-- achilles_results: Core table for ACHILLES analysis results
CREATE TABLE IF NOT EXISTS achilles_results (
    analysis_id INTEGER,
    stratum_1 VARCHAR(255),
    stratum_2 VARCHAR(255),
    stratum_3 VARCHAR(255),
    stratum_4 VARCHAR(255),
    stratum_5 VARCHAR(255),
    count_value BIGINT
);

-- achilles_results_dist: Distribution statistics
CREATE TABLE IF NOT EXISTS achilles_results_dist (
    analysis_id INTEGER,
    stratum_1 VARCHAR(255),
    stratum_2 VARCHAR(255),
    stratum_3 VARCHAR(255),
    stratum_4 VARCHAR(255),
    stratum_5 VARCHAR(255),
    count_value BIGINT,
    min_value NUMERIC,
    max_value NUMERIC,
    avg_value NUMERIC,
    stdev_value NUMERIC,
    median_value NUMERIC,
    p10_value NUMERIC,
    p25_value NUMERIC,
    p75_value NUMERIC,
    p90_value NUMERIC
);

-- achilles_analysis: Describes each analysis ID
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

-- achilles_heel_results: Data quality issues
CREATE TABLE IF NOT EXISTS achilles_heel_results (
    analysis_id INTEGER,
    achilles_heel_warning VARCHAR(255),
    rule_id INTEGER,
    record_count BIGINT
);

-- concept_hierarchy: Required for treemap/record count displays
CREATE TABLE IF NOT EXISTS concept_hierarchy (
    concept_id INTEGER NOT NULL,
    concept_name VARCHAR(400) NOT NULL,
    treemap VARCHAR(20),
    concept_hierarchy_type VARCHAR(20),
    level1_concept_name VARCHAR(255),
    level2_concept_name VARCHAR(255),
    level3_concept_name VARCHAR(255),
    level4_concept_name VARCHAR(255)
);

-- Create indices for performance
CREATE INDEX IF NOT EXISTS idx_achilles_results_analysis ON achilles_results (analysis_id);
CREATE INDEX IF NOT EXISTS idx_achilles_results_stratum1 ON achilles_results (stratum_1);
CREATE INDEX IF NOT EXISTS idx_achilles_results_dist_analysis ON achilles_results_dist (analysis_id);
CREATE INDEX IF NOT EXISTS idx_concept_hierarchy_concept ON concept_hierarchy (concept_id);
CREATE INDEX IF NOT EXISTS idx_concept_hierarchy_treemap ON concept_hierarchy (treemap);

-- Seed achilles_analysis with standard analysis definitions
-- These define what each analysis_id means
INSERT INTO achilles_analysis (analysis_id, analysis_name, stratum_1_name, is_default, category) VALUES
-- Person analyses
(0, 'Total person count', NULL, true, 'Person'),
(1, 'Person count by gender', 'gender_concept_id', true, 'Person'),
(2, 'Person count by year of birth', 'year_of_birth', true, 'Person'),
(3, 'Person count by race', 'race_concept_id', true, 'Person'),
(4, 'Person count by ethnicity', 'ethnicity_concept_id', true, 'Person'),
(5, 'Person count by location', 'location_id', true, 'Person'),
-- Visit analyses
(101, 'Visit occurrence count by visit type', 'visit_concept_id', true, 'Visit'),
(111, 'Persons with at least one visit', NULL, true, 'Visit'),
-- Condition analyses
(200, 'Total condition occurrence count', NULL, true, 'Condition'),
(401, 'Condition occurrence count by concept_id', 'condition_concept_id', true, 'Condition'),
-- Drug analyses
(400, 'Total drug exposure count', NULL, true, 'Drug'),
(701, 'Drug exposure count by concept_id', 'drug_concept_id', true, 'Drug'),
-- Procedure analyses
(600, 'Total procedure occurrence count', NULL, true, 'Procedure'),
(601, 'Procedure occurrence count by concept_id', 'procedure_concept_id', true, 'Procedure'),
-- Measurement analyses
(800, 'Total measurement count', NULL, true, 'Measurement'),
(801, 'Measurement count by concept_id', 'measurement_concept_id', true, 'Measurement'),
-- Observation analyses
(900, 'Total observation count', NULL, true, 'Observation'),
(901, 'Observation count by concept_id', 'observation_concept_id', true, 'Observation')
ON CONFLICT (analysis_id) DO NOTHING;

-- Reset search path
SET search_path TO cdm_schema, vocabulary, results, temp, webapi, public;



