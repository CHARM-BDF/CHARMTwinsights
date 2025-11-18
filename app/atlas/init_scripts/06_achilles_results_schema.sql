-- Achilles Results Schema
-- Creates empty Achilles results tables that ATLAS expects
-- Run Achilles analysis tool later to populate these with actual statistics

CREATE SCHEMA IF NOT EXISTS results;

-- Main Achilles analysis definitions table
CREATE TABLE IF NOT EXISTS results.achilles_analysis (
    analysis_id INT PRIMARY KEY,
    analysis_name VARCHAR(255),
    stratum_1_name VARCHAR(255),
    stratum_2_name VARCHAR(255),
    stratum_3_name VARCHAR(255),
    stratum_4_name VARCHAR(255),
    stratum_5_name VARCHAR(255),
    is_default SMALLINT,
    category VARCHAR(50)
);

-- Achilles results for count-based analyses
CREATE TABLE IF NOT EXISTS results.achilles_results (
    analysis_id INT,
    stratum_1 VARCHAR(255),
    stratum_2 VARCHAR(255),
    stratum_3 VARCHAR(255),
    stratum_4 VARCHAR(255),
    stratum_5 VARCHAR(255),
    count_value BIGINT,
    source_count_value BIGINT
);

CREATE INDEX IF NOT EXISTS idx_achilles_results_analysis_id ON results.achilles_results (analysis_id);

-- Achilles results for distribution analyses
CREATE TABLE IF NOT EXISTS results.achilles_results_dist (
    analysis_id INT,
    stratum_1 VARCHAR(255),
    stratum_2 VARCHAR(255),
    stratum_3 VARCHAR(255),
    stratum_4 VARCHAR(255),
    stratum_5 VARCHAR(255),
    count_value BIGINT,
    min_value FLOAT,
    max_value FLOAT,
    avg_value FLOAT,
    stdev_value FLOAT,
    median_value FLOAT,
    p10_value FLOAT,
    p25_value FLOAT,
    p75_value FLOAT,
    p90_value FLOAT
);

CREATE INDEX IF NOT EXISTS idx_achilles_results_dist_analysis_id ON results.achilles_results_dist (analysis_id);

-- Achilles heel warnings and errors
CREATE TABLE IF NOT EXISTS results.achilles_heel_results (
    id SERIAL PRIMARY KEY,
    analysis_id INT,
    achilles_heel_warning VARCHAR(255),
    rule_id INT,
    record_count BIGINT
);

-- Insert a few basic analysis definitions that ATLAS expects
INSERT INTO results.achilles_analysis (analysis_id, analysis_name, stratum_1_name, is_default, category) VALUES
(1, 'Number of persons', NULL, 1, 'General'),
(2, 'Number of persons by gender', 'gender_concept_id', 1, 'General'),
(3, 'Number of persons by year of birth', 'year_of_birth', 1, 'General')
ON CONFLICT (analysis_id) DO NOTHING;

-- Add a basic person count result
INSERT INTO results.achilles_results (analysis_id, stratum_1, count_value)
SELECT 1, NULL, COUNT(*) FROM cdm_schema.person
ON CONFLICT DO NOTHING;

-- Add basic gender distribution
INSERT INTO results.achilles_results (analysis_id, stratum_1, count_value)
SELECT 2, gender_concept_id::VARCHAR, COUNT(*)
FROM cdm_schema.person
GROUP BY gender_concept_id
ON CONFLICT DO NOTHING;

-- Add basic year of birth distribution  
INSERT INTO results.achilles_results (analysis_id, stratum_1, count_value)
SELECT 3, year_of_birth::VARCHAR, COUNT(*)
FROM cdm_schema.person
GROUP BY year_of_birth
ON CONFLICT DO NOTHING;

COMMENT ON SCHEMA results IS 'Achilles results schema for OMOP CDM descriptive statistics';
COMMENT ON TABLE results.achilles_analysis IS 'Definitions of Achilles analyses';
COMMENT ON TABLE results.achilles_results IS 'Results from Achilles count-based analyses';
COMMENT ON TABLE results.achilles_results_dist IS 'Results from Achilles distribution analyses';



