-- Create required tables in results schema for WebAPI
-- These tables are expected by WebAPI Flyway migrations

SET search_path TO results;

-- Cohort characterization results table (required by WebAPI 2.8.0+ migrations)
-- NOTE: fa_type column is required for the migrateEventFAType migration
CREATE TABLE IF NOT EXISTS cc_results (
    cc_generation_id BIGINT NOT NULL,
    analysis_id INTEGER NOT NULL,
    fa_type VARCHAR(255),
    stratum_1 VARCHAR(255),
    stratum_2 VARCHAR(255),
    stratum_3 VARCHAR(255),
    stratum_4 VARCHAR(255),
    stratum_5 VARCHAR(255),
    count_value BIGINT,
    avg_value NUMERIC,
    stdev_value NUMERIC,
    min_value NUMERIC,
    p10_value NUMERIC,
    p25_value NUMERIC,
    median_value NUMERIC,
    p75_value NUMERIC,
    p90_value NUMERIC,
    max_value NUMERIC
);

-- Pathway analysis results (required by WebAPI migrations)
CREATE TABLE IF NOT EXISTS pathway_analysis_events (
    pathway_analysis_generation_id BIGINT NOT NULL,
    target_cohort_id INTEGER NOT NULL,
    combo_id BIGINT NOT NULL,
    subject_id BIGINT NOT NULL,
    ordinal INTEGER,
    cohort_start_date DATE,
    cohort_end_date DATE
);

CREATE TABLE IF NOT EXISTS pathway_analysis_codes (
    pathway_analysis_generation_id BIGINT NOT NULL,
    code BIGINT NOT NULL,
    name VARCHAR(2000),
    is_combo INTEGER
);

CREATE TABLE IF NOT EXISTS pathway_analysis_paths (
    pathway_analysis_generation_id BIGINT NOT NULL,
    target_cohort_id INTEGER NOT NULL,
    step_1 BIGINT,
    step_2 BIGINT,
    step_3 BIGINT,
    step_4 BIGINT,
    step_5 BIGINT,
    step_6 BIGINT,
    step_7 BIGINT,
    step_8 BIGINT,
    step_9 BIGINT,
    step_10 BIGINT,
    count_value BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS pathway_analysis_stats (
    pathway_analysis_generation_id BIGINT NOT NULL,
    target_cohort_id INTEGER NOT NULL,
    target_cohort_count BIGINT,
    pathways_count BIGINT
);

-- Feature extraction results (for cohort characterization)
CREATE TABLE IF NOT EXISTS cohort_features (
    cohort_definition_id BIGINT NOT NULL,
    covariate_id BIGINT NOT NULL,
    sum_value BIGINT NOT NULL,
    average_value NUMERIC NOT NULL
);

CREATE TABLE IF NOT EXISTS cohort_features_ref (
    cohort_definition_id BIGINT NOT NULL,
    covariate_id BIGINT NOT NULL,
    covariate_name VARCHAR(1000),
    analysis_id INTEGER,
    concept_id INTEGER
);

CREATE TABLE IF NOT EXISTS cohort_features_analysis_ref (
    cohort_definition_id BIGINT NOT NULL,
    analysis_id INTEGER NOT NULL,
    analysis_name VARCHAR(1000),
    domain_id VARCHAR(100),
    start_day INTEGER,
    end_day INTEGER,
    is_binary VARCHAR(1),
    missing_means_zero VARCHAR(1)
);

CREATE TABLE IF NOT EXISTS cohort_features_dist (
    cohort_definition_id BIGINT NOT NULL,
    covariate_id BIGINT NOT NULL,
    count_value BIGINT,
    min_value NUMERIC,
    max_value NUMERIC,
    average_value NUMERIC,
    standard_deviation NUMERIC,
    median_value NUMERIC,
    p10_value NUMERIC,
    p25_value NUMERIC,
    p75_value NUMERIC,
    p90_value NUMERIC
);

-- Incidence rate results
CREATE TABLE IF NOT EXISTS ir_analysis_dist (
    analysis_id INTEGER NOT NULL,
    target_id INTEGER NOT NULL,
    outcome_id INTEGER NOT NULL,
    strata_sequence INTEGER,
    dist_type INTEGER NOT NULL,
    total BIGINT NOT NULL,
    avg NUMERIC NOT NULL,
    std_dev NUMERIC NOT NULL,
    min NUMERIC NOT NULL,
    p10 NUMERIC NOT NULL,
    p25 NUMERIC NOT NULL,
    median NUMERIC NOT NULL,
    p75 NUMERIC NOT NULL,
    p90 NUMERIC NOT NULL,
    max NUMERIC NOT NULL
);

CREATE TABLE IF NOT EXISTS ir_strata (
    analysis_id INTEGER NOT NULL,
    strata_sequence INTEGER NOT NULL,
    name VARCHAR(255),
    description VARCHAR(1000)
);

CREATE TABLE IF NOT EXISTS ir_analysis_result (
    analysis_id INTEGER NOT NULL,
    target_id INTEGER NOT NULL,
    outcome_id INTEGER NOT NULL,
    strata_mask BIGINT,
    person_count BIGINT,
    time_at_risk BIGINT,
    cases BIGINT
);

-- Heracles results (for data source characterization)
CREATE TABLE IF NOT EXISTS heracles_results (
    cohort_definition_id BIGINT NOT NULL,
    analysis_id INTEGER NOT NULL,
    stratum_1 VARCHAR(255),
    stratum_2 VARCHAR(255),
    stratum_3 VARCHAR(255),
    stratum_4 VARCHAR(255),
    stratum_5 VARCHAR(255),
    count_value BIGINT,
    last_update_time TIMESTAMP
);

CREATE TABLE IF NOT EXISTS heracles_results_dist (
    cohort_definition_id BIGINT NOT NULL,
    analysis_id INTEGER NOT NULL,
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
    p90_value NUMERIC,
    last_update_time TIMESTAMP
);

CREATE TABLE IF NOT EXISTS heracles_heel_results (
    cohort_definition_id BIGINT NOT NULL,
    analysis_id INTEGER,
    heracles_heel_warning VARCHAR(255),
    last_update_time TIMESTAMP
);

CREATE TABLE IF NOT EXISTS heracles_periods (
    period_id INTEGER NOT NULL PRIMARY KEY,
    period_order INTEGER,
    period_name VARCHAR(255),
    period_type VARCHAR(50),
    period_start_date DATE,
    period_end_date DATE
);

-- Cohort inclusion results
CREATE TABLE IF NOT EXISTS cohort_inclusion (
    cohort_definition_id BIGINT NOT NULL,
    rule_sequence INTEGER NOT NULL,
    name VARCHAR(255),
    description VARCHAR(1000)
);

CREATE TABLE IF NOT EXISTS cohort_inclusion_result (
    cohort_definition_id BIGINT NOT NULL,
    mode_id INTEGER NOT NULL,
    inclusion_rule_mask BIGINT NOT NULL,
    person_count BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS cohort_inclusion_stats (
    cohort_definition_id BIGINT NOT NULL,
    rule_sequence INTEGER NOT NULL,
    mode_id INTEGER NOT NULL,
    person_count BIGINT NOT NULL,
    gain_count BIGINT NOT NULL,
    person_total BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS cohort_summary_stats (
    cohort_definition_id BIGINT NOT NULL,
    mode_id INTEGER NOT NULL,
    base_count BIGINT NOT NULL,
    final_count BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS cohort_censor_stats (
    cohort_definition_id BIGINT NOT NULL,
    lost_count BIGINT NOT NULL
);

-- Grant permissions on all results tables
GRANT ALL ON ALL TABLES IN SCHEMA results TO atlas_user;

-- Reset search path
SET search_path TO cdm_schema, vocabulary, results, temp, webapi, public;

