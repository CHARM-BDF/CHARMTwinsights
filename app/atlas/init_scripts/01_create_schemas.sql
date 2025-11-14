-- Create schemas for OMOP CDM 5.3 and WebAPI
-- This script runs first during PostgreSQL initialization

-- CDM schema for clinical data model tables
CREATE SCHEMA IF NOT EXISTS cdm_schema;

-- Vocabulary schema (can be same as CDM, but separating for clarity)
CREATE SCHEMA IF NOT EXISTS vocabulary;

-- Results schema for cohorts, analysis results, etc.
CREATE SCHEMA IF NOT EXISTS results;

-- Temp schema for temporary tables during cohort generation
CREATE SCHEMA IF NOT EXISTS temp;

-- WebAPI schema (Flyway will manage this, but we create it for safety)
CREATE SCHEMA IF NOT EXISTS webapi;

-- Grant permissions
GRANT ALL ON SCHEMA cdm_schema TO atlas_user;
GRANT ALL ON SCHEMA vocabulary TO atlas_user;
GRANT ALL ON SCHEMA results TO atlas_user;
GRANT ALL ON SCHEMA temp TO atlas_user;
GRANT ALL ON SCHEMA webapi TO atlas_user;

-- Set search path
ALTER DATABASE ohdsi SET search_path TO cdm_schema, vocabulary, results, temp, webapi, public;

