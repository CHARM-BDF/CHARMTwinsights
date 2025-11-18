-- Custom tables for CHARMTwinsights integration
-- These tables link FHIR data (in HAPI) with OMOP data (in ATLAS)

-- Map FHIR UUIDs to OMOP integer person IDs
-- Allows cross-referencing patients between HAPI FHIR and OMOP CDM
CREATE TABLE IF NOT EXISTS cdm_schema.fhir_omop_map (
    fhir_uuid VARCHAR(36) PRIMARY KEY,
    omop_person_id INTEGER REFERENCES cdm_schema.person(person_id) ON DELETE CASCADE,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Track cohort memberships outside of OMOP's cohort table
-- This keeps our simple cohort concept separate from ATLAS's complex logic-based cohorts
CREATE TABLE IF NOT EXISTS cdm_schema.cohort_membership (
    id SERIAL PRIMARY KEY,
    cohort_id VARCHAR(64) NOT NULL,
    omop_person_id INTEGER REFERENCES cdm_schema.person(person_id) ON DELETE CASCADE,
    added_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    UNIQUE(cohort_id, omop_person_id)
);

-- Indexes for efficient lookups
CREATE INDEX IF NOT EXISTS idx_fhir_omop_map_omop_id ON cdm_schema.fhir_omop_map(omop_person_id);
CREATE INDEX IF NOT EXISTS idx_cohort_membership_cohort ON cdm_schema.cohort_membership(cohort_id);
CREATE INDEX IF NOT EXISTS idx_cohort_membership_person ON cdm_schema.cohort_membership(omop_person_id);

-- Grant permissions
GRANT SELECT, INSERT, UPDATE, DELETE ON cdm_schema.fhir_omop_map TO atlas_user;
GRANT SELECT, INSERT, UPDATE, DELETE ON cdm_schema.cohort_membership TO atlas_user;
GRANT USAGE, SELECT ON SEQUENCE cdm_schema.cohort_membership_id_seq TO atlas_user;

-- Comments for documentation
COMMENT ON TABLE cdm_schema.fhir_omop_map IS 'Links FHIR Patient UUIDs to OMOP person_id for cross-database queries';
COMMENT ON TABLE cdm_schema.cohort_membership IS 'Tracks which OMOP persons belong to which cohorts (separate from ATLAS cohort definitions)';



