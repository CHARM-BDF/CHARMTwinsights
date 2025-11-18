# Synthea → OMOP Integration Summary

## Overview

Successfully integrated automatic OMOP CDM data loading into the synthetic patient generation workflow. When users generate synthetic patients, data now flows simultaneously to both HAPI FHIR and ATLAS/OMOP databases, with cross-reference tables enabling seamless queries across both systems.

## What Was Implemented

### 1. New Docker Service: `synthea2omop`

**Location**: `app/synthea2omop/`

A FastAPI-based ETL service that converts Synthea CSV output to OMOP CDM format.

**Key Files**:
- `Dockerfile` - Container configuration
- `requirements.txt` - Python dependencies
- `etl_service.py` - FastAPI HTTP endpoints
- `etl_wrapper.py` - ETL logic for CSV → OMOP conversion
- `README.md` - Service documentation

**Features**:
- HTTP API endpoint `/etl` for processing CSV directories
- Loads patient demographics into `cdm_schema.person`
- Loads encounters into `cdm_schema.visit_occurrence`
- Creates observation periods automatically
- Maps Synthea UUIDs to OMOP integer person_ids
- Returns mappings for storage in cross-reference tables

**Port**: 8008

### 2. Custom Database Tables

**Location**: `app/atlas/init_scripts/05_custom_tables.sql`

Added two custom tables to `atlas_db` for cross-database linking:

#### `cdm_schema.fhir_omop_map`
Links FHIR Patient UUIDs to OMOP person_ids.

```sql
CREATE TABLE cdm_schema.fhir_omop_map (
    fhir_uuid VARCHAR(36) PRIMARY KEY,
    omop_person_id INTEGER REFERENCES cdm_schema.person(person_id),
    created_at TIMESTAMP,
    updated_at TIMESTAMP
);
```

**Purpose**: Enable queries that join FHIR data (in HAPI) with OMOP data (in ATLAS)

#### `cdm_schema.cohort_membership`
Tracks which OMOP persons belong to which cohorts (separate from ATLAS's complex cohort definitions).

```sql
CREATE TABLE cdm_schema.cohort_membership (
    id SERIAL PRIMARY KEY,
    cohort_id VARCHAR(64) NOT NULL,
    omop_person_id INTEGER REFERENCES cdm_schema.person(person_id),
    added_at TIMESTAMP,
    UNIQUE(cohort_id, omop_person_id)
);
```

**Purpose**: Maintain simple cohort groupings without interfering with ATLAS's logic-based cohort system

### 3. Modified `synthea_server`

**Location**: `app/synthea_server/synthea-pyserver/main.py`

**Key Changes**:

1. **Dual Export**: Modified `run_synthea()` to always generate both FHIR and CSV formats simultaneously
   - Changed from single `exporter` parameter to always enabling both
   - Returns `(temp_dir, fhir_dir, csv_dir)` instead of `(temp_dir, output_dir)`

2. **New Functions** (lines 676-805):
   - `load_csv_to_omop()` - Calls synthea2omop service via HTTP
   - `get_atlas_db_connection()` - PostgreSQL connection helper
   - `store_fhir_omop_mappings()` - Stores UUID→person_id mappings
   - `store_cohort_memberships()` - Records cohort assignments

3. **Updated Workflow** in `process_generation_job()`:
   ```python
   # Generate both FHIR and CSV
   temp_dir, fhir_dir, csv_dir = await run_synthea(...)
   
   # Upload FHIR to HAPI (existing)
   chunk_patient_ids = await upload_chunk_to_hapi(fhir_dir, ...)
   
   # NEW: Load CSV to OMOP
   omop_result = await load_csv_to_omop(csv_dir, ...)
   
   # NEW: Store cross-reference mappings
   await store_fhir_omop_mappings(omop_result["uuid_to_person_id_map"])
   await store_cohort_memberships(cohort_id, omop_result["omop_person_ids"])
   ```

4. **Added Dependency**: psycopg2-binary for PostgreSQL connections

### 4. Docker Compose Updates

**Files Modified**:
- `app/docker-compose.yml` - Added synthea2omop service (lines 208-224)
- `app/docker-compose.override.yaml` - Added port mapping for development

**Configuration**:
```yaml
synthea2omop:
  build: ./synthea2omop
  depends_on:
    atlas_db:
      condition: service_healthy
  environment:
    DB_HOST: atlas_db
    DB_PORT: 5432
    DB_NAME: ohdsi
    DB_USER: atlas_user
    DB_PASSWORD: atlas_password
  ports:
    - "8008:8000"
```

### 5. Documentation Updates

**Files Modified**:
- `README.md` - Updated architecture, features, synthetic data section
- `app/synthea2omop/README.md` - New comprehensive service documentation

**Key Additions**:
- Architecture descriptions for new services
- Cross-database query examples
- ETL process documentation
- Dual-export data flow explanation

## Data Flow

```
User Request (Generate Patients)
        ↓
synthea_server
        ↓
    Synthea
        ├─→ FHIR JSON files ──→ HAPI FHIR ──→ hapi_db (PostgreSQL)
        │                            ↓
        │                      Group/Cohort created
        └─→ CSV files ──→ synthea2omop ──→ atlas_db (PostgreSQL)
                                ↓               ├─→ person table
                                ↓               ├─→ visit_occurrence
                                ↓               ├─→ observation_period
                                ↓               ├─→ fhir_omop_map
                                ↓               └─→ cohort_membership
                          Returns UUID→ID map
                                ↓
                         synthea_server
                         stores mappings
```

## Current OMOP Support

### ✅ Fully Implemented
- **Patient Demographics**: Gender, race, ethnicity, birth date
- **Observation Periods**: Automatic from birth to death/present
- **Encounters**: Visit types (inpatient, outpatient, emergency)
- **Cross-Reference Tables**: FHIR↔OMOP linking
- **Cohort Tracking**: Simple cohort membership records

### 🚧 Not Yet Implemented (Future Work)
- Conditions/Diagnoses
- Procedures
- Medications/Drug Exposures
- Observations (labs, vitals)
- Advanced concept mapping via vocabulary tables
- Death records
- Payer/cost information

## Cross-Database Query Examples

### Find OMOP person_id for FHIR patient
```sql
SELECT omop_person_id 
FROM cdm_schema.fhir_omop_map 
WHERE fhir_uuid = 'a1b2c3d4-...';
```

### Get all patients in a cohort with their OMOP data
```sql
SELECT 
    cm.cohort_id,
    p.person_id,
    p.year_of_birth,
    p.gender_concept_id,
    COUNT(vo.visit_occurrence_id) as visit_count
FROM cdm_schema.cohort_membership cm
JOIN cdm_schema.person p ON cm.omop_person_id = p.person_id
LEFT JOIN cdm_schema.visit_occurrence vo ON p.person_id = vo.person_id
WHERE cm.cohort_id = 'cohort1'
GROUP BY cm.cohort_id, p.person_id, p.year_of_birth, p.gender_concept_id;
```

### Join FHIR and OMOP data
```sql
-- This query would combine HAPI FHIR data with OMOP data
-- (requires federation or manual join via application logic)
SELECT 
    fm.fhir_uuid,
    fm.omop_person_id,
    p.year_of_birth,
    p.gender_concept_id,
    cm.cohort_id
FROM cdm_schema.fhir_omop_map fm
JOIN cdm_schema.person p ON fm.omop_person_id = p.person_id
LEFT JOIN cdm_schema.cohort_membership cm ON p.person_id = cm.omop_person_id;
```

## Testing the Integration

### 1. Start Services
```bash
cd app
docker compose up -d
```

### 2. Wait for Initialization
```bash
# Check synthea2omop service
curl http://localhost:8008/health

# Check atlas_db has custom tables
docker exec -i atlas_db psql -U atlas_user -d ohdsi -c "\dt cdm_schema.fhir_omop_map"
```

### 3. Generate Test Patients
```bash
# Generate 10 patients
curl -X POST "http://localhost:8000/synthetic/synthea/generate-synthetic-patients?num_patients=10&cohort_id=test-cohort"
```

### 4. Verify Data in Both Systems

**Check HAPI FHIR**:
```bash
curl http://localhost:8080/fhir/Patient?_count=100
```

**Check OMOP CDM**:
```sql
docker exec -i atlas_db psql -U atlas_user -d ohdsi <<EOF
SELECT COUNT(*) as patient_count FROM cdm_schema.person;
SELECT COUNT(*) as mapping_count FROM cdm_schema.fhir_omop_map;
SELECT COUNT(*) as cohort_members FROM cdm_schema.cohort_membership WHERE cohort_id = 'test-cohort';
EOF
```

### 5. Test Cross-Reference
```sql
docker exec -i atlas_db psql -U atlas_user -d ohdsi <<EOF
SELECT 
    fm.fhir_uuid,
    fm.omop_person_id,
    p.year_of_birth,
    p.gender_concept_id
FROM cdm_schema.fhir_omop_map fm
JOIN cdm_schema.person p ON fm.omop_person_id = p.person_id
LIMIT 5;
EOF
```

## Known Limitations

1. **Simplified ETL**: Current implementation only loads patients and encounters, not full clinical data
2. **Concept Mapping**: Uses hardcoded mappings instead of dynamic vocabulary lookups
3. **Error Handling**: OMOP loading failures don't block FHIR uploads (by design, but could mask issues)
4. **Performance**: Each chunk adds ~10-30 seconds for OMOP ETL processing
5. **Vocabulary Integration**: Doesn't yet leverage existing ATLAS vocabularies for concept mapping

## Future Enhancements

### Short Term
1. Add conditions/diagnoses loading
2. Add medications/drug exposures
3. Add observations (labs, vitals)
4. Improve concept mapping using vocabulary tables

### Medium Term
1. Integrate full [Synthea2OMOP-ETL](https://github.com/sudoshi/Synthea2OMOP-ETL) project
2. Add data quality checks and validation
3. Implement incremental loading/updates
4. Add performance monitoring and optimization

### Long Term
1. Bidirectional sync (OMOP → FHIR)
2. Real-time ETL processing
3. Advanced analytics combining FHIR and OMOP data
4. User interface for cross-database queries

## Troubleshooting

### Synthea2OMOP service not starting
```bash
docker logs synthea2omop
docker compose ps synthea2omop
```

### No data in OMOP tables after generation
```bash
# Check if ETL was called
docker logs synthea_server 2>&1 | grep "Loading to OMOP"

# Check synthea2omop logs
docker logs synthea2omop

# Verify custom tables exist
docker exec atlas_db psql -U atlas_user -d ohdsi -c "\dt cdm_schema.*"
```

### Cross-reference tables empty
```bash
# Check if mappings were stored
docker logs synthea_server 2>&1 | grep "FHIR-OMOP mappings"

# Check table contents
docker exec atlas_db psql -U atlas_user -d ohdsi -c "SELECT COUNT(*) FROM cdm_schema.fhir_omop_map;"
```

### Performance issues
- Check chunk size (default 100 patients)
- Monitor Docker resource usage
- Review ETL processing time in logs
- Consider making OMOP loading optional via flag

## References

- [OMOP CDM v5.3 Documentation](https://ohdsi.github.io/CommonDataModel/cdm53.html)
- [OHDSI ATLAS](https://github.com/OHDSI/Atlas)
- [Synthea2OMOP-ETL Project](https://github.com/sudoshi/Synthea2OMOP-ETL)
- [Synthea](https://github.com/synthetichealth/synthea)
- Service Documentation: `app/synthea2omop/README.md`
- ATLAS Setup: `app/atlas/README.md`



