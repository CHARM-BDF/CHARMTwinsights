# Synthea2OMOP ETL Service

This service converts Synthea-generated CSV files into OMOP Common Data Model (CDM) format and loads them into the ATLAS database.

## Overview

The synthea2omop service is a FastAPI application that:
- Accepts HTTP requests to process Synthea CSV files
- Loads patient demographics and encounters into OMOP CDM tables
- Returns mappings of FHIR UUIDs to OMOP person_ids
- Enables cross-referencing between HAPI FHIR and ATLAS databases

## Architecture

```
synthea_server → Generates CSV → synthea2omop service → atlas_db
                     ↓
               Generates FHIR → HAPI FHIR server
```

## API Endpoints

### POST /etl
Load Synthea CSV files into OMOP CDM.

**Request:**
```json
{
  "csv_dir": "/path/to/synthea/csv/files",
  "cohort_id": "cohort-123"  // optional
}
```

**Response:**
```json
{
  "success": true,
  "message": "Successfully loaded 100 patients into OMOP",
  "patients_loaded": 100,
  "uuid_to_person_id_map": {
    "uuid-1": 1,
    "uuid-2": 2,
    ...
  }
}
```

### GET /health
Health check endpoint.

### GET /
Service information and available endpoints.

## Database Tables

### OMOP CDM Tables (Populated)
- `cdm_schema.person` - Patient demographics
- `cdm_schema.observation_period` - Patient observation periods
- `cdm_schema.visit_occurrence` - Patient encounters

### Custom Linking Tables (Populated)
- `cdm_schema.fhir_omop_map` - Links FHIR UUIDs to OMOP person_ids
- `cdm_schema.cohort_membership` - Tracks cohort memberships

## Environment Variables

- `DB_HOST` - PostgreSQL host (default: `atlas_db`)
- `DB_PORT` - PostgreSQL port (default: `5432`)
- `DB_NAME` - Database name (default: `ohdsi`)
- `DB_USER` - Database user (default: `atlas_user`)
- `DB_PASSWORD` - Database password (default: `atlas_password`)
- `CDM_SCHEMA` - OMOP CDM schema (default: `cdm_schema`)
- `VOCAB_SCHEMA` - Vocabulary schema (default: `vocabulary`)

## Current Implementation Status

### ✅ Implemented
- Patient demographics loading
- Encounter/visit loading
- FHIR UUID to OMOP ID mapping
- Basic concept mapping (gender, race, ethnicity, visit types)

### 🚧 Future Enhancements
- Conditions (diagnoses)
- Procedures
- Medications (drug exposures)
- Observations (lab results, vitals)
- More sophisticated concept mapping using vocabulary tables
- Integration with actual Synthea2OMOP-ETL project for completeness

## Development

### Building
```bash
docker build -t synthea2omop ./synthea2omop
```

### Running Standalone
```bash
docker run -p 8008:8000 \
  -e DB_HOST=atlas_db \
  -e DB_PASSWORD=atlas_password \
  synthea2omop
```

### Testing
```bash
curl -X POST http://localhost:8008/etl \
  -H "Content-Type: application/json" \
  -d '{"csv_dir": "/path/to/csv"}'
```

## Integration Flow

1. User requests patient generation via `synthea_server`
2. Synthea generates both FHIR and CSV output
3. FHIR data uploaded to HAPI FHIR server
4. `synthea_server` calls this service with CSV directory path
5. Service loads CSV data into OMOP CDM tables
6. Returns mapping of FHIR UUIDs → OMOP person_ids
7. `synthea_server` stores mapping in `fhir_omop_map` table
8. `synthea_server` stores cohort membership in `cohort_membership` table

## Cross-Database Queries

With the mappings in place, you can query across both databases:

```sql
-- Find OMOP person_id for a FHIR patient UUID
SELECT omop_person_id 
FROM cdm_schema.fhir_omop_map 
WHERE fhir_uuid = 'patient-uuid-here';

-- Find all OMOP persons in a cohort
SELECT om.omop_person_id, p.gender_concept_id, p.year_of_birth
FROM cdm_schema.cohort_membership cm
JOIN cdm_schema.person p ON cm.omop_person_id = p.person_id
WHERE cm.cohort_id = 'cohort-123';

-- Cross-reference: FHIR patients with their OMOP data
SELECT fm.fhir_uuid, fm.omop_person_id, 
       p.year_of_birth, p.gender_concept_id
FROM cdm_schema.fhir_omop_map fm
JOIN cdm_schema.person p ON fm.omop_person_id = p.person_id;
```

## Troubleshooting

### Service not responding
```bash
docker logs synthea2omop
curl http://localhost:8008/health
```

### Database connection errors
Check environment variables and atlas_db connectivity:
```bash
docker exec synthea2omop env | grep DB_
docker exec synthea2omop psql -h atlas_db -U atlas_user -d ohdsi -c "SELECT 1"
```

### CSV files not found
Ensure CSV directory path is accessible from within the container.
The path should be to the mounted volume or shared directory.

## References

- [OMOP CDM v5.3](https://ohdsi.github.io/CommonDataModel/cdm53.html)
- [Synthea](https://github.com/synthetichealth/synthea)
- [Synthea2OMOP-ETL](https://github.com/sudoshi/Synthea2OMOP-ETL) (inspiration)



