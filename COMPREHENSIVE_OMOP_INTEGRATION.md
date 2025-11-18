# Comprehensive Synthea → OMOP Integration

## Overview

This integration provides a **complete ETL pipeline** from Synthea synthetic patient data to OMOP CDM, enabling full-featured ATLAS analytics.

Based on [sudoshi/Synthea2OMOP-ETL](https://github.com/sudoshi/Synthea2OMOP-ETL), adapted for our Docker-based, network-transfer architecture.

## What's Loaded

### Clinical Data Domains
- ✅ **Person** (demographics, gender, race, ethnicity)
- ✅ **Death** (if applicable)
- ✅ **Observation Periods** (patient timeline)
- ✅ **Visit Occurrence** (encounters/visits)
- ✅ **Condition Occurrence** (diagnoses) - SNOMED codes mapped to OMOP concepts
- ✅ **Procedure Occurrence** - SNOMED codes mapped to OMOP concepts
- ✅ **Drug Exposure** (medications) - RxNorm codes mapped to OMOP concepts
- ✅ **Measurement** (numeric labs/vitals) - LOINC codes mapped to OMOP concepts
- ✅ **Observation** (non-numeric clinical facts) - LOINC codes mapped to OMOP concepts
- ⏳ **Device Exposure** (planned)
- ⏳ **Immunizations** (planned)

### Code Mapping
All Synthea codes are automatically mapped to OMOP standard concepts via vocabulary joins:
- **SNOMED CT** → Conditions & Procedures
- **LOINC** → Measurements & Observations
- **RxNorm** → Medications
- **Gender/Race/Ethnicity** → OMOP standard concepts

### Cross-Referencing
- **`cdm_schema.fhir_omop_map`** - Links FHIR UUIDs ↔ OMOP person_ids
- **`cdm_schema.cohort_membership`** - Tracks custom cohorts (separate from ATLAS cohorts)

## Architecture

```
┌─────────┐   FHIR     ┌────────────┐
│ Synthea │──────────▶│ HAPI FHIR  │
│         │            └────────────┘
│         │
│         │   CSV      ┌──────────────────┐
│         │──────────▶│ synthea2omop     │
└─────────┘            │ (Comprehensive)  │
                       │  - Patients      │
                       │  - Encounters    │
                       │  - Conditions    │
                       │  - Procedures    │
                       │  - Medications   │
                       │  - Observations  │
                       └────────┬─────────┘
                                │
                                ▼
                       ┌──────────────┐
                       │  atlas_db    │
                       │  (OMOP CDM)  │
                       └──────┬───────┘
                              │
                              ▼
                       ┌──────────────┐
                       │  Achilles    │
                       │  (Statistics)│
                       └──────┬───────┘
                              │
                              ▼
                       ┌──────────────┐
                       │  ATLAS       │
                       │  (Analytics) │
                       └──────────────┘
```

## Services

### 1. synthea2omop (Comprehensive ETL)
- **Port**: 8008
- **Technology**: Python + FastAPI
- **Function**: Transforms ALL Synthea CSV data to OMOP CDM with proper code mapping
- **Network-based**: Receives CSV files over HTTP (no shared volumes)

### 2. Achilles (Statistics Generator)
- **Technology**: R + OHDSI Achilles package
- **Function**: Generates descriptive statistics for ATLAS dashboards
- **Run Mode**: On-demand (not always running)
- **Results**: Populates `results` schema with analysis tables

## Usage

### Step 1: Generate & Load Data

Generate synthetic patients (automatic OMOP loading):

```bash
# Via API (Synthea server on port 8003)
curl -X POST "http://localhost:8003/synthetic-patients" \
  -H "Content-Type: application/json" \
  -d '{
    "num_patients": 100,
    "num_years": 2,
    "cohort_id": "my-cohort",
    "min_age": 18,
    "max_age": 65
  }'
```

This will:
1. Generate 100 patients
2. Upload FHIR data to HAPI
3. Upload ALL CSV files to synthea2omop
4. Load complete clinical data into OMOP CDM
5. Create FHIR-OMOP cross-references
6. Track cohort membership

### Step 2: Run Achilles

After loading data, generate statistics for ATLAS:

```bash
cd app
docker compose --profile achilles up achilles
```

This runs Achilles analysis which:
- Analyzes all OMOP CDM data
- Generates 200+ statistical analyses
- Populates the `results` schema
- Enables ATLAS dashboards and reports

**Note**: Achilles can take several minutes depending on data size.

### Step 3: View in ATLAS

Access ATLAS: http://localhost:8006/atlas/

Now you'll see:
- ✅ **Data Sources → Person Report** - Demographics, gender, age distributions
- ✅ **Data Sources → Condition Report** - Disease prevalence
- ✅ **Data Sources → Drug Report** - Medication usage
- ✅ **Data Sources → Procedure Report** - Procedure frequencies  
- ✅ **Data Sources → Observation Report** - Lab/vital statistics
- ✅ **Cohort Definitions** - Create complex cohorts using all available data

## Verifying Data Load

### Check OMOP Tables

```bash
docker exec atlas_db psql -U atlas_user -d ohdsi -c "
SELECT 
  'person' as table_name, COUNT(*) as records FROM cdm_schema.person
UNION ALL
SELECT 'visit_occurrence', COUNT(*) FROM cdm_schema.visit_occurrence
UNION ALL
SELECT 'condition_occurrence', COUNT(*) FROM cdm_schema.condition_occurrence
UNION ALL
SELECT 'procedure_occurrence', COUNT(*) FROM cdm_schema.procedure_occurrence
UNION ALL
SELECT 'drug_exposure', COUNT(*) FROM cdm_schema.drug_exposure
UNION ALL
SELECT 'measurement', COUNT(*) FROM cdm_schema.measurement
UNION ALL
SELECT 'observation', COUNT(*) FROM cdm_schema.observation;
"
```

### Check FHIR-OMOP Cross-References

```bash
docker exec atlas_db psql -U atlas_user -d ohdsi -c "
SELECT 
  p.person_id,
  f.fhir_uuid,
  p.gender_concept_id,
  p.year_of_birth
FROM cdm_schema.person p
JOIN cdm_schema.fhir_omop_map f ON p.person_id = f.omop_person_id
LIMIT 5;
"
```

### Check Achilles Results

```bash
docker exec atlas_db psql -U atlas_user -d ohdsi -c "
SELECT analysis_id, analysis_name, COUNT(*) as result_count
FROM results.achilles_analysis a
LEFT JOIN results.achilles_results r ON a.analysis_id = r.analysis_id
GROUP BY a.analysis_id, a.analysis_name
ORDER BY a.analysis_id
LIMIT 10;
"
```

## Code Mapping Examples

### Condition Example (SNOMED)
```
Synthea CSV: CODE="44054006" (Type 2 Diabetes)
     ↓
Vocabulary Lookup: SNOMED "44054006"
     ↓
OMOP: condition_concept_id=201826 (Standard concept)
```

### Medication Example (RxNorm)
```
Synthea CSV: CODE="197361" (Lisinopril 10mg)
     ↓
Vocabulary Lookup: RxNorm "197361"
     ↓
OMOP: drug_concept_id=1308216 (Standard concept)
```

### Measurement Example (LOINC)
```
Synthea CSV: CODE="2339-0" (Glucose)
     ↓
Vocabulary Lookup: LOINC "2339-0"
     ↓
OMOP: measurement_concept_id=3004410 (Standard concept)
```

## Troubleshooting

### ETL Service Errors

Check logs:
```bash
docker logs synthea2omop
```

### Achilles Failures

Check Achilles logs:
```bash
docker logs achilles
```

Common issues:
- **Empty tables**: Achilles needs data to analyze. Generate patients first.
- **Missing vocabulary**: Ensure vocabulary was loaded (`load_vocabulary_docker.sh`)
- **Memory issues**: Reduce batch size or increase Docker memory

### ATLAS Shows "No Data"

1. Verify data is in OMOP:
   ```bash
   docker exec atlas_db psql -U atlas_user -d ohdsi -c "SELECT COUNT(*) FROM cdm_schema.person;"
   ```

2. Run Achilles if not already done:
   ```bash
   docker compose --profile achilles up achilles
   ```

3. Restart WebAPI to pick up new results:
   ```bash
   docker compose restart webapi
   ```

4. Clear browser cache and reload ATLAS

## Re-running Achilles

To regenerate statistics after loading more data:

```bash
docker compose --profile achilles up achilles --force-recreate
```

## Data Persistence

All data persists in:
- **`app/atlas/postgres_data/`** - OMOP CDM, vocabulary, Achilles results
- **`app/hapi/postgres_data/`** - FHIR data

To completely reset:
```bash
docker compose down -v
rm -rf app/atlas/postgres_data/*
rm -rf app/hapi/postgres_data/*
# Then re-initialize with setup scripts
```

## Performance Notes

- **ETL Time**: ~1-2 seconds per patient (includes all domains + mapping)
- **Achilles Time**: 2-5 minutes for 100 patients, 10-30 minutes for 10,000 patients
- **Network Transfer**: CSV files transferred over Docker network (no disk I/O overhead)
- **Batch Processing**: Synthea generates in chunks, each chunk processed independently

## Future Enhancements

- [ ] Add Device Exposure domain
- [ ] Add Care Site and Provider
- [ ] Implement Note and Note NLP
- [ ] Add Measurement units mapping
- [ ] Support for custom concept mappings
- [ ] Incremental Achilles updates (vs full re-run)

## Credits

- **ETL Logic**: Based on [sudoshi/Synthea2OMOP-ETL](https://github.com/sudoshi/Synthea2OMOP-ETL)
- **OMOP CDM**: [OHDSI](https://www.ohdsi.org/)
- **Achilles**: [OHDSI/Achilles](https://github.com/OHDSI/Achilles)
- **Synthea**: [synthetichealth/synthea](https://github.com/synthetichealth/synthea)



