# OMOP ETL Server

A FastAPI service that transforms FHIR data (from Synthea) to OMOP CDM format and loads it into the ATLAS database.

## Features

- **FHIR to OMOP Transformation**: Converts Synthea-generated FHIR bundles to OMOP CDM 5.3 format
- **Cohort Tracking**: Maintains a sidecar table linking FHIR cohort IDs to OMOP cohort definitions
- **Incremental Loading**: Processes data as it's generated, enabling streaming ETL
- **ACHILLES Integration**: On-demand endpoint to run ACHILLES data characterization

## Architecture

```
┌─────────────────┐     ┌─────────────────┐     ┌─────────────────┐
│  Synthea Server │────▶│  OMOP ETL       │────▶│  ATLAS DB       │
│  (FHIR Bundles) │     │  Server         │     │  (OMOP CDM)     │
└─────────────────┘     └─────────────────┘     └─────────────────┘
                               │
                               ▼
                        ┌─────────────────┐
                        │  ACHILLES       │
                        │  (On-demand)    │
                        └─────────────────┘
```

## API Endpoints

### ETL Operations

- `POST /etl/bundle` - Process a FHIR bundle and load into OMOP
- `POST /etl/cohort/{cohort_id}` - Process all patients in a cohort from HAPI FHIR
- `GET /etl/status/{job_id}` - Get ETL job status

### Cohort Management

- `GET /cohorts` - List all tracked cohorts
- `GET /cohorts/{cohort_id}` - Get cohort details including OMOP mapping
- `DELETE /cohorts/{cohort_id}` - Remove cohort data from OMOP

### ACHILLES

- `POST /achilles/run` - Trigger ACHILLES analysis (runs in background)
- `GET /achilles/status` - Get ACHILLES run status
- `GET /achilles/results` - Get latest ACHILLES results summary

## FHIR to OMOP Mappings

### Overview

| FHIR Resource | OMOP Table | Notes |
|---------------|------------|-------|
| Patient | person | Demographics, race, ethnicity |
| Encounter | visit_occurrence | Visits, admissions |
| Condition | condition_occurrence | Diagnoses |
| MedicationRequest | drug_exposure | Prescriptions |
| Procedure | procedure_occurrence | Clinical procedures |
| Observation (numeric) | measurement | Lab results with units |
| Observation (categorical) | observation | Survey responses, assessments |
| Immunization | drug_exposure | Vaccines |

### Mapping Sources & References

The FHIR to OMOP mappings are based on:

1. **OHDSI Common Data Model Documentation**
   - [OMOP CDM v5.3 Specification](https://ohdsi.github.io/CommonDataModel/cdm53.html)
   - [The Book of OHDSI](https://ohdsi.github.io/TheBookOfOhdsi/)

2. **Synthea ETL References**
   - [Synthea2OMOP-ETL](https://github.com/sudoshi/Synthea2OMOP-ETL) - Modern ETL approach
   - [ETL-Synthea](https://github.com/OHDSI/ETL-Synthea) - Official OHDSI Synthea ETL

3. **FHIR to OMOP Mapping Guides**
   - [OHDSI FHIR Working Group](https://www.ohdsi.org/web/wiki/doku.php?id=documentation:software:webapi:fhir)
   - [HL7 FHIR R4 Specification](https://hl7.org/fhir/R4/)

### Detailed Field Mappings

#### Patient → person

| FHIR Field | OMOP Field | Mapping Logic |
|------------|------------|---------------|
| `id` | `person_source_value` | Direct mapping (truncated to 50 chars) |
| `id` | `person_id` | SHA256 hash converted to integer |
| `birthDate` | `year_of_birth`, `month_of_birth`, `day_of_birth` | Date components extracted |
| `gender` | `gender_concept_id` | male→8507, female→8532 |
| Extension: `us-core-race` | `race_concept_id` | Mapped to OMOP race concepts |
| Extension: `us-core-ethnicity` | `ethnicity_concept_id` | Hispanic→38003563, Not Hispanic→38003564 |

#### Encounter → visit_occurrence

| FHIR Field | OMOP Field | Mapping Logic |
|------------|------------|---------------|
| `id` | `visit_occurrence_id` | SHA256 hash converted to integer |
| `subject.reference` | `person_id` | Patient ID lookup |
| `class.code` | `visit_concept_id` | inpatient→9201, outpatient→9202, emergency→9203 |
| `period.start` | `visit_start_date`, `visit_start_datetime` | ISO date parsing |
| `period.end` | `visit_end_date`, `visit_end_datetime` | ISO date parsing |
| `participant[].individual` | `provider_id` | Practitioner reference lookup |
| `serviceProvider` | `care_site_id` | Organization reference lookup |

#### Condition → condition_occurrence

| FHIR Field | OMOP Field | Mapping Logic |
|------------|------------|---------------|
| `id` | `condition_occurrence_id` | SHA256 hash converted to integer |
| `subject.reference` | `person_id` | Patient ID lookup |
| `code.coding[].code` | `condition_concept_id` | SNOMED/ICD code → OMOP concept via vocabulary |
| `code.coding[].code` | `condition_source_value` | Original code preserved |
| `onsetDateTime` | `condition_start_date` | ISO date parsing |
| `abatementDateTime` | `condition_end_date` | ISO date parsing (if present) |
| `encounter.reference` | `visit_occurrence_id` | Encounter ID lookup |
| `clinicalStatus` | `condition_status_source_value` | active, resolved, etc. |

#### MedicationRequest → drug_exposure

| FHIR Field | OMOP Field | Mapping Logic |
|------------|------------|---------------|
| `id` | `drug_exposure_id` | SHA256 hash converted to integer |
| `subject.reference` | `person_id` | Patient ID lookup |
| `medicationCodeableConcept.coding[].code` | `drug_concept_id` | RxNorm code → OMOP concept |
| `authoredOn` | `drug_exposure_start_date` | ISO date parsing |
| `dispenseRequest.validityPeriod.end` | `drug_exposure_end_date` | ISO date parsing |
| `dispenseRequest.quantity` | `quantity` | Numeric value |
| `dispenseRequest.numberOfRepeatsAllowed` | `refills` | Integer |
| `dispenseRequest.expectedSupplyDuration` | `days_supply` | Duration in days |
| `encounter.reference` | `visit_occurrence_id` | Encounter ID lookup |

#### Immunization → drug_exposure

| FHIR Field | OMOP Field | Mapping Logic |
|------------|------------|---------------|
| `id` | `drug_exposure_id` | SHA256 hash converted to integer |
| `patient.reference` | `person_id` | Patient ID lookup |
| `vaccineCode.coding[].code` | `drug_concept_id` | CVX code → OMOP concept |
| `occurrenceDateTime` | `drug_exposure_start_date`, `drug_exposure_end_date` | Same day for vaccines |
| `lotNumber` | `lot_number` | Direct mapping |
| `encounter.reference` | `visit_occurrence_id` | Encounter ID lookup |

#### Procedure → procedure_occurrence

| FHIR Field | OMOP Field | Mapping Logic |
|------------|------------|---------------|
| `id` | `procedure_occurrence_id` | SHA256 hash converted to integer |
| `subject.reference` | `person_id` | Patient ID lookup |
| `code.coding[].code` | `procedure_concept_id` | SNOMED/CPT code → OMOP concept |
| `performedDateTime` | `procedure_date`, `procedure_datetime` | ISO date parsing |
| `encounter.reference` | `visit_occurrence_id` | Encounter ID lookup |
| `performer[].actor` | `provider_id` | Practitioner reference lookup |

#### Observation → measurement (numeric values with units)

| FHIR Field | OMOP Field | Mapping Logic |
|------------|------------|---------------|
| `id` | `measurement_id` | SHA256 hash converted to integer |
| `subject.reference` | `person_id` | Patient ID lookup |
| `code.coding[].code` | `measurement_concept_id` | LOINC code → OMOP concept |
| `effectiveDateTime` | `measurement_date`, `measurement_datetime` | ISO date parsing |
| `valueQuantity.value` | `value_as_number` | Numeric value |
| `valueQuantity.unit` | `unit_source_value` | Unit string |
| `valueQuantity.code` | `unit_concept_id` | UCUM code → OMOP concept |
| `referenceRange[].low` | `range_low` | Reference range lower bound |
| `referenceRange[].high` | `range_high` | Reference range upper bound |
| `encounter.reference` | `visit_occurrence_id` | Encounter ID lookup |

#### Observation → observation (categorical/text values)

| FHIR Field | OMOP Field | Mapping Logic |
|------------|------------|---------------|
| `id` | `observation_id` | SHA256 hash converted to integer |
| `subject.reference` | `person_id` | Patient ID lookup |
| `code.coding[].code` | `observation_concept_id` | LOINC code → OMOP concept |
| `effectiveDateTime` | `observation_date`, `observation_datetime` | ISO date parsing |
| `valueCodeableConcept` | `value_as_concept_id`, `value_as_string` | Code or text value |
| `valueString` | `value_as_string` | Text value (truncated to 60 chars) |
| `valueBoolean` | `value_as_string` | "true" or "false" |
| `encounter.reference` | `visit_occurrence_id` | Encounter ID lookup |

### Vocabulary Mapping

Source code systems are mapped to OMOP vocabulary IDs:

| FHIR System URI | OMOP Vocabulary ID |
|-----------------|-------------------|
| `http://snomed.info/sct` | SNOMED |
| `http://www.nlm.nih.gov/research/umls/rxnorm` | RxNorm |
| `http://loinc.org` | LOINC |
| `http://hl7.org/fhir/sid/icd-10-cm` | ICD10CM |
| `http://hl7.org/fhir/sid/icd-9-cm` | ICD9CM |
| `http://www.ama-assn.org/go/cpt` | CPT4 |
| `http://hl7.org/fhir/sid/cvx` | CVX |
| `http://hl7.org/fhir/sid/ndc` | NDC |

Concept mapping uses:
1. `vocabulary.source_to_concept_map` for source-to-standard mappings
2. `vocabulary.concept` for direct code lookups
3. `vocabulary.concept_relationship` (Maps to) for standard concept resolution

### ID Generation Strategy

FHIR uses UUID strings; OMOP requires integer IDs. We use:

1. **Deterministic hashing**: SHA256 hash of FHIR ID, first 8 bytes converted to integer
2. **Collision handling**: Modulo 2^31-1 ensures positive 32-bit integers
3. **Mapping table**: `results.fhir_omop_id_map` stores FHIR ID → OMOP ID mappings for reference

### Type Concepts

All records use `type_concept_id = 32817` (EHR) to indicate data originated from electronic health records.

## Configuration

Environment variables:
- `ATLAS_DB_HOST` - PostgreSQL host (default: atlas_db)
- `ATLAS_DB_PORT` - PostgreSQL port (default: 5432)
- `ATLAS_DB_NAME` - Database name (default: ohdsi)
- `ATLAS_DB_USER` - Database user (default: atlas_user)
- `ATLAS_DB_PASSWORD` - Database password (default: atlas_password)
- `HAPI_FHIR_URL` - HAPI FHIR server URL (default: http://hapi:8080/fhir)

## Development

```bash
cd app/omop_etl_server
poetry install
poetry run uvicorn omop_etl_server.main:app --reload
```

## Known Limitations

1. **Vocabulary dependency**: Concept mapping requires OMOP vocabularies to be loaded in the ATLAS database
2. **Unmapped codes**: Codes not found in vocabulary tables get `concept_id = 0` (unknown)
3. **Component observations**: Multi-component observations (e.g., blood pressure) are not yet split into separate measurements
4. **Provider/Location**: Provider and location records are referenced but not fully populated

## References

- [OMOP CDM v5.3](https://ohdsi.github.io/CommonDataModel/cdm53.html)
- [Synthea Synthetic Patient Generator](https://synthetichealth.github.io/synthea/)
- [ATHENA Vocabulary Browser](https://athena.ohdsi.org/)
- [Synthea2OMOP-ETL](https://github.com/sudoshi/Synthea2OMOP-ETL)
- [OHDSI ETL-Synthea](https://github.com/OHDSI/ETL-Synthea)
