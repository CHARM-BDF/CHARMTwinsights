"""
Comprehensive Synthea to OMOP ETL
Based on https://github.com/sudoshi/Synthea2OMOP-ETL
Adapted for network-based CSV transfer in Docker environment
"""

import logging
import psycopg2
import pandas as pd
from datetime import datetime
from typing import Dict, List, Optional, Tuple
from io import StringIO

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class ComprehensiveSyntheaETL:
    """
    Comprehensive ETL for all Synthea data to OMOP CDM
    Handles: Person, Conditions, Procedures, Medications, Measurements, 
             Observations, Encounters, Allergies, Devices, Immunizations
    """
    
    def __init__(self, db_config: dict):
        self.db_config = db_config
        
    def connect_db(self):
        """Create database connection"""
        return psycopg2.connect(**self.db_config)
    
    def process_csv_bundle(self, csv_files: Dict[str, str], cohort_id: Optional[str] = None) -> Dict[str, int]:
        """
        Process a complete bundle of Synthea CSV files
        
        Args:
            csv_files: Dict of {filename: csv_content_string}
            cohort_id: Optional cohort identifier
            
        Returns:
            Dict with processing statistics
        """
        stats = {
            'patients_loaded': 0,
            'conditions_loaded': 0,
            'procedures_loaded': 0,
            'medications_loaded': 0,
            'observations_loaded': 0,
            'encounters_loaded': 0,
            'uuid_to_person_id_map': {}
        }
        
        with self.connect_db() as conn:
            # Step 1: Load patients and create UUID mappings
            if 'patients.csv' in csv_files:
                person_map = self._load_patients(csv_files['patients.csv'], conn, cohort_id)
                stats['uuid_to_person_id_map'] = person_map
                stats['patients_loaded'] = len(person_map)
                logger.info(f"Loaded {len(person_map)} patients")
            
            # Step 2: Load encounters (visits) - needed for FK relationships
            if 'encounters.csv' in csv_files and stats['patients_loaded'] > 0:
                visit_map = self._load_encounters(
                    csv_files['encounters.csv'], 
                    conn, 
                    stats['uuid_to_person_id_map']
                )
                stats['encounters_loaded'] = len(visit_map)
                logger.info(f"Loaded {len(visit_map)} encounters")
                
                # Step 3: Load clinical events that reference encounters
                if 'conditions.csv' in csv_files:
                    stats['conditions_loaded'] = self._load_conditions(
                        csv_files['conditions.csv'], conn, 
                        stats['uuid_to_person_id_map'], visit_map
                    )
                    
                if 'procedures.csv' in csv_files:
                    stats['procedures_loaded'] = self._load_procedures(
                        csv_files['procedures.csv'], conn,
                        stats['uuid_to_person_id_map'], visit_map
                    )
                    
                if 'medications.csv' in csv_files:
                    stats['medications_loaded'] = self._load_medications(
                        csv_files['medications.csv'], conn,
                        stats['uuid_to_person_id_map'], visit_map
                    )
                    
                if 'observations.csv' in csv_files:
                    stats['observations_loaded'] = self._load_observations(
                        csv_files['observations.csv'], conn,
                        stats['uuid_to_person_id_map'], visit_map
                    )
            
            conn.commit()
            
        return stats
    
    def _load_patients(self, csv_content: str, conn, cohort_id: Optional[str] = None) -> Dict[str, int]:
        """Load patients from CSV content into person table"""
        df = pd.read_csv(StringIO(csv_content), parse_dates=['BIRTHDATE', 'DEATHDATE'])
        logger.info(f"Processing {len(df)} patients")
        
        uuid_to_person_id = {}
        
        with conn.cursor() as cur:
            # Get next person_id
            cur.execute("SELECT COALESCE(MAX(person_id), 0) + 1 FROM cdm_schema.person")
            next_person_id = cur.fetchone()[0]
            
            for idx, row in df.iterrows():
                person_id = next_person_id + idx
                synthea_uuid = str(row.get('Id', row.get('ID', '')))
                uuid_to_person_id[synthea_uuid] = person_id
                
                # Map gender using vocabulary
                gender_code = row['GENDER']
                cur.execute("""
                    SELECT concept_id FROM vocabulary.concept 
                    WHERE concept_code = %s AND vocabulary_id = 'Gender' 
                    AND standard_concept = 'S' LIMIT 1
                """, (gender_code,))
                gender_result = cur.fetchone()
                gender_concept_id = gender_result[0] if gender_result else 0
                
                # Map race using vocabulary
                race_code = row['RACE']
                cur.execute("""
                    SELECT concept_id FROM vocabulary.concept 
                    WHERE concept_name = %s AND vocabulary_id = 'Race'
                    AND standard_concept = 'S' LIMIT 1
                """, (race_code,))
                race_result = cur.fetchone()
                race_concept_id = race_result[0] if race_result else 0
                
                # Map ethnicity
                ethnicity_code = row['ETHNICITY']
                cur.execute("""
                    SELECT concept_id FROM vocabulary.concept 
                    WHERE concept_name = %s AND vocabulary_id = 'Ethnicity'
                    AND standard_concept = 'S' LIMIT 1
                """, (ethnicity_code,))
                ethnicity_result = cur.fetchone()
                ethnicity_concept_id = ethnicity_result[0] if ethnicity_result else 0
                
                birth_date = pd.to_datetime(row['BIRTHDATE'])
                death_date = pd.to_datetime(row['DEATHDATE']) if pd.notna(row['DEATHDATE']) else None
                
                # Insert person
                cur.execute("""
                    INSERT INTO cdm_schema.person (
                        person_id, gender_concept_id, year_of_birth, month_of_birth, day_of_birth,
                        birth_datetime, race_concept_id, ethnicity_concept_id,
                        person_source_value, gender_source_value, race_source_value, ethnicity_source_value
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """, (
                    person_id, gender_concept_id, birth_date.year, birth_date.month, birth_date.day,
                    birth_date, race_concept_id, ethnicity_concept_id,
                    synthea_uuid, gender_code, race_code, ethnicity_code
                ))
                
                # Insert death if applicable
                if death_date:
                    cur.execute("""
                        INSERT INTO cdm_schema.death (
                            person_id, death_date, death_datetime, death_type_concept_id
                        ) VALUES (%s, %s, %s, 32817)
                    """, (person_id, death_date.date(), death_date))
                
                # Insert observation_period (birth to death or current date)
                cur.execute("SELECT COALESCE(MAX(observation_period_id), 0) + 1 FROM cdm_schema.observation_period")
                obs_period_id = cur.fetchone()[0]
                
                end_date = death_date if death_date else datetime.now()
                cur.execute("""
                    INSERT INTO cdm_schema.observation_period (
                        observation_period_id, person_id, observation_period_start_date,
                        observation_period_end_date, period_type_concept_id
                    ) VALUES (%s, %s, %s, %s, 44814724)
                """, (
                    obs_period_id, person_id, birth_date.date(), end_date.date()
                ))
                
                # Store FHIR-OMOP mapping
                cur.execute("""
                    INSERT INTO cdm_schema.fhir_omop_map (fhir_uuid, omop_person_id)
                    VALUES (%s, %s)
                    ON CONFLICT (fhir_uuid) DO UPDATE SET
                        omop_person_id = EXCLUDED.omop_person_id,
                        updated_at = CURRENT_TIMESTAMP
                """, (synthea_uuid, person_id))
                
                # Store cohort membership if provided
                if cohort_id:
                    cur.execute("""
                        INSERT INTO cdm_schema.cohort_membership (cohort_id, omop_person_id)
                        VALUES (%s, %s)
                        ON CONFLICT (cohort_id, omop_person_id) DO NOTHING
                    """, (cohort_id, person_id))
        
        return uuid_to_person_id
    
    def _load_encounters(self, csv_content: str, conn, person_map: Dict[str, int]) -> Dict[str, int]:
        """Load encounters into visit_occurrence table"""
        df = pd.read_csv(StringIO(csv_content), parse_dates=['START', 'STOP'])
        logger.info(f"Processing {len(df)} encounters")
        
        uuid_to_visit_id = {}
        
        with conn.cursor() as cur:
            cur.execute("SELECT COALESCE(MAX(visit_occurrence_id), 0) + 1 FROM cdm_schema.visit_occurrence")
            next_visit_id = cur.fetchone()[0]
            
            for idx, row in df.iterrows():
                patient_uuid = str(row['PATIENT'])
                if patient_uuid not in person_map:
                    continue
                
                visit_id = next_visit_id + idx
                encounter_uuid = str(row['Id'])
                uuid_to_visit_id[encounter_uuid] = visit_id
                person_id = person_map[patient_uuid]
                
                # Map encounter class to visit concept
                encounter_class = row.get('ENCOUNTERCLASS', 'outpatient')
                visit_concept_mapping = {
                    'ambulatory': 9202,  # Outpatient Visit
                    'outpatient': 9202,
                    'emergency': 9203,   # Emergency Room Visit
                    'inpatient': 9201,   # Inpatient Visit
                    'urgentcare': 9203,
                    'wellness': 9202,
                    'home': 581476,      # Home Visit
                }
                visit_concept_id = visit_concept_mapping.get(encounter_class.lower(), 9202)
                
                start_date = pd.to_datetime(row['START'])
                stop_date = pd.to_datetime(row['STOP']) if pd.notna(row['STOP']) else start_date
                
                cur.execute("""
                    INSERT INTO cdm_schema.visit_occurrence (
                        visit_occurrence_id, person_id, visit_concept_id,
                        visit_start_date, visit_start_datetime,
                        visit_end_date, visit_end_datetime,
                        visit_type_concept_id, visit_source_value
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, 44818518, %s)
                """, (
                    visit_id, person_id, visit_concept_id,
                    start_date.date(), start_date,
                    stop_date.date(), stop_date,
                    encounter_uuid
                ))
        
        return uuid_to_visit_id
    
    def _load_conditions(self, csv_content: str, conn, person_map: Dict[str, int], visit_map: Dict[str, int]) -> int:
        """Load conditions into condition_occurrence table"""
        df = pd.read_csv(StringIO(csv_content), parse_dates=['START', 'STOP'])
        logger.info(f"Processing {len(df)} conditions")
        
        loaded_count = 0
        
        with conn.cursor() as cur:
            cur.execute("SELECT COALESCE(MAX(condition_occurrence_id), 0) + 1 FROM cdm_schema.condition_occurrence")
            next_condition_id = cur.fetchone()[0]
            
            for idx, row in df.iterrows():
                patient_uuid = str(row['PATIENT'])
                if patient_uuid not in person_map:
                    continue
                
                person_id = person_map[patient_uuid]
                encounter_uuid = str(row['ENCOUNTER'])
                visit_id = visit_map.get(encounter_uuid)
                
                # Map SNOMED code to OMOP concept
                snomed_code = str(row['CODE'])
                cur.execute("""
                    SELECT concept_id FROM vocabulary.concept
                    WHERE concept_code = %s 
                    AND vocabulary_id = 'SNOMED'
                    AND domain_id = 'Condition'
                    LIMIT 1
                """, (snomed_code,))
                result = cur.fetchone()
                condition_concept_id = result[0] if result else 0
                
                start_date = pd.to_datetime(row['START'])
                stop_date = pd.to_datetime(row['STOP']) if pd.notna(row['STOP']) else None
                
                cur.execute("""
                    INSERT INTO cdm_schema.condition_occurrence (
                        condition_occurrence_id, person_id, condition_concept_id,
                        condition_start_date, condition_start_datetime,
                        condition_end_date, condition_end_datetime,
                        condition_type_concept_id, visit_occurrence_id,
                        condition_source_value, condition_source_concept_id
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, 32817, %s, %s, %s)
                """, (
                    next_condition_id + idx, person_id, condition_concept_id,
                    start_date.date(), start_date,
                    stop_date.date() if stop_date else None,
                    stop_date,
                    visit_id, snomed_code, condition_concept_id
                ))
                loaded_count += 1
        
        return loaded_count
    
    def _load_procedures(self, csv_content: str, conn, person_map: Dict[str, int], visit_map: Dict[str, int]) -> int:
        """Load procedures into procedure_occurrence table"""
        df = pd.read_csv(StringIO(csv_content), parse_dates=['START', 'STOP'])
        logger.info(f"Processing {len(df)} procedures")
        
        loaded_count = 0
        
        with conn.cursor() as cur:
            cur.execute("SELECT COALESCE(MAX(procedure_occurrence_id), 0) + 1 FROM cdm_schema.procedure_occurrence")
            next_proc_id = cur.fetchone()[0]
            
            for idx, row in df.iterrows():
                patient_uuid = str(row['PATIENT'])
                if patient_uuid not in person_map:
                    continue
                
                person_id = person_map[patient_uuid]
                encounter_uuid = str(row['ENCOUNTER'])
                visit_id = visit_map.get(encounter_uuid)
                
                # Map SNOMED code to OMOP concept
                snomed_code = str(row['CODE'])
                cur.execute("""
                    SELECT concept_id FROM vocabulary.concept
                    WHERE concept_code = %s 
                    AND vocabulary_id = 'SNOMED'
                    AND domain_id = 'Procedure'
                    LIMIT 1
                """, (snomed_code,))
                result = cur.fetchone()
                procedure_concept_id = result[0] if result else 0
                
                proc_date = pd.to_datetime(row['START'])
                
                cur.execute("""
                    INSERT INTO cdm_schema.procedure_occurrence (
                        procedure_occurrence_id, person_id, procedure_concept_id,
                        procedure_date, procedure_datetime, procedure_type_concept_id,
                        visit_occurrence_id, procedure_source_value, procedure_source_concept_id
                    ) VALUES (%s, %s, %s, %s, %s, 32817, %s, %s, %s)
                """, (
                    next_proc_id + idx, person_id, procedure_concept_id,
                    proc_date.date(), proc_date, visit_id,
                    snomed_code, procedure_concept_id
                ))
                loaded_count += 1
        
        return loaded_count
    
    def _load_medications(self, csv_content: str, conn, person_map: Dict[str, int], visit_map: Dict[str, int]) -> int:
        """Load medications into drug_exposure table"""
        df = pd.read_csv(StringIO(csv_content), parse_dates=['START', 'STOP'])
        logger.info(f"Processing {len(df)} medications")
        
        loaded_count = 0
        
        with conn.cursor() as cur:
            cur.execute("SELECT COALESCE(MAX(drug_exposure_id), 0) + 1 FROM cdm_schema.drug_exposure")
            next_drug_id = cur.fetchone()[0]
            
            for idx, row in df.iterrows():
                patient_uuid = str(row['PATIENT'])
                if patient_uuid not in person_map:
                    continue
                
                person_id = person_map[patient_uuid]
                encounter_uuid = str(row['ENCOUNTER'])
                visit_id = visit_map.get(encounter_uuid)
                
                # Map RxNorm code to OMOP concept
                rxnorm_code = str(row['CODE'])
                cur.execute("""
                    SELECT concept_id FROM vocabulary.concept
                    WHERE concept_code = %s 
                    AND vocabulary_id = 'RxNorm'
                    AND domain_id = 'Drug'
                    LIMIT 1
                """, (rxnorm_code,))
                result = cur.fetchone()
                drug_concept_id = result[0] if result else 0
                
                start_date = pd.to_datetime(row['START'])
                stop_date = pd.to_datetime(row['STOP']) if pd.notna(row['STOP']) else start_date
                
                cur.execute("""
                    INSERT INTO cdm_schema.drug_exposure (
                        drug_exposure_id, person_id, drug_concept_id,
                        drug_exposure_start_date, drug_exposure_start_datetime,
                        drug_exposure_end_date, drug_exposure_end_datetime,
                        drug_type_concept_id, visit_occurrence_id,
                        drug_source_value, drug_source_concept_id
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, 32817, %s, %s, %s)
                """, (
                    next_drug_id + idx, person_id, drug_concept_id,
                    start_date.date(), start_date,
                    stop_date.date(), stop_date,
                    visit_id, rxnorm_code, drug_concept_id
                ))
                loaded_count += 1
        
        return loaded_count
    
    def _load_observations(self, csv_content: str, conn, person_map: Dict[str, int], visit_map: Dict[str, int]) -> int:
        """
        Load observations/measurements 
        Splits into measurement table (numeric) and observation table (non-numeric)
        """
        df = pd.read_csv(StringIO(csv_content), parse_dates=['DATE'])
        logger.info(f"Processing {len(df)} observations")
        
        loaded_count = 0
        
        with conn.cursor() as cur:
            cur.execute("SELECT COALESCE(MAX(measurement_id), 0) + 1 FROM cdm_schema.measurement")
            next_meas_id = cur.fetchone()[0]
            cur.execute("SELECT COALESCE(MAX(observation_id), 0) + 1 FROM cdm_schema.observation")
            next_obs_id = cur.fetchone()[0]
            
            meas_idx = 0
            obs_idx = 0
            
            for _, row in df.iterrows():
                patient_uuid = str(row['PATIENT'])
                if patient_uuid not in person_map:
                    continue
                
                person_id = person_map[patient_uuid]
                encounter_uuid = str(row['ENCOUNTER'])
                visit_id = visit_map.get(encounter_uuid)
                
                # Map LOINC code to OMOP concept
                loinc_code = str(row['CODE'])
                cur.execute("""
                    SELECT concept_id, domain_id FROM vocabulary.concept
                    WHERE concept_code = %s 
                    AND vocabulary_id = 'LOINC'
                    LIMIT 1
                """, (loinc_code,))
                result = cur.fetchone()
                concept_id = result[0] if result else 0
                domain_id = result[1] if result else 'Observation'
                
                obs_date = pd.to_datetime(row['DATE'])
                value = str(row['VALUE']) if pd.notna(row['VALUE']) else None
                
                # Try to parse as numeric
                try:
                    value_as_number = float(value) if value else None
                    is_numeric = True
                except (ValueError, TypeError):
                    value_as_number = None
                    is_numeric = False
                
                # Route to measurement or observation based on domain and numeric status
                if domain_id == 'Measurement' or (is_numeric and domain_id == 'Observation'):
                    cur.execute("""
                        INSERT INTO cdm_schema.measurement (
                            measurement_id, person_id, measurement_concept_id,
                            measurement_date, measurement_datetime, measurement_type_concept_id,
                            value_as_number, value_as_concept_id, unit_concept_id,
                            visit_occurrence_id, measurement_source_value, measurement_source_concept_id
                        ) VALUES (%s, %s, %s, %s, %s, 32817, %s, 0, 0, %s, %s, %s)
                    """, (
                        next_meas_id + meas_idx, person_id, concept_id,
                        obs_date.date(), obs_date, value_as_number,
                        visit_id, loinc_code, concept_id
                    ))
                    meas_idx += 1
                else:
                    cur.execute("""
                        INSERT INTO cdm_schema.observation (
                            observation_id, person_id, observation_concept_id,
                            observation_date, observation_datetime, observation_type_concept_id,
                            value_as_string, value_as_concept_id,
                            visit_occurrence_id, observation_source_value, observation_source_concept_id
                        ) VALUES (%s, %s, %s, %s, %s, 32817, %s, 0, %s, %s, %s)
                    """, (
                        next_obs_id + obs_idx, person_id, concept_id,
                        obs_date.date(), obs_date, value,
                        visit_id, loinc_code, concept_id
                    ))
                    obs_idx += 1
                
                loaded_count += 1
        
        return loaded_count

