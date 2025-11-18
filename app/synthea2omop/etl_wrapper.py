"""
ETL Wrapper for converting Synthea CSV output to OMOP CDM format.

This is a simplified ETL that focuses on core patient demographics and observations.
Based on patterns from Synthea2OMOP-ETL but adapted for our existing schema.
"""

import os
import logging
import psycopg2
import pandas as pd
from datetime import datetime
from typing import Dict, List, Tuple, Optional

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class SyntheaToOMOPETL:
    """Handles ETL from Synthea CSV files to OMOP CDM database"""
    
    def __init__(self, db_config: dict):
        """
        Initialize ETL processor
        
        Args:
            db_config: Database connection parameters
        """
        self.db_config = db_config
        self.uuid_to_person_id = {}  # Maps Synthea UUIDs to OMOP person_ids
        self.visit_occurrence_id_counter = None
        self.observation_period_id_counter = None
        
    def connect_db(self):
        """Create database connection"""
        return psycopg2.connect(**self.db_config)
    
    def _connect(self):
        """Create database connection (alias for compatibility)"""
        return self.connect_db()
    
    def get_next_person_id(self, conn) -> int:
        """Get next available person_id"""
        with conn.cursor() as cur:
            cur.execute("SELECT COALESCE(MAX(person_id), 0) + 1 FROM cdm_schema.person")
            return cur.fetchone()[0]
    
    def get_next_visit_id(self, conn) -> int:
        """Get next available visit_occurrence_id"""
        with conn.cursor() as cur:
            cur.execute("SELECT COALESCE(MAX(visit_occurrence_id), 0) + 1 FROM cdm_schema.visit_occurrence")
            return cur.fetchone()[0]
    
    def get_next_observation_period_id(self, conn) -> int:
        """Get next available observation_period_id"""
        with conn.cursor() as cur:
            cur.execute("SELECT COALESCE(MAX(observation_period_id), 0) + 1 FROM cdm_schema.observation_period")
            return cur.fetchone()[0]
    
    def process_patients_dataframe(self, patients_df: pd.DataFrame, cohort_id: Optional[str] = None) -> Dict[str, int]:
        """
        Process patients DataFrame directly (no file I/O)
        
        Args:
            patients_df: Pandas DataFrame with patient data
            cohort_id: Optional cohort identifier
            
        Returns:
            Dict mapping Synthea UUID to OMOP person_id
        """
        logger.info(f"Processing {len(patients_df)} patients from DataFrame")
        
        with self._connect() as conn:
            uuid_to_id = self._load_patients_from_df(patients_df, conn)
            
            # Store FHIR-OMOP mappings
            if uuid_to_id:
                self._store_fhir_omop_mappings(uuid_to_id, conn)
            
            # Store cohort memberships if cohort_id provided
            if cohort_id and uuid_to_id:
                self._store_cohort_memberships(list(uuid_to_id.values()), cohort_id, conn)
            
            conn.commit()
        
        return uuid_to_id
    
    def _store_fhir_omop_mappings(self, uuid_to_person_id: Dict[str, int], conn):
        """Store FHIR UUID to OMOP person_id mappings"""
        with conn.cursor() as cur:
            for fhir_uuid, person_id in uuid_to_person_id.items():
                cur.execute("""
                    INSERT INTO cdm_schema.fhir_omop_map (fhir_uuid, omop_person_id)
                    VALUES (%s, %s)
                    ON CONFLICT (fhir_uuid) DO UPDATE 
                    SET omop_person_id = EXCLUDED.omop_person_id,
                        updated_at = CURRENT_TIMESTAMP
                """, (fhir_uuid, person_id))
        logger.info(f"Stored FHIR-OMOP mappings for {len(uuid_to_person_id)} patients")
    
    def _store_cohort_memberships(self, person_ids: list, cohort_id: str, conn):
        """Store cohort memberships for loaded patients"""
        with conn.cursor() as cur:
            for person_id in person_ids:
                cur.execute("""
                    INSERT INTO cdm_schema.cohort_membership (cohort_id, omop_person_id)
                    VALUES (%s, %s)
                    ON CONFLICT (cohort_id, omop_person_id) DO NOTHING
                """, (cohort_id, person_id))
        logger.info(f"Stored cohort memberships for {len(person_ids)} patients in cohort {cohort_id}")
    
    def load_patients(self, csv_path: str, conn) -> Dict[str, int]:
        """
        Load patients from Synthea patients.csv file into OMOP person table
        (Legacy method - kept for backwards compatibility)
        
        Returns: Dict mapping Synthea UUID to OMOP person_id
        """
        logger.info(f"Loading patients from {csv_path}")
        
        if not os.path.exists(csv_path):
            logger.warning(f"Patients file not found: {csv_path}")
            return {}
        
        df = pd.read_csv(csv_path, parse_dates=['BIRTHDATE', 'DEATHDATE'])
        return self._load_patients_from_df(df, conn)
    
    def _load_patients_from_df(self, df: pd.DataFrame, conn) -> Dict[str, int]:
        """
        Internal method to load patients from DataFrame
        
        Returns: Dict mapping Synthea UUID to OMOP person_id
        """
        logger.info(f"Found {len(df)} patients to load")
        
        next_person_id = self.get_next_person_id(conn)
        uuid_to_id = {}
        
        with conn.cursor() as cur:
            for idx, row in df.iterrows():
                person_id = next_person_id + idx
                synthea_uuid = str(row.get('Id', row.get('ID', '')))
                
                # Map gender (M=8507, F=8532, per OMOP)
                gender_concept_id = 8507 if row['GENDER'] == 'M' else 8532
                
                # Parse birthdate
                birth_date = pd.to_datetime(row['BIRTHDATE'])
                
                # Parse race and ethnicity to OMOP concepts
                # Simplified mapping - extend as needed
                race_concept_id = 8527  # White (default)
                ethnicity_concept_id = 38003564  # Not Hispanic
                
                if 'RACE' in row and pd.notna(row['RACE']):
                    race_str = str(row['RACE']).lower()
                    if 'black' in race_str or 'african' in race_str:
                        race_concept_id = 8516
                    elif 'asian' in race_str:
                        race_concept_id = 8515
                
                if 'ETHNICITY' in row and pd.notna(row['ETHNICITY']):
                    if 'hispanic' in str(row['ETHNICITY']).lower():
                        ethnicity_concept_id = 38003563
                
                # Insert into person table
                cur.execute("""
                    INSERT INTO cdm_schema.person (
                        person_id, gender_concept_id, year_of_birth, month_of_birth,
                        day_of_birth, birth_datetime, race_concept_id, ethnicity_concept_id
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                """, (
                    person_id,
                    gender_concept_id,
                    birth_date.year,
                    birth_date.month,
                    birth_date.day,
                    birth_date,
                    race_concept_id,
                    ethnicity_concept_id
                ))
                
                uuid_to_id[synthea_uuid] = person_id
                
                # Create observation_period for each patient
                # Use patient's entire lifespan as observation period
                death_date = pd.to_datetime(row['DEATHDATE']) if pd.notna(row.get('DEATHDATE')) else datetime.now()
                
                obs_period_id = self.get_next_observation_period_id(conn) + idx
                cur.execute("""
                    INSERT INTO cdm_schema.observation_period (
                        observation_period_id, person_id, observation_period_start_date,
                        observation_period_end_date, period_type_concept_id
                    ) VALUES (%s, %s, %s, %s, %s)
                """, (
                    obs_period_id,
                    person_id,
                    birth_date.date(),
                    death_date.date(),
                    44814724  # Period covering medical history
                ))
        
        conn.commit()
        logger.info(f"Loaded {len(uuid_to_id)} patients into OMOP")
        self.uuid_to_person_id = uuid_to_id
        return uuid_to_id
    
    def load_encounters(self, csv_path: str, conn):
        """Load encounters from Synthea encounters.csv into OMOP visit_occurrence"""
        logger.info(f"Loading encounters from {csv_path}")
        
        if not os.path.exists(csv_path):
            logger.warning(f"Encounters file not found: {csv_path}")
            return
        
        df = pd.read_csv(csv_path)
        logger.info(f"Found {len(df)} encounters to load")
        
        next_visit_id = self.get_next_visit_id(conn)
        
        with conn.cursor() as cur:
            for idx, row in df.iterrows():
                patient_uuid = str(row['PATIENT'])
                
                if patient_uuid not in self.uuid_to_person_id:
                    continue  # Skip if patient not loaded
                
                person_id = self.uuid_to_person_id[patient_uuid]
                visit_id = next_visit_id + idx
                
                # Parse dates
                start_date = pd.to_datetime(row['START'])
                stop_date = pd.to_datetime(row['STOP']) if pd.notna(row.get('STOP')) else start_date
                
                # Map encounter class to visit concept
                # Simplified mapping
                visit_concept_id = 9202  # Outpatient Visit (default)
                encounter_class = str(row.get('ENCOUNTERCLASS', '')).lower()
                if 'inpatient' in encounter_class:
                    visit_concept_id = 9201  # Inpatient Visit
                elif 'emergency' in encounter_class:
                    visit_concept_id = 9203  # Emergency Room Visit
                elif 'ambulatory' in encounter_class or 'outpatient' in encounter_class:
                    visit_concept_id = 9202  # Outpatient Visit
                
                cur.execute("""
                    INSERT INTO cdm_schema.visit_occurrence (
                        visit_occurrence_id, person_id, visit_concept_id,
                        visit_start_date, visit_start_datetime,
                        visit_end_date, visit_end_datetime,
                        visit_type_concept_id
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                """, (
                    visit_id,
                    person_id,
                    visit_concept_id,
                    start_date.date(),
                    start_date,
                    stop_date.date(),
                    stop_date,
                    44818518  # Visit derived from EHR
                ))
        
        conn.commit()
        logger.info(f"Loaded {idx + 1} encounters into OMOP")
    
    def process_directory(self, csv_dir: str) -> Dict[str, int]:
        """
        Process all Synthea CSV files in directory and load into OMOP
        
        Args:
            csv_dir: Directory containing Synthea CSV files
            
        Returns:
            Dict mapping Synthea UUIDs to OMOP person_ids
        """
        logger.info(f"Processing Synthea CSV files from {csv_dir}")
        
        conn = self.connect_db()
        
        try:
            # Load patients first (establishes UUID -> person_id mapping)
            patients_csv = os.path.join(csv_dir, 'patients.csv')
            uuid_map = self.load_patients(patients_csv, conn)
            
            # Load encounters
            encounters_csv = os.path.join(csv_dir, 'encounters.csv')
            if os.path.exists(encounters_csv):
                self.load_encounters(encounters_csv, conn)
            
            # Future: Add conditions, procedures, medications, observations, etc.
            # For MVP, we're starting with just patients and encounters
            
            logger.info(f"ETL complete: {len(uuid_map)} patients processed")
            return uuid_map
            
        except Exception as e:
            conn.rollback()
            logger.error(f"Error during ETL: {e}", exc_info=True)
            raise
        finally:
            conn.close()


def run_etl(csv_dir: str, db_config: dict) -> Dict[str, int]:
    """
    Main entry point for ETL process
    
    Args:
        csv_dir: Directory containing Synthea CSV files
        db_config: Database connection parameters
        
    Returns:
        Dict mapping Synthea UUIDs to OMOP person_ids
    """
    etl = SyntheaToOMOPETL(db_config)
    return etl.process_directory(csv_dir)

