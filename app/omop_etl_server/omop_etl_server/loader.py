"""OMOP data loader for batch insertion into CDM tables."""

from typing import Dict, Any, List, Tuple
import logging

from .db import DatabaseManager
from .config import get_settings
from .transformers import (
    PatientTransformer,
    EncounterTransformer,
    ConditionTransformer,
    MedicationTransformer,
    ProcedureTransformer,
    ObservationTransformer,
)
from .transformers.base import ConceptMapper, IDMapper

logger = logging.getLogger(__name__)


class OMOPLoader:
    """Loads transformed FHIR data into OMOP CDM tables."""
    
    def __init__(self, db: DatabaseManager):
        self.db = db
        self.settings = get_settings()
        
        # Initialize mappers
        self.concept_mapper = ConceptMapper(db)
        self.id_mapper = IDMapper(db)
        
        # Initialize transformers
        self.patient_transformer = PatientTransformer(db, self.concept_mapper, self.id_mapper)
        self.encounter_transformer = EncounterTransformer(db, self.concept_mapper, self.id_mapper)
        self.condition_transformer = ConditionTransformer(db, self.concept_mapper, self.id_mapper)
        self.medication_transformer = MedicationTransformer(db, self.concept_mapper, self.id_mapper)
        self.procedure_transformer = ProcedureTransformer(db, self.concept_mapper, self.id_mapper)
        self.observation_transformer = ObservationTransformer(db, self.concept_mapper, self.id_mapper)
        
        # Accumulated records for batch insert
        self._records: Dict[str, List[Dict[str, Any]]] = {
            "person": [],
            "visit_occurrence": [],
            "condition_occurrence": [],
            "drug_exposure": [],
            "procedure_occurrence": [],
            "measurement": [],
            "observation": [],
        }
        
        # Statistics
        self._stats = {
            "patients_processed": 0,
            "encounters_processed": 0,
            "conditions_processed": 0,
            "medications_processed": 0,
            "procedures_processed": 0,
            "observations_processed": 0,
            "measurements_processed": 0,
            "errors": 0,
        }
    
    def process_bundle(self, bundle: Dict[str, Any]) -> Dict[str, int]:
        """Process a FHIR bundle and transform all resources.
        
        Args:
            bundle: FHIR Bundle resource
            
        Returns:
            Statistics about processed resources
        """
        if bundle.get("resourceType") != "Bundle":
            logger.warning("Expected Bundle resource, got: %s", bundle.get("resourceType"))
            return self._stats
        
        entries = bundle.get("entry", [])
        logger.info(f"Processing bundle with {len(entries)} entries")
        
        for entry in entries:
            resource = entry.get("resource", {})
            resource_type = resource.get("resourceType")
            
            try:
                self._process_resource(resource)
            except Exception as e:
                self._stats["errors"] += 1
                logger.error(f"Error processing {resource_type}: {e}")
        
        return self._stats
    
    def _process_resource(self, resource: Dict[str, Any]) -> None:
        """Process a single FHIR resource."""
        resource_type = resource.get("resourceType")
        
        if resource_type == "Patient":
            records = self.patient_transformer.transform(resource)
            self._records["person"].extend(records)
            self._stats["patients_processed"] += len(records)
            
        elif resource_type == "Encounter":
            records = self.encounter_transformer.transform(resource)
            self._records["visit_occurrence"].extend(records)
            self._stats["encounters_processed"] += len(records)
            
        elif resource_type == "Condition":
            records = self.condition_transformer.transform(resource)
            self._records["condition_occurrence"].extend(records)
            self._stats["conditions_processed"] += len(records)
            
        elif resource_type in ("MedicationRequest", "Immunization"):
            records = self.medication_transformer.transform(resource)
            self._records["drug_exposure"].extend(records)
            self._stats["medications_processed"] += len(records)
            
        elif resource_type == "Procedure":
            records = self.procedure_transformer.transform(resource)
            self._records["procedure_occurrence"].extend(records)
            self._stats["procedures_processed"] += len(records)
            
        elif resource_type == "Observation":
            records = self.observation_transformer.transform(resource)
            for record in records:
                table = record.pop("_table", "measurement")
                if table == "measurement":
                    self._records["measurement"].append(record)
                    self._stats["measurements_processed"] += 1
                else:
                    self._records["observation"].append(record)
                    self._stats["observations_processed"] += 1
        
        # Other resource types can be added here
        # DiagnosticReport, CarePlan, AllergyIntolerance, etc.
    
    def flush(self) -> Dict[str, int]:
        """Flush accumulated records to the database.
        
        Returns:
            Count of records inserted per table
        """
        insert_counts = {}
        
        for table_name, records in self._records.items():
            if not records:
                continue
            
            try:
                count = self._insert_records(table_name, records)
                insert_counts[table_name] = count
                logger.info(f"Inserted {count} records into {table_name}")
            except Exception as e:
                logger.error(f"Error inserting into {table_name}: {e}")
                self._stats["errors"] += 1
            
            # Clear accumulated records
            self._records[table_name] = []
        
        return insert_counts
    
    def _insert_records(self, table_name: str, records: List[Dict[str, Any]]) -> int:
        """Insert records into the specified table."""
        if not records:
            return 0
        
        # Get columns from transformer
        transformer_map = {
            "person": self.patient_transformer,
            "visit_occurrence": self.encounter_transformer,
            "condition_occurrence": self.condition_transformer,
            "drug_exposure": self.medication_transformer,
            "procedure_occurrence": self.procedure_transformer,
            "measurement": self.observation_transformer,
            "observation": self.observation_transformer,
        }
        
        transformer = transformer_map.get(table_name)
        if not transformer:
            logger.error(f"No transformer found for table {table_name}")
            return 0
        
        if table_name == "observation":
            columns = self.observation_transformer.get_observation_columns()
        else:
            columns = transformer.get_columns()
        
        # Convert records to tuples in column order
        data = []
        for record in records:
            row = tuple(record.get(col) for col in columns)
            data.append(row)
        
        # Bulk insert
        return self.db.bulk_insert(
            table_name,
            columns,
            data,
            schema=self.settings.cdm_schema
        )
    
    def get_stats(self) -> Dict[str, int]:
        """Get current processing statistics."""
        return self._stats.copy()
    
    def reset_stats(self) -> None:
        """Reset statistics counters."""
        for key in self._stats:
            self._stats[key] = 0
    
    def create_observation_period(self, person_id: int) -> None:
        """Create observation_period record for a person based on their data.
        
        This should be called after all clinical data is loaded.
        """
        # Find the earliest and latest dates across all tables for this person
        self.db.execute(
            """
            INSERT INTO cdm_schema.observation_period (
                observation_period_id,
                person_id,
                observation_period_start_date,
                observation_period_end_date,
                period_type_concept_id
            )
            SELECT 
                %s,
                %s,
                MIN(start_date),
                MAX(end_date),
                44814724  -- Period inferred by algorithm
            FROM (
                SELECT MIN(visit_start_date) as start_date, MAX(visit_end_date) as end_date
                FROM cdm_schema.visit_occurrence WHERE person_id = %s
                UNION ALL
                SELECT MIN(condition_start_date), MAX(COALESCE(condition_end_date, condition_start_date))
                FROM cdm_schema.condition_occurrence WHERE person_id = %s
                UNION ALL
                SELECT MIN(drug_exposure_start_date), MAX(drug_exposure_end_date)
                FROM cdm_schema.drug_exposure WHERE person_id = %s
                UNION ALL
                SELECT MIN(procedure_date), MAX(procedure_date)
                FROM cdm_schema.procedure_occurrence WHERE person_id = %s
                UNION ALL
                SELECT MIN(measurement_date), MAX(measurement_date)
                FROM cdm_schema.measurement WHERE person_id = %s
                UNION ALL
                SELECT MIN(observation_date), MAX(observation_date)
                FROM cdm_schema.observation WHERE person_id = %s
            ) dates
            WHERE start_date IS NOT NULL
            ON CONFLICT DO NOTHING
            """,
            (person_id, person_id, person_id, person_id, person_id, person_id, person_id, person_id)
        )
    
    def create_all_observation_periods(self) -> int:
        """Create observation_period records for all persons.
        
        Returns:
            Number of observation periods created
        """
        self.db.execute(
            """
            INSERT INTO cdm_schema.observation_period (
                observation_period_id,
                person_id,
                observation_period_start_date,
                observation_period_end_date,
                period_type_concept_id
            )
            SELECT 
                person_id,
                person_id,
                MIN(start_date),
                MAX(end_date),
                44814724
            FROM (
                SELECT person_id, MIN(visit_start_date) as start_date, MAX(visit_end_date) as end_date
                FROM cdm_schema.visit_occurrence GROUP BY person_id
                UNION ALL
                SELECT person_id, MIN(condition_start_date), MAX(COALESCE(condition_end_date, condition_start_date))
                FROM cdm_schema.condition_occurrence GROUP BY person_id
                UNION ALL
                SELECT person_id, MIN(drug_exposure_start_date), MAX(drug_exposure_end_date)
                FROM cdm_schema.drug_exposure GROUP BY person_id
                UNION ALL
                SELECT person_id, MIN(procedure_date), MAX(procedure_date)
                FROM cdm_schema.procedure_occurrence GROUP BY person_id
                UNION ALL
                SELECT person_id, MIN(measurement_date), MAX(measurement_date)
                FROM cdm_schema.measurement GROUP BY person_id
                UNION ALL
                SELECT person_id, MIN(observation_date), MAX(observation_date)
                FROM cdm_schema.observation GROUP BY person_id
            ) dates
            WHERE start_date IS NOT NULL
            GROUP BY person_id
            ON CONFLICT DO NOTHING
            """
        )
        
        result = self.db.fetch_one("SELECT COUNT(*) FROM cdm_schema.observation_period")
        return result[0] if result else 0



