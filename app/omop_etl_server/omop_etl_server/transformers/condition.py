"""Condition to Condition Occurrence transformer."""

from typing import Dict, Any, List
import hashlib

from .base import BaseTransformer


class ConditionTransformer(BaseTransformer):
    """Transforms FHIR Condition resources to OMOP condition_occurrence table."""
    
    def get_table_name(self) -> str:
        return "condition_occurrence"
    
    def get_columns(self) -> List[str]:
        return [
            "condition_occurrence_id",
            "person_id",
            "condition_concept_id",
            "condition_start_date",
            "condition_start_datetime",
            "condition_end_date",
            "condition_end_datetime",
            "condition_type_concept_id",
            "stop_reason",
            "provider_id",
            "visit_occurrence_id",
            "visit_detail_id",
            "condition_source_value",
            "condition_source_concept_id",
            "condition_status_source_value",
            "condition_status_concept_id",
        ]
    
    def _generate_condition_id(self, condition_id: str) -> int:
        """Generate a deterministic integer ID for a condition."""
        hash_bytes = hashlib.sha256(f"Condition:{condition_id}".encode()).digest()[:8]
        return int.from_bytes(hash_bytes, byteorder='big') % (2**31 - 1)
    
    def transform(self, resource: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Transform FHIR Condition to OMOP condition_occurrence."""
        if resource.get("resourceType") != "Condition":
            return []
        
        condition_id = resource.get("id")
        if not condition_id:
            self.logger.warning("Condition resource missing ID, skipping")
            return []
        
        # Get patient reference
        subject = resource.get("subject", {})
        patient_ref = self.extract_reference_id(subject.get("reference"))
        if not patient_ref:
            self.logger.warning(f"Condition {condition_id} missing patient reference, skipping")
            return []
        
        person_id = self.id_mapper.get_person_id(patient_ref)
        
        # Extract condition code
        code_obj = resource.get("code", {})
        source_code, source_system = self.get_coding(code_obj)
        
        if not source_code:
            self.logger.warning(f"Condition {condition_id} missing code, skipping")
            return []
        
        # Map to OMOP concept
        vocabulary_id = self.map_system_to_vocabulary(source_system)
        condition_concept_id = self.concept_mapper.get_concept_id(source_code, vocabulary_id)
        
        # Try to get standard concept
        if condition_concept_id > 0:
            condition_concept_id = self.concept_mapper.get_standard_concept(condition_concept_id)
        
        # Extract dates
        onset_date = None
        abatement_date = None
        
        # Try different onset fields
        if "onsetDateTime" in resource:
            onset_date = self.parse_date(resource["onsetDateTime"])
        elif "onsetPeriod" in resource:
            onset_date = self.parse_date(resource["onsetPeriod"].get("start"))
        elif "recordedDate" in resource:
            onset_date = self.parse_date(resource["recordedDate"])
        
        # Try abatement fields
        if "abatementDateTime" in resource:
            abatement_date = self.parse_date(resource["abatementDateTime"])
        elif "abatementPeriod" in resource:
            abatement_date = self.parse_date(resource["abatementPeriod"].get("end"))
        
        if not onset_date:
            self.logger.warning(f"Condition {condition_id} missing onset date, skipping")
            return []
        
        # Extract encounter reference
        visit_occurrence_id = None
        encounter = resource.get("encounter", {})
        encounter_ref = self.extract_reference_id(encounter.get("reference"))
        if encounter_ref:
            visit_occurrence_id = self.id_mapper.get_visit_id(encounter_ref)
        
        # Extract clinical status
        status_source = ""
        clinical_status = resource.get("clinicalStatus", {})
        if clinical_status:
            codings = clinical_status.get("coding", [])
            if codings:
                status_source = codings[0].get("code", "")
        
        # Build condition record
        condition = {
            "condition_occurrence_id": self._generate_condition_id(condition_id),
            "person_id": person_id,
            "condition_concept_id": condition_concept_id,
            "condition_start_date": onset_date,
            "condition_start_datetime": self.parse_datetime(resource.get("onsetDateTime")),
            "condition_end_date": abatement_date,
            "condition_end_datetime": self.parse_datetime(resource.get("abatementDateTime")),
            "condition_type_concept_id": self.concept_mapper.EHR_TYPE_CONCEPT,
            "stop_reason": None,
            "provider_id": None,
            "visit_occurrence_id": visit_occurrence_id,
            "visit_detail_id": None,
            "condition_source_value": source_code[:50] if source_code else None,
            "condition_source_concept_id": 0,
            "condition_status_source_value": status_source[:50] if status_source else None,
            "condition_status_concept_id": 0,
        }
        
        return [condition]



