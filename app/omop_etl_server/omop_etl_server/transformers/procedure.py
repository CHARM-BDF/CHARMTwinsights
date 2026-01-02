"""Procedure to Procedure Occurrence transformer."""

from typing import Dict, Any, List
import hashlib

from .base import BaseTransformer


class ProcedureTransformer(BaseTransformer):
    """Transforms FHIR Procedure resources to OMOP procedure_occurrence table."""
    
    def get_table_name(self) -> str:
        return "procedure_occurrence"
    
    def get_columns(self) -> List[str]:
        return [
            "procedure_occurrence_id",
            "person_id",
            "procedure_concept_id",
            "procedure_date",
            "procedure_datetime",
            "procedure_type_concept_id",
            "modifier_concept_id",
            "quantity",
            "provider_id",
            "visit_occurrence_id",
            "visit_detail_id",
            "procedure_source_value",
            "procedure_source_concept_id",
            "modifier_source_value",
        ]
    
    def _generate_procedure_id(self, procedure_id: str) -> int:
        """Generate a deterministic integer ID for a procedure."""
        hash_bytes = hashlib.sha256(f"Procedure:{procedure_id}".encode()).digest()[:8]
        return int.from_bytes(hash_bytes, byteorder='big') % (2**31 - 1)
    
    def transform(self, resource: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Transform FHIR Procedure to OMOP procedure_occurrence."""
        if resource.get("resourceType") != "Procedure":
            return []
        
        procedure_id = resource.get("id")
        if not procedure_id:
            self.logger.warning("Procedure resource missing ID, skipping")
            return []
        
        # Get patient reference
        subject = resource.get("subject", {})
        patient_ref = self.extract_reference_id(subject.get("reference"))
        if not patient_ref:
            self.logger.warning(f"Procedure {procedure_id} missing patient reference, skipping")
            return []
        
        person_id = self.id_mapper.get_person_id(patient_ref)
        
        # Extract procedure code
        code_obj = resource.get("code", {})
        source_code, source_system = self.get_coding(code_obj)
        
        if not source_code:
            self.logger.warning(f"Procedure {procedure_id} missing code, skipping")
            return []
        
        # Map to OMOP concept
        vocabulary_id = self.map_system_to_vocabulary(source_system)
        procedure_concept_id = self.concept_mapper.get_concept_id(source_code, vocabulary_id)
        
        if procedure_concept_id > 0:
            procedure_concept_id = self.concept_mapper.get_standard_concept(procedure_concept_id)
        
        # Extract date
        procedure_date = None
        
        if "performedDateTime" in resource:
            procedure_date = self.parse_date(resource["performedDateTime"])
        elif "performedPeriod" in resource:
            procedure_date = self.parse_date(resource["performedPeriod"].get("start"))
        
        if not procedure_date:
            self.logger.warning(f"Procedure {procedure_id} missing date, skipping")
            return []
        
        # Extract encounter
        visit_occurrence_id = None
        encounter = resource.get("encounter", {})
        encounter_ref = self.extract_reference_id(encounter.get("reference"))
        if encounter_ref:
            visit_occurrence_id = self.id_mapper.get_visit_id(encounter_ref)
        
        # Extract performer/provider
        provider_id = None
        performers = resource.get("performer", [])
        for performer in performers:
            actor = performer.get("actor", {})
            actor_ref = self.extract_reference_id(actor.get("reference", ""))
            if actor_ref and "Practitioner" in actor.get("reference", ""):
                provider_id = self.id_mapper.get_provider_id(actor_ref)
                break
        
        procedure = {
            "procedure_occurrence_id": self._generate_procedure_id(procedure_id),
            "person_id": person_id,
            "procedure_concept_id": procedure_concept_id,
            "procedure_date": procedure_date,
            "procedure_datetime": self.parse_datetime(resource.get("performedDateTime")),
            "procedure_type_concept_id": self.concept_mapper.EHR_TYPE_CONCEPT,
            "modifier_concept_id": 0,
            "quantity": 1,
            "provider_id": provider_id,
            "visit_occurrence_id": visit_occurrence_id,
            "visit_detail_id": None,
            "procedure_source_value": source_code[:50] if source_code else None,
            "procedure_source_concept_id": 0,
            "modifier_source_value": None,
        }
        
        return [procedure]



