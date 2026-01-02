"""Encounter to Visit Occurrence transformer."""

from typing import Dict, Any, List
from datetime import date

from .base import BaseTransformer


class EncounterTransformer(BaseTransformer):
    """Transforms FHIR Encounter resources to OMOP visit_occurrence table."""
    
    def get_table_name(self) -> str:
        return "visit_occurrence"
    
    def get_columns(self) -> List[str]:
        return [
            "visit_occurrence_id",
            "person_id",
            "visit_concept_id",
            "visit_start_date",
            "visit_start_datetime",
            "visit_end_date",
            "visit_end_datetime",
            "visit_type_concept_id",
            "provider_id",
            "care_site_id",
            "visit_source_value",
            "visit_source_concept_id",
            "admitting_source_concept_id",
            "admitting_source_value",
            "discharge_to_concept_id",
            "discharge_to_source_value",
            "preceding_visit_occurrence_id",
        ]
    
    def transform(self, resource: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Transform FHIR Encounter to OMOP visit_occurrence."""
        if resource.get("resourceType") != "Encounter":
            return []
        
        encounter_id = resource.get("id")
        if not encounter_id:
            self.logger.warning("Encounter resource missing ID, skipping")
            return []
        
        # Get patient reference
        subject = resource.get("subject", {})
        patient_ref = self.extract_reference_id(subject.get("reference"))
        if not patient_ref:
            self.logger.warning(f"Encounter {encounter_id} missing patient reference, skipping")
            return []
        
        # Get IDs
        visit_occurrence_id = self.id_mapper.get_visit_id(encounter_id)
        person_id = self.id_mapper.get_person_id(patient_ref)
        
        # Extract encounter class/type
        encounter_class = resource.get("class", {})
        class_code = encounter_class.get("code", "") if isinstance(encounter_class, dict) else ""
        visit_concept_id = self.concept_mapper.map_visit_type(class_code)
        
        # Extract period
        period = resource.get("period", {})
        start_date = self.parse_date(period.get("start"))
        end_date = self.parse_date(period.get("end"))
        
        # If no end date, use start date
        if not end_date and start_date:
            end_date = start_date
        
        # If no dates at all, skip
        if not start_date:
            self.logger.warning(f"Encounter {encounter_id} missing start date, skipping")
            return []
        
        # Extract provider from participants
        provider_id = None
        participants = resource.get("participant", [])
        for participant in participants:
            individual = participant.get("individual", {})
            practitioner_ref = self.extract_reference_id(individual.get("reference", ""))
            if practitioner_ref and "Practitioner" in individual.get("reference", ""):
                provider_id = self.id_mapper.get_provider_id(practitioner_ref)
                break
        
        # Extract care site from service provider
        care_site_id = None
        service_provider = resource.get("serviceProvider", {})
        org_ref = self.extract_reference_id(service_provider.get("reference", ""))
        if org_ref:
            care_site_id = self.id_mapper.get_care_site_id(org_ref)
        
        # Build visit record
        visit = {
            "visit_occurrence_id": visit_occurrence_id,
            "person_id": person_id,
            "visit_concept_id": visit_concept_id,
            "visit_start_date": start_date,
            "visit_start_datetime": self.parse_datetime(period.get("start")),
            "visit_end_date": end_date,
            "visit_end_datetime": self.parse_datetime(period.get("end")),
            "visit_type_concept_id": self.concept_mapper.EHR_TYPE_CONCEPT,
            "provider_id": provider_id,
            "care_site_id": care_site_id,
            "visit_source_value": class_code[:50] if class_code else None,
            "visit_source_concept_id": 0,
            "admitting_source_concept_id": 0,
            "admitting_source_value": None,
            "discharge_to_concept_id": 0,
            "discharge_to_source_value": None,
            "preceding_visit_occurrence_id": None,
        }
        
        return [visit]



