"""Patient to Person transformer."""

from typing import Dict, Any, List, Optional
from datetime import date

from .base import BaseTransformer


class PatientTransformer(BaseTransformer):
    """Transforms FHIR Patient resources to OMOP person table."""
    
    def get_table_name(self) -> str:
        return "person"
    
    def get_columns(self) -> List[str]:
        return [
            "person_id",
            "gender_concept_id",
            "year_of_birth",
            "month_of_birth",
            "day_of_birth",
            "birth_datetime",
            "race_concept_id",
            "ethnicity_concept_id",
            "location_id",
            "provider_id",
            "care_site_id",
            "person_source_value",
            "gender_source_value",
            "gender_source_concept_id",
            "race_source_value",
            "race_source_concept_id",
            "ethnicity_source_value",
            "ethnicity_source_concept_id",
        ]
    
    def transform(self, resource: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Transform FHIR Patient to OMOP person."""
        if resource.get("resourceType") != "Patient":
            return []
        
        patient_id = resource.get("id")
        if not patient_id:
            self.logger.warning("Patient resource missing ID, skipping")
            return []
        
        # Get OMOP person_id
        person_id = self.id_mapper.get_person_id(patient_id)
        
        # Extract birth date
        birth_date_str = resource.get("birthDate")
        birth_date = self.parse_date(birth_date_str)
        
        # Extract gender
        gender_source = resource.get("gender", "")
        gender_concept_id = self.concept_mapper.map_gender(gender_source)
        
        # Extract race and ethnicity from extensions
        race_source, ethnicity_source = self._extract_race_ethnicity(resource)
        race_concept_id = self.concept_mapper.map_race(race_source)
        ethnicity_concept_id = self.concept_mapper.map_ethnicity(ethnicity_source)
        
        # Build person record
        person = {
            "person_id": person_id,
            "gender_concept_id": gender_concept_id,
            "year_of_birth": birth_date.year if birth_date else None,
            "month_of_birth": birth_date.month if birth_date else None,
            "day_of_birth": birth_date.day if birth_date else None,
            "birth_datetime": self.parse_datetime(birth_date_str) if birth_date_str else None,
            "race_concept_id": race_concept_id,
            "ethnicity_concept_id": ethnicity_concept_id,
            "location_id": None,  # Could be populated from address
            "provider_id": None,
            "care_site_id": None,
            "person_source_value": patient_id[:50],  # Truncate to fit VARCHAR(50)
            "gender_source_value": gender_source[:50] if gender_source else None,
            "gender_source_concept_id": 0,
            "race_source_value": race_source[:50] if race_source else None,
            "race_source_concept_id": 0,
            "ethnicity_source_value": ethnicity_source[:50] if ethnicity_source else None,
            "ethnicity_source_concept_id": 0,
        }
        
        return [person]
    
    def _extract_race_ethnicity(self, patient: Dict[str, Any]) -> tuple[str, str]:
        """Extract race and ethnicity from US Core extensions."""
        race = ""
        ethnicity = ""
        
        extensions = patient.get("extension", [])
        for ext in extensions:
            url = ext.get("url", "")
            
            # US Core Race extension
            if "us-core-race" in url:
                for nested_ext in ext.get("extension", []):
                    if nested_ext.get("url") == "text":
                        race = nested_ext.get("valueString", "")
                    elif nested_ext.get("url") == "ombCategory":
                        coding = nested_ext.get("valueCoding", {})
                        if not race:
                            race = coding.get("display", "")
            
            # US Core Ethnicity extension
            elif "us-core-ethnicity" in url:
                for nested_ext in ext.get("extension", []):
                    if nested_ext.get("url") == "text":
                        ethnicity = nested_ext.get("valueString", "")
                    elif nested_ext.get("url") == "ombCategory":
                        coding = nested_ext.get("valueCoding", {})
                        if not ethnicity:
                            ethnicity = coding.get("display", "")
        
        return race, ethnicity



