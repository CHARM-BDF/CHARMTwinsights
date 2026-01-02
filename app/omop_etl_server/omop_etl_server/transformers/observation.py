"""Observation transformer for measurement and observation tables."""

from typing import Dict, Any, List, Tuple
import hashlib

from .base import BaseTransformer


class ObservationTransformer(BaseTransformer):
    """Transforms FHIR Observation to OMOP measurement or observation tables.
    
    Numeric observations with units go to measurement table.
    Categorical/text observations go to observation table.
    """
    
    def get_table_name(self) -> str:
        # This transformer writes to both tables, but returns measurement by default
        return "measurement"
    
    def get_columns(self) -> List[str]:
        # Measurement table columns
        return [
            "measurement_id",
            "person_id",
            "measurement_concept_id",
            "measurement_date",
            "measurement_datetime",
            "measurement_time",
            "measurement_type_concept_id",
            "operator_concept_id",
            "value_as_number",
            "value_as_concept_id",
            "unit_concept_id",
            "range_low",
            "range_high",
            "provider_id",
            "visit_occurrence_id",
            "visit_detail_id",
            "measurement_source_value",
            "measurement_source_concept_id",
            "unit_source_value",
            "value_source_value",
        ]
    
    def get_observation_columns(self) -> List[str]:
        """Get columns for observation table."""
        return [
            "observation_id",
            "person_id",
            "observation_concept_id",
            "observation_date",
            "observation_datetime",
            "observation_type_concept_id",
            "value_as_number",
            "value_as_string",
            "value_as_concept_id",
            "qualifier_concept_id",
            "unit_concept_id",
            "provider_id",
            "visit_occurrence_id",
            "visit_detail_id",
            "observation_source_value",
            "observation_source_concept_id",
            "unit_source_value",
            "qualifier_source_value",
        ]
    
    def _generate_observation_id(self, obs_id: str, table: str) -> int:
        """Generate a deterministic integer ID for an observation."""
        hash_bytes = hashlib.sha256(f"{table}:{obs_id}".encode()).digest()[:8]
        return int.from_bytes(hash_bytes, byteorder='big') % (2**31 - 1)
    
    def transform(self, resource: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Transform FHIR Observation to OMOP measurement or observation.
        
        Returns a list containing either a measurement record or an observation record.
        The record includes a '_table' key to indicate which table it belongs to.
        """
        if resource.get("resourceType") != "Observation":
            return []
        
        obs_id = resource.get("id")
        if not obs_id:
            self.logger.warning("Observation resource missing ID, skipping")
            return []
        
        # Get patient reference
        subject = resource.get("subject", {})
        patient_ref = self.extract_reference_id(subject.get("reference"))
        if not patient_ref:
            self.logger.warning(f"Observation {obs_id} missing patient reference, skipping")
            return []
        
        person_id = self.id_mapper.get_person_id(patient_ref)
        
        # Extract observation code
        code_obj = resource.get("code", {})
        source_code, source_system = self.get_coding(code_obj, "http://loinc.org")
        
        if not source_code:
            self.logger.warning(f"Observation {obs_id} missing code, skipping")
            return []
        
        # Map to OMOP concept
        vocabulary_id = self.map_system_to_vocabulary(source_system)
        if not vocabulary_id:
            vocabulary_id = "LOINC"  # Default to LOINC for observations
        
        concept_id = self.concept_mapper.get_concept_id(source_code, vocabulary_id)
        
        if concept_id > 0:
            concept_id = self.concept_mapper.get_standard_concept(concept_id)
        
        # Extract date
        obs_date = None
        obs_datetime = None
        
        if "effectiveDateTime" in resource:
            obs_date = self.parse_date(resource["effectiveDateTime"])
            obs_datetime = self.parse_datetime(resource["effectiveDateTime"])
        elif "effectivePeriod" in resource:
            obs_date = self.parse_date(resource["effectivePeriod"].get("start"))
            obs_datetime = self.parse_datetime(resource["effectivePeriod"].get("start"))
        elif "issued" in resource:
            obs_date = self.parse_date(resource["issued"])
            obs_datetime = self.parse_datetime(resource["issued"])
        
        if not obs_date:
            self.logger.warning(f"Observation {obs_id} missing date, skipping")
            return []
        
        # Extract value and determine table
        value_result = self._extract_value(resource)
        is_measurement, value_number, value_string, value_concept_id, unit_value, unit_code = value_result
        
        # Extract encounter
        visit_occurrence_id = None
        encounter = resource.get("encounter", {})
        encounter_ref = self.extract_reference_id(encounter.get("reference"))
        if encounter_ref:
            visit_occurrence_id = self.id_mapper.get_visit_id(encounter_ref)
        
        # Map unit to concept
        unit_concept_id = 0
        if unit_code:
            unit_concept_id = self.concept_mapper.get_concept_id(unit_code, "UCUM")
        
        # Extract reference range
        range_low = None
        range_high = None
        reference_ranges = resource.get("referenceRange", [])
        if reference_ranges:
            ref_range = reference_ranges[0]
            if "low" in ref_range:
                range_low = ref_range["low"].get("value")
            if "high" in ref_range:
                range_high = ref_range["high"].get("value")
        
        if is_measurement:
            # Return measurement record
            measurement = {
                "_table": "measurement",
                "measurement_id": self._generate_observation_id(obs_id, "measurement"),
                "person_id": person_id,
                "measurement_concept_id": concept_id,
                "measurement_date": obs_date,
                "measurement_datetime": obs_datetime,
                "measurement_time": obs_datetime.strftime("%H:%M:%S") if obs_datetime else None,
                "measurement_type_concept_id": self.concept_mapper.EHR_TYPE_CONCEPT,
                "operator_concept_id": 0,
                "value_as_number": value_number,
                "value_as_concept_id": value_concept_id,
                "unit_concept_id": unit_concept_id,
                "range_low": range_low,
                "range_high": range_high,
                "provider_id": None,
                "visit_occurrence_id": visit_occurrence_id,
                "visit_detail_id": None,
                "measurement_source_value": source_code[:50] if source_code else None,
                "measurement_source_concept_id": 0,
                "unit_source_value": unit_value[:50] if unit_value else None,
                "value_source_value": str(value_number)[:50] if value_number else (value_string[:50] if value_string else None),
            }
            return [measurement]
        else:
            # Return observation record
            observation = {
                "_table": "observation",
                "observation_id": self._generate_observation_id(obs_id, "observation"),
                "person_id": person_id,
                "observation_concept_id": concept_id,
                "observation_date": obs_date,
                "observation_datetime": obs_datetime,
                "observation_type_concept_id": self.concept_mapper.EHR_TYPE_CONCEPT,
                "value_as_number": value_number,
                "value_as_string": value_string[:60] if value_string else None,
                "value_as_concept_id": value_concept_id,
                "qualifier_concept_id": 0,
                "unit_concept_id": unit_concept_id,
                "provider_id": None,
                "visit_occurrence_id": visit_occurrence_id,
                "visit_detail_id": None,
                "observation_source_value": source_code[:50] if source_code else None,
                "observation_source_concept_id": 0,
                "unit_source_value": unit_value[:50] if unit_value else None,
                "qualifier_source_value": None,
            }
            return [observation]
    
    def _extract_value(self, resource: Dict[str, Any]) -> Tuple[bool, float, str, int, str, str]:
        """Extract value from FHIR Observation.
        
        Returns:
            Tuple of (is_measurement, value_number, value_string, value_concept_id, unit_display, unit_code)
        """
        value_number = None
        value_string = None
        value_concept_id = 0
        unit_display = ""
        unit_code = ""
        is_measurement = False
        
        # Check for Quantity value (numeric with units - measurement)
        if "valueQuantity" in resource:
            quantity = resource["valueQuantity"]
            value_number = quantity.get("value")
            unit_display = quantity.get("unit", "")
            unit_code = quantity.get("code", "")
            is_measurement = value_number is not None
            return (is_measurement, value_number, None, 0, unit_display, unit_code)
        
        # Check for CodeableConcept value (categorical - observation)
        if "valueCodeableConcept" in resource:
            codeable = resource["valueCodeableConcept"]
            codings = codeable.get("coding", [])
            if codings:
                first_coding = codings[0]
                value_string = first_coding.get("display", codeable.get("text", ""))
                # Try to map to concept
                code = first_coding.get("code", "")
                system = first_coding.get("system", "")
                if code and system:
                    vocab_id = self.map_system_to_vocabulary(system)
                    value_concept_id = self.concept_mapper.get_concept_id(code, vocab_id)
            else:
                value_string = codeable.get("text", "")
            return (False, None, value_string, value_concept_id, "", "")
        
        # Check for string value (categorical - observation)
        if "valueString" in resource:
            value_string = resource["valueString"]
            return (False, None, value_string, 0, "", "")
        
        # Check for boolean value (observation)
        if "valueBoolean" in resource:
            value_string = "true" if resource["valueBoolean"] else "false"
            return (False, None, value_string, 0, "", "")
        
        # Check for integer value (could be measurement)
        if "valueInteger" in resource:
            value_number = float(resource["valueInteger"])
            return (True, value_number, None, 0, "", "")
        
        # Check component values (for compound observations like blood pressure)
        # These are typically measurements
        if "component" in resource:
            # For now, we'll skip component observations
            # They would need special handling to create multiple records
            pass
        
        # Default to observation if no value found
        return (False, None, None, 0, "", "")



