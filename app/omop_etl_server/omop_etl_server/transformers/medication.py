"""Medication transformers for MedicationRequest and Immunization."""

from typing import Dict, Any, List
import hashlib

from .base import BaseTransformer


class MedicationTransformer(BaseTransformer):
    """Transforms FHIR MedicationRequest and Immunization to OMOP drug_exposure."""
    
    def get_table_name(self) -> str:
        return "drug_exposure"
    
    def get_columns(self) -> List[str]:
        return [
            "drug_exposure_id",
            "person_id",
            "drug_concept_id",
            "drug_exposure_start_date",
            "drug_exposure_start_datetime",
            "drug_exposure_end_date",
            "drug_exposure_end_datetime",
            "verbatim_end_date",
            "drug_type_concept_id",
            "stop_reason",
            "refills",
            "quantity",
            "days_supply",
            "sig",
            "route_concept_id",
            "lot_number",
            "provider_id",
            "visit_occurrence_id",
            "visit_detail_id",
            "drug_source_value",
            "drug_source_concept_id",
            "route_source_value",
            "dose_unit_source_value",
        ]
    
    def _generate_drug_id(self, resource_id: str, resource_type: str) -> int:
        """Generate a deterministic integer ID for a drug exposure."""
        hash_bytes = hashlib.sha256(f"{resource_type}:{resource_id}".encode()).digest()[:8]
        return int.from_bytes(hash_bytes, byteorder='big') % (2**31 - 1)
    
    def transform(self, resource: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Transform FHIR MedicationRequest or Immunization to OMOP drug_exposure."""
        resource_type = resource.get("resourceType")
        
        if resource_type == "MedicationRequest":
            return self._transform_medication_request(resource)
        elif resource_type == "Immunization":
            return self._transform_immunization(resource)
        else:
            return []
    
    def _transform_medication_request(self, resource: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Transform MedicationRequest to drug_exposure."""
        med_id = resource.get("id")
        if not med_id:
            self.logger.warning("MedicationRequest missing ID, skipping")
            return []
        
        # Get patient reference
        subject = resource.get("subject", {})
        patient_ref = self.extract_reference_id(subject.get("reference"))
        if not patient_ref:
            self.logger.warning(f"MedicationRequest {med_id} missing patient reference, skipping")
            return []
        
        person_id = self.id_mapper.get_person_id(patient_ref)
        
        # Extract medication code
        medication = resource.get("medicationCodeableConcept", {})
        source_code, source_system = self.get_coding(medication)
        
        if not source_code:
            # Try medicationReference if no CodeableConcept
            self.logger.debug(f"MedicationRequest {med_id} missing medication code")
            source_code = med_id[:50]
        
        # Map to OMOP concept
        vocabulary_id = self.map_system_to_vocabulary(source_system)
        drug_concept_id = self.concept_mapper.get_concept_id(source_code, vocabulary_id)
        
        if drug_concept_id > 0:
            drug_concept_id = self.concept_mapper.get_standard_concept(drug_concept_id)
        
        # Extract dates
        start_date = None
        end_date = None
        
        # authoredOn is common
        if "authoredOn" in resource:
            start_date = self.parse_date(resource["authoredOn"])
        
        # Try dispenseRequest for supply period
        dispense = resource.get("dispenseRequest", {})
        if "validityPeriod" in dispense:
            period = dispense["validityPeriod"]
            if not start_date:
                start_date = self.parse_date(period.get("start"))
            end_date = self.parse_date(period.get("end"))
        
        # Calculate days supply
        days_supply = None
        if "expectedSupplyDuration" in dispense:
            duration = dispense["expectedSupplyDuration"]
            days_supply = int(duration.get("value", 0)) if duration.get("unit") == "d" else None
        
        if not start_date:
            self.logger.warning(f"MedicationRequest {med_id} missing date, skipping")
            return []
        
        # Use start date as end date if not specified
        if not end_date:
            end_date = start_date
        
        # Extract encounter
        visit_occurrence_id = None
        encounter = resource.get("encounter", {})
        encounter_ref = self.extract_reference_id(encounter.get("reference"))
        if encounter_ref:
            visit_occurrence_id = self.id_mapper.get_visit_id(encounter_ref)
        
        # Extract quantity
        quantity = None
        if dispense and "quantity" in dispense:
            quantity = dispense["quantity"].get("value")
        
        # Extract refills
        refills = dispense.get("numberOfRepeatsAllowed") if dispense else None
        
        drug_exposure = {
            "drug_exposure_id": self._generate_drug_id(med_id, "MedicationRequest"),
            "person_id": person_id,
            "drug_concept_id": drug_concept_id,
            "drug_exposure_start_date": start_date,
            "drug_exposure_start_datetime": self.parse_datetime(resource.get("authoredOn")),
            "drug_exposure_end_date": end_date,
            "drug_exposure_end_datetime": None,
            "verbatim_end_date": end_date,
            "drug_type_concept_id": self.concept_mapper.EHR_TYPE_CONCEPT,
            "stop_reason": None,
            "refills": refills,
            "quantity": quantity,
            "days_supply": days_supply,
            "sig": None,
            "route_concept_id": 0,
            "lot_number": None,
            "provider_id": None,
            "visit_occurrence_id": visit_occurrence_id,
            "visit_detail_id": None,
            "drug_source_value": source_code[:50] if source_code else None,
            "drug_source_concept_id": 0,
            "route_source_value": None,
            "dose_unit_source_value": None,
        }
        
        return [drug_exposure]
    
    def _transform_immunization(self, resource: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Transform Immunization to drug_exposure."""
        imm_id = resource.get("id")
        if not imm_id:
            self.logger.warning("Immunization missing ID, skipping")
            return []
        
        # Get patient reference
        patient = resource.get("patient", {})
        patient_ref = self.extract_reference_id(patient.get("reference"))
        if not patient_ref:
            self.logger.warning(f"Immunization {imm_id} missing patient reference, skipping")
            return []
        
        person_id = self.id_mapper.get_person_id(patient_ref)
        
        # Extract vaccine code
        vaccine_code = resource.get("vaccineCode", {})
        source_code, source_system = self.get_coding(vaccine_code, "http://hl7.org/fhir/sid/cvx")
        
        if not source_code:
            self.logger.warning(f"Immunization {imm_id} missing vaccine code, skipping")
            return []
        
        # Map to OMOP concept (CVX codes)
        vocabulary_id = self.map_system_to_vocabulary(source_system)
        if not vocabulary_id:
            vocabulary_id = "CVX"  # Default to CVX for immunizations
        
        drug_concept_id = self.concept_mapper.get_concept_id(source_code, vocabulary_id)
        
        if drug_concept_id > 0:
            drug_concept_id = self.concept_mapper.get_standard_concept(drug_concept_id)
        
        # Extract occurrence date
        occurrence_date = None
        if "occurrenceDateTime" in resource:
            occurrence_date = self.parse_date(resource["occurrenceDateTime"])
        elif "occurrenceString" in resource:
            # Try to parse string date
            occurrence_date = self.parse_date(resource["occurrenceString"])
        
        if not occurrence_date:
            self.logger.warning(f"Immunization {imm_id} missing date, skipping")
            return []
        
        # Extract encounter
        visit_occurrence_id = None
        encounter = resource.get("encounter", {})
        encounter_ref = self.extract_reference_id(encounter.get("reference"))
        if encounter_ref:
            visit_occurrence_id = self.id_mapper.get_visit_id(encounter_ref)
        
        # Extract lot number
        lot_number = resource.get("lotNumber")
        
        drug_exposure = {
            "drug_exposure_id": self._generate_drug_id(imm_id, "Immunization"),
            "person_id": person_id,
            "drug_concept_id": drug_concept_id,
            "drug_exposure_start_date": occurrence_date,
            "drug_exposure_start_datetime": self.parse_datetime(resource.get("occurrenceDateTime")),
            "drug_exposure_end_date": occurrence_date,  # Same day for immunizations
            "drug_exposure_end_datetime": self.parse_datetime(resource.get("occurrenceDateTime")),
            "verbatim_end_date": occurrence_date,
            "drug_type_concept_id": self.concept_mapper.EHR_TYPE_CONCEPT,
            "stop_reason": None,
            "refills": None,
            "quantity": 1,  # Single dose
            "days_supply": 1,
            "sig": None,
            "route_concept_id": 0,
            "lot_number": lot_number[:50] if lot_number else None,
            "provider_id": None,
            "visit_occurrence_id": visit_occurrence_id,
            "visit_detail_id": None,
            "drug_source_value": source_code[:50] if source_code else None,
            "drug_source_concept_id": 0,
            "route_source_value": None,
            "dose_unit_source_value": None,
        }
        
        return [drug_exposure]



