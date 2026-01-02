"""Base transformer class for FHIR to OMOP conversion."""

from abc import ABC, abstractmethod
from typing import Dict, Any, List, Optional, Tuple
from datetime import datetime, date
import logging
import hashlib

from ..db import DatabaseManager

logger = logging.getLogger(__name__)


class ConceptMapper:
    """Maps source codes to OMOP concept IDs using vocabulary tables."""
    
    # Standard concept IDs for common use cases
    UNKNOWN_CONCEPT = 0
    
    # Gender concepts
    GENDER_MALE = 8507
    GENDER_FEMALE = 8532
    
    # Race concepts  
    RACE_WHITE = 8527
    RACE_BLACK = 8516
    RACE_ASIAN = 8515
    RACE_OTHER = 8522
    RACE_UNKNOWN = 0
    
    # Ethnicity concepts
    ETHNICITY_HISPANIC = 38003563
    ETHNICITY_NOT_HISPANIC = 38003564
    ETHNICITY_UNKNOWN = 0
    
    # Visit type concepts
    VISIT_OUTPATIENT = 9202
    VISIT_INPATIENT = 9201
    VISIT_ER = 9203
    VISIT_WELLNESS = 9202  # Map wellness to outpatient
    VISIT_URGENTCARE = 9203  # Map urgent care to ER
    VISIT_AMBULATORY = 9202  # Map ambulatory to outpatient
    
    # Type concepts (how data was recorded)
    EHR_TYPE_CONCEPT = 32817  # EHR
    CLAIM_TYPE_CONCEPT = 32810  # Claim
    
    def __init__(self, db: DatabaseManager):
        self.db = db
        self._concept_cache: Dict[str, int] = {}
    
    def get_concept_id(self, source_code: str, source_vocabulary: str) -> int:
        """Look up OMOP concept ID from source code and vocabulary."""
        cache_key = f"{source_vocabulary}:{source_code}"
        
        if cache_key in self._concept_cache:
            return self._concept_cache[cache_key]
        
        # Try to find in source_to_concept_map first
        result = self.db.fetch_one(
            """
            SELECT target_concept_id 
            FROM vocabulary.source_to_concept_map
            WHERE source_code = %s AND source_vocabulary_id = %s
            AND invalid_reason IS NULL
            LIMIT 1
            """,
            (source_code, source_vocabulary)
        )
        
        if result:
            self._concept_cache[cache_key] = result[0]
            return result[0]
        
        # Try direct lookup in concept table
        result = self.db.fetch_one(
            """
            SELECT concept_id 
            FROM vocabulary.concept
            WHERE concept_code = %s AND vocabulary_id = %s
            AND invalid_reason IS NULL
            LIMIT 1
            """,
            (source_code, source_vocabulary)
        )
        
        if result:
            self._concept_cache[cache_key] = result[0]
            return result[0]
        
        # Return unknown concept if not found
        self._concept_cache[cache_key] = self.UNKNOWN_CONCEPT
        return self.UNKNOWN_CONCEPT
    
    def get_standard_concept(self, source_concept_id: int) -> int:
        """Get standard concept ID from a source concept using concept_relationship."""
        if source_concept_id == 0:
            return 0
            
        result = self.db.fetch_one(
            """
            SELECT cr.concept_id_2
            FROM vocabulary.concept_relationship cr
            JOIN vocabulary.concept c ON cr.concept_id_2 = c.concept_id
            WHERE cr.concept_id_1 = %s
            AND cr.relationship_id = 'Maps to'
            AND cr.invalid_reason IS NULL
            AND c.standard_concept = 'S'
            LIMIT 1
            """,
            (source_concept_id,)
        )
        
        return result[0] if result else source_concept_id
    
    def map_gender(self, fhir_gender: str) -> int:
        """Map FHIR gender to OMOP concept ID."""
        gender_map = {
            "male": self.GENDER_MALE,
            "female": self.GENDER_FEMALE,
            "m": self.GENDER_MALE,
            "f": self.GENDER_FEMALE,
        }
        return gender_map.get(fhir_gender.lower() if fhir_gender else "", self.UNKNOWN_CONCEPT)
    
    def map_race(self, fhir_race: str) -> int:
        """Map FHIR race extension to OMOP concept ID."""
        if not fhir_race:
            return self.RACE_UNKNOWN
        
        race_lower = fhir_race.lower()
        if "white" in race_lower:
            return self.RACE_WHITE
        elif "black" in race_lower or "african" in race_lower:
            return self.RACE_BLACK
        elif "asian" in race_lower:
            return self.RACE_ASIAN
        else:
            return self.RACE_OTHER
    
    def map_ethnicity(self, fhir_ethnicity: str) -> int:
        """Map FHIR ethnicity extension to OMOP concept ID."""
        if not fhir_ethnicity:
            return self.ETHNICITY_UNKNOWN
        
        eth_lower = fhir_ethnicity.lower()
        if "hispanic" in eth_lower or "latino" in eth_lower:
            return self.ETHNICITY_HISPANIC
        elif "not hispanic" in eth_lower:
            return self.ETHNICITY_NOT_HISPANIC
        else:
            return self.ETHNICITY_UNKNOWN
    
    def map_visit_type(self, encounter_class: str) -> int:
        """Map FHIR encounter class to OMOP visit concept ID."""
        if not encounter_class:
            return self.VISIT_OUTPATIENT
        
        class_lower = encounter_class.lower()
        visit_map = {
            "inpatient": self.VISIT_INPATIENT,
            "outpatient": self.VISIT_OUTPATIENT,
            "ambulatory": self.VISIT_AMBULATORY,
            "emergency": self.VISIT_ER,
            "urgentcare": self.VISIT_URGENTCARE,
            "wellness": self.VISIT_WELLNESS,
        }
        return visit_map.get(class_lower, self.VISIT_OUTPATIENT)


class IDMapper:
    """Maps FHIR UUIDs to OMOP integer IDs."""
    
    def __init__(self, db: DatabaseManager):
        self.db = db
        self._id_cache: Dict[str, Dict[str, int]] = {
            "person": {},
            "visit": {},
            "provider": {},
            "care_site": {},
            "location": {},
        }
    
    def _hash_to_int(self, uuid_str: str) -> int:
        """Convert UUID to a deterministic integer ID using hash."""
        # Use first 8 bytes of SHA256 hash, ensuring positive integer
        hash_bytes = hashlib.sha256(uuid_str.encode()).digest()[:8]
        return int.from_bytes(hash_bytes, byteorder='big') % (2**31 - 1)
    
    def get_person_id(self, fhir_patient_id: str) -> int:
        """Get or create OMOP person_id for a FHIR patient ID."""
        if fhir_patient_id in self._id_cache["person"]:
            return self._id_cache["person"][fhir_patient_id]
        
        # Check if mapping exists in database
        result = self.db.fetch_one(
            """
            SELECT omop_id FROM results.fhir_omop_id_map
            WHERE fhir_id = %s AND resource_type = 'Patient'
            """,
            (fhir_patient_id,)
        )
        
        if result:
            self._id_cache["person"][fhir_patient_id] = result[0]
            return result[0]
        
        # Generate new ID
        new_id = self._hash_to_int(fhir_patient_id)
        
        # Store mapping
        self.db.execute(
            """
            INSERT INTO results.fhir_omop_id_map (fhir_id, resource_type, omop_id)
            VALUES (%s, 'Patient', %s)
            ON CONFLICT (fhir_id, resource_type) DO NOTHING
            """,
            (fhir_patient_id, new_id)
        )
        
        self._id_cache["person"][fhir_patient_id] = new_id
        return new_id
    
    def get_visit_id(self, fhir_encounter_id: str) -> int:
        """Get or create OMOP visit_occurrence_id for a FHIR encounter ID."""
        if fhir_encounter_id in self._id_cache["visit"]:
            return self._id_cache["visit"][fhir_encounter_id]
        
        result = self.db.fetch_one(
            """
            SELECT omop_id FROM results.fhir_omop_id_map
            WHERE fhir_id = %s AND resource_type = 'Encounter'
            """,
            (fhir_encounter_id,)
        )
        
        if result:
            self._id_cache["visit"][fhir_encounter_id] = result[0]
            return result[0]
        
        new_id = self._hash_to_int(fhir_encounter_id)
        
        self.db.execute(
            """
            INSERT INTO results.fhir_omop_id_map (fhir_id, resource_type, omop_id)
            VALUES (%s, 'Encounter', %s)
            ON CONFLICT (fhir_id, resource_type) DO NOTHING
            """,
            (fhir_encounter_id, new_id)
        )
        
        self._id_cache["visit"][fhir_encounter_id] = new_id
        return new_id
    
    def get_provider_id(self, fhir_practitioner_id: str) -> Optional[int]:
        """Get or create OMOP provider_id for a FHIR practitioner ID."""
        if not fhir_practitioner_id:
            return None
            
        if fhir_practitioner_id in self._id_cache["provider"]:
            return self._id_cache["provider"][fhir_practitioner_id]
        
        new_id = self._hash_to_int(fhir_practitioner_id)
        self._id_cache["provider"][fhir_practitioner_id] = new_id
        return new_id
    
    def get_care_site_id(self, fhir_organization_id: str) -> Optional[int]:
        """Get or create OMOP care_site_id for a FHIR organization ID."""
        if not fhir_organization_id:
            return None
            
        if fhir_organization_id in self._id_cache["care_site"]:
            return self._id_cache["care_site"][fhir_organization_id]
        
        new_id = self._hash_to_int(fhir_organization_id)
        self._id_cache["care_site"][fhir_organization_id] = new_id
        return new_id


class BaseTransformer(ABC):
    """Base class for FHIR to OMOP transformers."""
    
    def __init__(self, db: DatabaseManager, concept_mapper: ConceptMapper, id_mapper: IDMapper):
        self.db = db
        self.concept_mapper = concept_mapper
        self.id_mapper = id_mapper
        self.logger = logging.getLogger(self.__class__.__name__)
    
    @abstractmethod
    def transform(self, resource: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Transform a FHIR resource to OMOP record(s).
        
        Args:
            resource: FHIR resource dictionary
            
        Returns:
            List of OMOP record dictionaries ready for insertion
        """
        pass
    
    @abstractmethod
    def get_table_name(self) -> str:
        """Get the target OMOP table name."""
        pass
    
    @abstractmethod
    def get_columns(self) -> List[str]:
        """Get the list of columns for the target table."""
        pass
    
    def parse_date(self, date_str: str) -> Optional[date]:
        """Parse FHIR date string to Python date."""
        if not date_str:
            return None
        
        try:
            # Handle various FHIR date formats
            if "T" in date_str:
                return datetime.fromisoformat(date_str.replace("Z", "+00:00")).date()
            else:
                return datetime.strptime(date_str[:10], "%Y-%m-%d").date()
        except (ValueError, TypeError):
            return None
    
    def parse_datetime(self, datetime_str: str) -> Optional[datetime]:
        """Parse FHIR datetime string to Python datetime."""
        if not datetime_str:
            return None
        
        try:
            return datetime.fromisoformat(datetime_str.replace("Z", "+00:00"))
        except (ValueError, TypeError):
            return None
    
    def extract_reference_id(self, reference: str) -> Optional[str]:
        """Extract ID from FHIR reference string (e.g., 'Patient/123' -> '123')."""
        if not reference:
            return None
        
        if "/" in reference:
            return reference.split("/")[-1]
        return reference
    
    def get_coding(self, codeable_concept: Dict[str, Any], preferred_system: str = None) -> Tuple[str, str]:
        """Extract code and system from a CodeableConcept.
        
        Returns:
            Tuple of (code, system)
        """
        if not codeable_concept or "coding" not in codeable_concept:
            return ("", "")
        
        codings = codeable_concept.get("coding", [])
        if not codings:
            return ("", "")
        
        # If preferred system specified, try to find it
        if preferred_system:
            for coding in codings:
                if coding.get("system") == preferred_system:
                    return (coding.get("code", ""), coding.get("system", ""))
        
        # Return first coding
        first_coding = codings[0]
        return (first_coding.get("code", ""), first_coding.get("system", ""))
    
    def map_system_to_vocabulary(self, system: str) -> str:
        """Map FHIR code system URI to OMOP vocabulary ID."""
        system_map = {
            "http://snomed.info/sct": "SNOMED",
            "http://www.nlm.nih.gov/research/umls/rxnorm": "RxNorm",
            "http://loinc.org": "LOINC",
            "http://hl7.org/fhir/sid/icd-10-cm": "ICD10CM",
            "http://hl7.org/fhir/sid/icd-9-cm": "ICD9CM",
            "http://www.ama-assn.org/go/cpt": "CPT4",
            "http://hl7.org/fhir/sid/cvx": "CVX",
            "http://hl7.org/fhir/sid/ndc": "NDC",
            "urn:oid:2.16.840.1.113883.6.238": "Race",  # CDC Race
        }
        return system_map.get(system, "")



