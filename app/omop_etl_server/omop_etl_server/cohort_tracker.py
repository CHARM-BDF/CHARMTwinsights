"""Cohort tracking for FHIR to OMOP ETL."""

from typing import Dict, Any, List, Optional
from datetime import datetime
import logging

from .db import DatabaseManager
from .config import get_settings

logger = logging.getLogger(__name__)


class CohortTracker:
    """Tracks cohorts across FHIR and OMOP systems.
    
    Maintains a sidecar table that links FHIR cohort IDs to OMOP cohort definitions
    and tracks ETL status, timestamps, and patient counts.
    """
    
    def __init__(self, db: DatabaseManager):
        self.db = db
        self.settings = get_settings()
    
    def ensure_tracking_tables(self) -> None:
        """Ensure the cohort tracking tables exist."""
        self.db.execute("""
            CREATE TABLE IF NOT EXISTS results.cohort_tracking (
                id SERIAL PRIMARY KEY,
                fhir_cohort_id VARCHAR(64) NOT NULL UNIQUE,
                cohort_definition_id INTEGER,
                cohort_name VARCHAR(255),
                description TEXT,
                source VARCHAR(50) DEFAULT 'synthea',
                status VARCHAR(20) DEFAULT 'pending',
                patient_count INTEGER DEFAULT 0,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                etl_started_at TIMESTAMP,
                etl_completed_at TIMESTAMP,
                achilles_run_at TIMESTAMP,
                error_message TEXT
            )
        """)
        
        # Create index on fhir_cohort_id
        self.db.execute("""
            CREATE INDEX IF NOT EXISTS idx_cohort_tracking_fhir_id 
            ON results.cohort_tracking (fhir_cohort_id)
        """)
        
        # Create ID mapping table
        self.db.execute("""
            CREATE TABLE IF NOT EXISTS results.fhir_omop_id_map (
                id SERIAL PRIMARY KEY,
                fhir_id VARCHAR(64) NOT NULL,
                resource_type VARCHAR(50) NOT NULL,
                omop_id INTEGER NOT NULL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                UNIQUE (fhir_id, resource_type)
            )
        """)
        
        # Create index for fast lookups
        self.db.execute("""
            CREATE INDEX IF NOT EXISTS idx_fhir_omop_id_map_fhir 
            ON results.fhir_omop_id_map (fhir_id, resource_type)
        """)
        
        logger.info("Cohort tracking tables ensured")
    
    def register_cohort(
        self,
        fhir_cohort_id: str,
        cohort_name: str = None,
        description: str = None,
        source: str = "synthea"
    ) -> Dict[str, Any]:
        """Register a new cohort for tracking.
        
        Args:
            fhir_cohort_id: The FHIR cohort/group ID
            cohort_name: Human-readable name for the cohort
            description: Optional description
            source: Source system (default: synthea)
            
        Returns:
            Cohort tracking record
        """
        # Check if cohort already exists
        existing = self.get_cohort(fhir_cohort_id)
        if existing:
            logger.info(f"Cohort {fhir_cohort_id} already registered")
            return existing
        
        # Generate cohort_definition_id (simple incrementing for now)
        result = self.db.fetch_one(
            "SELECT COALESCE(MAX(cohort_definition_id), 0) + 1 FROM results.cohort_tracking"
        )
        cohort_definition_id = result[0] if result else 1
        
        self.db.execute(
            """
            INSERT INTO results.cohort_tracking 
            (fhir_cohort_id, cohort_definition_id, cohort_name, description, source, status)
            VALUES (%s, %s, %s, %s, %s, 'pending')
            """,
            (fhir_cohort_id, cohort_definition_id, cohort_name or fhir_cohort_id, description, source)
        )
        
        logger.info(f"Registered cohort {fhir_cohort_id} with definition_id {cohort_definition_id}")
        return self.get_cohort(fhir_cohort_id)
    
    def get_cohort(self, fhir_cohort_id: str) -> Optional[Dict[str, Any]]:
        """Get cohort tracking record by FHIR cohort ID."""
        result = self.db.fetch_one(
            """
            SELECT id, fhir_cohort_id, cohort_definition_id, cohort_name, description,
                   source, status, patient_count, created_at, updated_at,
                   etl_started_at, etl_completed_at, achilles_run_at, error_message
            FROM results.cohort_tracking
            WHERE fhir_cohort_id = %s
            """,
            (fhir_cohort_id,)
        )
        
        if not result:
            return None
        
        return {
            "id": result[0],
            "fhir_cohort_id": result[1],
            "cohort_definition_id": result[2],
            "cohort_name": result[3],
            "description": result[4],
            "source": result[5],
            "status": result[6],
            "patient_count": result[7],
            "created_at": result[8].isoformat() if result[8] else None,
            "updated_at": result[9].isoformat() if result[9] else None,
            "etl_started_at": result[10].isoformat() if result[10] else None,
            "etl_completed_at": result[11].isoformat() if result[11] else None,
            "achilles_run_at": result[12].isoformat() if result[12] else None,
            "error_message": result[13],
        }
    
    def list_cohorts(self, status: str = None) -> List[Dict[str, Any]]:
        """List all tracked cohorts, optionally filtered by status."""
        if status:
            results = self.db.fetch_all(
                """
                SELECT id, fhir_cohort_id, cohort_definition_id, cohort_name, description,
                       source, status, patient_count, created_at, updated_at,
                       etl_started_at, etl_completed_at, achilles_run_at, error_message
                FROM results.cohort_tracking
                WHERE status = %s
                ORDER BY created_at DESC
                """,
                (status,)
            )
        else:
            results = self.db.fetch_all(
                """
                SELECT id, fhir_cohort_id, cohort_definition_id, cohort_name, description,
                       source, status, patient_count, created_at, updated_at,
                       etl_started_at, etl_completed_at, achilles_run_at, error_message
                FROM results.cohort_tracking
                ORDER BY created_at DESC
                """
            )
        
        cohorts = []
        for r in results:
            cohorts.append({
                "id": r[0],
                "fhir_cohort_id": r[1],
                "cohort_definition_id": r[2],
                "cohort_name": r[3],
                "description": r[4],
                "source": r[5],
                "status": r[6],
                "patient_count": r[7],
                "created_at": r[8].isoformat() if r[8] else None,
                "updated_at": r[9].isoformat() if r[9] else None,
                "etl_started_at": r[10].isoformat() if r[10] else None,
                "etl_completed_at": r[11].isoformat() if r[11] else None,
                "achilles_run_at": r[12].isoformat() if r[12] else None,
                "error_message": r[13],
            })
        
        return cohorts
    
    def update_status(
        self,
        fhir_cohort_id: str,
        status: str,
        error_message: str = None,
        patient_count: int = None
    ) -> None:
        """Update cohort ETL status."""
        updates = ["status = %s", "updated_at = CURRENT_TIMESTAMP"]
        params = [status]
        
        if status == "running":
            updates.append("etl_started_at = CURRENT_TIMESTAMP")
        elif status == "completed":
            updates.append("etl_completed_at = CURRENT_TIMESTAMP")
        elif status == "failed":
            updates.append("error_message = %s")
            params.append(error_message)
        
        if patient_count is not None:
            updates.append("patient_count = %s")
            params.append(patient_count)
        
        params.append(fhir_cohort_id)
        
        self.db.execute(
            f"UPDATE results.cohort_tracking SET {', '.join(updates)} WHERE fhir_cohort_id = %s",
            tuple(params)
        )
        
        logger.info(f"Updated cohort {fhir_cohort_id} status to {status}")
    
    def mark_achilles_run(self, fhir_cohort_id: str = None) -> None:
        """Mark that ACHILLES has been run.
        
        If fhir_cohort_id is provided, marks only that cohort.
        Otherwise marks all completed cohorts.
        """
        if fhir_cohort_id:
            self.db.execute(
                """
                UPDATE results.cohort_tracking 
                SET achilles_run_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
                WHERE fhir_cohort_id = %s
                """,
                (fhir_cohort_id,)
            )
        else:
            self.db.execute(
                """
                UPDATE results.cohort_tracking 
                SET achilles_run_at = CURRENT_TIMESTAMP, updated_at = CURRENT_TIMESTAMP
                WHERE status = 'completed'
                """
            )
        
        logger.info(f"Marked ACHILLES run for cohort: {fhir_cohort_id or 'all completed'}")
    
    def delete_cohort(self, fhir_cohort_id: str) -> bool:
        """Delete a cohort and its tracking record.
        
        Note: This does NOT delete the actual OMOP data.
        """
        cohort = self.get_cohort(fhir_cohort_id)
        if not cohort:
            return False
        
        # Delete ID mappings for patients in this cohort
        # (This is a simplified approach - full cleanup would need more logic)
        
        # Delete tracking record
        self.db.execute(
            "DELETE FROM results.cohort_tracking WHERE fhir_cohort_id = %s",
            (fhir_cohort_id,)
        )
        
        logger.info(f"Deleted cohort tracking for {fhir_cohort_id}")
        return True
    
    def get_cohort_stats(self) -> Dict[str, Any]:
        """Get overall cohort statistics."""
        result = self.db.fetch_one(
            """
            SELECT 
                COUNT(*) as total_cohorts,
                COUNT(CASE WHEN status = 'completed' THEN 1 END) as completed,
                COUNT(CASE WHEN status = 'running' THEN 1 END) as running,
                COUNT(CASE WHEN status = 'pending' THEN 1 END) as pending,
                COUNT(CASE WHEN status = 'failed' THEN 1 END) as failed,
                COALESCE(SUM(patient_count), 0) as total_patients
            FROM results.cohort_tracking
            """
        )
        
        return {
            "total_cohorts": result[0],
            "completed": result[1],
            "running": result[2],
            "pending": result[3],
            "failed": result[4],
            "total_patients": result[5],
        }



