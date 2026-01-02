"""ACHILLES runner for data characterization."""

from typing import Dict, Any, Optional
from datetime import datetime
import logging
import threading
import subprocess
import os

from .db import DatabaseManager
from .config import get_settings

logger = logging.getLogger(__name__)


class AchillesRunner:
    """Runs OHDSI ACHILLES data characterization.
    
    ACHILLES (Automated Characterization of Health Information at 
    Large-scale Longitudinal Evidence Systems) generates summary 
    statistics for OMOP CDM data.
    """
    
    def __init__(self, db: DatabaseManager):
        self.db = db
        self.settings = get_settings()
        self._current_run: Optional[Dict[str, Any]] = None
        self._run_lock = threading.Lock()
    
    def get_status(self) -> Dict[str, Any]:
        """Get current ACHILLES run status."""
        with self._run_lock:
            if self._current_run:
                return self._current_run.copy()
        
        # Check last run from database
        result = self.db.fetch_one(
            """
            SELECT MAX(achilles_run_at) 
            FROM results.cohort_tracking 
            WHERE achilles_run_at IS NOT NULL
            """
        )
        
        return {
            "status": "idle",
            "last_run": result[0].isoformat() if result and result[0] else None,
            "message": "No ACHILLES run in progress"
        }
    
    def run_async(self, source_name: str = "SYNTHEA_OMOP") -> Dict[str, Any]:
        """Start ACHILLES run in background thread.
        
        Args:
            source_name: Name of the CDM source
            
        Returns:
            Run status information
        """
        with self._run_lock:
            if self._current_run and self._current_run.get("status") == "running":
                return {
                    "status": "error",
                    "message": "ACHILLES run already in progress",
                    "started_at": self._current_run.get("started_at")
                }
            
            self._current_run = {
                "status": "running",
                "started_at": datetime.now().isoformat(),
                "source_name": source_name,
                "message": "ACHILLES analysis starting..."
            }
        
        # Start background thread
        thread = threading.Thread(
            target=self._run_achilles,
            args=(source_name,),
            daemon=True
        )
        thread.start()
        
        return self._current_run.copy()
    
    def _run_achilles(self, source_name: str) -> None:
        """Execute ACHILLES analysis.
        
        This runs simplified SQL-based summary statistics.
        For full ACHILLES reports, run the dedicated achilles_runner service:
            docker compose run --rm achilles_runner
        """
        try:
            self._update_status("running", "Running SQL-based data characterization...")
            
            # Run simplified SQL summaries
            # This is fast, lightweight, and provides basic statistics
            # for ATLAS Search and basic reports
            self._run_sql_summaries()
            
            # Mark cohorts as having ACHILLES run
            self.db.execute(
                """
                UPDATE results.cohort_tracking 
                SET achilles_run_at = CURRENT_TIMESTAMP 
                WHERE status = 'completed'
                """
            )
            
            self._update_status("completed", "ACHILLES analysis completed successfully. For full reports, run: docker compose run --rm achilles_runner")
            
        except Exception as e:
            logger.error(f"ACHILLES run failed: {e}", exc_info=True)
            self._update_status("failed", f"ACHILLES failed: {str(e)}")
    
    def _update_status(self, status: str, message: str) -> None:
        """Update current run status."""
        with self._run_lock:
            if self._current_run:
                self._current_run["status"] = status
                self._current_run["message"] = message
                if status in ("completed", "failed"):
                    self._current_run["completed_at"] = datetime.now().isoformat()
    
    def _run_sql_summaries(self) -> None:
        """Run simplified SQL-based summary statistics as ACHILLES fallback.
        
        This creates basic summary tables that can be used by ATLAS
        for data source characterization.
        """
        self._update_status("running", "Running SQL-based data characterization...")
        
        # Ensure achilles_results table exists
        self.db.execute(f"""
            CREATE TABLE IF NOT EXISTS {self.settings.results_schema}.achilles_results (
                analysis_id INTEGER,
                stratum_1 VARCHAR(255),
                stratum_2 VARCHAR(255),
                stratum_3 VARCHAR(255),
                stratum_4 VARCHAR(255),
                stratum_5 VARCHAR(255),
                count_value BIGINT
            )
        """)
        
        # Clear existing results
        self.db.execute(f"TRUNCATE TABLE {self.settings.results_schema}.achilles_results")
        
        # Analysis 0: Total person count
        self._update_status("running", "Computing person count...")
        self.db.execute(f"""
            INSERT INTO {self.settings.results_schema}.achilles_results (analysis_id, count_value)
            SELECT 0, COUNT(*) FROM {self.settings.cdm_schema}.person
        """)
        
        # Analysis 1: Person count by gender
        self._update_status("running", "Computing gender distribution...")
        self.db.execute(f"""
            INSERT INTO {self.settings.results_schema}.achilles_results (analysis_id, stratum_1, count_value)
            SELECT 1, CAST(gender_concept_id AS VARCHAR), COUNT(*)
            FROM {self.settings.cdm_schema}.person
            GROUP BY gender_concept_id
        """)
        
        # Analysis 2: Person count by year of birth
        self._update_status("running", "Computing birth year distribution...")
        self.db.execute(f"""
            INSERT INTO {self.settings.results_schema}.achilles_results (analysis_id, stratum_1, count_value)
            SELECT 2, CAST(year_of_birth AS VARCHAR), COUNT(*)
            FROM {self.settings.cdm_schema}.person
            GROUP BY year_of_birth
        """)
        
        # Analysis 3: Person count by race
        self.db.execute(f"""
            INSERT INTO {self.settings.results_schema}.achilles_results (analysis_id, stratum_1, count_value)
            SELECT 3, CAST(race_concept_id AS VARCHAR), COUNT(*)
            FROM {self.settings.cdm_schema}.person
            GROUP BY race_concept_id
        """)
        
        # Analysis 4: Person count by ethnicity
        self.db.execute(f"""
            INSERT INTO {self.settings.results_schema}.achilles_results (analysis_id, stratum_1, count_value)
            SELECT 4, CAST(ethnicity_concept_id AS VARCHAR), COUNT(*)
            FROM {self.settings.cdm_schema}.person
            GROUP BY ethnicity_concept_id
        """)
        
        # Analysis 101: Visit count by type
        self._update_status("running", "Computing visit statistics...")
        self.db.execute(f"""
            INSERT INTO {self.settings.results_schema}.achilles_results (analysis_id, stratum_1, count_value)
            SELECT 101, CAST(visit_concept_id AS VARCHAR), COUNT(*)
            FROM {self.settings.cdm_schema}.visit_occurrence
            GROUP BY visit_concept_id
        """)
        
        # Analysis 200: Condition occurrence count
        self._update_status("running", "Computing condition statistics...")
        self.db.execute(f"""
            INSERT INTO {self.settings.results_schema}.achilles_results (analysis_id, count_value)
            SELECT 200, COUNT(*) FROM {self.settings.cdm_schema}.condition_occurrence
        """)
        
        # Analysis 401: Condition occurrence count by concept_id (for ATLAS Search)
        self.db.execute(f"""
            INSERT INTO {self.settings.results_schema}.achilles_results (analysis_id, stratum_1, count_value)
            SELECT 401, CAST(condition_concept_id AS VARCHAR), COUNT(*)
            FROM {self.settings.cdm_schema}.condition_occurrence
            WHERE condition_concept_id > 0
            GROUP BY condition_concept_id
        """)
        
        # Analysis 400: Drug exposure count
        self._update_status("running", "Computing drug exposure statistics...")
        self.db.execute(f"""
            INSERT INTO {self.settings.results_schema}.achilles_results (analysis_id, count_value)
            SELECT 400, COUNT(*) FROM {self.settings.cdm_schema}.drug_exposure
        """)
        
        # Analysis 701: Drug exposure count by concept_id (for ATLAS Search)
        self.db.execute(f"""
            INSERT INTO {self.settings.results_schema}.achilles_results (analysis_id, stratum_1, count_value)
            SELECT 701, CAST(drug_concept_id AS VARCHAR), COUNT(*)
            FROM {self.settings.cdm_schema}.drug_exposure
            WHERE drug_concept_id > 0
            GROUP BY drug_concept_id
        """)
        
        # Analysis 600: Procedure count
        self._update_status("running", "Computing procedure statistics...")
        self.db.execute(f"""
            INSERT INTO {self.settings.results_schema}.achilles_results (analysis_id, count_value)
            SELECT 600, COUNT(*) FROM {self.settings.cdm_schema}.procedure_occurrence
        """)
        
        # Analysis 601: Procedure count by concept_id (for ATLAS Search)
        self.db.execute(f"""
            INSERT INTO {self.settings.results_schema}.achilles_results (analysis_id, stratum_1, count_value)
            SELECT 601, CAST(procedure_concept_id AS VARCHAR), COUNT(*)
            FROM {self.settings.cdm_schema}.procedure_occurrence
            WHERE procedure_concept_id > 0
            GROUP BY procedure_concept_id
        """)
        
        # Analysis 800: Measurement count
        self._update_status("running", "Computing measurement statistics...")
        self.db.execute(f"""
            INSERT INTO {self.settings.results_schema}.achilles_results (analysis_id, count_value)
            SELECT 800, COUNT(*) FROM {self.settings.cdm_schema}.measurement
        """)
        
        # Analysis 801: Measurement count by concept_id (for ATLAS Search)
        self.db.execute(f"""
            INSERT INTO {self.settings.results_schema}.achilles_results (analysis_id, stratum_1, count_value)
            SELECT 801, CAST(measurement_concept_id AS VARCHAR), COUNT(*)
            FROM {self.settings.cdm_schema}.measurement
            WHERE measurement_concept_id > 0
            GROUP BY measurement_concept_id
        """)
        
        # Analysis 900: Observation count
        self._update_status("running", "Computing observation statistics...")
        self.db.execute(f"""
            INSERT INTO {self.settings.results_schema}.achilles_results (analysis_id, count_value)
            SELECT 900, COUNT(*) FROM {self.settings.cdm_schema}.observation
        """)
        
        # Analysis 901: Observation count by concept_id (for ATLAS Search)
        self.db.execute(f"""
            INSERT INTO {self.settings.results_schema}.achilles_results (analysis_id, stratum_1, count_value)
            SELECT 901, CAST(observation_concept_id AS VARCHAR), COUNT(*)
            FROM {self.settings.cdm_schema}.observation
            WHERE observation_concept_id > 0
            GROUP BY observation_concept_id
        """)
        
        # Analysis 111: Visit count (total persons with at least one visit)
        self.db.execute(f"""
            INSERT INTO {self.settings.results_schema}.achilles_results (analysis_id, count_value)
            SELECT 111, COUNT(DISTINCT person_id) 
            FROM {self.settings.cdm_schema}.visit_occurrence
        """)
        
        # Populate concept_hierarchy for ATLAS treemap/record count displays
        self._update_status("running", "Building concept hierarchy...")
        self._populate_concept_hierarchy()
        
        logger.info("SQL-based data characterization completed")
    
    def _populate_concept_hierarchy(self) -> None:
        """Populate the concept_hierarchy table for ATLAS treemap displays.
        
        This table links concepts with data to their hierarchy information,
        which is required for ATLAS to display record counts in Search.
        """
        # Clear existing hierarchy data
        self.db.execute(f"TRUNCATE TABLE {self.settings.results_schema}.concept_hierarchy")
        
        # Map of analysis_id to domain/treemap type
        domain_mappings = [
            (401, 'Condition'),
            (701, 'Drug'),
            (601, 'Procedure'),
            (801, 'Measurement'),
            (901, 'Observation'),
        ]
        
        for analysis_id, domain in domain_mappings:
            self.db.execute(f"""
                INSERT INTO {self.settings.results_schema}.concept_hierarchy 
                    (concept_id, concept_name, treemap, concept_hierarchy_type)
                SELECT DISTINCT 
                    c.concept_id,
                    c.concept_name,
                    '{domain}' as treemap,
                    '{domain}' as concept_hierarchy_type
                FROM {self.settings.vocabulary_schema}.concept c
                JOIN {self.settings.results_schema}.achilles_results ar 
                    ON c.concept_id::text = ar.stratum_1
                WHERE ar.analysis_id = {analysis_id}
            """)
    
    def get_results_summary(self) -> Dict[str, Any]:
        """Get summary of ACHILLES results."""
        results = {}
        
        # Total persons
        row = self.db.fetch_one(f"""
            SELECT count_value FROM {self.settings.results_schema}.achilles_results
            WHERE analysis_id = 0
        """)
        results["total_persons"] = row[0] if row else 0
        
        # Gender distribution
        rows = self.db.fetch_all(f"""
            SELECT stratum_1, count_value 
            FROM {self.settings.results_schema}.achilles_results
            WHERE analysis_id = 1
        """)
        results["gender_distribution"] = {r[0]: r[1] for r in rows}
        
        # Visit count
        row = self.db.fetch_one(f"""
            SELECT SUM(count_value) FROM {self.settings.results_schema}.achilles_results
            WHERE analysis_id = 101
        """)
        results["total_visits"] = row[0] if row else 0
        
        # Condition count
        row = self.db.fetch_one(f"""
            SELECT count_value FROM {self.settings.results_schema}.achilles_results
            WHERE analysis_id = 200
        """)
        results["total_conditions"] = row[0] if row else 0
        
        # Drug exposure count
        row = self.db.fetch_one(f"""
            SELECT count_value FROM {self.settings.results_schema}.achilles_results
            WHERE analysis_id = 400
        """)
        results["total_drug_exposures"] = row[0] if row else 0
        
        # Procedure count
        row = self.db.fetch_one(f"""
            SELECT count_value FROM {self.settings.results_schema}.achilles_results
            WHERE analysis_id = 600
        """)
        results["total_procedures"] = row[0] if row else 0
        
        # Measurement count
        row = self.db.fetch_one(f"""
            SELECT count_value FROM {self.settings.results_schema}.achilles_results
            WHERE analysis_id = 800
        """)
        results["total_measurements"] = row[0] if row else 0
        
        return results

