"""OMOP ETL Server - FastAPI application for FHIR to OMOP transformation."""

from fastapi import FastAPI, HTTPException, BackgroundTasks
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from typing import Optional, Dict, Any, List
import logging
import requests
import uuid
from datetime import datetime
import threading
import time
import asyncio
import os
import subprocess

from .config import get_settings
from .db import get_db, DatabaseManager
from .loader import OMOPLoader
from .cohort_tracker import CohortTracker
from .achilles_runner import AchillesRunner

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Create FastAPI app
app = FastAPI(
    title="OMOP ETL Server",
    description="FHIR to OMOP CDM transformation service for CHARMTwinsights",
    version="0.1.0"
)

# Global instances
_loader: Optional[OMOPLoader] = None
_cohort_tracker: Optional[CohortTracker] = None
_achilles_runner: Optional[AchillesRunner] = None
_db: Optional[DatabaseManager] = None

# Job tracking
etl_jobs: Dict[str, Dict[str, Any]] = {}
jobs_lock = threading.Lock()


def get_loader() -> OMOPLoader:
    global _loader, _db
    if _loader is None:
        _db = get_db()
        _loader = OMOPLoader(_db)
    return _loader


def get_cohort_tracker() -> CohortTracker:
    global _cohort_tracker, _db
    if _cohort_tracker is None:
        _db = get_db()
        _cohort_tracker = CohortTracker(_db)
        _cohort_tracker.ensure_tracking_tables()
    return _cohort_tracker


def get_achilles_runner() -> AchillesRunner:
    global _achilles_runner, _db
    if _achilles_runner is None:
        _db = get_db()
        _achilles_runner = AchillesRunner(_db)
    return _achilles_runner


# Request/Response Models
class BundleRequest(BaseModel):
    """Request to process a FHIR bundle."""
    bundle: Dict[str, Any] = Field(..., description="FHIR Bundle resource")
    cohort_id: Optional[str] = Field(None, description="Optional cohort ID to associate with this data")


class CohortETLRequest(BaseModel):
    """Request to ETL a cohort from HAPI FHIR."""
    cohort_id: str = Field(..., description="FHIR cohort/group ID")
    cohort_name: Optional[str] = Field(None, description="Human-readable name")
    description: Optional[str] = Field(None, description="Cohort description")


class ETLJobResponse(BaseModel):
    """Response for ETL job creation."""
    job_id: str
    status: str
    cohort_id: Optional[str]
    message: str


# WebAPI Source Configuration
def configure_webapi_source(db: DatabaseManager) -> bool:
    """Configure WebAPI data source if not already configured.
    
    Returns True if source was configured or already exists, False on error.
    """
    try:
        # Check if webapi.source table exists (WebAPI creates this via Flyway)
        result = db.fetch_one("""
            SELECT COUNT(*) FROM information_schema.tables 
            WHERE table_schema = 'webapi' AND table_name = 'source'
        """)
        
        if not result or result[0] == 0:
            logger.info("WebAPI source table not found yet - WebAPI may still be initializing")
            return False
        
        # Check if source already exists
        result = db.fetch_one("""
            SELECT COUNT(*) FROM webapi.source WHERE source_key = 'SYNTHEA_OMOP'
        """)
        
        if result and result[0] > 0:
            logger.info("WebAPI source 'SYNTHEA_OMOP' already configured")
            return True
        
        # Configure the source
        logger.info("Configuring WebAPI data source...")
        
        # Insert source
        db.execute("""
            INSERT INTO webapi.source (
                source_id, source_name, source_key, source_connection,
                source_dialect, username, password, is_cache_enabled
            ) VALUES (
                1, 'Synthea OMOP CDM 5.3', 'SYNTHEA_OMOP',
                'jdbc:postgresql://atlas_db:5432/ohdsi',
                'postgresql', 'atlas_user', 'atlas_password', true
            )
            ON CONFLICT (source_id) DO NOTHING
        """)
        
        # Insert daimons (CDM, Vocabulary, Results, Evidence, Temp)
        daimons = [
            (1, 1, 0, 'cdm_schema', 2),      # CDM
            (2, 1, 1, 'vocabulary', 2),       # Vocabulary
            (3, 1, 2, 'results', 2),          # Results
            (4, 1, 3, 'results', 2),          # Evidence
            (5, 1, 5, 'temp', 2),             # Temp
        ]
        
        for daimon_id, source_id, daimon_type, table_qualifier, priority in daimons:
            db.execute("""
                INSERT INTO webapi.source_daimon (
                    source_daimon_id, source_id, daimon_type, table_qualifier, priority
                ) VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (source_daimon_id) DO NOTHING
            """, (daimon_id, source_id, daimon_type, table_qualifier, priority))
        
        logger.info("WebAPI data source 'SYNTHEA_OMOP' configured successfully!")
        return True
        
    except Exception as e:
        logger.error(f"Failed to configure WebAPI source: {e}")
        return False


def load_vocabularies(db: DatabaseManager) -> bool:
    """Load OMOP vocabularies if not already loaded.
    
    Returns True if vocabularies are loaded (or already exist), False on error.
    """
    settings = get_settings()
    vocab_dir = settings.vocabulary_path
    
    try:
        # Check if vocabularies are already loaded
        result = db.fetch_one(f"SELECT COUNT(*) FROM {settings.vocabulary_schema}.concept")
        if result and result[0] > 0:
            logger.info(f"Vocabularies already loaded: {result[0]} concepts")
            return True
        
        # Check if vocabulary files exist
        if not os.path.exists(vocab_dir):
            logger.info(f"Vocabulary directory not found: {vocab_dir}")
            return False
        
        csv_files = [f for f in os.listdir(vocab_dir) if f.endswith('.csv')]
        if not csv_files:
            logger.info(f"No vocabulary CSV files found in {vocab_dir}")
            return False
        
        logger.info(f"Found {len(csv_files)} vocabulary files, starting load...")
        
        # Vocabulary files in order of dependencies
        vocab_files = [
            ("VOCABULARY", "vocabulary"),
            ("DOMAIN", "domain"),
            ("CONCEPT_CLASS", "concept_class"),
            ("RELATIONSHIP", "relationship"),
            ("CONCEPT", "concept"),
            ("CONCEPT_RELATIONSHIP", "concept_relationship"),
            ("CONCEPT_ANCESTOR", "concept_ancestor"),
            ("CONCEPT_SYNONYM", "concept_synonym"),
            ("DRUG_STRENGTH", "drug_strength"),
        ]
        
        for filename, table_name in vocab_files:
            filepath = os.path.join(vocab_dir, f"{filename}.csv")
            if not os.path.exists(filepath):
                logger.warning(f"Vocabulary file not found: {filepath}")
                continue
            
            file_size = os.path.getsize(filepath) / (1024 * 1024)  # MB
            logger.info(f"Loading {filename}.csv ({file_size:.1f} MB)...")
            
            # Use COPY command for fast loading with a fresh connection
            try:
                import psycopg2
                conn = psycopg2.connect(
                    host=settings.atlas_db_host,
                    port=settings.atlas_db_port,
                    dbname=settings.atlas_db_name,
                    user=settings.atlas_db_user,
                    password=settings.atlas_db_password
                )
                conn.autocommit = False
                
                cursor = conn.cursor()
                try:
                    with open(filepath, 'r', encoding='utf-8') as f:
                        # Use copy_from for better handling of large files
                        cursor.copy_expert(
                            f"COPY {settings.vocabulary_schema}.{table_name} FROM STDIN WITH (FORMAT CSV, HEADER TRUE, DELIMITER E'\\t', QUOTE E'\\b')",
                            f
                        )
                    conn.commit()
                    
                    # Get row count
                    cursor.execute(f"SELECT COUNT(*) FROM {settings.vocabulary_schema}.{table_name}")
                    count = cursor.fetchone()[0]
                    logger.info(f"  Loaded {count:,} rows into {table_name}")
                    
                except Exception as e:
                    conn.rollback()
                    raise
                finally:
                    cursor.close()
                    conn.close()
                    
            except Exception as e:
                logger.error(f"Failed to load {filename}: {e}")
                return False
        
        logger.info("Vocabulary loading completed successfully!")
        return True
        
    except Exception as e:
        logger.error(f"Failed to load vocabularies: {e}")
        return False


async def wait_and_configure_webapi():
    """Background task to wait for WebAPI and configure source."""
    max_attempts = 30  # Wait up to 5 minutes (30 * 10 seconds)
    attempt = 0
    
    while attempt < max_attempts:
        attempt += 1
        try:
            db = get_db()
            if configure_webapi_source(db):
                logger.info("WebAPI source configuration completed")
                return
            
            logger.info(f"Waiting for WebAPI to initialize... (attempt {attempt}/{max_attempts})")
            await asyncio.sleep(10)
            
        except Exception as e:
            logger.warning(f"WebAPI configuration attempt {attempt} failed: {e}")
            await asyncio.sleep(10)
    
    logger.warning("WebAPI source configuration timed out - may need manual configuration")


async def load_vocabularies_background():
    """Background task to load vocabularies if needed."""
    try:
        # Wait a bit for database to be fully ready
        await asyncio.sleep(5)
        
        db = get_db()
        settings = get_settings()
        
        # Check if vocabularies need to be loaded
        result = db.fetch_one(f"SELECT COUNT(*) FROM {settings.vocabulary_schema}.concept")
        if result and result[0] > 0:
            logger.info(f"Vocabularies already loaded: {result[0]:,} concepts")
            return
        
        logger.info("Starting vocabulary load in background...")
        
        # Run in thread pool to avoid blocking
        loop = asyncio.get_event_loop()
        success = await loop.run_in_executor(None, load_vocabularies, db)
        
        if success:
            logger.info("Background vocabulary loading completed")
        else:
            logger.warning("Background vocabulary loading failed or skipped")
            
    except Exception as e:
        logger.error(f"Error in background vocabulary loading: {e}")


# Startup event
@app.on_event("startup")
async def startup_event():
    """Initialize database connections and ensure tables exist."""
    logger.info("OMOP ETL Server starting up...")
    try:
        tracker = get_cohort_tracker()
        logger.info("Cohort tracking tables initialized")
        
        # Start background tasks for auto-configuration
        asyncio.create_task(load_vocabularies_background())
        asyncio.create_task(wait_and_configure_webapi())
        
    except Exception as e:
        logger.error(f"Failed to initialize: {e}")


# Health check
@app.get("/health")
async def health_check():
    """Health check endpoint."""
    settings = get_settings()
    
    # Test database connection
    db_healthy = False
    db_error = None
    try:
        db = get_db()
        result = db.fetch_one("SELECT 1")
        db_healthy = result is not None
    except Exception as e:
        db_error = str(e)
    
    # Test HAPI FHIR connection
    hapi_healthy = False
    hapi_error = None
    try:
        response = requests.get(f"{settings.hapi_fhir_url}/$meta", timeout=5)
        hapi_healthy = response.status_code == 200
    except Exception as e:
        hapi_error = str(e)
    
    status = "healthy" if db_healthy else "unhealthy"
    
    return {
        "status": status,
        "service": "omop_etl_server",
        "dependencies": {
            "atlas_db": {
                "connected": db_healthy,
                "error": db_error
            },
            "hapi_fhir": {
                "connected": hapi_healthy,
                "url": settings.hapi_fhir_url,
                "error": hapi_error
            }
        }
    }


# Root redirect
@app.get("/")
async def root():
    """Redirect to API docs."""
    return JSONResponse(
        status_code=307,
        content={"message": "Redirecting to /docs"},
        headers={"Location": "/docs"}
    )


# ETL Endpoints
@app.post("/etl/bundle", response_model=Dict[str, Any])
async def process_bundle(request: BundleRequest):
    """Process a FHIR bundle and load into OMOP CDM.
    
    This endpoint accepts a FHIR Bundle and transforms all contained
    resources to OMOP CDM format, loading them into the database.
    """
    loader = get_loader()
    
    # Process the bundle
    stats = loader.process_bundle(request.bundle)
    
    # Flush to database
    insert_counts = loader.flush()
    
    # Register with cohort if specified
    if request.cohort_id:
        tracker = get_cohort_tracker()
        tracker.register_cohort(request.cohort_id)
        tracker.update_status(
            request.cohort_id,
            "completed",
            patient_count=stats.get("patients_processed", 0)
        )
    
    return {
        "status": "success",
        "processing_stats": stats,
        "insert_counts": insert_counts,
        "cohort_id": request.cohort_id
    }


@app.post("/etl/cohort/{cohort_id}", response_model=ETLJobResponse)
async def etl_cohort(cohort_id: str, background_tasks: BackgroundTasks, request: CohortETLRequest = None):
    """Start ETL job for a cohort from HAPI FHIR.
    
    This endpoint fetches all patient data for a cohort from the HAPI FHIR
    server and transforms it to OMOP CDM format. The ETL runs in the background.
    """
    # Create job
    job_id = str(uuid.uuid4())
    
    with jobs_lock:
        etl_jobs[job_id] = {
            "job_id": job_id,
            "cohort_id": cohort_id,
            "status": "queued",
            "created_at": datetime.now().isoformat(),
            "message": "Job queued for processing"
        }
    
    # Register cohort
    tracker = get_cohort_tracker()
    cohort_name = request.cohort_name if request else None
    description = request.description if request else None
    tracker.register_cohort(cohort_id, cohort_name, description)
    
    # Start background task
    background_tasks.add_task(process_cohort_etl, job_id, cohort_id)
    
    return ETLJobResponse(
        job_id=job_id,
        status="queued",
        cohort_id=cohort_id,
        message="ETL job queued for processing"
    )


@app.get("/etl/jobs/{job_id}")
async def get_etl_job_status(job_id: str):
    """Get status of an ETL job."""
    with jobs_lock:
        if job_id not in etl_jobs:
            raise HTTPException(status_code=404, detail="Job not found")
        return etl_jobs[job_id]


@app.get("/etl/jobs")
async def list_etl_jobs(limit: int = 50):
    """List recent ETL jobs."""
    with jobs_lock:
        jobs = list(etl_jobs.values())
    
    # Sort by creation time, newest first
    jobs.sort(key=lambda j: j.get("created_at", ""), reverse=True)
    return jobs[:limit]


async def process_cohort_etl(job_id: str, cohort_id: str):
    """Background task to process cohort ETL."""
    settings = get_settings()
    tracker = get_cohort_tracker()
    
    def update_job(status: str, message: str, **kwargs):
        with jobs_lock:
            if job_id in etl_jobs:
                etl_jobs[job_id]["status"] = status
                etl_jobs[job_id]["message"] = message
                etl_jobs[job_id].update(kwargs)
    
    try:
        update_job("running", "Starting ETL process")
        tracker.update_status(cohort_id, "running")
        
        # Fetch patients with cohort tag from HAPI FHIR
        hapi_url = settings.hapi_fhir_url
        cohort_tag = f"urn:charm:cohort|{cohort_id}"
        
        update_job("running", "Fetching patients from HAPI FHIR")
        
        # Get all patients with this cohort tag
        patient_ids = []
        next_url = f"{hapi_url}/Patient?_tag={cohort_tag}&_count=100"
        
        while next_url:
            response = requests.get(next_url, timeout=30)
            if response.status_code != 200:
                raise Exception(f"Failed to fetch patients: HTTP {response.status_code}")
            
            bundle = response.json()
            
            if "entry" in bundle:
                for entry in bundle["entry"]:
                    resource = entry.get("resource", {})
                    if resource.get("resourceType") == "Patient":
                        patient_ids.append(resource.get("id"))
            
            # Check for next page
            next_url = None
            for link in bundle.get("link", []):
                if link.get("relation") == "next":
                    next_url = link.get("url")
                    break
        
        update_job("running", f"Found {len(patient_ids)} patients, fetching complete data")
        
        # Create new loader for this job
        db = get_db()
        loader = OMOPLoader(db)
        
        # Process each patient
        patients_processed = 0
        for patient_id in patient_ids:
            # Fetch patient's complete bundle using $everything
            try:
                everything_url = f"{hapi_url}/Patient/{patient_id}/$everything"
                response = requests.get(everything_url, timeout=60)
                
                if response.status_code == 200:
                    patient_bundle = response.json()
                    loader.process_bundle(patient_bundle)
                    patients_processed += 1
                    
                    if patients_processed % 10 == 0:
                        update_job(
                            "running",
                            f"Processed {patients_processed}/{len(patient_ids)} patients"
                        )
                        # Flush periodically
                        loader.flush()
                        
            except Exception as e:
                logger.error(f"Error processing patient {patient_id}: {e}")
        
        # Final flush
        insert_counts = loader.flush()
        stats = loader.get_stats()
        
        # Create observation periods
        update_job("running", "Creating observation periods")
        obs_period_count = loader.create_all_observation_periods()
        
        # Update cohort status
        tracker.update_status(cohort_id, "completed", patient_count=patients_processed)
        
        update_job(
            "completed",
            f"ETL completed: {patients_processed} patients processed",
            completed_at=datetime.now().isoformat(),
            patients_processed=patients_processed,
            insert_counts=insert_counts,
            stats=stats,
            observation_periods_created=obs_period_count
        )
        
    except Exception as e:
        logger.error(f"ETL job {job_id} failed: {e}", exc_info=True)
        tracker.update_status(cohort_id, "failed", error_message=str(e))
        update_job(
            "failed",
            f"ETL failed: {str(e)}",
            error=str(e),
            completed_at=datetime.now().isoformat()
        )


# Cohort Management Endpoints
@app.get("/cohorts")
async def list_cohorts(status: Optional[str] = None):
    """List all tracked cohorts."""
    tracker = get_cohort_tracker()
    return {
        "cohorts": tracker.list_cohorts(status),
        "stats": tracker.get_cohort_stats()
    }


@app.get("/cohorts/{cohort_id}")
async def get_cohort(cohort_id: str):
    """Get details for a specific cohort."""
    tracker = get_cohort_tracker()
    cohort = tracker.get_cohort(cohort_id)
    
    if not cohort:
        raise HTTPException(status_code=404, detail=f"Cohort {cohort_id} not found")
    
    return cohort


@app.delete("/cohorts/{cohort_id}")
async def delete_cohort(cohort_id: str):
    """Delete cohort tracking record.
    
    Note: This does not delete the actual OMOP data.
    """
    tracker = get_cohort_tracker()
    
    if not tracker.delete_cohort(cohort_id):
        raise HTTPException(status_code=404, detail=f"Cohort {cohort_id} not found")
    
    return {"message": f"Cohort {cohort_id} tracking record deleted"}


# ACHILLES Endpoints
@app.post("/achilles/run")
async def run_achilles(source_name: str = "SYNTHEA_OMOP"):
    """Trigger ACHILLES data characterization.
    
    This runs in the background and may take several minutes to complete
    depending on data volume.
    """
    runner = get_achilles_runner()
    return runner.run_async(source_name)


@app.get("/achilles/status")
async def get_achilles_status():
    """Get current ACHILLES run status."""
    runner = get_achilles_runner()
    return runner.get_status()


@app.get("/achilles/results")
async def get_achilles_results():
    """Get summary of ACHILLES results."""
    runner = get_achilles_runner()
    return runner.get_results_summary()


# Data Source Statistics
@app.get("/stats")
async def get_data_stats():
    """Get overall statistics for the OMOP CDM data."""
    db = get_db()
    settings = get_settings()
    
    stats = {}
    
    tables = [
        ("person", "person_id"),
        ("visit_occurrence", "visit_occurrence_id"),
        ("condition_occurrence", "condition_occurrence_id"),
        ("drug_exposure", "drug_exposure_id"),
        ("procedure_occurrence", "procedure_occurrence_id"),
        ("measurement", "measurement_id"),
        ("observation", "observation_id"),
        ("observation_period", "observation_period_id"),
    ]
    
    for table, id_col in tables:
        try:
            result = db.fetch_one(f"SELECT COUNT(*) FROM {settings.cdm_schema}.{table}")
            stats[table] = result[0] if result else 0
        except Exception as e:
            stats[table] = f"Error: {str(e)}"
    
    return {
        "cdm_schema": settings.cdm_schema,
        "table_counts": stats
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)

