"""
FastAPI service for Synthea to OMOP ETL processing.

This service provides an HTTP API for converting Synthea CSV files
to OMOP CDM format and loading them into the ATLAS database.
Accepts CSV files uploaded over the network (no shared volumes).

Based on https://github.com/sudoshi/Synthea2OMOP-ETL
"""

import os
import io
import logging
from fastapi import FastAPI, HTTPException, File, UploadFile, Form
from typing import Dict, Optional, List
import pandas as pd
import comprehensive_etl

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(title="Synthea2OMOP Comprehensive ETL Service")


def get_db_config() -> dict:
    """Get database configuration from environment variables"""
    return {
        'host': os.environ.get('DB_HOST', 'atlas_db'),
        'port': int(os.environ.get('DB_PORT', '5432')),
        'database': os.environ.get('DB_NAME', 'ohdsi'),
        'user': os.environ.get('DB_USER', 'atlas_user'),
        'password': os.environ.get('DB_PASSWORD', 'atlas_password')
    }


@app.get("/health")
async def health_check():
    """Health check endpoint"""
    return {"status": "healthy", "service": "synthea2omop-etl"}


@app.post("/etl")
async def process_etl(
    patients_csv: UploadFile = File(None),
    encounters_csv: UploadFile = File(None),
    conditions_csv: UploadFile = File(None),
    procedures_csv: UploadFile = File(None),
    medications_csv: UploadFile = File(None),
    observations_csv: UploadFile = File(None),
    allergies_csv: UploadFile = File(None),
    immunizations_csv: UploadFile = File(None),
    cohort_id: Optional[str] = Form(None)
):
    """
    Process complete bundle of Synthea CSV files and load into OMOP CDM
    
    Args:
        patients_csv: patients.csv file
        encounters_csv: encounters.csv file
        conditions_csv: conditions.csv file
        procedures_csv: procedures.csv file
        medications_csv: medications.csv file
        observations_csv: observations.csv file
        allergies_csv: allergies.csv file (optional)
        immunizations_csv: immunizations.csv file (optional)
        cohort_id: Optional cohort identifier
        
    Returns:
        Dict with success status and statistics
    """
    logger.info(f"Received comprehensive ETL request, cohort_id={cohort_id}")
    
    try:
        # Get database configuration
        db_config = get_db_config()
        
        # Collect all uploaded CSV files
        csv_files = {}
        file_mapping = {
            'patients.csv': patients_csv,
            'encounters.csv': encounters_csv,
            'conditions.csv': conditions_csv,
            'procedures.csv': procedures_csv,
            'medications.csv': medications_csv,
            'observations.csv': observations_csv,
            'allergies.csv': allergies_csv,
            'immunizations.csv': immunizations_csv,
        }
        
        for filename, upload_file in file_mapping.items():
            if upload_file:
                content = await upload_file.read()
                csv_files[filename] = content.decode('utf-8')
                logger.info(f"Received {filename}: {len(content)} bytes")
        
        if 'patients.csv' not in csv_files:
            raise HTTPException(status_code=400, detail="patients.csv is required")
        
        # Create comprehensive ETL processor
        etl = comprehensive_etl.ComprehensiveSyntheaETL(db_config)
        
        # Process all CSV files
        stats = etl.process_csv_bundle(csv_files, cohort_id)
        
        logger.info(f"ETL complete: {stats}")
        
        return {
            "success": True,
            "message": f"Successfully processed {stats['patients_loaded']} patients and related data",
            "patients_loaded": stats['patients_loaded'],
            "conditions_loaded": stats['conditions_loaded'],
            "procedures_loaded": stats['procedures_loaded'],
            "medications_loaded": stats['medications_loaded'],
            "observations_loaded": stats['observations_loaded'],
            "encounters_loaded": stats['encounters_loaded'],
            "uuid_to_person_id_map": stats['uuid_to_person_id_map']
        }
        
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"ETL processing failed: {str(e)}", exc_info=True)
        raise HTTPException(status_code=500, detail=f"ETL processing failed: {str(e)}")


@app.get("/")
async def root():
    """Root endpoint with service information"""
    return {
        "service": "Synthea2OMOP ETL Service",
        "version": "1.0.0",
        "endpoints": {
            "health": "/health",
            "etl": "/etl (POST - multipart form with patients_csv file)",
            "docs": "/docs"
        }
    }
