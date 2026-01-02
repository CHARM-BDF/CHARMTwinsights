"""Router for OMOP ETL server endpoints."""

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field
from typing import Optional, Dict, Any, List
import httpx
import logging

from ..config import settings

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/omop", tags=["omop"])

# Request/Response Models
class CohortETLRequest(BaseModel):
    """Request to ETL a cohort from HAPI FHIR."""
    cohort_name: Optional[str] = Field(None, description="Human-readable name")
    description: Optional[str] = Field(None, description="Cohort description")


class AchillesRunRequest(BaseModel):
    """Request to run ACHILLES."""
    source_name: str = Field("SYNTHEA_OMOP", description="CDM source name")


# Health check
@router.get("/health")
async def omop_etl_health():
    """Check OMOP ETL server health."""
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            response = await client.get(f"{settings.omop_etl_server_url}/health")
            if response.status_code == 200:
                return response.json()
            else:
                raise HTTPException(status_code=503, detail="OMOP ETL server unhealthy")
    except httpx.RequestError as e:
        raise HTTPException(status_code=503, detail=f"OMOP ETL server unreachable: {str(e)}")


# ETL endpoints
@router.post("/etl/cohort/{cohort_id}")
async def start_cohort_etl(cohort_id: str, request: CohortETLRequest = None):
    """Start ETL job for a cohort from HAPI FHIR.
    
    This fetches all patient data for a cohort from HAPI FHIR
    and transforms it to OMOP CDM format.
    """
    try:
        async with httpx.AsyncClient(timeout=60.0) as client:
            payload = request.model_dump() if request else {}
            response = await client.post(
                f"{settings.omop_etl_server_url}/etl/cohort/{cohort_id}",
                json=payload
            )
            if response.status_code == 200:
                return response.json()
            else:
                raise HTTPException(status_code=response.status_code, detail=response.text)
    except httpx.RequestError as e:
        raise HTTPException(status_code=503, detail=f"OMOP ETL server error: {str(e)}")


@router.get("/etl/jobs/{job_id}")
async def get_etl_job_status(job_id: str):
    """Get status of an ETL job."""
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            response = await client.get(f"{settings.omop_etl_server_url}/etl/jobs/{job_id}")
            if response.status_code == 200:
                return response.json()
            elif response.status_code == 404:
                raise HTTPException(status_code=404, detail="Job not found")
            else:
                raise HTTPException(status_code=response.status_code, detail=response.text)
    except httpx.RequestError as e:
        raise HTTPException(status_code=503, detail=f"OMOP ETL server error: {str(e)}")


@router.get("/etl/jobs")
async def list_etl_jobs(limit: int = 50):
    """List recent ETL jobs."""
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            response = await client.get(
                f"{settings.omop_etl_server_url}/etl/jobs",
                params={"limit": limit}
            )
            if response.status_code == 200:
                return response.json()
            else:
                raise HTTPException(status_code=response.status_code, detail=response.text)
    except httpx.RequestError as e:
        raise HTTPException(status_code=503, detail=f"OMOP ETL server error: {str(e)}")


# Cohort management endpoints
@router.get("/cohorts")
async def list_cohorts(status: Optional[str] = None):
    """List all tracked OMOP cohorts."""
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            params = {}
            if status:
                params["status"] = status
            response = await client.get(
                f"{settings.omop_etl_server_url}/cohorts",
                params=params
            )
            if response.status_code == 200:
                return response.json()
            else:
                raise HTTPException(status_code=response.status_code, detail=response.text)
    except httpx.RequestError as e:
        raise HTTPException(status_code=503, detail=f"OMOP ETL server error: {str(e)}")


@router.get("/cohorts/{cohort_id}")
async def get_cohort(cohort_id: str):
    """Get details for a specific OMOP cohort."""
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            response = await client.get(f"{settings.omop_etl_server_url}/cohorts/{cohort_id}")
            if response.status_code == 200:
                return response.json()
            elif response.status_code == 404:
                raise HTTPException(status_code=404, detail=f"Cohort {cohort_id} not found")
            else:
                raise HTTPException(status_code=response.status_code, detail=response.text)
    except httpx.RequestError as e:
        raise HTTPException(status_code=503, detail=f"OMOP ETL server error: {str(e)}")


@router.delete("/cohorts/{cohort_id}")
async def delete_cohort(cohort_id: str):
    """Delete cohort tracking record."""
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            response = await client.delete(f"{settings.omop_etl_server_url}/cohorts/{cohort_id}")
            if response.status_code == 200:
                return response.json()
            elif response.status_code == 404:
                raise HTTPException(status_code=404, detail=f"Cohort {cohort_id} not found")
            else:
                raise HTTPException(status_code=response.status_code, detail=response.text)
    except httpx.RequestError as e:
        raise HTTPException(status_code=503, detail=f"OMOP ETL server error: {str(e)}")


# ACHILLES endpoints
@router.post("/achilles/run")
async def run_achilles(request: AchillesRunRequest = None):
    """Trigger ACHILLES data characterization.
    
    ACHILLES generates summary statistics for OMOP CDM data.
    This runs in the background and may take several minutes.
    """
    try:
        async with httpx.AsyncClient(timeout=30.0) as client:
            params = {}
            if request and request.source_name:
                params["source_name"] = request.source_name
            response = await client.post(
                f"{settings.omop_etl_server_url}/achilles/run",
                params=params
            )
            if response.status_code == 200:
                return response.json()
            else:
                raise HTTPException(status_code=response.status_code, detail=response.text)
    except httpx.RequestError as e:
        raise HTTPException(status_code=503, detail=f"OMOP ETL server error: {str(e)}")


@router.get("/achilles/status")
async def get_achilles_status():
    """Get current ACHILLES run status."""
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            response = await client.get(f"{settings.omop_etl_server_url}/achilles/status")
            if response.status_code == 200:
                return response.json()
            else:
                raise HTTPException(status_code=response.status_code, detail=response.text)
    except httpx.RequestError as e:
        raise HTTPException(status_code=503, detail=f"OMOP ETL server error: {str(e)}")


@router.get("/achilles/results")
async def get_achilles_results():
    """Get summary of ACHILLES analysis results."""
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            response = await client.get(f"{settings.omop_etl_server_url}/achilles/results")
            if response.status_code == 200:
                return response.json()
            else:
                raise HTTPException(status_code=response.status_code, detail=response.text)
    except httpx.RequestError as e:
        raise HTTPException(status_code=503, detail=f"OMOP ETL server error: {str(e)}")


# Data statistics endpoint
@router.get("/stats")
async def get_omop_stats():
    """Get overall statistics for OMOP CDM data."""
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            response = await client.get(f"{settings.omop_etl_server_url}/stats")
            if response.status_code == 200:
                return response.json()
            else:
                raise HTTPException(status_code=response.status_code, detail=response.text)
    except httpx.RequestError as e:
        raise HTTPException(status_code=503, detail=f"OMOP ETL server error: {str(e)}")



