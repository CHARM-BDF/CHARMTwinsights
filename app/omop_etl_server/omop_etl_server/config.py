"""Configuration settings for OMOP ETL Server."""

from pydantic_settings import BaseSettings
from functools import lru_cache


class Settings(BaseSettings):
    """Application settings loaded from environment variables."""
    
    # ATLAS Database Configuration
    atlas_db_host: str = "atlas_db"
    atlas_db_port: int = 5432
    atlas_db_name: str = "ohdsi"
    atlas_db_user: str = "atlas_user"
    atlas_db_password: str = "atlas_password"
    
    # Schema names
    cdm_schema: str = "cdm_schema"
    vocabulary_schema: str = "vocabulary"
    results_schema: str = "results"
    
    # HAPI FHIR Server
    hapi_fhir_url: str = "http://hapi:8080/fhir"
    
    # ETL Configuration
    batch_size: int = 1000
    
    # Vocabulary files path (mounted from host)
    vocabulary_path: str = "/app/vocabulary_files"
    
    @property
    def database_url(self) -> str:
        """Get PostgreSQL connection URL."""
        return f"postgresql://{self.atlas_db_user}:{self.atlas_db_password}@{self.atlas_db_host}:{self.atlas_db_port}/{self.atlas_db_name}"
    
    class Config:
        env_prefix = ""
        case_sensitive = False


@lru_cache()
def get_settings() -> Settings:
    """Get cached settings instance."""
    return Settings()

