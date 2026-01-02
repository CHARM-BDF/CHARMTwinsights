"""Database connection and utilities for OMOP ETL Server."""

import psycopg2
from psycopg2.extras import execute_values
from contextlib import contextmanager
from typing import Generator, List, Dict, Any, Optional
import logging

from .config import get_settings

logger = logging.getLogger(__name__)


class DatabaseManager:
    """Manages PostgreSQL connections to the ATLAS database."""
    
    def __init__(self):
        self.settings = get_settings()
        self._connection = None
    
    def get_connection(self):
        """Get a database connection, creating one if needed."""
        if self._connection is None or self._connection.closed:
            self._connection = psycopg2.connect(
                host=self.settings.atlas_db_host,
                port=self.settings.atlas_db_port,
                dbname=self.settings.atlas_db_name,
                user=self.settings.atlas_db_user,
                password=self.settings.atlas_db_password
            )
        return self._connection
    
    @contextmanager
    def cursor(self, commit: bool = True) -> Generator:
        """Context manager for database cursor."""
        conn = self.get_connection()
        cursor = conn.cursor()
        try:
            yield cursor
            if commit:
                conn.commit()
        except Exception as e:
            conn.rollback()
            logger.error(f"Database error: {e}")
            raise
        finally:
            cursor.close()
    
    def execute(self, query: str, params: tuple = None) -> None:
        """Execute a single query."""
        with self.cursor() as cur:
            cur.execute(query, params)
    
    def execute_many(self, query: str, data: List[tuple]) -> None:
        """Execute a query with multiple parameter sets."""
        with self.cursor() as cur:
            cur.executemany(query, data)
    
    def fetch_one(self, query: str, params: tuple = None) -> Optional[tuple]:
        """Execute query and fetch one result."""
        with self.cursor(commit=False) as cur:
            cur.execute(query, params)
            return cur.fetchone()
    
    def fetch_all(self, query: str, params: tuple = None) -> List[tuple]:
        """Execute query and fetch all results."""
        with self.cursor(commit=False) as cur:
            cur.execute(query, params)
            return cur.fetchall()
    
    def bulk_insert(self, table: str, columns: List[str], data: List[tuple], schema: str = None) -> int:
        """Bulk insert data using execute_values for performance."""
        if not data:
            return 0
        
        full_table = f"{schema}.{table}" if schema else table
        cols = ", ".join(columns)
        
        with self.cursor() as cur:
            execute_values(
                cur,
                f"INSERT INTO {full_table} ({cols}) VALUES %s ON CONFLICT DO NOTHING",
                data,
                page_size=self.settings.batch_size
            )
            return len(data)
    
    def get_next_id(self, sequence_name: str, schema: str = None) -> int:
        """Get next value from a sequence."""
        full_seq = f"{schema}.{sequence_name}" if schema else sequence_name
        result = self.fetch_one(f"SELECT nextval('{full_seq}')")
        return result[0] if result else None
    
    def get_next_ids(self, sequence_name: str, count: int, schema: str = None) -> List[int]:
        """Get multiple next values from a sequence."""
        full_seq = f"{schema}.{sequence_name}" if schema else sequence_name
        result = self.fetch_all(
            f"SELECT nextval('{full_seq}') FROM generate_series(1, %s)",
            (count,)
        )
        return [r[0] for r in result]
    
    def close(self):
        """Close the database connection."""
        if self._connection and not self._connection.closed:
            self._connection.close()
            self._connection = None


# Global database manager instance
_db_manager: Optional[DatabaseManager] = None


def get_db() -> DatabaseManager:
    """Get the global database manager instance."""
    global _db_manager
    if _db_manager is None:
        _db_manager = DatabaseManager()
    return _db_manager



