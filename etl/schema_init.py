"""
Initialize the target PostgreSQL warehouse schema.

Creates only PG_TARGET_SCHEMA — the single schema where all landing tables live.
"""

from etl.connections import get_pg_target_connection
from etl.config import logger
from etl.sources.ddl import ensure_target_schema_exists, landing_schema


def initialize_schema() -> None:
    """Create the landing schema if it does not exist."""
    schema = landing_schema()
    ensure_target_schema_exists(schema)
    logger.info(f"Target schema '{schema}' initialized successfully")
