"""
Configuration: PostgreSQL target and source arrays from environment variables.

All connection settings come from environment variables (loaded from .env via
python-dotenv when run.py starts). No hardcoded credentials.
"""

import json
import logging
import os
import re
from dataclasses import dataclass

from etl.core.models import SourceConfig

_VALID_SCHEMA = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")


def _require_env(name: str) -> str:
    value = os.getenv(name)
    if value is None or value == "":
        raise RuntimeError(
            f"Required environment variable '{name}' is not set. "
            f"Copy .env.example to .env and fill in real values."
        )
    return value


@dataclass(frozen=True)
class TargetConfig:
    host: str
    port: int
    database: str
    schema: str
    user: str
    password: str

    def to_psycopg2_dsn(self) -> str:
        return (
            f"host={self.host} port={self.port} dbname={self.database} "
            f"user={self.user} password={self.password}"
        )


def load_pg_target_schema() -> str:
    """Base schema prefix for landing data in the PostgreSQL warehouse."""
    schema = os.getenv("PG_TARGET_SCHEMA", "raw").strip()
    if not schema:
        raise RuntimeError(
            "PG_TARGET_SCHEMA must not be empty. Set it in .env (e.g. PG_TARGET_SCHEMA=raw)."
        )
    if not _VALID_SCHEMA.match(schema):
        raise RuntimeError(
            f"Invalid PG_TARGET_SCHEMA '{schema}'. "
            f"Use letters, digits, and underscores; must start with a letter or underscore."
        )
    return schema


def load_pg_target_config() -> TargetConfig:
    """Target: PostgreSQL warehouse (consolidated / analytics)."""
    return TargetConfig(
        host=os.getenv("PG_TARGET_HOST", "localhost"),
        port=int(os.getenv("PG_TARGET_PORT", "5432")),
        database=os.getenv("PG_TARGET_DB", "analytics_db"),
        schema=load_pg_target_schema(),
        user=_require_env("PG_TARGET_USER"),
        password=_require_env("PG_TARGET_PASSWORD"),
    )


def _parse_source_array(raw: str | None, source_type: str) -> list[SourceConfig]:
    if not raw or not raw.strip():
        return []

    try:
        entries = json.loads(raw)
    except json.JSONDecodeError as e:
        raise RuntimeError(
            f"Invalid JSON in {source_type.upper()}_SOURCES: {e}"
        ) from e

    if not isinstance(entries, list):
        raise RuntimeError(f"{source_type.upper()}_SOURCES must be a JSON array")

    sources: list[SourceConfig] = []
    for i, entry in enumerate(entries):
        if not isinstance(entry, dict):
            raise RuntimeError(
                f"{source_type.upper()}_SOURCES[{i}] must be a JSON object"
            )
        database = entry.get("database")
        name = entry.get("name") or database or entry.get("options", {}).get(
            "dataset", f"{source_type}_{i}"
        )
        for field in ("host", "database", "user"):
            if not entry.get(field):
                raise RuntimeError(
                    f"{source_type.upper()}_SOURCES[{i}] ({name}): "
                    f"missing required field '{field}'"
                )
        if "password" not in entry:
            raise RuntimeError(
                f"{source_type.upper()}_SOURCES[{i}] ({name}): "
                f"missing required field 'password'"
            )
        options = entry.get("options") or {}
        if source_type == "postgres":
            from etl.sources.pg_options import normalize_pg_source_options

            options = normalize_pg_source_options(options, name)
        sources.append(
            SourceConfig(
                type=source_type,
                name=name,
                host=entry.get("host"),
                port=int(entry["port"]) if entry.get("port") is not None else None,
                database=database,
                user=entry.get("user"),
                password=entry.get("password"),
                options=options,
            )
        )
    return sources


def load_mysql_sources() -> list[SourceConfig]:
    return _parse_source_array(os.getenv("MYSQL_SOURCES"), "mysql")


def load_pg_sources() -> list[SourceConfig]:
    return _parse_source_array(os.getenv("PG_SOURCES"), "postgres")


def load_all_sources() -> list[SourceConfig]:
    """Load and validate all configured sources."""
    sources = load_mysql_sources() + load_pg_sources()
    names = [s.name for s in sources]
    duplicates = {n for n in names if names.count(n) > 1}
    if duplicates:
        raise RuntimeError(
            f"Duplicate source name(s) across MYSQL_SOURCES and PG_SOURCES: "
            f"{sorted(duplicates)}. Each source must have a unique 'name'."
        )
    return sources


LOG_FORMAT = "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
LOG_FILE = os.getenv("ETL_LOG_FILE", "etl_sync.log")


def setup_logging() -> logging.Logger:
    logging.basicConfig(
        level=logging.INFO,
        format=LOG_FORMAT,
        handlers=[
            logging.FileHandler(LOG_FILE),
            logging.StreamHandler(),
        ],
        force=True,
    )
    return logging.getLogger("etl_pipeline")


logger = setup_logging()
