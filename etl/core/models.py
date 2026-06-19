"""Core data models for the ETL pipeline."""

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Optional


@dataclass(frozen=True)
class SourceConfig:
    """Connection and options for a single source."""

    type: str  # mysql | postgres (future: api | file)
    name: str
    host: Optional[str] = None
    port: Optional[int] = None
    database: Optional[str] = None
    user: Optional[str] = None
    password: Optional[str] = None
    options: dict = field(default_factory=dict)


@dataclass
class SyncJob:
    """A single syncable entity (e.g. one source table)."""

    source: SourceConfig
    entity_name: str
    target_schema: str
    landing_table: str
    pk_columns: list[str]
    source_schema: Optional[str] = None
    source_table: Optional[str] = None

    @property
    def target_table_name(self) -> str:
        return self.landing_table

    @property
    def qualified_target(self) -> str:
        return f"{self.target_schema}.{self.landing_table}"


@dataclass
class RecordBatch:
    """Extracted rows ready for load."""

    records: list[dict[str, Any]]
    row_count: int = 0

    def __post_init__(self) -> None:
        if self.row_count == 0:
            self.row_count = len(self.records)


@dataclass
class SyncResult:
    """Outcome of syncing one entity."""

    status: str  # success | failed | skipped
    entity_name: str
    source_name: str
    rows_processed: int = 0
    batch_id: Optional[str] = None
    duration_seconds: float = 0.0
    error: Optional[str] = None
    skip_reason: Optional[str] = None
