"""Abstract base for source adapters."""

from abc import ABC, abstractmethod

from etl.core.models import RecordBatch, SourceConfig, SyncJob


class BaseSourceAdapter(ABC):
    """Contract every source type (MySQL, Postgres, API, file, ...) must implement."""

    @abstractmethod
    def discover_entities(self, source: SourceConfig) -> list[SyncJob]:
        """Discover syncable entities and return jobs (skip entities without PK)."""

    @abstractmethod
    def ensure_target_table(self, job: SyncJob) -> str:
        """Create or evolve the target table; return qualified name (schema.table)."""

    @abstractmethod
    def extract(self, job: SyncJob, batch_id: str) -> RecordBatch:
        """Extract all rows from the source entity (full table scan)."""
