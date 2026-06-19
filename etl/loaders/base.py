"""Abstract base for target loaders."""

from abc import ABC, abstractmethod

from etl.core.models import RecordBatch


class BaseLoader(ABC):
    @abstractmethod
    def upsert(
        self,
        target_table: str,
        batch: RecordBatch,
        pk_columns: list[str],
        batch_id: str,
    ) -> tuple[int, int]:
        """Returns (rows_affected, rows_submitted)."""
