"""PostgreSQL target loader with composite primary key upsert support."""

import hashlib
from datetime import datetime
from typing import Any

from psycopg2 import sql
from psycopg2.extras import Json, execute_values

from etl.config import logger
from etl.connections import get_pg_target_connection
from etl.core.models import RecordBatch
from etl.loaders.base import BaseLoader


def generate_batch_id() -> str:
    timestamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    hash_suffix = hashlib.md5(str(datetime.utcnow()).encode()).hexdigest()[:8]
    return f"batch_{timestamp}_{hash_suffix}"


def _adapt_value(value: Any) -> Any:
    """Normalize Python values for psycopg2 insert (e.g. JSON/JSONB dicts)."""
    if isinstance(value, dict):
        return Json(value)
    return value


class PostgresLoader(BaseLoader):
    def upsert(
        self,
        target_table: str,
        batch: RecordBatch,
        pk_columns: list[str],
        batch_id: str,
    ) -> tuple[int, int]:
        if not batch.records:
            return 0, 0

        data = batch.records
        columns = list(data[0].keys())
        pk_set = set(pk_columns)
        update_columns = [
            c
            for c in columns
            if c not in pk_set and c not in ("_etl_batch_id", "_etl_source_system")
        ]

        schema, table = target_table.split(".", 1)
        table_ref = sql.Identifier(schema, table)

        columns_sql = sql.SQL(", ").join(sql.Identifier(c) for c in columns)
        pk_sql = sql.SQL(", ").join(sql.Identifier(c) for c in pk_columns)
        update_set_sql = sql.SQL(", ").join(
            sql.SQL("{col} = EXCLUDED.{col}").format(col=sql.Identifier(c))
            for c in update_columns
        )

        query = sql.SQL(
            """
            INSERT INTO {table} ({columns})
            VALUES %s
            ON CONFLICT ({pk})
            DO UPDATE SET
                {update_set},
                {synced_col} = NOW(),
                {batch_col} = EXCLUDED.{batch_col},
                {deleted_col} = NULL
            """
        ).format(
            table=table_ref,
            columns=columns_sql,
            pk=pk_sql,
            update_set=update_set_sql,
            synced_col=sql.Identifier("_etl_synced_at"),
            batch_col=sql.Identifier("_etl_batch_id"),
            deleted_col=sql.Identifier("_etl_deleted_at"),
        )

        values = [
            tuple(_adapt_value(row.get(c)) for c in columns) for row in data
        ]

        with get_pg_target_connection() as conn:
            with conn.cursor() as cur:
                execute_values(cur, query.as_string(cur), values, page_size=1000)
                rows_affected = cur.rowcount
                conn.commit()

        logger.info(f"Upserted {rows_affected} rows into {target_table}")
        return rows_affected, len(data)
