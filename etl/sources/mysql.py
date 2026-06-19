"""MySQL source adapter."""

from typing import Any

from etl.config import logger
from etl.connections import get_mysql_connection
from etl.core.models import RecordBatch, SourceConfig, SyncJob
from etl.sources.base import BaseSourceAdapter
from etl.sources.ddl import (
    create_or_update_target_table,
    landing_schema,
    landing_table_name,
)
from etl.sources.introspection import discover_mysql_primary_key
from etl.transformers.mysql_to_pg import MySQLToPostgresTransformer


class MySQLSourceAdapter(BaseSourceAdapter):
    def discover_entities(self, source: SourceConfig) -> list[SyncJob]:
        exclude_tables = set(source.options.get("exclude_tables") or [])
        jobs: list[SyncJob] = []
        schema = landing_schema()

        sql = """
        SELECT TABLE_NAME
        FROM INFORMATION_SCHEMA.TABLES
        WHERE TABLE_SCHEMA = %s AND TABLE_TYPE = 'BASE TABLE'
        ORDER BY TABLE_NAME
        """
        with get_mysql_connection(source) as conn:
            with conn.cursor() as cur:
                cur.execute(sql, (source.database,))
                tables = [row["TABLE_NAME"] for row in cur.fetchall()]

        for table in tables:
            if table in exclude_tables:
                logger.info(f"Skipping excluded table {source.name}.{table}")
                continue

            pk_columns = discover_mysql_primary_key(source, table)
            if not pk_columns:
                logger.warning(
                    f"Skipping {source.name}.{table}: no primary key found"
                )
                continue

            jobs.append(
                SyncJob(
                    source=source,
                    entity_name=table,
                    target_schema=schema,
                    landing_table=landing_table_name(source.name, table),
                    pk_columns=pk_columns,
                    source_table=table,
                )
            )

        logger.info(f"Discovered {len(jobs)} MySQL entities from source '{source.name}'")
        return jobs

    def ensure_target_table(self, job: SyncJob) -> str:
        columns = self._discover_columns(job.source, job.source_table)
        if not columns:
            raise ValueError(f"Table {job.source_table} not found in MySQL source")

        column_defs = self._build_column_defs(columns)
        return create_or_update_target_table(
            job.target_schema,
            job.landing_table,
            column_defs,
            job.pk_columns,
        )

    def extract(self, job: SyncJob, batch_id: str) -> RecordBatch:
        schema = self._discover_columns(job.source, job.source_table)
        sql_text = f"SELECT * FROM `{job.source_table}`"

        with get_mysql_connection(job.source) as conn:
            with conn.cursor() as cur:
                cur.execute(sql_text)
                rows = cur.fetchall()

                transformed_rows: list[dict[str, Any]] = []
                for row in rows:
                    transformed: dict[str, Any] = {}
                    for col in schema:
                        col_name = col["COLUMN_NAME"]
                        if col_name in row:
                            transformed[col_name] = MySQLToPostgresTransformer.transform_value(
                                row[col_name], col["COLUMN_TYPE"]
                            )
                    transformed["_etl_batch_id"] = batch_id
                    transformed["_etl_source_system"] = job.source.name
                    transformed_rows.append(transformed)

                return RecordBatch(records=transformed_rows)

    def _discover_columns(
        self, source: SourceConfig, table_name: str
    ) -> list[dict[str, Any]]:
        sql = """
        SELECT
            COLUMN_NAME,
            DATA_TYPE,
            COLUMN_TYPE,
            IS_NULLABLE,
            COLUMN_DEFAULT,
            EXTRA,
            CHARACTER_MAXIMUM_LENGTH
        FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s
        ORDER BY ORDINAL_POSITION
        """
        with get_mysql_connection(source) as conn:
            with conn.cursor() as cur:
                cur.execute(sql, (source.database, table_name))
                return cur.fetchall()

    def _build_column_defs(
        self, columns: list[dict[str, Any]]
    ) -> list[tuple[str, str]]:
        defs: list[tuple[str, str]] = []
        for col in columns:
            col_name = col["COLUMN_NAME"]
            pg_type = MySQLToPostgresTransformer.get_pg_type(col["COLUMN_TYPE"])

            if pg_type in ("VARCHAR", "CHAR") and col["CHARACTER_MAXIMUM_LENGTH"]:
                pg_type = f"{pg_type}({col['CHARACTER_MAXIMUM_LENGTH']})"

            nullable = "NULL" if col["IS_NULLABLE"] == "YES" else "NOT NULL"

            if "auto_increment" in (col.get("EXTRA") or "").lower():
                pg_type = "SERIAL"

            defn = f"{pg_type} {nullable}".strip()
            defs.append((col_name, defn))
        return defs
