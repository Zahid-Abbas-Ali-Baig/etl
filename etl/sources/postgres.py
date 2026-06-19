"""PostgreSQL source adapter."""

from typing import Any

from psycopg2 import sql

from etl.config import logger
from etl.connections import get_pg_source_connection
from etl.core.models import RecordBatch, SourceConfig, SyncJob
from etl.sources.base import BaseSourceAdapter
from etl.sources.ddl import (
    create_or_update_target_table,
    landing_schema,
    landing_table_name,
)
from etl.sources.introspection import discover_pg_primary_key
from etl.sources.pg_options import (
    get_exclude_schemas,
    get_exclude_tables,
    get_include_schemas,
)


class PostgresSourceAdapter(BaseSourceAdapter):
    def discover_entities(self, source: SourceConfig) -> list[SyncJob]:
        exclude_tables = get_exclude_tables(source)
        exclude_schemas = get_exclude_schemas(source)
        include_schemas = get_include_schemas(source)
        target = landing_schema()

        if include_schemas:
            logger.info(
                f"PostgreSQL source '{source.name}': syncing schemas "
                f"{include_schemas}"
            )
        elif exclude_schemas:
            logger.info(
                f"PostgreSQL source '{source.name}': all schemas except "
                f"{sorted(exclude_schemas)}"
            )

        rows = self._list_source_tables(source, include_schemas, exclude_schemas)

        jobs: list[SyncJob] = []
        for schema, table in rows:
            if table in exclude_tables:
                logger.info(f"Skipping excluded table {source.name}.{schema}.{table}")
                continue

            pk_columns = discover_pg_primary_key(source, schema, table)
            if not pk_columns:
                logger.warning(
                    f"Skipping {source.name}.{schema}.{table}: no primary key found"
                )
                continue

            entity_name = f"{schema}.{table}"
            jobs.append(
                SyncJob(
                    source=source,
                    entity_name=entity_name,
                    target_schema=target,
                    landing_table=landing_table_name(source.name, table),
                    pk_columns=pk_columns,
                    source_schema=schema,
                    source_table=table,
                )
            )

        logger.info(
            f"Discovered {len(jobs)} PostgreSQL entities from source '{source.name}'"
        )
        return jobs

    def _list_source_tables(
        self,
        source: SourceConfig,
        include_schemas: list[str] | None,
        exclude_schemas: set[str],
    ) -> list[tuple[str, str]]:
        with get_pg_source_connection(source) as conn:
            with conn.cursor() as cur:
                if include_schemas:
                    cur.execute(
                        """
                        SELECT table_schema, table_name
                        FROM information_schema.tables
                        WHERE table_schema = ANY(%s)
                          AND table_type = 'BASE TABLE'
                        ORDER BY table_schema, table_name
                        """,
                        (include_schemas,),
                    )
                else:
                    cur.execute(
                        """
                        SELECT table_schema, table_name
                        FROM information_schema.tables
                        WHERE table_schema NOT IN (
                            'pg_catalog', 'information_schema', 'pg_toast'
                        )
                          AND table_type = 'BASE TABLE'
                        ORDER BY table_schema, table_name
                        """
                    )
                rows = cur.fetchall()

        if exclude_schemas:
            rows = [
                (schema, table)
                for schema, table in rows
                if schema not in exclude_schemas
            ]
        return rows

    def ensure_target_table(self, job: SyncJob) -> str:
        columns = self._discover_columns(job.source, job.source_schema, job.source_table)
        if not columns:
            raise ValueError(
                f"Table {job.source_schema}.{job.source_table} not found in PG source"
            )

        column_defs = self._build_column_defs(columns)
        return create_or_update_target_table(
            job.target_schema,
            job.landing_table,
            column_defs,
            job.pk_columns,
        )

    def extract(self, job: SyncJob, batch_id: str) -> RecordBatch:
        table_ident = sql.Identifier(job.source_schema, job.source_table)
        query = sql.SQL("SELECT * FROM {table}").format(table=table_ident)

        with get_pg_source_connection(job.source) as conn:
            with conn.cursor() as cur:
                cur.execute(query)
                col_names = [desc[0] for desc in cur.description]
                rows = cur.fetchall()

                transformed_rows: list[dict[str, Any]] = []
                for row in rows:
                    row_dict = dict(zip(col_names, row))
                    row_dict["_etl_batch_id"] = batch_id
                    row_dict["_etl_source_system"] = job.source.name
                    transformed_rows.append(row_dict)

                return RecordBatch(records=transformed_rows)

    def _discover_columns(
        self, source: SourceConfig, schema: str, table_name: str
    ) -> list[dict[str, Any]]:
        query = """
        SELECT
            a.attname AS column_name,
            format_type(a.atttypid, a.atttypmod) AS pg_type,
            t.typtype AS type_category,
            a.attnotnull AS not_null,
            pg_get_expr(ad.adbin, ad.adrelid) AS column_default
        FROM pg_attribute a
        JOIN pg_class c ON c.oid = a.attrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        JOIN pg_type t ON t.oid = a.atttypid
        LEFT JOIN pg_attrdef ad ON ad.adrelid = c.oid AND ad.adnum = a.attnum
        WHERE n.nspname = %s
          AND c.relname = %s
          AND a.attnum > 0
          AND NOT a.attisdropped
        ORDER BY a.attnum
        """
        with get_pg_source_connection(source) as conn:
            with conn.cursor() as cur:
                cur.execute(query, (schema, table_name))
                columns = []
                for row in cur.fetchall():
                    columns.append(
                        {
                            "COLUMN_NAME": row[0],
                            "PG_TYPE": row[1],
                            "TYPE_CATEGORY": row[2],
                            "NOT_NULL": row[3],
                            "COLUMN_DEFAULT": row[4],
                        }
                    )
                return columns

    def _build_column_defs(
        self, columns: list[dict[str, Any]]
    ) -> list[tuple[str, str]]:
        defs: list[tuple[str, str]] = []
        for col in columns:
            col_name = col["COLUMN_NAME"]
            pg_type = col["PG_TYPE"]

            if col["TYPE_CATEGORY"] == "e":
                pg_type = "TEXT"

            column_default = col.get("COLUMN_DEFAULT") or ""
            if "nextval" in column_default:
                pg_type = "SERIAL"

            nullable = "NOT NULL" if col["NOT_NULL"] else "NULL"
            defn = f"{pg_type} {nullable}".strip()
            defs.append((col_name, defn))
        return defs
