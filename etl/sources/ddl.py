"""Shared DDL helpers for target PostgreSQL tables."""

from typing import Any, Optional

from etl.config import load_pg_target_schema, logger
from etl.connections import get_pg_target_connection

ETL_METADATA_COLUMN_NAMES = {
    "_etl_synced_at",
    "_etl_batch_id",
    "_etl_source_system",
    "_etl_deleted_at",
}

ETL_METADATA_COLUMNS = [
    '"_etl_synced_at" TIMESTAMPTZ DEFAULT NOW()',
    '"_etl_batch_id" VARCHAR(64)',
    '"_etl_source_system" VARCHAR(50)',
    '"_etl_deleted_at" TIMESTAMPTZ',
]


def landing_schema() -> str:
    """The single PostgreSQL schema where all landing tables are stored."""
    return load_pg_target_schema()


def landing_table_name(source_name: str, source_table: str) -> str:
    """Derive a landing table name: {source}_{table} (no source schema prefix)."""
    return f"{source_name}_{source_table}"


def ensure_target_schema_exists(target_schema: str | None = None) -> None:
    schema = target_schema or landing_schema()
    with get_pg_target_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(f'CREATE SCHEMA IF NOT EXISTS "{schema}"')
            conn.commit()


def build_create_table_sql(
    target_table: str,
    column_defs: list[str],
    pk_columns: Optional[list[str]] = None,
) -> str:
    body = ",\n".join(f"    {col_def}" for col_def in column_defs)
    sql = f"CREATE TABLE IF NOT EXISTS {target_table} (\n{body}"
    if pk_columns:
        pk_list = ", ".join(f'"{c}"' for c in pk_columns)
        sql += f",\n    PRIMARY KEY ({pk_list})"
    sql += "\n);"
    return sql


def get_target_columns(target_schema: str, table_name: str) -> set[str]:
    with get_pg_target_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT column_name
                FROM information_schema.columns
                WHERE table_schema = %s AND table_name = %s
                """,
                (target_schema, table_name),
            )
            return {row[0] for row in cur.fetchall()}


def table_exists(target_schema: str, table_name: str) -> bool:
    with get_pg_target_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT 1 FROM information_schema.tables
                WHERE table_schema = %s AND table_name = %s
                """,
                (target_schema, table_name),
            )
            return cur.fetchone() is not None


def apply_schema_drift(
    target_schema: str,
    table_name: str,
    source_column_defs: dict[str, str],
) -> list[str]:
    """Add missing columns to an existing target table. Returns names of columns added."""
    if not table_exists(target_schema, table_name):
        return []

    existing = get_target_columns(target_schema, table_name)
    added: list[str] = []
    qualified = f'"{target_schema}"."{table_name}"'

    for col_name, col_def in source_column_defs.items():
        if col_name in existing or col_name in ETL_METADATA_COLUMN_NAMES:
            continue
        with get_pg_target_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    f'ALTER TABLE {qualified} ADD COLUMN IF NOT EXISTS "{col_name}" {col_def}'
                )
                conn.commit()
        added.append(col_name)
        logger.info(f"Added column {qualified}.{col_name}")

    return added


def create_or_update_target_table(
    target_schema: str,
    table_name: str,
    column_defs: list[tuple[str, str]],
    pk_columns: list[str],
) -> str:
    """Create target table if missing, then apply schema drift for new columns."""
    ensure_target_schema_exists(target_schema)
    qualified = f'"{target_schema}"."{table_name}"'

    source_col_map = {name: defn for name, defn in column_defs}
    col_sql_defs = [f'"{name}" {defn}' for name, defn in column_defs]
    col_sql_defs.extend(ETL_METADATA_COLUMNS)

    create_sql = build_create_table_sql(qualified, col_sql_defs, pk_columns)

    with get_pg_target_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(create_sql)
            conn.commit()

    apply_schema_drift(target_schema, table_name, source_col_map)
    logger.info(f"Created/verified target table: {target_schema}.{table_name}")
    return f"{target_schema}.{table_name}"
