"""Primary key discovery for MySQL and PostgreSQL sources."""

from etl.connections import get_mysql_connection, get_pg_source_connection
from etl.core.models import SourceConfig


def discover_mysql_primary_key(source: SourceConfig, table_name: str) -> list[str]:
    sql = """
    SELECT COLUMN_NAME
    FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE
    WHERE TABLE_SCHEMA = %s
      AND TABLE_NAME = %s
      AND CONSTRAINT_NAME = 'PRIMARY'
    ORDER BY ORDINAL_POSITION
    """
    with get_mysql_connection(source) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, (source.database, table_name))
            return [row["COLUMN_NAME"] for row in cur.fetchall()]


def discover_pg_primary_key(
    source: SourceConfig, schema: str, table_name: str
) -> list[str]:
    sql = """
    SELECT kcu.column_name
    FROM information_schema.table_constraints tc
    JOIN information_schema.key_column_usage kcu
      ON tc.constraint_name = kcu.constraint_name
      AND tc.table_schema = kcu.table_schema
    WHERE tc.constraint_type = 'PRIMARY KEY'
      AND tc.table_schema = %s
      AND tc.table_name = %s
    ORDER BY kcu.ordinal_position
    """
    with get_pg_source_connection(source) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, (schema, table_name))
            return [row[0] for row in cur.fetchall()]
