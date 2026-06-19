"""Connection managers for source databases and the PostgreSQL target."""

from contextlib import contextmanager

import pymysql
import pymysql.cursors
import psycopg2
from psycopg2.pool import ThreadedConnectionPool

from etl.config import load_pg_target_config, logger
from etl.core.models import SourceConfig


class ConnectionPoolManager:
    """Singleton pool for the PostgreSQL target database."""

    _instance = None

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
            cls._instance._pool = None
        return cls._instance

    def initialize_pool(self, min_conn: int = 2, max_conn: int = 10) -> None:
        if self._pool is None:
            target_config = load_pg_target_config()
            self._pool = ThreadedConnectionPool(
                min_conn, max_conn, target_config.to_psycopg2_dsn()
            )
            logger.info("PostgreSQL target connection pool initialized")

    def get_conn(self):
        if self._pool is None:
            self.initialize_pool()
        return self._pool.getconn()

    def put_conn(self, conn) -> None:
        if self._pool:
            self._pool.putconn(conn)

    def close_all(self) -> None:
        if self._pool:
            self._pool.closeall()
            self._pool = None


pool_manager = ConnectionPoolManager()


@contextmanager
def get_mysql_connection(source: SourceConfig):
    """Context manager for a MySQL source connection."""
    conn = pymysql.connect(
        host=source.host or "localhost",
        port=source.port or 3306,
        database=source.database,
        user=source.user,
        password=source.password,
        cursorclass=pymysql.cursors.DictCursor,
        charset="utf8mb4",
    )
    try:
        yield conn
    finally:
        conn.close()


@contextmanager
def get_pg_source_connection(source: SourceConfig):
    """Context manager for a PostgreSQL source connection (read-only)."""
    conn = psycopg2.connect(
        host=source.host or "localhost",
        port=source.port or 5432,
        database=source.database,
        user=source.user,
        password=source.password,
    )
    conn.set_session(readonly=True)
    try:
        yield conn
    finally:
        conn.close()


@contextmanager
def get_pg_target_connection():
    """Context manager for pooled PostgreSQL target connections."""
    conn = pool_manager.get_conn()
    try:
        conn.rollback()
        yield conn
    except Exception:
        conn.rollback()
        raise
    finally:
        pool_manager.put_conn(conn)
