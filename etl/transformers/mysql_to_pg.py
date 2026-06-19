"""MySQL -> PostgreSQL type mapping and value normalization."""

import json
from datetime import date, datetime
from typing import Any


class MySQLToPostgresTransformer:
    """Handles MySQL -> PostgreSQL type conversions and value normalization."""

    TYPE_MAPPING = {
        "tinyint": "SMALLINT",
        "tinyint(1)": "BOOLEAN",
        "smallint": "SMALLINT",
        "mediumint": "INTEGER",
        "int": "INTEGER",
        "bigint": "BIGINT",
        "float": "REAL",
        "double": "DOUBLE PRECISION",
        "decimal": "NUMERIC",
        "numeric": "NUMERIC",
        "char": "CHAR",
        "varchar": "VARCHAR",
        "text": "TEXT",
        "mediumtext": "TEXT",
        "longtext": "TEXT",
        "blob": "BYTEA",
        "mediumblob": "BYTEA",
        "longblob": "BYTEA",
        "date": "DATE",
        "datetime": "TIMESTAMPTZ",
        "timestamp": "TIMESTAMPTZ",
        "time": "TIME",
        "year": "INTEGER",
        "json": "JSONB",
        "enum": "VARCHAR",
        "set": "TEXT",
        "bit": "BIT",
        "binary": "BYTEA",
        "varbinary": "BYTEA",
    }

    @classmethod
    def _is_zero_date(cls, value: Any) -> bool:
        if isinstance(value, str):
            return value.startswith("0000")
        if isinstance(value, datetime):
            return value.year == 0
        if isinstance(value, date):
            return value.year == 0
        return False

    @classmethod
    def transform_value(cls, value: Any, mysql_type: str) -> Any:
        if value is None:
            return None

        mysql_type_lower = mysql_type.lower()

        if cls._is_zero_date(value):
            return None

        if "tinyint(1)" in mysql_type_lower or mysql_type_lower == "bit(1)":
            return bool(value)

        if "datetime" in mysql_type_lower or "timestamp" in mysql_type_lower:
            return value

        if "json" in mysql_type_lower:
            if isinstance(value, str):
                return json.dumps(json.loads(value))
            return json.dumps(value)

        return value

    @classmethod
    def get_pg_type(cls, mysql_type: str) -> str:
        mysql_type_lower = mysql_type.lower()

        if mysql_type_lower in cls.TYPE_MAPPING:
            return cls.TYPE_MAPPING[mysql_type_lower]

        for mysql_t, pg_t in cls.TYPE_MAPPING.items():
            if mysql_t in mysql_type_lower:
                return pg_t

        return "TEXT"
