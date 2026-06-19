"""Registry mapping source type strings to adapter instances."""

from etl.sources.base import BaseSourceAdapter


class SourceRegistry:
    _adapters: dict[str, BaseSourceAdapter] = {}

    @classmethod
    def register(cls, source_type: str, adapter: BaseSourceAdapter) -> None:
        cls._adapters[source_type] = adapter

    @classmethod
    def get(cls, source_type: str) -> BaseSourceAdapter:
        adapter = cls._adapters.get(source_type)
        if adapter is None:
            raise KeyError(
                f"No adapter registered for source type '{source_type}'. "
                f"Registered types: {list(cls._adapters)}"
            )
        return adapter

    @classmethod
    def clear(cls) -> None:
        cls._adapters.clear()


def register_builtin_adapters() -> None:
    """Register built-in MySQL and PostgreSQL source adapters."""
    from etl.sources.mysql import MySQLSourceAdapter
    from etl.sources.postgres import PostgresSourceAdapter

    SourceRegistry.register("mysql", MySQLSourceAdapter())
    SourceRegistry.register("postgres", PostgresSourceAdapter())
