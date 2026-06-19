"""Discover sync jobs across all configured sources."""

from etl.config import load_all_sources, logger
from etl.core.models import SyncJob
from etl.core.registry import SourceRegistry, register_builtin_adapters


def discover_sync_jobs() -> list[SyncJob]:
    register_builtin_adapters()
    sources = load_all_sources()

    if not sources:
        logger.warning(
            "No sources configured. Set MYSQL_SOURCES and/or PG_SOURCES in .env"
        )
        return []

    jobs: list[SyncJob] = []
    for source in sources:
        adapter = SourceRegistry.get(source.type)
        jobs.extend(adapter.discover_entities(source))

    logger.info(f"Discovered {len(jobs)} total sync jobs")
    return jobs
