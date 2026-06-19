"""Pipeline runner: orchestrates extract, load, and schema setup."""

from datetime import datetime

from etl.config import logger
from etl.core.models import SyncJob, SyncResult
from etl.core.registry import SourceRegistry, register_builtin_adapters
from etl.loaders.postgres import PostgresLoader, generate_batch_id
from etl.pipeline.discovery import discover_sync_jobs
from etl.sources.ddl import ensure_target_schema_exists, landing_schema

_loader = PostgresLoader()


def run_job(job: SyncJob) -> SyncResult:
    register_builtin_adapters()
    adapter = SourceRegistry.get(job.source.type)
    batch_id = generate_batch_id()
    start_time = datetime.utcnow()
    source_name = job.source.name
    entity = job.entity_name

    logger.info(
        f"Starting sync: {source_name}.{entity} -> {job.qualified_target}"
    )

    try:
        ensure_target_schema_exists(landing_schema())
        target_table = adapter.ensure_target_table(job)
        batch = adapter.extract(job, batch_id)

        if batch.records:
            rows_affected, total = _loader.upsert(
                target_table, batch, job.pk_columns, batch_id
            )
        else:
            rows_affected, total = 0, 0

        duration = (datetime.utcnow() - start_time).total_seconds()
        logger.info(f"Sync completed: {entity} ({total} rows)")

        return SyncResult(
            status="success",
            entity_name=entity,
            source_name=source_name,
            rows_processed=total,
            batch_id=batch_id,
            duration_seconds=duration,
        )

    except Exception as e:
        logger.error(f"Sync failed for {source_name}.{entity}: {e}")
        return SyncResult(
            status="failed",
            entity_name=entity,
            source_name=source_name,
            batch_id=batch_id,
            duration_seconds=(datetime.utcnow() - start_time).total_seconds(),
            error=str(e),
        )


def run_full_sync() -> list[SyncResult]:
    logger.info("=== STARTING FULL SYNC ===")
    ensure_target_schema_exists(landing_schema())
    jobs = discover_sync_jobs()
    results: list[SyncResult] = []

    for job in jobs:
        results.append(run_job(job))

    succeeded = sum(1 for r in results if r.status == "success")
    failed = sum(1 for r in results if r.status == "failed")
    skipped = sum(1 for r in results if r.status == "skipped")

    logger.info(
        f"=== FULL SYNC COMPLETED: {succeeded} succeeded, "
        f"{failed} failed, {skipped} skipped ==="
    )
    return results
