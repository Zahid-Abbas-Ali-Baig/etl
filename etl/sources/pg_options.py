"""PostgreSQL source options parsing and validation."""

from etl.core.models import SourceConfig


def normalize_pg_source_options(options: dict, source_label: str) -> dict:
    """Validate and normalize PG-specific options (schema include/exclude lists)."""
    opts = dict(options or {})

    include = opts.get("include_schemas")
    legacy_schemas = opts.get("schemas")

    if include is not None and legacy_schemas is not None:
        if include != legacy_schemas:
            raise RuntimeError(
                f"PG_SOURCES ({source_label}): 'include_schemas' and 'schemas' "
                f"conflict — use only 'include_schemas'."
            )

    if include is None:
        include = legacy_schemas

    if include is not None:
        if not isinstance(include, list) or not include:
            raise RuntimeError(
                f"PG_SOURCES ({source_label}): 'include_schemas' must be a "
                f"non-empty JSON array of schema names, e.g. [\"public\", \"billing\"]."
            )
        if not all(isinstance(s, str) and s.strip() for s in include):
            raise RuntimeError(
                f"PG_SOURCES ({source_label}): every entry in 'include_schemas' "
                f"must be a non-empty string."
            )
        opts["include_schemas"] = [s.strip() for s in include]

    exclude = opts.get("exclude_schemas")
    if exclude is not None:
        if not isinstance(exclude, list):
            raise RuntimeError(
                f"PG_SOURCES ({source_label}): 'exclude_schemas' must be a JSON array."
            )
        opts["exclude_schemas"] = [s.strip() for s in exclude if isinstance(s, str)]

    exclude_tables = opts.get("exclude_tables")
    if exclude_tables is not None and not isinstance(exclude_tables, list):
        raise RuntimeError(
            f"PG_SOURCES ({source_label}): 'exclude_tables' must be a JSON array."
        )

    return opts


def get_include_schemas(source: SourceConfig) -> list[str] | None:
    """Schemas to read from. None means all non-system schemas."""
    include = source.options.get("include_schemas")
    if include:
        return list(include)
    # Backward compatibility
    legacy = source.options.get("schemas")
    return list(legacy) if legacy else None


def get_exclude_schemas(source: SourceConfig) -> set[str]:
    return set(source.options.get("exclude_schemas") or [])


def get_exclude_tables(source: SourceConfig) -> set[str]:
    return set(source.options.get("exclude_tables") or [])
