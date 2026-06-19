# Multi-Source ETL Pipeline

Consolidates data from multiple **MySQL** and **PostgreSQL** source databases into a single **PostgreSQL** schema. Tables and primary keys are discovered automatically at runtime — only connection details in `.env` are required.

## Overview

| Feature | Description |
|---------|-------------|
| Sources | Multiple MySQL and PostgreSQL databases via JSON arrays in env |
| Target | One PostgreSQL database + one schema (`PG_TARGET_SCHEMA`) |
| Discovery | All user tables auto-discovered; optional exclude lists |
| Sync mode | Full table extract on every run, upsert into target |
| Architecture | Adapter-based ELT pipeline (extensible to API/file sources) |
| Scheduler | None built-in — run `python run.py` on demand or use external scheduling |

```mermaid
flowchart LR
  subgraph sources [Sources]
    mysql1[MySQL crm]
    pg1[PostgreSQL payments]
  end

  subgraph pipeline [ETL Pipeline]
    discover[Discover tables]
    extract[Full extract]
    transform[Transform]
    load[Upsert load]
  end

  subgraph target [PG_TARGET_SCHEMA e.g. source]
    t1[crm_customers]
    t2[payments_public_transactions]
  end

  mysql1 --> discover
  pg1 --> discover
  discover --> extract --> transform --> load
  load --> t1
  load --> t2
```

## Architecture

### ELT stages

1. **Extract** — full `SELECT *` from each source table
2. **Transform** — MySQL types/values normalized to PostgreSQL; PG sources pass through
3. **Load** — `PostgresLoader` upserts into `PG_TARGET_SCHEMA`

### Package layout

```
ETL/
  run.py                     CLI entry point
  etl/
    config.py                Environment parsing
    connections.py           DB connection factories + target pool
    schema_init.py           Creates PG_TARGET_SCHEMA only
    core/                    Models + source registry
    sources/                 MySQL + PostgreSQL adapters, DDL
    loaders/                 PostgreSQL upsert loader
    transformers/            MySQL → PostgreSQL type mapping
    pipeline/                Job discovery + sync runner
```

### Single landing schema

All transformed tables land in **`PG_TARGET_SCHEMA`** — no per-source schemas, no `etl_metadata` schema.

Table names are prefixed by source to avoid collisions:

| Source | Landing table in `PG_TARGET_SCHEMA` |
|--------|---------------------------------------|
| MySQL `crm`, table `customers` | `crm_customers` |
| PG `payments`, schema `public`, table `transactions` | `payments_public_transactions` |

### Row-level ETL columns

Every landing table includes:

| Column | Purpose |
|--------|---------|
| `_etl_synced_at` | Last upsert timestamp |
| `_etl_batch_id` | Batch identifier |
| `_etl_source_system` | Logical source name |
| `_etl_deleted_at` | Reserved for future soft-delete support |

## Requirements

- **Python 3.10+**
- **MySQL** source server(s) with read access
- **PostgreSQL** source server(s) with read access (optional)
- **PostgreSQL** target server with read/write access

### Python dependencies

```
PyMySQL
psycopg2-binary
python-dotenv
```

## Quick start

```bash
cd ETL
python -m venv .venv
.venv\Scripts\activate          # Windows
pip install -r requirements.txt
copy .env.example .env
# Edit .env with real credentials
python run.py
```

## Configuration

### PostgreSQL target (required)

| Variable | Description |
|----------|-------------|
| `PG_TARGET_HOST` | Target host (default: `localhost`) |
| `PG_TARGET_PORT` | Target port (default: `5432`) |
| `PG_TARGET_DB` | Target database name |
| `PG_TARGET_SCHEMA` | **The only schema where all landing tables are stored** (default: `raw`) |
| `PG_TARGET_USER` | Target user (required) |
| `PG_TARGET_PASSWORD` | Target password (required) |

### MySQL sources (JSON array)

```env
MYSQL_SOURCES=[
  {"name":"crm","host":"localhost","port":3306,"database":"crm_db","user":"etl_user","password":"secret","options":{"exclude_tables":["migrations"]}}
]
```

### PostgreSQL sources (JSON array)

Use **`options.include_schemas`** to pick which source schemas to read from:

```env
PG_SOURCES=[
  {
    "name": "payments",
    "host": "localhost",
    "port": 5432,
    "database": "payments_db",
    "user": "etl_user",
    "password": "secret",
    "options": {
      "include_schemas": ["public", "billing"],
      "exclude_tables": ["schema_migrations"]
    }
  }
]
```

| `include_schemas` | Effect |
|-------------------|--------|
| `["public"]` | Only `public` schema tables |
| `["public", "billing"]` | Both schemas |
| Omitted | All non-system schemas |

### Source `options`

| Option | Applies to | Description |
|--------|------------|-------------|
| `include_schemas` | PG only | Pick which source schemas to sync |
| `exclude_tables` | MySQL, PG | Table names to skip |
| `exclude_schemas` | PG only | Skip schemas (when `include_schemas` not set) |
| `schemas` | PG only | Legacy alias for `include_schemas` |

## Usage

| Command | Behavior |
|---------|----------|
| `python run.py` | Create `PG_TARGET_SCHEMA` + full sync |
| `python run.py init` | Create `PG_TARGET_SCHEMA` only |
| `python run.py sync` | Full sync only |

### Example output

```
[OK] crm.customers: 1523 rows
[OK] payments.public.transactions: 4200 rows

Summary: 2 succeeded, 0 failed, 0 skipped
```

### Verifying success

```sql
SELECT table_schema, table_name
FROM information_schema.tables
WHERE table_schema = 'source'   -- your PG_TARGET_SCHEMA
ORDER BY table_name;
```

## How sync works

1. **Discovery** — list user tables from each source (with optional schema/table filters for PG)
2. **PK check** — tables without a primary key are skipped
3. **Target DDL** — create table in `PG_TARGET_SCHEMA` if missing; auto-add new columns on later runs
4. **Full extract** — `SELECT *` from every source table
5. **Upsert** — `INSERT ... ON CONFLICT (pk...) DO UPDATE`
6. **Isolation** — one table failure does not stop the run

## Target database layout

```
analytics_db (PG_TARGET_DB)
└── source (PG_TARGET_SCHEMA)
    ├── crm_customers
    ├── crm_orders
    └── payments_transactions
```

## Adding a new source database

1. Add a JSON entry to `MYSQL_SOURCES` or `PG_SOURCES`
2. Use a unique `name` per source
3. Run `python run.py`

## Extending the pipeline

1. Implement `BaseSourceAdapter` in `etl/sources/<type>.py`
2. Register in `etl/core/registry.py`
3. Add env parser in `etl/config.py`

## Scheduling (external)

No built-in scheduler. Use Windows Task Scheduler, cron, GitLab CI, or Airflow to run `python run.py` on a schedule.

## Troubleshooting

| Symptom | Fix |
|---------|-----|
| Missing env var | Copy `.env.example` to `.env` |
| Invalid JSON in sources | Validate JSON syntax |
| Duplicate source `name` | Use unique names across all sources |
| Table skipped, no PK | Add primary key or exclude the table |
| Connection refused | Check host, port, credentials |
| `ModuleNotFoundError: etl` | Run from project root |

## License

Internal use — add your license here.
