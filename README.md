# OpenDota Batch Data Pipeline

A production-**shaped** batch data pipeline built on OpenDota's public API. Ingests live Dota2 match and hero data, transforms it through a layered dbt model, and serves a star-schema mart designed for analytical queries - all orchestrated by Airflow and containerized with Docker Compose.

Built as a portfolio project to demonstarte core data engineering competencies: incremental loading, data modeling, orchestration, data quality and containerized infrastructure.

---

## Architecture

```{text}
OpenDota API
     │
     ▼
Python Ingestion          ← requests, psycopg2, watermark-based incremental load
     │
     ▼
PostgreSQL · raw schema   ← append-only, source of truth, never mutated
     │
     ▼
dbt · staging layer       ← 1:1 with raw, casts + cleans only, materialized as views
     │
     ▼
dbt · marts layer         ← star schema (dim_heroes, fct_matches, fct_match_heroes)
     │
     ▼
Analytical queries / BI   ← SQL, Metabase, or any Postgres-compatible tool
 
────────────────────────────────────────────────────
Airflow orchestrates the full flow via two DAGs,
both running inside Docker Compose alongside Postgres.
```

---

## Stack

| Layer | Tool | Why |
| --- | --- | --- |
| Ingestion | Python + requests | Lightweight, readable and easy to test |
| Storage | PostgreSQL16 | Strong SQL, arrays for hero team data, familiar to most teams |
| Transformation | dbt 1.9 | Industry standard, built-in testing, self-documenting |
| Orchestration | Airflow 2.9 | DAG-based scheduling, retry logic, observable |
| Containerization | Docker Compose | Reproducable local environment, mirrors production shape |

---

## Data Model

### Raw schema (source of truth)

| Table | Grain | Load Strategy |
| --- | --- | --- |
| `raw.heroes` | One row per hero | Truncate + reload daily |
| `raw.matches` | One row per match | Append-only, `ON CONFLICT DO NOTHING` |

### Staging layer (views, 1:1 with raw)

| Model | Key Transforms |
| --- | --- |
| `stg_heroes` | Deduplicate on `hero_id`, extract `primary_role` from roles array |
| `stg_matches` | Cast epoch -> timestamp, derive `match_date`, filter NULLs |
| `stg_match_heroes` | Unnest `radiant_team` and `dire_team` arrays -> one row per hero per match, derive `is_winner` |

### Marts layer (tables, analytical grain)

| Model | Grain | Notes |
| --- | --- | --- |
| `dim_heroes` | One row per hero | Type 1 SCD -> full refresh from staging |
| `fct_matches` | Once row per match | Match-level aggregates |
| `fct_match_heroes` | One row per hero per match | Primary analytical table, surrogate key via `dbt_utils.generate_surrogate_key` |

### Entity relationship

```{text}
dim_heroes ──< fct_match_heroes >── fct_matches
  hero_id         hero_id
                  match_id
                  is_winner
                  patch
                  avg_mmr
                  duration_minutes
```

---

## DAGs

### `hero_meta_dag`

- **Schedule:** daily at midnight UTC
- **Catchup:** disabled
- **Flow:** `fetch_and_load_heroes` -> `dbt_run_heroes` -> `dbt_test_heroes`
- **Strategy:** truncate + full reload. Heroes seldom change, incremental adds complexity with no real benefit

### `match_pipeline_dag`

- **Schedule:** hourly
- **Catchup:** diabled (each run fetches the 100 next matches from the watermark)
- **Flow:** `fetch_and_load_matches` -> `dbt_run_matches` -> `dbt_test_matches`
- **Strategy:** watermark-based incremental load. The `pipeline state` table tracks `last_match_id`. Each run fetches matches below the watermark and updates it to the new minimum `match_id` after laoding. Idempotent - re-running a failed DAG does not double-load data due to `ON CONFLICT DO NOTHING` on `raw.matches`.

Both DAGs run `dbt test` as the final task. A failed test fails the DAG run - data quality is a hard gate, not a desirable.

---

## Data Quality Tests

Implemented via dbt's built-in test framework in `schemas.yml`:

| Test | Model | Column |
| --- | --- | --- |
| `unique` + `not_null` | `dim_heroes` | `hero_id` |
| `accepted_values` | `dim_heroes` | `primary_attr` om `[str, agi, int, all]` |
| `unique` + `not_null | `fct_matches` | `match_id` |
| `not_null` | `fct_matches` | `duration_minutes` |
| `unique` + `not_null` | `fct_match_heroes` | `match_hero_id` |
| `not_null` | `fct_match_heroes` | `is_winner` |
| `relationships` | `fct_match_heroes` | `hero_id` -> `dim_heroes.hero_id` |
| `accepted_values` | `fct_match_heroes` | `is_winner` in `[true, false]` |

During development, these tests caught two real data quality issues in the OpenDota API response:
    1. hero_id `0` used as a placeholder in incomplete team arrays
    2. a fourth `primary_attr` value (`all`) introduced for universal attribute heroes - both handled at staging layer.

---

## Analytical Queries

Sample queries against the mart layer. Run these directly in any Postgres client connected to `localhost:5433`.

**Hero winrate by patch (minimum 20 games)**

```{sql}
SELECT
    patch,
    hero_name,
    COUNT(*) AS appearances,
    ROUND(AVG(is_winner::int) * 100, 1) AS winrate_pct
FROM public_marts.fct_match_heroes
GROUP BY patch, hero_name
    HAVING COUNT(*) >= 20
ORDER BY patch DESC, winrate_pct DESC;
```

**Heroes with highest winrate in short games (< 30 minutes)**

```{sql}
SELECT
    hero_name,
    primary_role,
    COUNT(*) AS appearances,
    ROUND(AVG(is_winner::int) * 100, 1) AS winrate_pct
FROM public_marts.fct_match_heroes
WHERE duration_minutes < 30
GROUP BY hero_name, primary_role
    HAVING COUNT(*) >= 15
ORDER BY winrate_pct DESC
LIMIT 15;
```

**Average match duration per game mode**

```{sql}
SELECT
    game_mode,
    COUNT(*) AS total_matches,
    ROUND(AVG(duration_minutes), 1) AS avg_duration_minutes
    ROUND(AVG(avg_mmr)) AS avg_mmr
FROM public_marts.fct_matches
WHERE avg_mmr IS NOT NULL
GROUP BY game_mode
ORDER BY total_matches DESC;
```

**Most contested heroes (pick rate)**

```{sql}
SELECT
    hero_name,
    primary_attr,
    primary_role,
    COUNT(*) AS total_picks,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER(), 2) AS pick_rate_pct,
    ROUND(AVG(is_winner::int) * 100, 1) AS winrate_pct
FROM public_marts.fct_match_heroes
GROUP BY hero_name, primary_attr, primary_role
ORDER BY total_picks DESC
LIMIT 20;
```

---

## Local Setup

### Prerequisites

- Docker Desktop (4 CPU, 6GB RAM minimum)
- Python 3.13+
- uv (`pip install uv`)
- Git

## 1. Clone and configure

```{bash}
git clone 
cd opendota-pipeline
cp .env.example .env # edit creds as needed
```

## 2. Start infrastructure

```{bash}
docker compose up -d postgres
sleep 10
docker compose run --rm ariflow-init
docker compose up -d
```

## 3. Install local dependencies

```{bash}
uv sync
```

## 4. Run ingestion manually (optional)

```{bash}
uv run -m ingestion.fetch_heroes
uv run -m ingestion.fetch_matches
```

## 5. Run dbt locally

```{bash}
cd dbt
uv run dbt deps --profiles-dir .
uv run dbt run --profiles-dir . --target local
uv run dbt test --profiles-dir . --target local
```

## 6. Trigger DAGs

```{bash}
docker exec -it airflow_scheduler airflow dags trigger hero_meta_dag
docker exec -it airflow_scheduler airflow dags trigger match_pipeline_dag
```

---

## Project Structure

```{text}
opendota-pipeline/
├── docker-compose.yml          # Full stack: Postgres + Airflow
├── Dockerfile.airflow          # Custom Airflow image with dbt
├── .env                        # Local credentials (not committed)
├── requirements.txt
│
├── sql/
│   └── init.sql                # Schema creation + pipeline_state table
│
├── ingestion/
│   ├── utils.py                # DB connection + watermark helpers
│   ├── fetch_heroes.py         # Hero ingestion script
│   └── fetch_matches.py        # Match ingestion script
│
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml            # dev (Docker) + local targets
│   ├── packages.yml
│   └── models/
│       ├── staging/
│       │   ├── sources.yml
│       │   ├── stg_heroes.sql
│       │   ├── stg_matches.sql
│       │   └── stg_match_heroes.sql
│       └── marts/
│           ├── schema.yml      # All data quality tests live here
│           ├── dim_heroes.sql
│           ├── fct_matches.sql
│           └── fct_match_heroes.sql
│
├── airflow/
│   └── dags/
│       ├── hero_meta_dag.py
│       └── match_pipeline_dag.py
│
└── queries/
    └── analytical_queries.sql  # Sample mart queries
```

## Design Decisions

See [DESIGN.md](./DESIGN.md) for a full write-up of key design decisions, tradeoffs made and what would change at scale.

---

## What I'd Do Differently at Scale

- **Storage:** Migrate from PostgreSQL to a columnar warehouse (BigQuery, RedShift, ClickHouse, SnowFlake, etc.). The current star-schema translates directly - no data model changes required, just a dbt profile swap and adapter install.
- **Compute:** Replace Python ingestion scripts with PySpark for match data once volume exceeds single-machine memory. The current design deliberately avoids PySpark - at hundreds of thousands of matches, pandas or a chunked psycopg2 inserts faster and simpler.
- **Partitioning:** Partition `fct_match_heroes` by `match_date` in the warehouse. Range scans on patch and date are the primary query pattern; without partitioning, full table scans become expensive past ~100M rows.
- **Orchestration:** Move from LocalOperator to CeleryExecutor or KubernetesExecutor for parallel task execution and fault isolation. The DAG structure need not change.
- **Streaming:** Add a Kafka layer upstream of the batch pipeline for real-time match event capture, feeding both a streaming mart (Redis or DynamoDB or Firestore or Bigtable) and the existing batch mart via a Flink or Spark Streaming job.
