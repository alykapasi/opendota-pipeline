# Design Decisions

This document explains the key architectural and implementation choices made in this pipeline, the tradeoffs considered, and what would change at scale. It is written for a technical reader.

---

## Why PostgreSQL instead of a cloud data warehouse?

The pipeline is designed to run locally without cloud credentials or billing accounts. PostgreSQL was chosen because it supports all features needed to demonstrate design patterns that matter:

- Array types for `radiant_team` and `dire_team` columns, enabling the `unnest()` pattern in `stg_match_heroes`\
- Window functions for deduplication in `stg_heroes`
- Full ACID transaction for safe watermarking updates
- Native support for `ON CONFLICT DO NOTHING` for idempotent inserts

The dbt models are warehouse-agnostic. Migrating to BigQuery or Snowflake rquires on a profile change and adapter installation - no SQL changes needed.

At scale (> 100M rows), the primary limitations of PostgreSQL would be: lack of columnar storage (full table scans become expensive on wide fact tables), single-node compute, and the absence of clustering/partitioning on query dimensions like `match_date` and `patch`. A columnar warehouse solves all three.

---

## Why incremental loading for matches but full refresh for heroes?

**Matches** are append-only by nature — a historical match never changes. The watermark pattern (tracking `last_match_id`) lets each pipeline run fetch only new matches, keeping run time constant regardless of total dataset size. The watermark is stored in a `pipeline_state` table rather than Airflow's XCom to survive scheduler restarts and DAG re-runs without state loss.

The `ON CONFLICT DO NOTHING` clause on `raw.matches` makes each load idempotent. If a DAG run fails after loading but before updating the watermark, the next run will attempt to re-insert the same matches — and they will be silently skipped. No duplicates, no manual intervention.

**Heroes** change infrequently (typically on major patches, roughly every two months). The dataset is small (~130 rows). A truncate + full reload is simpler, faster, and eliminates the need to handle schema evolution in the raw table. The cost of loading 130 rows daily is negligible.

---

## Why dbt tests run inside the DAG rather than a separate pipeline step?

Data quality is a hard gate, not a monitoring afterthought. By placing `dbt test` as the final task in each DAG run, a test failure causes the entire DAG run to fail with a non-zero exit code. This means:

- Failed data never silently flows into the mart
- The Airflow UI surfaces the failure immediately with task-level logs
- Retry logic applies to the test task just as it does to ingestion tasks
- The pipeline operator is alerted before downstream consumers see bad data

The alternative — running tests as a separate scheduled job — creates a window where bad data is live in the mart between the pipeline run and the test run. In a production environment, that window is unacceptable for SLA-sensitive consumers.

---

## Why not use the dbt Airflow provider?

The official `apache-airflow-providers-dbt-cloud` provider adds significant complexity: it requires a dbt Cloud account, API key management, and a separate dbt project setup. The `BashOperator` approach used here runs dbt directly inside the Airflow container, keeping the stack self-contained and locally reproducible.

In a production environment with a dbt Cloud account, switching to the provider would add: run status polling, artifact downloading, and native integration with Airflow's connection management. The DAG structure would remain the same — only the operator type changes.

---

## Why surrogate keys on `fct_match_heroes`?

The natural key for a row in `fct_match_heroes` is `(match_id, hero_id, team)`. Surrogate keys are generated via `dbt_utils.generate_surrogate_key` for two reasons:

**Referential integrity:** A single surrogate key column makes the `unique` and `not_null` dbt tests cleaner and more explicit than testing a composite key.

**Downstream joins:** If a downstream BI tool or ML feature store joins to this table, a single integer key is more efficient than a three-column composite join.

The surrogate key is deterministic (MD5 hash of the component columns), so re-running the pipeline produces identical keys for identical rows. This is important for incremental models and for joining to historical snapshots.

---

## Why filter `hero_id = 0` in the staging layer rather than raw layer?

The raw schema is deliberately immutable — it is an exact representation of what the API returned. Filtering in the raw layer would destroy the ability to audit what the source actually sent. If the API's behavior changes (e.g., it stops sending `0` as a placeholder), the raw data captures that change and the staging layer can be updated without re-ingesting.

This also demonstrates the layered transformation principle: raw is the source of truth, staging is where source-system quirks are handled, and marts contain only clean, business-ready data.

---

## Why LocalExecutor instead of CeleryExecutor?

LocalExecutor runs tasks as subprocesses on the scheduler node. This is appropriate for a single-machine local setup with two lightweight DAGs. The tradeoffs:

| | LocalExecutor | CeleryExecutor |
| --- | --- | --- |
| Infrastructure | Single container | Scheduler + workers + Redis/RabbitMQ |
| Parallelism | Limited by scheduler CPU | Horizontal — add worker containers |
| Fault isolation | Task failure can affect scheduler | Workers are isolated |
| Setup complexity | Minimal | Significant |

For this project, the additional infrastructure of Celery adds no value — the two DAGs are short-running and not CPU-intensive. The Docker Compose file is structured so that switching to CeleryExecutor later requires only adding a worker service and changing the `AIRFLOW__CORE__EXECUTOR` environment variable.

---

## What the data model does not capture (and why)

**Individual player accounts:** The `publicMatches` endpoint returns hero picks per team as arrays, not individual player-level stats (kills, deaths, assists, GPM). Player-level data requires the `matches/{match_id}` endpoint — one API call per match. At 100 matches per pipeline run, that is 100 additional API calls per hour, which would trigger rate limiting on the free tier. The current design deliberately uses only the `publicMatches` endpoint to stay within limits. Adding player-level stats is a natural next step and would require a new `raw.match_player_stats` table and corresponding staging + mart models.

**MMR brackets:** `avg_mmr` is present in the raw data but not used as a dimension in the current mart. Hero winrates vary significantly by skill bracket — a hero that dominates at low MMR may be mediocre at high MMR. Adding an `mmr_bracket` derived column (Herald/Guardian/Crusader/Archon/Legend/Ancient/Divine/Immortal) to `stg_matches` would enable bracket-stratified analysis without any ingestion changes.
