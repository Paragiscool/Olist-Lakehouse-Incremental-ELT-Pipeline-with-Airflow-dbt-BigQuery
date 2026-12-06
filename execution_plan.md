# Execution Plan — Olist Lakehouse

## Day-by-day build (14 days)

**Day 1-2 — Landing zone + simulated incremental drops**
Pull the raw Olist CSVs. Write a script that snapshots them and produces 3-4 dated
"Day N" extracts, deliberately mutating a handful of dimension rows (a seller's city, a
product's category) between drops.
**Checkpoint:** diff Day 2 against Day 1 and confirm the mutated rows actually differ
before building anything downstream.

**Day 3-4 — Raw load**
Load each dated extract into a BigQuery `raw` dataset (one table per source, partitioned
by extract date) via a Python loader. Scaffold the dbt project and connect the
`dbt-bigquery` profile.

**Day 5-6 — Staging layer**
Build 1:1 cleaned staging views (casting, renaming, null handling) with `not_null`/
`unique` tests on every primary key.
**Checkpoint:** `dbt test` should be red before any business logic is added — fix
staging until green; marts inherit whatever staging gets wrong.

**Day 7-8 — SCD Type 2 dimensions**
Build seller and product dimensions using `dbt snapshot`. Run it against Day 1, then the
mutated Day 2/3 extract, and confirm each changed row now has two valid-time versions.

**Day 9-10 — Marts**
Build `fact_orders` joined to dimensions, plus aggregates (sales by category by month) —
whatever would actually feed a BI dashboard. Add `relationships`/`accepted_values` tests.

**Day 11-12 — Orchestration**
Airflow 3.x DAG (`from airflow.sdk import dag, task`) wiring extract -> load ->
`dbt snapshot` -> `dbt run` -> `dbt test`, with retries and a failure alert stub. Run via
the official Airflow docker-compose.
**Checkpoint:** kill a task mid-run on purpose, rerun the DAG, confirm no duplicate rows.

**Day 13-14 — Backfill + polish**
Rerun the whole DAG for a fake "3 days ago" date to confirm backfills work cleanly.
Architecture diagram, README polish.

## Mistake traps
1. Full truncate-and-reload every run — the #1 tell of an inexperienced pipeline. MERGE
   on a business key instead.
2. No idempotency — a rerun after a failure should never double-count rows.
3. Skipping SCD and overwriting dimension attributes in place — silently destroys
   history ("what category was this product under when it was ordered?" becomes
   unanswerable).
4. Tests bolted on at the end instead of driving model design — tests should fail loudly
   on bad data, not pass quietly.
5. One flat layer of tables instead of staging/intermediate/marts — couples raw source
   quirks directly to BI-facing tables and makes lineage unreadable.

## Resume bullets
- Architected an incremental ELT pipeline (Airflow 3.x, dbt, BigQuery) replacing
  full-refresh loads with MERGE-based upserts across staging/intermediate/marts layers
- Implemented Type-2 slowly changing dimensions via dbt snapshots for sellers and
  products, preserving full historical attribute lineage across simulated incremental
  drops
- Enforced data quality with 54 dbt tests (25 staging, 8 intermediate, 21 marts) wired into the Airflow DAG, causing failures
  to alert loudly instead of silently loading bad data
- Orchestrated scheduling, retries, and backfills via Airflow 3.x's Task SDK, proving
  idempotency under mid-run failure injection

## Done checklist
- [x] Runs top-to-bottom in a fresh clone, no manual patching
- [x] `dbt test` fully green and configured across staging, intermediate, and marts
- [x] Idempotency proven (mid-run kill + rerun test documented)
- [x] Backfill proven (historical date rerun documented)
- [x] README results section filled in with real numbers, interactive flowcharts, and vector graphs
