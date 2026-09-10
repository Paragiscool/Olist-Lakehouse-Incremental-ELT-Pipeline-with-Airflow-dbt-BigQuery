# Research & Design Rationale — Olist Lakehouse

Consolidated research behind the tool choices and design decisions in this project,
current as of September 2026.

## Orchestration: Apache Airflow 3.x
Airflow is currently on the 3.x line (3.3.1, released Aug 2026) — a major architectural
shift from 2.x:
- DAG authoring now imports from `airflow.sdk` (`from airflow.sdk import dag, task`)
  rather than `from airflow import DAG` — a lot of tutorials still show the old pattern
- Tasks no longer have direct database access; execution goes through a hardened Task
  Execution API for isolation and security
- DAG runs are now versioned against the DAG's code state, and backfills are a
  first-class, scheduler-managed feature rather than a manual patch job
- Asset partitioning (introduced 3.2+) allows triggering downstream DAGs on specific
  partitions rather than an entire dataset update

Practical implication for this project: author the DAG with the `airflow.sdk` namespace
from day one, and install via Airflow's official constraints file (its dependency tree is
large enough that a naive `pip install apache-airflow` without constraints is a known
source of broken installs):
```
pip install "apache-airflow==3.3.1" --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.3.1/constraints-3.12.txt"
```

## Transformation & testing: dbt
dbt-core is at 1.12.3 (Aug 2026). Key reason for using `dbt snapshot` instead of
hand-rolled MERGE logic for SCD Type 2: it's purpose-built for exactly this — point it at
a source, declare which columns define a "change," and it maintains `valid_from`/
`valid_to` versioning automatically, audit trail included. dbt is also warehouse-agnostic:
swapping `dbt-bigquery` for `dbt-snowflake` later (e.g. for an employer on that stack) is
an adapter change, not a rewrite.

## Warehouse: BigQuery vs. Snowflake
Chose BigQuery specifically because of the project's timeline:
- BigQuery's Sandbox/free tier (10GB storage, 1TB query processing/month) has no expiry
  as long as usage stays under those caps — genuinely usable indefinitely for a
  portfolio project
- Snowflake's free trial is $400 of credit over 30 days — time-boxed, and a two-week
  build plus buffer risks running past it
- Caveat: BigQuery's pure no-billing Sandbox mode disables DML statements (including the
  `MERGE` that `dbt snapshot` needs) and streaming inserts. Linking a billing account
  removes this restriction while usage stays free under the same caps — set a small
  budget alert (e.g. $1) as a tripwire against surprises

## Source data: Olist Brazilian E-Commerce Dataset
- Source: kaggle.com/datasets/olistbr/brazilian-ecommerce
- Roughly 100,000 orders placed 2016-2018 across multiple Brazilian marketplaces
- Multi-table relational structure: orders, order_items, customers, sellers, products,
  payments, reviews, geolocation — real fact/dimension separation, which is exactly what
  a warehouse-modeling project needs
- It's a static, one-time Kaggle export with no built-in historical versions of dimension
  attributes — hence the need to simulate incremental "Day N" drops with a few
  deliberately mutated dimension rows, so SCD Type 2 has real deltas to capture

## Sources
- https://airflow.apache.org/blog/airflow-three-point-oh-is-here/
- https://airflow.apache.org/docs/apache-airflow/3.0.1/release_notes.html
- https://pypi.org/project/apache-airflow/
- https://pypi.org/project/dbt-core/
- https://docs.cloud.google.com/bigquery/docs/sandbox
- https://estuary.dev/blog/bigquery-sandbox/
- https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce
