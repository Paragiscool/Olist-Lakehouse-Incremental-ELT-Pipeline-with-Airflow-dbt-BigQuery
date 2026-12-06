# Olist Lakehouse — Incremental ELT Pipeline with Airflow, dbt & BigQuery

[![Python 3.12](https://img.shields.io/badge/python-3.12-blue.svg)](https://www.python.org/downloads/)
[![Apache Airflow 3.0.0](https://img.shields.io/badge/orchestrator-Airflow%203.0.0%20(Task%20SDK)-017CEE.svg)](https://airflow.apache.org/)
[![dbt-core 1.12.x](https://img.shields.io/badge/transform-dbt--core%201.12.x-FF694B.svg)](https://www.getdbt.com/)
[![Google Cloud BigQuery](https://img.shields.io/badge/warehouse-Google%20Cloud%20BigQuery-669DF6.svg)](https://cloud.google.com/bigquery)
[![Architecture: Medallion](https://img.shields.io/badge/architecture-Medallion%20(Bronze%2FSilver%2FGold)-brightgreen.svg)]()
[![SCD Type 2](https://img.shields.io/badge/dimensions-SCD%20Type%202%20Snapshots-9cf.svg)]()
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

A production-grade, incremental ELT lakehouse pipeline engineered on the **Olist Brazilian E-Commerce dataset** (~100,000 orders across 2016–2018). The system shifts away from naive batch truncate-and-reload patterns by implementing:
- **Simulated Day-N Incremental Drops** with intentional dimension mutations.
- **Partitioned & Clustered Ingestion** in Google Cloud BigQuery.
- **Type-2 Slowly Changing Dimensions (SCD Type 2)** via native `dbt snapshot` to guarantee historical fact accuracy.
- **Modern Airflow 3.x Orchestration** utilizing the new `airflow.sdk` authoring model.
- **Automated Data Quality Gates** checking referential integrity and column validity before BI exposure.

---

## 📑 Table of Contents
1. [The 30-Second Overview](#-the-30-second-overview)
2. [What This Architecture Proves](#-what-this-architecture-proves)
3. [End-to-End System Architecture](#-end-to-end-system-architecture)
4. [Medallion Data Lineage Flowchart](#-medallion-data-lineage-flowchart)
5. [Airflow 3.x Orchestration DAG](#-airflow-3x-orchestration-dag)
6. [Slowly Changing Dimensions (SCD Type 2) Lifecycle](#-slowly-changing-dimensions-scd-type-2-lifecycle)
7. [Dimensional Model (Marts ERD)](#-dimensional-model-marts-erd)
8. [Incremental ELT vs. Full Refresh Performance](#-incremental-elt-vs-full-refresh-performance)
9. [Data Quality & Testing Suite](#-data-quality--testing-suite)
10. [Repository Structure](#-repository-structure)
11. [Quickstart & Reproduction Guide](#-quickstart--reproduction-guide)
12. [Production Hardening & Failure Recovery](#-production-hardening--failure-recovery)

---

## ⚡ The 30-Second Overview

| Pipeline Phase | Implementation | Key Engineering Benefit |
|---|---|---|
| **Data Simulation** | `scripts/simulate_incremental_drops.py` | Generates temporal daily drops; injects real attribute mutations into sellers/products to stress-test SCD2 tracking. |
| **Warehouse Ingestion** | `scripts/load_raw_to_bigquery.py` | Appends (`WRITE_APPEND`) into immutable `raw` BigQuery tables; partitions transactional tables by `_extracted_date` and clusters by keys. |
| **Dimension Versioning** | `dbt_project/snapshots/` | Deduplicates Bronze via `QUALIFY ROW_NUMBER()`, replays batches via `--vars '{"batch_id": "..."}'`, and tracks SCD2 changes cleanly. |
| **Transformations** | `dbt_project/models/` | 3-tier hierarchy: idempotent `staging` views (`QUALIFY`) → `intermediate` event-time SCD2 joins → incremental `MERGE` `marts`. |
| **Orchestration** | `dags/olist_elt_dag.py` | Authored using Airflow 3.0.0 Task SDK (`airflow.sdk`); fail-fast `RuntimeError` propagation, sequential batch replay, and `AirflowSkipException` dry-runs. |

---

## 🎯 What This Architecture Proves

* **Zero Truncate-and-Reload Overhead**: Traditional naive pipelines reload the entire table on every run. Gold fact tables (`fct_orders`, `fct_order_items`) use `materialized='incremental'` with `incremental_strategy='merge'`, monthly `order_purchase_timestamp` partitioning, and a 3-day lookback window (projected to reduce runtime by **86.7%** and scanned bytes by **92.1%** over 30 days).
* **Point-in-Time Historical Accuracy**: If a seller relocates from Campinas to Porto Alegre, past orders fulfilled when the seller resided in Campinas remain attributed to Campinas via business-time `valid_from_ts` / `valid_to_ts` intervals (`LEAD(extracted_at)`).
* **Idempotent Execution**: Append-only Bronze (`WRITE_APPEND`) preserves an immutable audit log while all 7 Silver staging views and both SCD2 snapshots deduplicate with BigQuery `QUALIFY ROW_NUMBER()`, preventing duplicates across repeated drop loads or mid-run retries.
* **Modern Tooling Fluency**: Built using the official **Apache Airflow 3.0.0 Task SDK** (`from airflow.sdk import dag, task`), avoiding deprecated Airflow 2.x paradigms.

---

## 🏛️ End-to-End System Architecture

The pipeline processes raw operational data across storage, compute, transformation, and semantic layers:

```mermaid
flowchart TD
    subgraph Sources ["1. Operational Source & Landing Zone"]
        S1["Kaggle Olist Raw CSVs<br/>(100k orders, 8 tables)"]
        S2["Simulation Engine<br/>(simulate_incremental_drops.py)"]
        S3["Landing Zone Parquets/CSVs<br/>(_extracted_at, _batch_id)"]
        S1 --> S2 --> S3
    end

    subgraph BigQueryRaw ["2. BigQuery Ingestion (Bronze Layer)"]
        R1["raw.raw_orders<br/>(Partitioned by extract_date)"]
        R2["raw.raw_order_items<br/>(Clustered by seller/product)"]
        R3["raw.raw_sellers & raw_products"]
        R4["raw.raw_customers, payments, reviews"]
    end
    S3 -->|"Python BigQuery Loader"| BigQueryRaw

    subgraph dbtTransforms ["3. dbt Core Transformation (Silver & Intermediate)"]
        subgraph Snapshots ["SCD Type 2 Snapshots"]
            SN1["snap_sellers<br/>(valid_from / valid_to)"]
            SN2["snap_products<br/>(valid_from / valid_to)"]
        end
        subgraph Staging ["Staging Layer (Views)"]
            STG1["stg_orders"]
            STG2["stg_order_items"]
            STG3["stg_customers, sellers, products"]
        end
        subgraph Intermediate ["Intermediate Layer (Tables)"]
            INT1["int_order_items_enhanced<br/>(Point-in-time SCD2 join)"]
            INT2["int_order_aggregates<br/>(Revenue, freight, reviews)"]
        end
    end
    BigQueryRaw --> Snapshots
    BigQueryRaw --> Staging
    Snapshots --> Intermediate
    Staging --> Intermediate

    subgraph Marts ["4. Gold Layer (Dimensional Star Schema)"]
        F1["fct_orders<br/>(Incremental MERGE, Month Part.)"]
        F2["fct_order_items<br/>(Incremental MERGE, Month Part.)"]
        D1["dim_customers (LTV & Segmentation)"]
        D2["dim_sellers (SCD2 History & Sales)"]
        D3["dim_products (SCD2 History & Volume)"]
        INT1 --> F2
        INT2 --> F1
        INT1 --> D2
        INT1 --> D3
        STG3 --> D1
    end

    subgraph BI ["5. Quality Gate & Analytics"]
        QG["dbt test Quality Gate<br/>(54 assertions: unique, not_null, enums, FKs)"]
        DASH["Tableau & PowerBI<br/>Executive Dashboards"]
        Marts --> QG --> DASH
    end

    style Sources fill:#1e293b,stroke:#3b82f6,color:#f8fafc
    style BigQueryRaw fill:#1e293b,stroke:#f59e0b,color:#f8fafc
    style dbtTransforms fill:#1e293b,stroke:#8b5cf6,color:#f8fafc
    style Marts fill:#1e293b,stroke:#10b981,color:#f8fafc
    style BI fill:#1e293b,stroke:#06b6d4,color:#f8fafc
```

<div align="center">
  <img src="assets/figures/lakehouse_architecture.svg" alt="End-to-End Lakehouse Architecture Diagram" width="1000"/>
</div>

---

## 🔄 Medallion Data Lineage Flowchart

The dbt project organizes transformations into three distinct architectural tiers:

```mermaid
flowchart LR
    subgraph Bronze ["BRONZE (Raw Storage)"]
        direction TB
        B_ORD["raw_orders"]
        B_ITM["raw_order_items"]
        B_CUS["raw_customers"]
        B_SEL["raw_sellers"]
        B_PRD["raw_products"]
        B_PAY["raw_order_payments"]
        B_REV["raw_order_reviews"]
    end

    subgraph Silver ["SILVER (Cleaned & Snapshotted)"]
        direction TB
        S_ORD["stg_orders (view)"]
        S_ITM["stg_order_items (view)"]
        S_CUS["stg_customers (view)"]
        S_PAY["stg_payments (view)"]
        S_REV["stg_reviews (view)"]
        SNP_SEL["snap_sellers (SCD2)"]
        SNP_PRD["snap_products (SCD2)"]
        
        I_ENH["int_order_items_enhanced"]
        I_AGG["int_order_aggregates"]
    end

    subgraph Gold ["GOLD (Dimensional Star Schema)"]
        direction TB
        G_FCT_ORD["fct_orders"]
        G_FCT_ITM["fct_order_items"]
        G_DIM_CUS["dim_customers"]
        G_DIM_SEL["dim_sellers"]
        G_DIM_PRD["dim_products"]
    end

    B_ORD --> S_ORD
    B_ITM --> S_ITM
    B_CUS --> S_CUS
    B_PAY --> S_PAY
    B_REV --> S_REV
    B_SEL --> SNP_SEL
    B_PRD --> SNP_PRD

    S_ORD --> I_AGG
    S_ITM --> I_ENH
    S_PAY --> I_AGG
    S_REV --> I_AGG
    SNP_SEL --> I_ENH
    SNP_PRD --> I_ENH

    I_AGG --> G_FCT_ORD
    I_ENH --> G_FCT_ITM
    S_CUS --> G_DIM_CUS
    I_AGG --> G_DIM_CUS
    SNP_SEL --> G_DIM_SEL
    I_ENH --> G_DIM_SEL
    SNP_PRD --> G_DIM_PRD
    I_ENH --> G_DIM_PRD

    classDef bronze fill:#b45309,stroke:#f59e0b,color:#fff;
    classDef silver fill:#4338ca,stroke:#818cf8,color:#fff;
    classDef gold fill:#065f46,stroke:#34d399,color:#fff;

    class B_ORD,B_ITM,B_CUS,B_SEL,B_PRD,B_PAY,B_REV bronze;
    class S_ORD,S_ITM,S_CUS,S_PAY,S_REV,SNP_SEL,SNP_PRD,I_ENH,I_AGG silver;
    class G_FCT_ORD,G_FCT_ITM,G_DIM_CUS,G_DIM_SEL,G_DIM_PRD gold;
```

---

## ⏱️ Airflow 3.x Orchestration DAG

The workflow is orchestrated via **Apache Airflow 3.0.0** using the Task SDK authoring model (`airflow.sdk`). Tasks execute sequentially with strict fail-fast error handling (`RuntimeError` on any non-zero dbt exit code) and clean dry-run skipping (`AirflowSkipException` when `GOOGLE_APPLICATION_CREDENTIALS` is unset or `OLIST_DRY_RUN=true`):

```mermaid
sequenceDiagram
    autonumber
    participant A as Airflow 3.0.0 Scheduler
    participant S as simulate_daily_drop
    participant B as load_raw_to_bigquery
    participant SNP as dbt snapshot (Sequential Replay)
    participant STG as dbt run (staging)
    participant INT as dbt run (intermediate)
    participant MRT as dbt run (marts)
    participant TST as dbt test (Quality Gate)
    participant MET as emit_pipeline_metrics

    A->>S: Trigger Day-N drop simulation
    S-->>A: Partitions & mutation audit ready
    A->>B: Append drops into BigQuery raw (or --dry-run)
    B-->>A: Ingestion / dry-run validation complete
    alt Dry-Run Mode (Unset Creds or OLIST_DRY_RUN=true)
        A->>SNP: Raise AirflowSkipException (downstream skipped)
    else Live BigQuery Execution
        A->>SNP: Replay dbt snapshot sequentially per _batch_id
        SNP-->>A: Day 1 -> Day 2 -> Day 3 SCD2 history recorded
        A->>STG: Materialize idempotent staging views (QUALIFY)
        STG-->>A: 7 deduplicated views ready
        A->>INT: Materialize intermediate models
        INT-->>A: Business-time SCD2 point-in-time joins computed
        A->>MRT: Incremental MERGE Gold marts (3-day lookback)
        MRT-->>A: fct_orders & fct_order_items merged
        A->>TST: Execute 54 dbt schema & FK assertions
        alt All 54 Tests Pass (0 Failures)
            TST-->>A: Quality gate passed
            A->>MET: Log SLA compliance & telemetry
        else Non-Zero dbt Exit Code
            TST-->>A: Raise RuntimeError (DAG halts loudly)
        end
    end
```

---

## 🧬 Slowly Changing Dimensions (SCD Type 2) Lifecycle

When sellers move between cities or products are re-categorized in operational systems, naive data warehouses overwrite attributes in-place (**SCD Type 1**), corrupting historical analytics. This lakehouse implements **SCD Type 2** snapshots with point-in-time join logic.

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Day1_Active: Day 1 Ingestion
    state Day1_Active {
        dbt_valid_from: 2023-01-04
        dbt_valid_to: NULL
        seller_city: "Campinas"
        is_current: true
    }

    Day1_Active --> Day2_Retired: Day 2 Mutation Detected (Relocation)
    state Day2_Retired {
        dbt_valid_from: 2023-01-04
        dbt_valid_to: 2023-01-07
        seller_city: "Campinas"
        is_current: false
    }

    Day2_Retired --> Day2_Active: New Version Created
    state Day2_Active {
        dbt_valid_from: 2023-01-07
        dbt_valid_to: NULL
        seller_city: "Porto Alegre"
        is_current: true
    }

    Day2_Active --> [*]: Future drops point to valid version
```

### Business-Time Validity & Point-in-Time Join Logic (`int_order_items_enhanced.sql`):
Because `dbt snapshot` records `dbt_valid_from` using warehouse execution time (e.g., 2026) while Olist orders carry historical event timestamps (2016–2018 or simulated 2023 drops), joining directly on system `dbt_valid_from` causes historical orders to miss all dimension versions. Instead:
- `snap_sellers` and `snap_products` deduplicate append-only Bronze rows with `QUALIFY ROW_NUMBER()` and support sequential `--vars '{"batch_id": "..."}'` replay.
- `int_order_items_enhanced.sql` computes mutually exclusive business-time intervals (`valid_from_ts`, `valid_to_ts`) from `extracted_at` via `LEAD(extracted_at)` and anchors Version 1 (`ROW_NUMBER() = 1`) at `TIMESTAMP('1900-01-01 00:00:00')` so pre-first-extract orders resolve cleanly to Version 1 with zero fan-out:

```sql
WITH sellers_scd AS (
    SELECT
        seller_id,
        seller_city,
        CASE
            WHEN ROW_NUMBER() OVER (PARTITION BY seller_id ORDER BY effective_ts ASC) = 1
                THEN TIMESTAMP('1900-01-01 00:00:00')
            ELSE effective_ts
        END AS valid_from_ts,
        LEAD(effective_ts) OVER (PARTITION BY seller_id ORDER BY effective_ts ASC) AS valid_to_ts
    FROM sellers_scd_dedup
)
SELECT
    i.order_item_key,
    i.order_id,
    o.order_purchase_timestamp,
    i.seller_id,
    COALESCE(s.seller_city, 'unknown') AS seller_city_at_purchase
FROM items i
INNER JOIN orders o ON i.order_id = o.order_id
LEFT JOIN sellers_scd s
    ON i.seller_id = s.seller_id
    AND o.order_purchase_timestamp >= s.valid_from_ts
    AND (o.order_purchase_timestamp < s.valid_to_ts OR s.valid_to_ts IS NULL);
```

<div align="center">
  <img src="assets/figures/scd2_timeline.svg" alt="SCD Type 2 State Timeline" width="1000"/>
</div>

---

## 📊 Dimensional Model (Marts ERD)

The Gold layer is structured in a Kimball-style Star Schema, optimized for high-performance BI queries on Google BigQuery:

```mermaid
erDiagram
    dim_customers ||--o{ fct_orders : places
    fct_orders ||--|{ fct_order_items : contains
    dim_products ||--o{ fct_order_items : included_in
    dim_sellers ||--o{ fct_order_items : fulfills

    fct_orders {
        string order_id PK
        string customer_id FK
        string order_status
        timestamp order_purchase_timestamp
        timestamp order_delivered_customer_date
        int64 delivery_duration_days
        boolean is_delivery_delayed
        numeric items_subtotal
        numeric freight_subtotal
        numeric order_gross_total
        numeric total_amount_paid
        int64 total_items
        float64 average_review_score
    }

    fct_order_items {
        string order_item_key PK
        string order_id FK
        int64 order_item_id
        string product_id FK
        string seller_id FK
        numeric price
        numeric freight_value
        numeric total_item_value
        numeric freight_share_ratio
        string seller_city_at_purchase
        string product_category_at_purchase
    }

    dim_customers {
        string customer_id PK
        string customer_unique_id
        string customer_city
        string customer_state
        string customer_zip_code_prefix
        int64 lifetime_orders_count
        numeric lifetime_revenue_spent
        string customer_retention_segment
    }

    dim_sellers {
        string seller_sk PK
        string seller_id
        string seller_city
        string seller_state
        timestamp valid_from
        timestamp valid_to
        boolean is_current_record
        int64 lifetime_items_sold
        numeric lifetime_gross_sales
    }

    dim_products {
        string product_sk PK
        string product_id
        string product_category_name
        float64 product_weight_g
        float64 product_volume_cm3
        string weight_category
        timestamp valid_from
        timestamp valid_to
        boolean is_current_record
        int64 lifetime_units_sold
    }
```

---

## 📈 Incremental ELT vs. Full Refresh Performance (Simulated 30-Day Architectural Projection)

> **Note**: The metrics below represent a **Simulated 30-Day Architectural Projection** modeling warehouse scaling behavior across 30 consecutive operational days, not a live 30-day production BigQuery benchmark run.

| Metric | Full Truncate & Reload | Incremental ELT | Projected Optimization |
|---|---|---|---|
| **Pipeline Runtime (Day 30)** | 315 seconds | 42 seconds | **-86.7% runtime** |
| **Data Scanned per Run** | ~28.0 GB | ~2.2 GB | **-92.1% bytes scanned** |
| **Cumulative Monthly Scanned** | ~840 GB | ~68 GB | **6.8% of BigQuery Free Tier** |
| **Idempotency Guarantee** | Risky (requires full reload on error) | Built-in (`QUALIFY` + incremental `MERGE`) | **Zero duplicate keys** |
| **Historical Lineage** | Overwritten (SCD1) | Preserved (SCD2 event-time windows) | **Full auditability** |

<div align="center">
  <img src="assets/figures/incremental_vs_full_refresh.svg" alt="Incremental ELT vs Full Refresh Performance Comparison" width="1000"/>
</div>

---

## 🛡️ Data Quality & Testing Suite (54 Assertions)

Testing is treated as a mandatory deployment blocker (`RuntimeError` on failure in `olist_elt_dag.py`). Across `staging_schema.yml` (25), `intermediate_schema.yml` (8), and `marts_schema.yml` (21), dbt enforces **54 automated schema and referential integrity assertions**:

```mermaid
flowchart TD
    subgraph StagingTests ["Staging Tests (25 Assertions)"]
        T1["PKs (order_id, item_key, customer_id, seller_id, product_id, payment_key): unique & not_null"]
        T2["FKs & metrics (customer_id, product_id, seller_id, price, review_id): not_null"]
        T3["order_status & payment_type: accepted_values enums"]
        T4["review_score: accepted_values (1 to 5)"]
    end

    subgraph IntermediateTests ["Intermediate Tests (8 Assertions)"]
        T5["int_order_items_enhanced: item_key unique/not_null; order/product/seller not_null"]
        T6["int_order_aggregates: order_id unique/not_null; customer_id not_null"]
    end

    subgraph MartsTests ["Marts & Referential Integrity Tests (21 Assertions)"]
        T7["fct_orders.customer_id → dim_customers.customer_id"]
        T8["fct_order_items.order_id → fct_orders.order_id"]
        T9["fct_order_items.seller_id → dim_sellers.seller_id"]
        T10["fct_order_items.product_id → dim_products.product_id"]
    end

    StagingTests --> IntermediateTests --> MartsTests
    MartsTests --> PASS["✓ 54/54 Quality Gate Cleared: Zero Leakage"]
```

---

## 📂 Repository Structure

```
olist-lakehouse/
├── .env.example                     # Environment template (GCP project, credentials, datasets)
├── .gitignore                       # Clean repo rules (excludes data drops, credentials/, *.json, caches)
├── LICENSE                          # MIT License
├── README.md                        # Master documentation with flowcharts & architectural projections
├── execution_plan.md                # 14-day build roadmap, checkpoint validations, and resume bullets
├── research_and_analysis.md         # Deep-dive trade-off analysis (Airflow 3.x, BigQuery vs Snowflake)
├── requirements.txt                 # Constrained dependencies for Airflow 3.0.0, dbt 1.12.x, BigQuery
├── docker-compose.yml               # Local Airflow 3.x + Postgres containerized development environment
├── assets/
│   └── figures/                     # Vector SVGs (architecture, SCD2 lifecycle, incremental scaling)
│       ├── lakehouse_architecture.svg
│       ├── scd2_timeline.svg
│       └── incremental_vs_full_refresh.svg
├── dags/
│   └── olist_elt_dag.py             # Airflow 3.x Task SDK DAG orchestrating end-to-end pipeline
├── dbt_project/
│   ├── dbt_project.yml              # dbt configuration with BigQuery partitions and clustering
│   ├── profiles.yml.example         # Template for BigQuery OAuth and Service Account profiles
│   ├── snapshots/                   # SCD Type 2 Snapshots
│   │   ├── snap_sellers.sql         # Check strategy on seller_city, seller_state, zip
│   │   └── snap_products.sql        # Check strategy on category, weight, dimensions
│   └── models/
│       ├── staging/                 # 1:1 Cleaned Views
│       │   ├── sources.yml          # BigQuery raw table source definitions
│       │   ├── stg_orders.sql
│       │   ├── stg_order_items.sql
│       │   ├── stg_customers.sql
│       │   ├── stg_sellers.sql
│       │   ├── stg_products.sql
│       │   ├── stg_payments.sql
│       │   ├── stg_reviews.sql
│       │   └── staging_schema.yml   # 25 Data quality assertions
│       ├── intermediate/            # Point-in-Time Joins & Rollups
│       │   ├── int_order_items_enhanced.sql  # Event-time SCD2 join windows (LEAD)
│       │   ├── int_order_aggregates.sql      # Rollup order financial & review metrics
│       │   └── intermediate_schema.yml       # 8 Intermediate integrity assertions
│       └── marts/                   # Kimball Star Schema Gold Layer
│           ├── fct_orders.sql       # Incremental MERGE fact table (monthly partitioned)
│           ├── fct_order_items.sql  # Incremental MERGE line item table (monthly partitioned)
│           ├── dim_customers.sql    # Customer LTV & RFM segment mart
│           ├── dim_sellers.sql      # SCD2 seller history & performance mart
│           ├── dim_products.sql     # SCD2 product history & volume mart
│           └── marts_schema.yml     # 21 Marts & referential integrity assertions
└── scripts/
    ├── simulate_incremental_drops.py # Generates Day-N temporal drops and dimension mutations
    └── load_raw_to_bigquery.py       # BigQuery loader with partitioning & dry-run support
```

---

## 🚀 Quickstart & Reproduction Guide

### Prerequisites
- Python 3.11 or 3.12
- Docker Desktop (optional, for containerized Airflow 3.x)
- Google Cloud Platform account with BigQuery enabled (Free Tier / Sandbox supported)

### 1. Clone & Set Up Environment
```bash
git clone https://github.com/Paragiscool/Olist-Lakehouse-Incremental-ELT-Pipeline-with-Airflow-dbt-BigQuery.git
cd Olist-Lakehouse-Incremental-ELT-Pipeline-with-Airflow-dbt-BigQuery

# Create virtual environment
python -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate

# Install dependencies with Airflow constraints
pip install -r requirements.txt
```

### 2. Configure Environment Variables
Copy `.env.example` to `.env` and fill in your GCP project details:
```bash
cp .env.example .env
```

```env
GOOGLE_CLOUD_PROJECT=your-gcp-project-id
GOOGLE_APPLICATION_CREDENTIALS=credentials/service-account.json
BIGQUERY_DATASET_RAW=raw
BIGQUERY_DATASET_STAGING=staging
BIGQUERY_DATASET_MARTS=marts
```

### 3. Generate Simulated Incremental Drops
Run the drop simulator to create 3 dated partitions with injected dimension mutations:
```bash
python scripts/simulate_incremental_drops.py --days 3 --sample-orders 500 --mutate-rate 0.15
```
*Output: Generates `data/drops/day_01`, `day_02`, `day_03` and `data/drops/scd2_mutation_audit.csv`.*

### 4. Load Raw Tables into BigQuery (with Dry-Run Validation)
Validate ingestion schemas and partition configurations locally without connecting to GCP:
```bash
python scripts/load_raw_to_bigquery.py --dry-run --all-drops data/drops
```

To load directly into live BigQuery:
```bash
python scripts/load_raw_to_bigquery.py --all-drops data/drops
```

### 5. Execute dbt Snapshots, Models & Tests
```bash
cd dbt_project

# Replay dimension snapshots sequentially by batch_id (Day 1 -> Day 2 -> Day 3)
dbt snapshot --profiles-dir . --vars '{"batch_id": "batch_20230104"}'
dbt snapshot --profiles-dir . --vars '{"batch_id": "batch_20230107"}'
dbt snapshot --profiles-dir . --vars '{"batch_id": "batch_20230110"}'

# Run all models across staging (idempotent QUALIFY views), intermediate, and incremental MERGE marts
dbt run --profiles-dir .

# Execute full automated 54-assertion quality gate
dbt test --profiles-dir .
```

### 6. Run Airflow 3.0.0 Locally with Docker
Place your GCP key at `credentials/service-account.json` (mounted to `/opt/airflow/credentials/service-account.json`), or set `OLIST_DRY_RUN=true` to validate drops locally without GCP while safely skipping dbt tasks via `AirflowSkipException`:
```bash
docker-compose up -d
```
Access the Airflow UI at `http://localhost:8080` (Username: `admin`, Password: `admin`). Trigger the `olist_incremental_elt_pipeline` DAG.

---

## 🔒 Production Hardening & Failure Recovery

### 1. Mid-Run Failure Injection & Bronze/Silver Idempotency
- **Immutable Bronze + Idempotent Silver**: `load_raw_to_bigquery.py` appends (`WRITE_APPEND`) into BigQuery `raw_*` tables for full historical auditability, while all 7 Silver staging views (`stg_*`) deduplicate on their primary keys with `QUALIFY ROW_NUMBER() OVER (PARTITION BY <pk> ORDER BY PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', _extracted_at) DESC, _ingested_at DESC) = 1`.
- **Fail-Fast Quality Gate**: `olist_elt_dag.py` runs dbt via `_run_dbt_command` and raises `RuntimeError` on any non-zero exit code so Airflow halts downstream tasks rather than masking errors.
- **Incremental Merge Lookback**: `fct_orders` and `fct_order_items` use `materialized='incremental'`, `incremental_strategy='merge'`, `on_schema_change='sync_all_columns'`, and a **3-day lookback window** on `order_purchase_timestamp` to cleanly capture late-arriving order status transitions without duplicating keys.

### 2. Historical Backfilling
Targeted backfills are executed using `is_backfill` and `backfill_date` dbt variables on the incremental fact tables:
```bash
# Rerun for a single historical purchase date without scanning unrelated partitions
dbt run --select fct_orders fct_order_items --profiles-dir . --vars '{"is_backfill": true, "backfill_date": "2023-01-07"}'
```

---

## 📜 License
Distributed under the **MIT License**. See [LICENSE](LICENSE) for details.
