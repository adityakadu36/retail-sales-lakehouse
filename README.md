# Retail Sales Lakehouse — Incremental Medallion Pipeline on Azure Databricks

An end-to-end **incremental** lakehouse built on Databricks with the Olist Brazilian E-Commerce dataset (100K+ orders, 9 source tables). New data arrives daily, is ingested exactly once with Auto Loader, merged into Silver with watermark-driven Delta MERGE, validated by a reusable data quality framework, and aggregated into Gold — where only the affected partitions are recomputed.

![Pipeline Job Graph](docs/Job_Graph.png)

## What This Project Shows

* **Incremental ingestion** — Auto Loader with checkpoints: each file is processed exactly once, re-runs load nothing twice
* **Incremental transformation** — a high-water mark on Bronze `ingestion_time` + Delta MERGE upserts on single and composite keys
* **Late-arriving data** — reviews arrive days after their orders and are merged into Silver when they land
* **Data quality framework** — reusable gate and labeller functions, quarantine-and-continue design, append-only quarantine history
* **Incremental Gold** — monthly revenue recomputes only the months touched by new or changed Silver rows
* **Orchestration** — a parameterised Databricks Job: Release → Bronze → Silver → Gold
* **Design decisions documented in every notebook** — why each choice was made, not just what was done

## Architecture

```
Kaggle CSVs
   │  00_Batch_Splitter  — splits history into one folder per day (staging)
   ▼
staging/{table}/batch_date=YYYY-MM-DD/
   │  Release            — releases the next N days into landing (source simulator)
   ▼
landing/{table}/batch_date=YYYY-MM-DD/
   │  Bronze             — Auto Loader, append-only, exactly-once
   ▼
bronze.*  (+ batch_date, ingestion_time, source_file, _rescued_data)
   │  Silver             — watermark read → clean → DQ → quarantine → MERGE
   ▼
silver.*  ──────────────►  quarantine.*  (rejected rows + reasons)
   │  Gold               — affected-month MERGE / full recompute of small aggregates
   ▼
gold.*
```

### 1. Source simulator (Release)

The Olist dataset is a single historical snapshot. To build and test a real incremental pipeline, it is replayed as a daily feed:

* **`00_Batch_Splitter`** assigns every row a delivery day and writes one folder per day to `staging/`.
  * Orders arrive on their purchase date; items, payments and customers arrive with their parent order.
  * Reviews arrive on `review_creation_date` — days after the order — creating real **late-arriving data**.
  * Products and sellers arrive on the first day they are sold, so referenced master data is always present.
  * Validation fails the run if any row has no date or if staging row counts differ from the source.
* **`Release`** copies the next N unreleased days from `staging/` to `landing/`.
  * A `release_log` Delta table records released days, so each run continues where the last one stopped.
  * Each day is logged immediately after it is copied, so a failed run resumes from the first unlogged day.
  * `days_per_run` is a Job parameter (1 for daily runs, larger for a backfill).

Static reference tables (geolocation, product category translation) are not split and are loaded in full.

### 2. Bronze — Auto Loader ingestion

* `cloudFiles` streaming read with `trigger(availableNow=True)` — processes all new files, then stops.
* One checkpoint per table records processed files → exactly-once ingestion.
* Explicit schemas; values that don't match the schema are kept in `_rescued_data` instead of becoming null.
* `batch_date` is extracted from the file path; `ingestion_time` and `source_file` are added for lineage.
* `multiLine` + `escape` options handle review comments that contain line breaks and quotes.
* Append-only — deduplication and updates happen in Silver.

### 3. Silver — watermark + MERGE

Every Silver notebook follows the same flow:

1. **Read new rows only** — Bronze rows with `ingestion_time` after the table's stored watermark.
2. **Quarantine unparseable rows** (`_rescued_data` not null) → `quarantine.{table}_rescued`.
3. **Clean and deduplicate** — keep the latest record per key with `row_number()`.
4. **Split business-rule violations** → append to `quarantine.{table}` with `violation_reasons`.
5. **Run DQ gates** on the clean batch.
6. **MERGE** into `silver.{table}` (insert new keys, update existing ones).
7. **Move the watermark** — only after the MERGE succeeds, so a failed run is simply reprocessed.

| Silver table | Key | Notes |
|---|---|---|
| customers | `customer_id` | |
| orders | `order_id` | event-sequence violations quarantined |
| order_items | `(order_id, order_item_id)` | value-range gate on price / freight |
| order_payments | `(order_id, payment_sequential)` | non-positive values quarantined |
| order_reviews | `(review_id, order_id)` | late-arriving; invalid scores quarantined |
| products | `product_id` | enriched from the static category lookup |
| sellers | `seller_id` | |

Watermarks for all tables live in one control table: `silver.pipeline_watermarks`.

### 4. Gold

| Gold table | Strategy | Why |
|---|---|---|
| `monthly_revenue` | **Incremental** — recompute affected months, MERGE on `year_month` | Time-partitioned; only months touched by new or changed rows need work |
| `top_products_by_category` | Full recompute | Rankings depend on all sales — one sale can change the top 3 |
| `revenue_by_state` | Full recompute | ~27 rows of all-time totals; status changes in Silver must be reflected |
| `order_status_funnel` | Full recompute | One row of global totals |

Monthly revenue finds affected months from Silver rows whose `silver_processed_at` is newer than its own watermark, so late reviews or a status change on an old order recompute the right month. If every order in an affected month is canceled, that month's row is deleted.

## Data Quality Framework

`notebooks/utilities/silver_dq_checks` — reusable functions:

* **Gates** (raise on failure, stop the pipeline): `check_not_null`, `check_unique`, `check_row_count`, `check_event_sequence`, `check_value_range`
* **Labellers** (mark rows for routing, never raise): `identify_event_sequence_violations`

`check_row_count` accepts a table name (full load) or a DataFrame (incremental batch), so row counts are compared batch-to-batch.

`notebooks/utilities/silver_incremental` — reusable incremental helpers: `read_new_bronze`, `set_watermark`, `quarantine_rescued`.

## Running Incrementally

| Run | Expected result |
|---|---|
| First run with `days_per_run = 120` | Backfill: Bronze loads 120 days, Silver tables are created, watermarks set |
| Run again with no new release | Bronze appends 0 rows; Silver notebooks exit with `NO_NEW_DATA`; monthly revenue exits with `NO_CHANGES` |
| Release 1 day, run again | Only that day's rows flow through; monthly revenue recomputes 1–2 months |

## Tech Stack

* Azure Databricks (Serverless) · Databricks Workflows
* PySpark · Spark SQL · Python
* Delta Lake (MERGE, append, Auto Loader)
* Unity Catalog (schemas: bronze, silver, gold, quarantine)

## Dataset

**Source:** [Olist Brazilian E-Commerce Public Dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

The dataset is not included in this repository.

## Setup

1. Run `notebooks/setup/00_create_catalog_schemas` once to create the catalog and schemas.
2. Download the 9 CSV files from Kaggle and upload them to `/Volumes/retail_lakehouse/bronze/retail_data/Dataset/`.
3. Run `notebooks/release/00_Batch_Splitter` once to build the daily staging folders.
4. Create the Databricks Job (Release → Bronze → Silver → Gold) with a job parameter `days_per_run`.
5. First run with `days_per_run = 120` for the backfill, then `1` for daily runs.

## Design Decisions and Known Limitations

* **Simulated incremental source** — Olist is a static snapshot, so the Release notebook replays it day by day. The pipeline itself does not depend on the simulator; it reads whatever lands in `landing/`.
* **Watermark on `ingestion_time` instead of streaming Silver** — explicit, easy to inspect and reset per table, and works with the existing batch DQ functions.
* **Small Gold aggregates are fully recomputed** — incremental logic only where volume justifies it.
* **`silver.geolocation` not built** — many rows per zip code would cause row fan-out on join, and no Gold table needs lat/long.
* **Revenue = `SUM(price + freight_value)` per order_items row** — each row is treated as a distinct unit; documented in each Gold notebook.
* **Category translation changes** — products already in Silver keep the old category name until they are reprocessed.

## Repository Structure

```
retail-sales-lakehouse/
├── README.md
├── docs/
│   └── Job_Graph.png
└── notebooks/
    ├── setup/
    │   └── 00_create_catalog_schemas
    ├── release/
    │   ├── 00_Batch_Splitter
    │   └── Release
    ├── utilities/
    │   ├── silver_dq_checks
    │   └── silver_incremental
    ├── bronze/
    │   └── Bronze__Ingestion
    ├── silver/
    │   ├── Silver_Customers
    │   ├── Silver_Orders
    │   ├── Silver_order_items
    │   ├── Silver_order_payments
    │   ├── Silver_products
    │   ├── Silver_reviews
    │   └── Silver_sellers
    └── gold/
        ├── monthly_revenue
        ├── Top_Products_By_Category
        ├── Revenue_By_state
        └── Order_Status_Funnel
```
