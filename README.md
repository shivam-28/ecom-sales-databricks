# E-commerce Sales Pipeline (Databricks)

PySpark medallion pipeline that ingests three raw e-commerce files from `/dbfs/FileStore/`,
builds bronze/silver/gold Delta tables in `hive_metastore.ecom_sales`, and produces four
required profitability aggregates.

## Source data

| File                      | Rows  | Format               |
|---------------------------|-------|----------------------|
| /FileStore/Customer.xlsx  | 794   | XLSX, 1 sheet        |
| /FileStore/Orders.json    | 9,994 | JSON array, multiLine|
| /FileStore/Products.csv   | 1,851 | CSV, header          |

## Output tables (`hive_metastore.ecom_sales.*`)

| Layer  | Table                       | Grain                                                  |
|--------|-----------------------------|--------------------------------------------------------|
| Bronze | bronze_customers            | 1 row per source row (STRING types)                    |
| Bronze | bronze_orders               | 1 row per source row                                   |
| Bronze | bronze_products             | 1 row per source row                                   |
| Silver | silver_customers            | 1 row per customer_id (cleaned, typed)                 |
| Silver | silver_products             | 1 row per product_id (cleaned, typed)                  |
| Silver | silver_orders_enriched      | 1 row per row_id + enrichment cols + order_year        |
| Gold   | gold_profit_aggregate       | year × category × sub_category × customer              |

## How to run

1. **Push notebooks to workspace** (from local repo):
   ```bash
   databricks --profile <your-databricks-profile> workspace import-dir \
     ./notebooks /Shared/ecom-sales --overwrite
   ```
2. **Run in order** (Databricks UI or Jobs):
   - `00_setup_schema`
   - `10_bronze_customers`, `11_bronze_orders`, `12_bronze_products`  *(parallelizable)*
   - `20_silver_customers`, `21_silver_products`                       *(parallelizable)*
   - `22_silver_orders_enriched`
   - `30_gold_profit_aggregate`
   - `40_sql_outputs.sql`                                              *(verification)*
   - `98_run_tests`                                                    *(any time)*

A reference Databricks Workflow DAG is provided in `docs/workflow.json`.

## Cluster requirements

- DBR ≥ 9.0 (or Serverless Notebooks).
- Single-node, smallest size; no workers needed (dataset is ~13K rows).
- No cluster libraries to install — pandas + openpyxl are pre-installed.

## Test suite

`98_run_tests` runs 29 tests covering each pure transform plus an end-to-end smoke test.
Fixtures are built in-memory with `spark.createDataFrame`; no /dbfs reads inside tests.

## Data quality findings

Confirmed during inspection of source files (pre-cleaning):

| Issue                                                                     | Handling                                                  |
|---------------------------------------------------------------------------|-----------------------------------------------------------|
| Customer names contain digits (`"Gary567 Hansen"`)                        | `clean_customers`: strip with `\d+` regex                 |
| Customer names contain stray dots + multi-whitespace (`"Ad.   ..am Hart"`)| `clean_customers`: strip dots + collapse whitespace       |
| Product names contain non-breaking space (` `)                       | `clean_products`: replace with regular space              |
| Dates are strings in `d/M/yyyy`                                           | `clean_orders`: `F.to_date(..., "d/M/yyyy")`              |
| `phone` field is mixed-type (int + string)                                | `clean_customers`: `.cast("string")`                       |

DQ gates that fail the run on violation:
- `assert_unique` + `assert_not_null` on every silver-layer PK.
- Row count invariant `enriched.count() == orders.count()` post-join.
- `gold_profit_aggregate.count() > 0`.

DQ gates that warn only:
- `warn_orphans` on `customer_id` and `product_id` (preserving rows with null FKs is the
  design intent; losing rows silently would be a worse failure).

## SQL output results

### 1. Profit by Year
```
<paste SQL output 1>
```

### 2. Profit by Year + Product Category
```
<paste SQL output 2>
```

### 3. Profit by Customer (top 10)
```
<paste SQL output 3>
```

### 4. Profit by Customer + Year (first 20)
```
<paste SQL output 4>
```

## Assumptions

- The task brief mentions four sources (orders, products, customers, transactions); only
  three files exist in `/FileStore/`. "Transactions" is interpreted as the line-item
  rows inside `Orders.json` (one row per `Row ID`).
- Files are point-in-time snapshots → all Delta writes use `mode="overwrite"`. Idempotent.
- `hive_metastore` is used (not Unity Catalog). New schema `ecom_sales` is created by
  `00_setup_schema.py`.
- No partitioning. Dataset size (~13K total rows) is below any sensible partition threshold.

## Non-goals

- Real-time ingestion (Auto Loader / Structured Streaming).
- Unity Catalog migration.
- CDC / SCD2 history.
- PII masking (addresses, emails are stored as-is from source).

## Project layout

```
ecom-sales-databricks/
├── README.md
├── docs/
│   ├── architecture.md                        # Mermaid diagrams
│   ├── workflow.json                          # Databricks Workflow DAG
│   └── superpowers/                           # spec + plan history
└── notebooks/
    ├── _lib_*.py                              # shared via %run
    ├── 00_setup_schema.py
    ├── 1x_bronze_*.py                         # raw ingest
    ├── 2x_silver_*.py                         # clean + enrich
    ├── 30_gold_profit_aggregate.py            # aggregate
    ├── 40_sql_outputs.sql                     # 4 required queries
    └── 98_run_tests.py                        # unit test suite
```
