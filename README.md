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
On failure, the runner surfaces each failing test name + error message in the assertion
so failures are diagnosable from the Databricks Jobs API without opening the UI.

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
order_year | profit
-----------+-----------
2014       |  39,185.75
2015       |  63,073.09
2016       |  65,073.23
2017       | 111,084.96
```

### 2. Profit by Year + Product Category
```
order_year | category                   | profit
-----------+----------------------------+----------
2014       | (orphan/unmatched product) |    523.12
2014       | Furniture                  | -5,331.04
2014       | Office Supplies            | 22,500.32
2014       | Technology                 | 21,493.35
2015       | (orphan/unmatched product) |    583.16
2015       | Furniture                  |  3,027.18
2015       | Office Supplies            | 24,519.39
2015       | Technology                 | 34,943.36
2016       | (orphan/unmatched product) |    404.44
2016       | Furniture                  |  6,889.50
2016       | Office Supplies            | 34,555.53
2016       | Technology                 | 23,223.76
2017       | (orphan/unmatched product) |    488.51
2017       | Furniture                  |  3,041.54
2017       | Office Supplies            | 44,273.12
2017       | Technology                 | 63,281.79
```
*Rows showing `(orphan/unmatched product)` are orders whose `product_id` did not exist
in `silver_products` — these are surfaced by `warn_orphans` and preserved per the DQ
policy (losing rows silently would be a worse failure). 33 of 9,994 orders are orphans.*

### 3. Profit by Customer (top 10)
```
customer_id | customer_name        | profit
------------+----------------------+----------
FH-14275    | Frank Hawley         | 13,400.32
TC-20980    | Tamara Chand         |  8,981.32
RB-19360    | Raymond Buch         |  6,976.36
SC-20095    | Sanjit Chand         |  5,757.30
HL-15040    | Hunter Lopez         |  5,622.43
PR-18880    | Patrick Ryan         |  5,596.20
AB-10105    | Adrian Barton        |  5,444.97
TA-21385    | Tom Ashbrook         |  4,703.72
CM-12385    | Christopher Martinez |  3,900.03
PS-19045    | Penelope Sewall      |  3,183.77
```

### 4. Profit by Customer + Year (first 20)
```
customer_id | customer_name   | order_year | profit
------------+-----------------+------------+----------
AA-10315    | Alex Avila      | 2014       |    280.68
AA-10315    | Alex Avila      | 2015       |      7.00
AA-10315    | Alex Avila      | 2016       |   -747.09
AA-10315    | Alex Avila      | 2017       |     96.50
AA-10375    | Allen Armold    | 2014       |     16.72
AA-10375    | Allen Armold    | 2015       |     69.03
AA-10375    | Allen Armold    | 2016       |    122.73
AA-10375    | Allen Armold    | 2017       |     68.92
AA-10480    | Andrew Allen    | 2014       |      9.89
AA-10480    | Andrew Allen    | 2016       |    420.75
AA-10480    | Andrew Allen    | 2017       |      5.44
AA-10645    | Anna Andreadi   | 2014       |     77.64
AA-10645    | Anna Andreadi   | 2015       |    439.31
AA-10645    | Anna Andreadi   | 2016       |    334.63
AA-10645    | Anna Andreadi   | 2017       |      6.22
AB-10015    | Aaron Bergman   | 2014       |     12.82
AB-10015    | Aaron Bergman   | 2016       |    116.86
AB-10060    | Adam Bellavance | 2015       |      8.71
AB-10060    | Adam Bellavance | 2016       |  1,568.05
AB-10060    | Adam Bellavance | 2017       |    477.84
```

## Row count summary (from a real run)

| Table                       | Rows  | Notes                                              |
|-----------------------------|-------|----------------------------------------------------|
| `bronze_customers`          |   793 | matches Customer.xlsx data rows (header excluded)  |
| `bronze_orders`             | 9,994 | matches source exactly                             |
| `bronze_products`           | 1,851 | matches source exactly                             |
| `silver_customers`          |   793 | matches bronze                                     |
| `silver_products`           | 1,818 | 33 rows dropped — null or duplicate `product_id`   |
| `silver_orders_enriched`    | 9,994 | row-count invariant preserved (no orders dropped)  |
| `gold_profit_aggregate`     | 8,129 | unique (year × cat × sub × customer) combinations  |

## Unit test results

`98_run_tests` runs **29 tests**: 5 DQ helpers + 6 customer + 4 product + 5 order +
5 enrich + 3 aggregate + 1 end-to-end smoke. All pass on Databricks Runtime 15.4 LTS
(verified on an existing all-purpose cluster).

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
