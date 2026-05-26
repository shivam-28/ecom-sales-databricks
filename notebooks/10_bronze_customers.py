# Databricks notebook source
# pyright: reportUndefinedVariable=false

# MAGIC %md
# MAGIC # Bronze: Customers
# MAGIC Read XLSX via pandas (Spark cannot read xlsx natively).
# MAGIC File is ~89 KB - trivially fits in driver memory.

# COMMAND ----------

# MAGIC %run ./_lib_config

# COMMAND ----------

# MAGIC %run ./_lib_schemas

# COMMAND ----------

# MAGIC %run ./_lib_io

# COMMAND ----------

import time
import pandas as pd
from pyspark.sql import functions as F

start = time.time()

# Pandas read - all 11 cols as STRING for bronze (phone is mixed-type in source).
pdf = pd.read_excel(SRC_CUSTOMERS_PANDAS, sheet_name=0, dtype=str, engine="openpyxl")
print(f"[10_bronze_customers] pandas read {len(pdf)} rows from {SRC_CUSTOMERS_PANDAS}")

df = (
    spark.createDataFrame(pdf, schema=SCHEMA_CUSTOMERS_RAW)
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.lit(SRC_CUSTOMERS_PANDAS))
)

n_rows = write_delta(df, t(BRONZE_CUSTOMERS), mode="overwrite")
print(f"[10_bronze_customers] wrote {t(BRONZE_CUSTOMERS)} -> {n_rows} rows in {time.time()-start:.1f}s")
