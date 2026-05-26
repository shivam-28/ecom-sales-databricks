# Databricks notebook source
# pyright: reportUndefinedVariable=false

# MAGIC %md
# MAGIC # Bronze: Orders
# MAGIC Read JSON array with multiLine=true; explicit schema (no inference).

# COMMAND ----------

# MAGIC %run ./_lib_config

# COMMAND ----------

# MAGIC %run ./_lib_schemas

# COMMAND ----------

# MAGIC %run ./_lib_io

# COMMAND ----------

import time
from pyspark.sql import functions as F

start = time.time()

df = (
    spark.read
    .schema(SCHEMA_ORDERS_RAW)
    .option("multiLine", "true")
    .json(SRC_ORDERS)
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.lit(SRC_ORDERS))
)

n_rows = write_delta(df, t(BRONZE_ORDERS), mode="overwrite")
print(f"[11_bronze_orders] wrote {t(BRONZE_ORDERS)} -> {n_rows} rows in {time.time()-start:.1f}s")
