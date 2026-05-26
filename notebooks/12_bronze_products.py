# Databricks notebook source
# pyright: reportUndefinedVariable=false

# MAGIC %md
# MAGIC # Bronze: Products
# MAGIC Read CSV with header; explicit schema; price kept STRING in bronze.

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
    .schema(SCHEMA_PRODUCTS_RAW)
    .option("header", "true")
    .csv(SRC_PRODUCTS)
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.lit(SRC_PRODUCTS))
)

n_rows = write_delta(df, t(BRONZE_PRODUCTS), mode="overwrite")
print(f"[12_bronze_products] wrote {t(BRONZE_PRODUCTS)} -> {n_rows} rows in {time.time()-start:.1f}s")
