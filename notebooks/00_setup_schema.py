# Databricks notebook source
# pyright: reportUndefinedVariable=false
# MAGIC %md
# MAGIC # Setup: create ecom_sales schema
# MAGIC Run once before all other notebooks. Idempotent.

# COMMAND ----------

# MAGIC %run ./_lib_config

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
print(f"Schema {CATALOG}.{SCHEMA} ready.")
