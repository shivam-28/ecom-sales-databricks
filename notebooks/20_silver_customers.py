# Databricks notebook source
# pyright: reportUndefinedVariable=false
# MAGIC %md
# MAGIC # Silver: Customers
# MAGIC Bronze -> cleaned & deduped customers + DQ gates.

# COMMAND ----------

# MAGIC %run ./_lib_config

# COMMAND ----------

# MAGIC %run ./_lib_io

# COMMAND ----------

# MAGIC %run ./_lib_dq

# COMMAND ----------

# MAGIC %run ./_lib_transforms_customers

# COMMAND ----------

import time
start = time.time()

bronze = spark.table(t(BRONZE_CUSTOMERS))
n_in = bronze.count()
print(f"[20_silver_customers] read {t(BRONZE_CUSTOMERS)} -> {n_in} rows")

silver = clean_customers(bronze)

assert_not_null(silver, ["customer_id"], SILVER_CUSTOMERS)
assert_unique(silver,   ["customer_id"], SILVER_CUSTOMERS)

n_out = write_delta(silver, t(SILVER_CUSTOMERS), mode="overwrite")
print(f"[20_silver_customers] wrote {t(SILVER_CUSTOMERS)} -> {n_out} rows in {time.time()-start:.1f}s")
print(f"[20_silver_customers] dropped {n_in - n_out} rows (null PKs or duplicates)")
