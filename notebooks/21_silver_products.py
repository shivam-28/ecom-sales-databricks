# Databricks notebook source
# pyright: reportUndefinedVariable=false
# MAGIC %md
# MAGIC # Silver: Products
# MAGIC Bronze -> cleaned & deduped products + DQ gates.

# COMMAND ----------

# MAGIC %run ./_lib_config

# COMMAND ----------

# MAGIC %run ./_lib_io

# COMMAND ----------

# MAGIC %run ./_lib_dq

# COMMAND ----------

# MAGIC %run ./_lib_transforms_products

# COMMAND ----------

import time
start = time.time()

bronze = spark.table(t(BRONZE_PRODUCTS))
n_in = bronze.count()
print(f"[21_silver_products] read {t(BRONZE_PRODUCTS)} -> {n_in} rows")

silver = clean_products(bronze)

assert_not_null(silver, ["product_id"], SILVER_PRODUCTS)
assert_unique(silver,   ["product_id"], SILVER_PRODUCTS)

n_out = write_delta(silver, t(SILVER_PRODUCTS), mode="overwrite")
print(f"[21_silver_products] wrote {t(SILVER_PRODUCTS)} -> {n_out} rows in {time.time()-start:.1f}s")
print(f"[21_silver_products] dropped {n_in - n_out} rows (null PKs or duplicates)")
