# Databricks notebook source
# pyright: reportUndefinedVariable=false
# MAGIC %md
# MAGIC # Gold: Profit aggregate
# MAGIC silver_orders_enriched -> gold_profit_aggregate (year * cat * sub * customer).

# COMMAND ----------

# MAGIC %run ./_lib_config

# COMMAND ----------

# MAGIC %run ./_lib_io

# COMMAND ----------

# MAGIC %run ./_lib_dq

# COMMAND ----------

# MAGIC %run ./_lib_transforms_aggregate

# COMMAND ----------

import time
start = time.time()

enriched = spark.table(t(SILVER_ORDERS_ENRICHED))
print(f"[30_gold_profit_aggregate] read {t(SILVER_ORDERS_ENRICHED)} -> {enriched.count()} rows")

gold = aggregate_profit(enriched)

if gold.count() == 0:
    raise DataQualityError("gold_profit_aggregate is empty")

n_out = write_delta(gold, t(GOLD_PROFIT_AGGREGATE), mode="overwrite")
print(f"[30_gold_profit_aggregate] wrote {t(GOLD_PROFIT_AGGREGATE)} -> {n_out} rows "
      f"in {time.time()-start:.1f}s")
