# Databricks notebook source
# pyright: reportUndefinedVariable=false
# MAGIC %md
# MAGIC # Silver: Orders Enriched
# MAGIC Bronze orders -> cleaned -> joined with silver customers + products -> DQ gates.

# COMMAND ----------

# MAGIC %run ./_lib_config

# COMMAND ----------

# MAGIC %run ./_lib_io

# COMMAND ----------

# MAGIC %run ./_lib_dq

# COMMAND ----------

# MAGIC %run ./_lib_transforms_orders

# COMMAND ----------

# MAGIC %run ./_lib_transforms_enrich

# COMMAND ----------

import time
start = time.time()

bronze_orders = spark.table(t(BRONZE_ORDERS))
silver_customers = spark.table(t(SILVER_CUSTOMERS))
silver_products  = spark.table(t(SILVER_PRODUCTS))

print(f"[22_silver_orders_enriched] inputs: "
      f"bronze_orders={bronze_orders.count()}, "
      f"silver_customers={silver_customers.count()}, "
      f"silver_products={silver_products.count()}")

orders = clean_orders(bronze_orders)
n_orders = orders.count()

assert_not_null(orders, ["row_id", "order_date", "customer_id", "product_id"], "silver_orders_intermediate")
assert_unique(orders, ["row_id"], "silver_orders_intermediate")

# Warn-only orphan checks
warn_orphans(orders, silver_customers, "customer_id",
             "silver_orders_intermediate", t(SILVER_CUSTOMERS))
warn_orphans(orders, silver_products, "product_id",
             "silver_orders_intermediate", t(SILVER_PRODUCTS))

enriched = build_enriched_orders(orders, silver_customers, silver_products)

n_enriched = enriched.count()
if n_enriched != n_orders:
    raise DataQualityError(
        f"Row count invariant broken: orders={n_orders} but enriched={n_enriched}")

n_out = write_delta(enriched, t(SILVER_ORDERS_ENRICHED), mode="overwrite")
print(f"[22_silver_orders_enriched] wrote {t(SILVER_ORDERS_ENRICHED)} -> {n_out} rows "
      f"in {time.time()-start:.1f}s")
