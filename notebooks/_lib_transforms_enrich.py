# Databricks notebook source
# pyright: reportUndefinedVariable=false
# MAGIC %md
# MAGIC # build_enriched_orders transform
# MAGIC Joins silver orders with silver customers + silver products. Left joins
# MAGIC preserve all order rows; unmatched dimensions are NULL (surfaced via warn_orphans).

# COMMAND ----------

from pyspark.sql import functions as F

def build_enriched_orders(orders, customers, products):
    """silver_orders + silver_customers + silver_products → silver_orders_enriched.

    Left joins preserve all order rows. customers (~800) and products (~2K) are tiny
    so broadcasting is cheap and safe (both << 100 MB).
    Adds order_year for cheap downstream aggregation.
    """
    return (
        orders
        .join(F.broadcast(customers.select("customer_id", "customer_name", "country")),
              on="customer_id", how="left")
        .join(F.broadcast(products.select("product_id", "category", "sub_category")),
              on="product_id", how="left")
        .withColumn("order_year", F.year("order_date"))
    )
