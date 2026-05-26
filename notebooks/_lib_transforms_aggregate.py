# Databricks notebook source
# pyright: reportUndefinedVariable=false
# MAGIC %md
# MAGIC # aggregate_profit transform
# MAGIC silver_orders_enriched → gold_profit_aggregate (year × cat × sub × customer).

# COMMAND ----------

from pyspark.sql import functions as F

def aggregate_profit(enriched_df):
    """Aggregate profit by year × category × sub_category × customer.

    Round defensively after sum (per-row profit is already 2dp in silver).
    """
    return (
        enriched_df
        .groupBy("order_year", "category", "sub_category", "customer_id", "customer_name")
        .agg(F.round(F.sum("profit"), 2).cast("decimal(14,2)").alias("total_profit"))
        .orderBy("order_year", "category", "sub_category", "customer_id")
    )
