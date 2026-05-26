# Databricks notebook source
# pyright: reportUndefinedVariable=false
# MAGIC %md
# MAGIC # clean_orders transform
# MAGIC Bronze → silver_orders (intermediate, pre-enrich): parse dates, type numerics, round profit.

# COMMAND ----------

from pyspark.sql import functions as F

def clean_orders(bronze_df):
    """Bronze orders → silver orders (pre-enrichment).

    - order_date / ship_date: parsed from `d/M/yyyy`; invalid → NULL (no crash).
    - price / discount / profit: cast to DECIMAL.
    - profit: ROUNDED to 2 decimal places per task spec.
    - Dedupe by row_id.
    """
    return (
        bronze_df
        .select(
            F.col("Row ID").cast("int").alias("row_id"),
            F.col("Order ID").alias("order_id"),
            F.to_date("Order Date", "d/M/yyyy").alias("order_date"),
            F.to_date("Ship Date",  "d/M/yyyy").alias("ship_date"),
            F.col("Ship Mode").alias("ship_mode"),
            F.col("Customer ID").alias("customer_id"),
            F.col("Product ID").alias("product_id"),
            F.col("Quantity").cast("int").alias("quantity"),
            F.col("Price").cast("decimal(12,2)").alias("price"),
            F.col("Discount").cast("decimal(5,4)").alias("discount"),
            F.round(F.col("Profit").cast("decimal(14,4)"), 2).cast("decimal(12,2)").alias("profit"),
            F.col("_ingested_at"),
        )
        .dropDuplicates(["row_id"])
    )
