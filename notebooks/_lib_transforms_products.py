# Databricks notebook source
# pyright: reportUndefinedVariable=false
# MAGIC %md
# MAGIC # clean_products transform
# MAGIC Bronze → Silver: normalise product names (NBSP), type the price, dedupe.

# COMMAND ----------

from pyspark.sql import functions as F

def clean_products(bronze_df):
    """Bronze products → silver products.

    - product_name: replace non-breaking space (\\u00a0) with regular space,
      collapse multi-whitespace, trim.
    - price_per_product: cast STRING → DECIMAL(10,3); non-numeric → NULL.
    - Drop rows with NULL product_id.
    - Dedupe by product_id.
    """
    name = F.regexp_replace(F.col("Product Name"), " ", " ")
    name = F.regexp_replace(name, r"\s+", " ")
    name = F.trim(name)

    return (
        bronze_df
        .select(
            F.col("Product ID").alias("product_id"),
            F.col("Category").alias("category"),
            F.col("Sub-Category").alias("sub_category"),
            name.alias("product_name"),
            F.col("State").alias("state"),
            F.col("Price per product").cast("decimal(10,3)").alias("price_per_product"),
            F.col("_ingested_at"),
        )
        .filter(F.col("product_id").isNotNull())
        .dropDuplicates(["product_id"])
    )
