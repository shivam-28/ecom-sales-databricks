# Databricks notebook source
# MAGIC %md
# MAGIC # clean_customers transform
# MAGIC Bronze → Silver: normalise customer names, types, dedupe, drop unusable rows.

# COMMAND ----------

from pyspark.sql import functions as F

def clean_customers(bronze_df):
    """Bronze customers → silver customers.

    Cleaning rules:
    - customer_name: strip digits, strip stray dots, collapse whitespace.
    - email: lower(trim).
    - phone: always STRING.
    - address: trim, collapse multi-whitespace.
    - postal_code: kept STRING (preserve leading zeros).
    - Drop rows with NULL customer_id.
    - Dedupe by customer_id.
    """
    name = F.regexp_replace(F.col("Customer Name"), r"\d+", "")
    # Strip "dot chains" first (dots with whitespace between or around them) so
    # corrupted names like "Ad.       ..am Hart" collapse to "Adam Hart".
    name = F.regexp_replace(name, r"\s*\.+\s*\.+\s*", "")
    name = F.regexp_replace(name, r"\.+", "")
    name = F.regexp_replace(name, r"\s+", " ")
    name = F.trim(name)

    return (
        bronze_df
        .select(
            F.col("Customer ID").alias("customer_id"),
            name.alias("customer_name"),
            F.lower(F.trim("email")).alias("email"),
            F.col("phone").cast("string").alias("phone"),
            F.regexp_replace(F.trim("address"), r"\s+", " ").alias("address"),
            F.col("Segment").alias("segment"),
            F.col("Country").alias("country"),
            F.col("City").alias("city"),
            F.col("State").alias("state"),
            F.col("Postal Code").cast("string").alias("postal_code"),
            F.col("Region").alias("region"),
            F.col("_ingested_at"),
        )
        .filter(F.col("customer_id").isNotNull())
        .dropDuplicates(["customer_id"])
    )
