# Databricks notebook source
# MAGIC %md
# MAGIC # Source schemas
# MAGIC Explicit StructTypes for every source read.
# MAGIC Never rely on schema inference in production.

# COMMAND ----------

from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType, TimestampType
)

# Orders.json schema (multiLine JSON array).
# All numeric source fields kept native; dates kept STRING until silver.
SCHEMA_ORDERS_RAW = StructType([
    StructField("Row ID", IntegerType(), nullable=False),
    StructField("Order ID", StringType(), nullable=False),
    StructField("Order Date", StringType(), nullable=True),
    StructField("Ship Date", StringType(), nullable=True),
    StructField("Ship Mode", StringType(), nullable=True),
    StructField("Customer ID", StringType(), nullable=True),
    StructField("Product ID", StringType(), nullable=True),
    StructField("Quantity", IntegerType(), nullable=True),
    StructField("Price", DoubleType(), nullable=True),
    StructField("Discount", DoubleType(), nullable=True),
    StructField("Profit", DoubleType(), nullable=True),
])

# Products.csv schema (header row in file).
SCHEMA_PRODUCTS_RAW = StructType([
    StructField("Product ID", StringType(), nullable=False),
    StructField("Category", StringType(), nullable=True),
    StructField("Sub-Category", StringType(), nullable=True),
    StructField("Product Name", StringType(), nullable=True),
    StructField("State", StringType(), nullable=True),
    StructField("Price per product", StringType(), nullable=True),  # stays string in bronze
])

# Customer.xlsx is read via pandas (Spark cannot read xlsx natively),
# then converted to Spark with an explicit schema. All STRING in bronze
# because the source has mixed-type phone fields.
SCHEMA_CUSTOMERS_RAW = StructType([
    StructField("Customer ID", StringType(), nullable=False),
    StructField("Customer Name", StringType(), nullable=True),
    StructField("email", StringType(), nullable=True),
    StructField("phone", StringType(), nullable=True),
    StructField("address", StringType(), nullable=True),
    StructField("Segment", StringType(), nullable=True),
    StructField("Country", StringType(), nullable=True),
    StructField("City", StringType(), nullable=True),
    StructField("State", StringType(), nullable=True),
    StructField("Postal Code", StringType(), nullable=True),
    StructField("Region", StringType(), nullable=True),
])
