# Databricks notebook source
# MAGIC %md
# MAGIC # Configuration constants
# MAGIC Single source of truth for catalog/schema names and source paths.

# COMMAND ----------

CATALOG = "hive_metastore"
SCHEMA = "ecom_sales"

SRC_CUSTOMERS_PANDAS = "/dbfs/FileStore/Customer.xlsx"   # pandas reads file:// style
SRC_ORDERS = "/FileStore/Orders.json"                     # spark uses dbfs root
SRC_PRODUCTS = "/FileStore/Products.csv"

BRONZE_CUSTOMERS = "bronze_customers"
BRONZE_ORDERS = "bronze_orders"
BRONZE_PRODUCTS = "bronze_products"
SILVER_CUSTOMERS = "silver_customers"
SILVER_PRODUCTS = "silver_products"
SILVER_ORDERS_ENRICHED = "silver_orders_enriched"
GOLD_PROFIT_AGGREGATE = "gold_profit_aggregate"

def t(name: str) -> str:
    """Return fully-qualified table name: catalog.schema.name."""
    return f"{CATALOG}.{SCHEMA}.{name}"
