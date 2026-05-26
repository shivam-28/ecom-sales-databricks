# Databricks notebook source
# pyright: reportUndefinedVariable=false
# MAGIC %md
# MAGIC # Unit test suite
# MAGIC Run on Databricks. All fixtures built in-memory via spark.createDataFrame.

# COMMAND ----------

# MAGIC %run ./_lib_schemas

# COMMAND ----------

# MAGIC %run ./_lib_test_utils

# COMMAND ----------

# MAGIC %run ./_lib_dq

# COMMAND ----------

results = []
def test(name):
    def deco(fn):
        try:
            fn(); results.append((name, "PASS", ""))
        except Exception as e:
            results.append((name, "FAIL", f"{type(e).__name__}: {e}"))
        return fn
    return deco

# COMMAND ----------

# MAGIC %md ## DQ helper tests

# COMMAND ----------

@test("dq.assert_unique passes on unique keys")
def _():
    df = spark.createDataFrame([("A",), ("B",), ("C",)], ["id"])
    assert_unique(df, ["id"], "test_table")  # must not raise

@test("dq.assert_unique raises on duplicate keys")
def _():
    df = spark.createDataFrame([("A",), ("A",), ("B",)], ["id"])
    try:
        assert_unique(df, ["id"], "test_table")
        raise AssertionError("expected DataQualityError")
    except DataQualityError:
        pass  # expected

@test("dq.assert_not_null passes when no nulls")
def _():
    df = spark.createDataFrame([("A",), ("B",)], ["id"])
    assert_not_null(df, ["id"], "test_table")  # must not raise

@test("dq.assert_not_null raises on null key")
def _():
    df = spark.createDataFrame([("A",), (None,)], ["id"])
    try:
        assert_not_null(df, ["id"], "test_table")
        raise AssertionError("expected DataQualityError")
    except DataQualityError:
        pass

@test("dq.warn_orphans returns count without raising")
def _():
    child  = spark.createDataFrame([("A",), ("B",), ("C",)], ["customer_id"])
    parent = spark.createDataFrame([("A",), ("B",)], ["customer_id"])
    count = warn_orphans(child, parent, "customer_id", "child", "parent")
    assert count == 1, count

# COMMAND ----------

# MAGIC %run ./_lib_transforms_customers

# COMMAND ----------

# MAGIC %md ## clean_customers tests

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, TimestampType
from datetime import datetime

def _bronze_customer_row(customer_id: "str | None" = "C-1", customer_name="Jane Doe",
                        email="JANE@x.com", phone="555-1234", address="1 Main St",
                        segment="Consumer", country="United States", city="NYC",
                        state="NY", postal_code="10001", region="East"):
    return (customer_id, customer_name, email, phone, address, segment,
            country, city, state, postal_code, region, datetime(2026,1,1,0,0,0))

_BRONZE_CUST_SCHEMA = StructType([
    StructField("Customer ID", StringType()),
    StructField("Customer Name", StringType()),
    StructField("email", StringType()),
    StructField("phone", StringType()),
    StructField("address", StringType()),
    StructField("Segment", StringType()),
    StructField("Country", StringType()),
    StructField("City", StringType()),
    StructField("State", StringType()),
    StructField("Postal Code", StringType()),
    StructField("Region", StringType()),
    StructField("_ingested_at", TimestampType()),
])

@test("clean_customers strips digits from customer_name")
def _():
    df = spark.createDataFrame(
        [_bronze_customer_row(customer_name="Gary567 Hansen")], _BRONZE_CUST_SCHEMA)
    name = clean_customers(df).collect()[0]["customer_name"]
    assert name == "Gary Hansen", name

@test("clean_customers collapses dots and whitespace in name")
def _():
    df = spark.createDataFrame(
        [_bronze_customer_row(customer_name="Ad.       ..am Hart")], _BRONZE_CUST_SCHEMA)
    name = clean_customers(df).collect()[0]["customer_name"]
    assert name == "Adam Hart", name

@test("clean_customers lowercases and trims email")
def _():
    df = spark.createDataFrame(
        [_bronze_customer_row(email="  Jane@EXAMPLE.com  ")], _BRONZE_CUST_SCHEMA)
    email = clean_customers(df).collect()[0]["email"]
    assert email == "jane@example.com", email

@test("clean_customers casts phone to STRING")
def _():
    df = spark.createDataFrame(
        [_bronze_customer_row(phone="7185624866")], _BRONZE_CUST_SCHEMA)
    out = clean_customers(df).collect()[0]
    assert out["phone"] == "7185624866", out["phone"]
    assert isinstance(out["phone"], str), type(out["phone"])

@test("clean_customers deduplicates by customer_id")
def _():
    df = spark.createDataFrame(
        [_bronze_customer_row(customer_id="C-1"),
         _bronze_customer_row(customer_id="C-1")], _BRONZE_CUST_SCHEMA)
    assert clean_customers(df).count() == 1

@test("clean_customers drops rows with null customer_id")
def _():
    df = spark.createDataFrame(
        [_bronze_customer_row(customer_id=None),
         _bronze_customer_row(customer_id="C-1")], _BRONZE_CUST_SCHEMA)
    assert clean_customers(df).count() == 1

# COMMAND ----------

# MAGIC %run ./_lib_transforms_products

# COMMAND ----------

# MAGIC %md ## clean_products tests

# COMMAND ----------

_BRONZE_PROD_SCHEMA = StructType([
    StructField("Product ID", StringType()),
    StructField("Category", StringType()),
    StructField("Sub-Category", StringType()),
    StructField("Product Name", StringType()),
    StructField("State", StringType()),
    StructField("Price per product", StringType()),
    StructField("_ingested_at", TimestampType()),
])

def _bronze_product_row(product_id: "str | None" = "P-1", category="Furniture",
                       sub_category="Chairs", product_name="Chair", state="NY",
                       price="10.00"):
    return (product_id, category, sub_category, product_name, state, price,
            datetime(2026,1,1,0,0,0))

@test("clean_products replaces non-breaking space with regular space in name")
def _():
    df = spark.createDataFrame(
        [_bronze_product_row(product_name="Imation Secure+ Drive")], _BRONZE_PROD_SCHEMA)
    name = clean_products(df).collect()[0]["product_name"]
    assert name == "Imation Secure+ Drive", repr(name)

@test("clean_products casts price preserving 3 decimals")
def _():
    df = spark.createDataFrame([_bronze_product_row(price="81.882")], _BRONZE_PROD_SCHEMA)
    price = clean_products(df).collect()[0]["price_per_product"]
    assert float(price) == 81.882, price

@test("clean_products casts non-numeric price to NULL without crashing")
def _():
    df = spark.createDataFrame([_bronze_product_row(price="N/A")], _BRONZE_PROD_SCHEMA)
    price = clean_products(df).collect()[0]["price_per_product"]
    assert price is None, price

@test("clean_products deduplicates by product_id")
def _():
    df = spark.createDataFrame(
        [_bronze_product_row(product_id="P-1"),
         _bronze_product_row(product_id="P-1")], _BRONZE_PROD_SCHEMA)
    assert clean_products(df).count() == 1

# COMMAND ----------

# MAGIC %run ./_lib_transforms_orders

# COMMAND ----------

# MAGIC %md ## clean_orders tests

# COMMAND ----------

from pyspark.sql.types import DoubleType, IntegerType
from datetime import date

_BRONZE_ORD_SCHEMA = StructType([
    StructField("Row ID", IntegerType()),
    StructField("Order ID", StringType()),
    StructField("Order Date", StringType()),
    StructField("Ship Date", StringType()),
    StructField("Ship Mode", StringType()),
    StructField("Customer ID", StringType()),
    StructField("Product ID", StringType()),
    StructField("Quantity", IntegerType()),
    StructField("Price", DoubleType()),
    StructField("Discount", DoubleType()),
    StructField("Profit", DoubleType()),
    StructField("_ingested_at", TimestampType()),
])

def _bronze_order_row(row_id=1, order_id="O-1", order_date="21/8/2016",
                    ship_date="25/8/2016", ship_mode="Standard Class",
                    customer_id="C-1", product_id="P-1",
                    quantity=1, price=10.0, discount=0.0, profit=2.0):
    return (row_id, order_id, order_date, ship_date, ship_mode, customer_id,
            product_id, quantity, price, discount, profit, datetime(2026,1,1,0,0,0))

@test("clean_orders parses d/M/yyyy dates")
def _():
    df = spark.createDataFrame(
        [_bronze_order_row(order_date="21/8/2016", ship_date="25/8/2016")], _BRONZE_ORD_SCHEMA)
    out = clean_orders(df).collect()[0]
    assert out["order_date"] == date(2016, 8, 21), out["order_date"]
    assert out["ship_date"] == date(2016, 8, 25), out["ship_date"]

@test("clean_orders sets invalid date to NULL without crashing")
def _():
    df = spark.createDataFrame(
        [_bronze_order_row(order_date="not-a-date")], _BRONZE_ORD_SCHEMA)
    out = clean_orders(df).collect()[0]
    assert out["order_date"] is None, out["order_date"]

@test("clean_orders rounds profit to 2 decimal places")
def _():
    df = spark.createDataFrame(
        [_bronze_order_row(profit=63.6912345)], _BRONZE_ORD_SCHEMA)
    profit = clean_orders(df).collect()[0]["profit"]
    assert float(profit) == 63.69, profit

@test("clean_orders preserves negative profit")
def _():
    df = spark.createDataFrame([_bronze_order_row(profit=-14.92)], _BRONZE_ORD_SCHEMA)
    profit = clean_orders(df).collect()[0]["profit"]
    assert float(profit) == -14.92, profit

@test("clean_orders deduplicates by row_id")
def _():
    df = spark.createDataFrame(
        [_bronze_order_row(row_id=1), _bronze_order_row(row_id=1)], _BRONZE_ORD_SCHEMA)
    assert clean_orders(df).count() == 1

# COMMAND ----------

# MAGIC %md ## Results

# COMMAND ----------

import pandas as pd
pdf = pd.DataFrame(results, columns=["test", "status", "message"])
display(pdf)
failed = (pdf.status == "FAIL").sum()
print(f"Passed: {len(pdf) - failed} / {len(pdf)}")
if failed: raise AssertionError(f"{failed} test(s) failed")
