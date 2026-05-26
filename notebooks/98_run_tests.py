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

# MAGIC %md ## Results

# COMMAND ----------

import pandas as pd
pdf = pd.DataFrame(results, columns=["test", "status", "message"])
display(pdf)
failed = (pdf.status == "FAIL").sum()
print(f"Passed: {len(pdf) - failed} / {len(pdf)}")
if failed: raise AssertionError(f"{failed} test(s) failed")
