# Databricks notebook source
# pyright: reportUndefinedVariable=false, reportUnusedImport=false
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

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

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

# MAGIC %md ## Results

# COMMAND ----------

import pandas as pd
pdf = pd.DataFrame(results, columns=["test", "status", "message"])
display(pdf)
failed = (pdf.status == "FAIL").sum()
print(f"Passed: {len(pdf) - failed} / {len(pdf)}")
if failed: raise AssertionError(f"{failed} test(s) failed")
