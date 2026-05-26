# Databricks notebook source
# MAGIC %md
# MAGIC # Test helpers
# MAGIC Used by 98_run_tests.py.

# COMMAND ----------

def assert_df_equal(actual, expected, sort_cols=None):
    """Assert two DataFrames have identical schema + rows (order-independent if sort_cols given)."""
    if actual.schema.simpleString() != expected.schema.simpleString():
        raise AssertionError(
            f"Schemas differ.\nActual:   {actual.schema.simpleString()}\n"
            f"Expected: {expected.schema.simpleString()}"
        )
    if sort_cols:
        actual = actual.orderBy(*sort_cols)
        expected = expected.orderBy(*sort_cols)
    actual_rows = [r.asDict() for r in actual.collect()]
    expected_rows = [r.asDict() for r in expected.collect()]
    if actual_rows != expected_rows:
        raise AssertionError(
            f"Rows differ.\nActual ({len(actual_rows)}):   {actual_rows}\n"
            f"Expected ({len(expected_rows)}): {expected_rows}"
        )

def rows_to_df(spark, rows, schema):
    """Build a DataFrame from list of tuples + StructType. Wrapper for readability."""
    return spark.createDataFrame(rows, schema=schema)
