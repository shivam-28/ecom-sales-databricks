# Databricks notebook source
# MAGIC %md
# MAGIC # Data quality helpers
# MAGIC Fail-fast on structural issues, warn on operational ones.

# COMMAND ----------

from pyspark.sql import functions as F

class DataQualityError(Exception):
    """Raised when a DQ gate fails. Bubbles up to fail the notebook/Job task."""
    pass

def assert_unique(df, cols, table: str):
    """Raise DataQualityError if `cols` are not unique."""
    n_total = df.count()
    n_distinct = df.select(*cols).distinct().count()
    if n_total != n_distinct:
        raise DataQualityError(
            f"{table}: columns {cols} not unique "
            f"({n_total - n_distinct} duplicate(s) of {n_total} total)"
        )

def assert_not_null(df, cols, table: str):
    """Raise DataQualityError if any value in any of `cols` is null."""
    for c in cols:
        n_null = df.filter(F.col(c).isNull()).count()
        if n_null > 0:
            raise DataQualityError(f"{table}: column '{c}' has {n_null} null(s)")

def warn_orphans(child, parent, key: str, child_name: str, parent_name: str) -> int:
    """Log count of child rows whose `key` has no match in `parent`. Returns the count.
    Does NOT raise - preserving rows with null FKs is the design intent."""
    orphans = child.join(parent.select(key), on=key, how="left_anti").count()
    if orphans > 0:
        print(f"WARN: {child_name} has {orphans} orphan(s) "
              f"(values of {key} not present in {parent_name})")
    return orphans
