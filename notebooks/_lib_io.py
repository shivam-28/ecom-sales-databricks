# Databricks notebook source
# pyright: reportUndefinedVariable=false
# MAGIC %md
# MAGIC # Delta write helper
# MAGIC Centralised write semantics so orchestrator notebooks don't duplicate boilerplate.

# COMMAND ----------

def write_delta(df, fq_table: str, mode: str = "overwrite", partition_by=None):
    """Write a DataFrame as a managed Delta table.

    Args:
        df: Spark DataFrame to write.
        fq_table: fully-qualified table name (catalog.schema.name).
        mode: 'overwrite' (default) or 'append'.
        partition_by: optional list of partition columns.
    """
    writer = df.coalesce(1).write.format("delta").mode(mode)
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.option("overwriteSchema", "true").saveAsTable(fq_table)
    return spark.table(fq_table).count()
