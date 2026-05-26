-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Required SQL outputs
-- MAGIC Four profitability rollups against the gold aggregate table.

-- COMMAND ----------

-- MAGIC %md ## 1. Profit by Year

-- COMMAND ----------

SELECT order_year,
       ROUND(SUM(total_profit), 2) AS profit
FROM hive_metastore.ecom_sales.gold_profit_aggregate
GROUP BY order_year
ORDER BY order_year;

-- COMMAND ----------

-- MAGIC %md ## 2. Profit by Year + Product Category

-- COMMAND ----------

SELECT order_year,
       category,
       ROUND(SUM(total_profit), 2) AS profit
FROM hive_metastore.ecom_sales.gold_profit_aggregate
GROUP BY order_year, category
ORDER BY order_year, category;

-- COMMAND ----------

-- MAGIC %md ## 3. Profit by Customer

-- COMMAND ----------

SELECT customer_id,
       customer_name,
       ROUND(SUM(total_profit), 2) AS profit
FROM hive_metastore.ecom_sales.gold_profit_aggregate
GROUP BY customer_id, customer_name
ORDER BY profit DESC;

-- COMMAND ----------

-- MAGIC %md ## 4. Profit by Customer + Year

-- COMMAND ----------

SELECT customer_id,
       customer_name,
       order_year,
       ROUND(SUM(total_profit), 2) AS profit
FROM hive_metastore.ecom_sales.gold_profit_aggregate
GROUP BY customer_id, customer_name, order_year
ORDER BY customer_id, order_year;
