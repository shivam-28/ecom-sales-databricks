# Databricks notebook source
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

# MAGIC %run ./_lib_transforms_enrich

# COMMAND ----------

# MAGIC %md ## build_enriched_orders tests

# COMMAND ----------

from pyspark.sql.types import DateType, DecimalType
from decimal import Decimal

_SILVER_ORD_SCHEMA = StructType([
    StructField("row_id", IntegerType()),
    StructField("order_id", StringType()),
    StructField("order_date", DateType()),
    StructField("ship_date", DateType()),
    StructField("ship_mode", StringType()),
    StructField("customer_id", StringType()),
    StructField("product_id", StringType()),
    StructField("quantity", IntegerType()),
    StructField("price", DecimalType(12,2)),
    StructField("discount", DecimalType(5,4)),
    StructField("profit", DecimalType(12,2)),
    StructField("_ingested_at", TimestampType()),
])

_SILVER_CUST_SCHEMA = StructType([
    StructField("customer_id", StringType()),
    StructField("customer_name", StringType()),
    StructField("email", StringType()),
    StructField("phone", StringType()),
    StructField("address", StringType()),
    StructField("segment", StringType()),
    StructField("country", StringType()),
    StructField("city", StringType()),
    StructField("state", StringType()),
    StructField("postal_code", StringType()),
    StructField("region", StringType()),
    StructField("_ingested_at", TimestampType()),
])

_SILVER_PROD_SCHEMA = StructType([
    StructField("product_id", StringType()),
    StructField("category", StringType()),
    StructField("sub_category", StringType()),
    StructField("product_name", StringType()),
    StructField("state", StringType()),
    StructField("price_per_product", DecimalType(10,3)),
    StructField("_ingested_at", TimestampType()),
])

_TS = datetime(2026,1,1,0,0,0)

def _silver_order(row_id=1, order_id="O-1", order_date=date(2017,3,15),
                 customer_id="C-1", product_id="P-1", profit=Decimal("10.00")):
    return (row_id, order_id, order_date, order_date, "Standard Class",
            customer_id, product_id, 1, Decimal("100.00"),
            Decimal("0.0000"), profit, _TS)

def _silver_customer(customer_id="C-1", customer_name="Jane Doe", country="USA"):
    return (customer_id, customer_name, "j@x.com", "555", "addr", "Consumer",
            country, "NYC", "NY", "10001", "East", _TS)

def _silver_product(product_id="P-1", category="Furniture", sub_category="Chairs"):
    return (product_id, category, sub_category, "Name", "NY", Decimal("10.000"), _TS)

@test("build_enriched_orders fully populates joined columns when all keys match")
def _():
    orders    = spark.createDataFrame([_silver_order()], _SILVER_ORD_SCHEMA)
    customers = spark.createDataFrame([_silver_customer()], _SILVER_CUST_SCHEMA)
    products  = spark.createDataFrame([_silver_product()], _SILVER_PROD_SCHEMA)
    out = build_enriched_orders(orders, customers, products).collect()[0]
    assert out["customer_name"] == "Jane Doe", out["customer_name"]
    assert out["country"] == "USA", out["country"]
    assert out["category"] == "Furniture", out["category"]
    assert out["sub_category"] == "Chairs", out["sub_category"]
    assert out["order_year"] == 2017, out["order_year"]

@test("build_enriched_orders preserves row with null customer match (left join)")
def _():
    orders    = spark.createDataFrame(
        [_silver_order(customer_id="C-MISSING")], _SILVER_ORD_SCHEMA)
    customers = spark.createDataFrame([_silver_customer(customer_id="C-1")], _SILVER_CUST_SCHEMA)
    products  = spark.createDataFrame([_silver_product()], _SILVER_PROD_SCHEMA)
    out = build_enriched_orders(orders, customers, products).collect()
    assert len(out) == 1
    assert out[0]["customer_name"] is None
    assert out[0]["country"] is None
    assert out[0]["category"] == "Furniture"

@test("build_enriched_orders preserves row with null product match (left join)")
def _():
    orders    = spark.createDataFrame(
        [_silver_order(product_id="P-MISSING")], _SILVER_ORD_SCHEMA)
    customers = spark.createDataFrame([_silver_customer()], _SILVER_CUST_SCHEMA)
    products  = spark.createDataFrame([_silver_product(product_id="P-1")], _SILVER_PROD_SCHEMA)
    out = build_enriched_orders(orders, customers, products).collect()
    assert len(out) == 1
    assert out[0]["category"] is None
    assert out[0]["sub_category"] is None
    assert out[0]["customer_name"] == "Jane Doe"

@test("build_enriched_orders row count invariant: enriched == orders")
def _():
    orders = spark.createDataFrame(
        [_silver_order(row_id=i, customer_id=f"C-{i}") for i in range(1, 6)],
        _SILVER_ORD_SCHEMA)
    customers = spark.createDataFrame([], _SILVER_CUST_SCHEMA)
    products  = spark.createDataFrame([], _SILVER_PROD_SCHEMA)
    enriched = build_enriched_orders(orders, customers, products)
    assert enriched.count() == orders.count() == 5

@test("build_enriched_orders computes order_year across year boundary")
def _():
    orders = spark.createDataFrame(
        [_silver_order(row_id=1, order_date=date(2016,12,31)),
         _silver_order(row_id=2, order_date=date(2017,1,1))],
        _SILVER_ORD_SCHEMA)
    customers = spark.createDataFrame([_silver_customer()], _SILVER_CUST_SCHEMA)
    products  = spark.createDataFrame([_silver_product()], _SILVER_PROD_SCHEMA)
    years = {r["row_id"]: r["order_year"]
             for r in build_enriched_orders(orders, customers, products).collect()}
    assert years == {1: 2016, 2: 2017}, years

# COMMAND ----------

# MAGIC %run ./_lib_transforms_aggregate

# COMMAND ----------

# MAGIC %md ## aggregate_profit tests

# COMMAND ----------

_ENRICHED_SCHEMA = StructType([
    StructField("row_id", IntegerType()),
    StructField("order_id", StringType()),
    StructField("order_date", DateType()),
    StructField("ship_date", DateType()),
    StructField("ship_mode", StringType()),
    StructField("customer_id", StringType()),
    StructField("product_id", StringType()),
    StructField("quantity", IntegerType()),
    StructField("price", DecimalType(12,2)),
    StructField("discount", DecimalType(5,4)),
    StructField("profit", DecimalType(12,2)),
    StructField("_ingested_at", TimestampType()),
    StructField("customer_name", StringType()),
    StructField("country", StringType()),
    StructField("category", StringType()),
    StructField("sub_category", StringType()),
    StructField("order_year", IntegerType()),
])

def _enriched_row(row_id=1, customer_id="C-1", customer_name="Jane",
                category="Furniture", sub_category="Chairs",
                order_year=2017, profit=Decimal("10.00")):
    return (row_id, "O-1", date(order_year,1,1), date(order_year,1,2),
            "Std", customer_id, "P-1", 1, Decimal("100.00"),
            Decimal("0.0000"), profit, _TS,
            customer_name, "USA", category, sub_category, order_year)

@test("aggregate_profit produces one row per (year, cat, sub, customer)")
def _():
    df = spark.createDataFrame([_enriched_row(profit=Decimal("10.00"))], _ENRICHED_SCHEMA)
    out = aggregate_profit(df).collect()
    assert len(out) == 1
    assert float(out[0]["total_profit"]) == 10.00

@test("aggregate_profit sums profits within the same (year, cat, sub, customer) group")
def _():
    df = spark.createDataFrame(
        [_enriched_row(row_id=1, profit=Decimal("10.00")),
         _enriched_row(row_id=2, profit=Decimal("20.00"))], _ENRICHED_SCHEMA)
    out = aggregate_profit(df).collect()
    assert len(out) == 1, len(out)
    assert float(out[0]["total_profit"]) == 30.00, out[0]["total_profit"]

@test("aggregate_profit handles decimal precision exactly: 0.10 + 0.20 = 0.30")
def _():
    df = spark.createDataFrame(
        [_enriched_row(row_id=1, profit=Decimal("0.10")),
         _enriched_row(row_id=2, profit=Decimal("0.20"))], _ENRICHED_SCHEMA)
    total = aggregate_profit(df).collect()[0]["total_profit"]
    assert total == Decimal("0.30"), total

# COMMAND ----------

# MAGIC %md ## End-to-end smoke test

# COMMAND ----------

@test("end-to-end: 3 orders -> enriched -> aggregate matches expected")
def _():
    # 3 orders across 2 customers, 2 categories, 1 year
    orders_bronze = spark.createDataFrame([
        (1, "O-1", "1/3/2017", "5/3/2017", "Std", "C-1", "P-1", 1, 100.0, 0.0, 10.0,
         datetime(2026,1,1)),
        (2, "O-2", "2/3/2017", "6/3/2017", "Std", "C-1", "P-1", 2, 200.0, 0.0, 20.0,
         datetime(2026,1,1)),
        (3, "O-3", "3/3/2017", "7/3/2017", "Std", "C-2", "P-2", 1, 50.0,  0.0, 5.0,
         datetime(2026,1,1)),
    ], _BRONZE_ORD_SCHEMA)
    customers_bronze = spark.createDataFrame([
        _bronze_customer_row(customer_id="C-1", customer_name="Alice"),
        _bronze_customer_row(customer_id="C-2", customer_name="Bob"),
    ], _BRONZE_CUST_SCHEMA)
    products_bronze = spark.createDataFrame([
        _bronze_product_row(product_id="P-1", category="Furniture", sub_category="Chairs"),
        _bronze_product_row(product_id="P-2", category="Office Supplies", sub_category="Paper"),
    ], _BRONZE_PROD_SCHEMA)

    customers = clean_customers(customers_bronze)
    products  = clean_products(products_bronze)
    orders    = clean_orders(orders_bronze)
    enriched  = build_enriched_orders(orders, customers, products)
    gold      = aggregate_profit(enriched)

    out = {(r["customer_id"], r["category"]): float(r["total_profit"])
           for r in gold.collect()}
    assert out == {
        ("C-1", "Furniture"): 30.00,
        ("C-2", "Office Supplies"): 5.00,
    }, out

# COMMAND ----------

# MAGIC %md ## Results

# COMMAND ----------

import pandas as pd
pdf = pd.DataFrame(results, columns=["test", "status", "message"])
display(pdf)
fails = pdf[pdf.status == "FAIL"]
print(f"Passed: {len(pdf) - len(fails)} / {len(pdf)}")
if len(fails) > 0:
    failure_report = "\n".join(f"  - {r['test']}: {r['message']}" for _, r in fails.iterrows())
    raise AssertionError(
        f"{len(fails)} test(s) failed:\n{failure_report}"
    )
