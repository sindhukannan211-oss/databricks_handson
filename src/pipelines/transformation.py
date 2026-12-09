
from pyspark import pipelines as dp

# ecommerce_silver LAYER

@dp.materialized_view(name="workspace.ecommerce_silver.customers")
def ecommerce_silver_customer():
    df = spark.read.table("workspace.ecommerce_bronze.customers")
    return df.drop("_ingestion_timestamp")


@dp.materialized_view(name="workspace.ecommerce_silver.orders")
def ecommerce_silver_order():
    df = spark.read.table("workspace.ecommerce_bronze.orders")
    return df.drop("_ingestion_timestamp")


@dp.materialized_view(name="workspace.ecommerce_silver.payments")
def ecommerce_silver_payment():
    df = spark.read.table("workspace.ecommerce_bronze.payments")
    return df.drop("_ingestion_timestamp")


@dp.materialized_view(name="workspace.ecommerce_silver.products")
def ecommerce_silver_product():
    df = spark.read.table("workspace.ecommerce_bronze.products")
    return df.drop("_ingestion_timestamp")



# ==========================================
# ecommerce_gold LAYER
# Business-level aggregations
# ==========================================

from pyspark.sql import functions as F


# 1. CUSTOMER SUMMARY
# Customer-wise order count and revenue

@dp.materialized_view(name="workspace.ecommerce_gold.customer_summary")
def ecommerce_gold_customer_summary():

    customers = spark.read.table("workspace.ecommerce_silver.customers")
    orders = spark.read.table("workspace.ecommerce_silver.orders")

    result = (
        customers
        .join(orders, "customer_id", "left")
        .groupBy(
            "customer_id",
            "customer_code",
            "customer_name",
            "city",
            "state",
            "country"
        )
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.sum("quantity").alias("total_quantity"),
            F.sum("order_amount").alias("total_order_amount")
        )
        .fillna({
            "total_orders": 0,
            "total_quantity": 0,
            "total_order_amount": 0
        })
    )

    return result


# 2. DAILY SALES SUMMARY
# Date-wise sales analysis

@dp.materialized_view(name="workspace.ecommerce_gold.sales_summary")
def ecommerce_gold_sales_summary():

    orders = spark.read.table("workspace.ecommerce_silver.orders")

    result = (
        orders
        .groupBy("order_date", "order_status")
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.sum("quantity").alias("total_quantity"),
            F.sum("order_amount").alias("total_sales")
        )
    )

    return result


# 3. PRODUCT SUMMARY
# Product-wise sales analysis

@dp.materialized_view(name="workspace.ecommerce_gold.product_summary")
def ecommerce_gold_product_summary():

    products = spark.read.table("workspace.ecommerce_silver.products")
    orders = spark.read.table("workspace.ecommerce_silver.orders")

    result = (
        products
        .join(orders, "product_id", "left")
        .groupBy(
            "product_id",
            "product_code",
            "product_name",
            "category",
            "unit_price"
        )
        .agg(
            F.countDistinct("order_id").alias("total_orders"),
            F.sum("quantity").alias("total_quantity_sold"),
            F.sum("order_amount").alias("total_revenue")
        )
        .fillna({
            "total_orders": 0,
            "total_quantity_sold": 0,
            "total_revenue": 0
        })
    )

    return result


# 4. PAYMENT SUMMARY
# Payment method and status analysis

@dp.materialized_view(name="workspace.ecommerce_gold.payment_summary")
def ecommerce_gold_payment_summary():

    payments = spark.read.table("workspace.ecommerce_silver.payments")

    result = (
        payments
        .groupBy("payment_method", "payment_status")
        .agg(
            F.countDistinct("payment_id").alias("total_payments"),
            F.countDistinct("order_id").alias("total_orders"),
            F.sum("payment_amount").alias("total_payment_amount")
        )
    )

    return result
