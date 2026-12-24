"""Gold: star schema (facts + dimensions) and business marts built from silver."""
import logging

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline import config

log = logging.getLogger(__name__)


def silver(spark: SparkSession, name: str) -> DataFrame:
    return spark.read.parquet(str(config.SILVER_DIR / name))


def build_dim_date(orders: DataFrame) -> DataFrame:
    bounds = orders.select(
        F.to_date(F.min("order_purchase_timestamp")).alias("start"),
        F.to_date(F.max("order_estimated_delivery_date")).alias("end"),
    )
    days = bounds.select(F.explode(F.sequence("start", "end")).alias("date"))
    return days.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("year"),
        F.quarter("date").alias("quarter"),
        F.month("date").alias("month"),
        F.date_format("date", "MMM").alias("month_name"),
        F.dayofmonth("date").alias("day"),
        F.date_format("date", "E").alias("weekday"),
        F.dayofweek("date").isin(1, 7).alias("is_weekend"),
    )


def build_fact_order_items(orders, items, payments, reviews) -> DataFrame:
    """Grain: one row per item in an order."""
    o = orders.select(
        "order_id", "customer_id", "order_status", "order_purchase_timestamp",
        "order_delivered_customer_date", "order_estimated_delivery_date",
    )
    df = (
        items.join(o, "order_id", "inner")
        .join(payments.select("order_id", "main_payment_type", "payment_installments"), "order_id", "left")
        .join(reviews.select("order_id", "review_score"), "order_id", "left")
    )
    delivered = F.col("order_delivered_customer_date").isNotNull()
    return df.select(
        "order_id", "order_item_id", "customer_id", "seller_id", "product_id",
        F.date_format("order_purchase_timestamp", "yyyyMMdd").cast("int").alias("order_date_key"),
        "order_purchase_timestamp", "order_status",
        "price", "freight_value",
        (F.col("price") + F.col("freight_value")).cast("decimal(12,2)").alias("item_total"),
        F.col("main_payment_type").alias("payment_type"), "payment_installments", "review_score",
        F.when(delivered, F.datediff("order_delivered_customer_date", "order_purchase_timestamp")).alias("delivery_days"),
        F.datediff("order_estimated_delivery_date", "order_purchase_timestamp").alias("estimated_delivery_days"),
        F.when(delivered, F.col("order_delivered_customer_date") > F.col("order_estimated_delivery_date")).alias("is_late"),
    )


def build_marts(fact: DataFrame, dim_customer: DataFrame, dim_product: DataFrame, dim_seller: DataFrame) -> dict[str, DataFrame]:
    sold = fact.filter(~F.col("order_status").isin("canceled", "unavailable"))
    monthly = (
        sold.withColumn("month", F.date_format("order_purchase_timestamp", "yyyy-MM"))
        .join(dim_customer.select("customer_id", "customer_unique_id"), "customer_id")
        .groupBy("month")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.countDistinct("customer_unique_id").alias("customers"),
            F.sum("item_total").cast("decimal(14,2)").alias("revenue"),
        )
        .withColumn("avg_order_value", (F.col("revenue") / F.col("orders")).cast("decimal(10,2)"))
    )
    category = (
        sold.join(dim_product.select("product_id", "product_category"), "product_id")
        .groupBy("product_category")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.count("*").alias("items_sold"),
            F.sum("price").cast("decimal(14,2)").alias("revenue"),
            F.round(F.avg("review_score"), 2).alias("avg_review_score"),
        )
    )
    delivery = (
        sold.filter(F.col("delivery_days").isNotNull())
        .join(dim_customer.select("customer_id", "customer_state"), "customer_id")
        .groupBy("customer_state")
        .agg(
            F.countDistinct("order_id").alias("delivered_orders"),
            F.round(F.avg("delivery_days"), 1).alias("avg_delivery_days"),
            F.round(F.avg(F.col("is_late").cast("int")) * 100, 1).alias("late_delivery_pct"),
            F.round(F.avg("review_score"), 2).alias("avg_review_score"),
        )
    )
    sellers = (
        sold.join(dim_seller.select("seller_id", "seller_state"), "seller_id")
        .groupBy("seller_id", "seller_state")
        .agg(
            F.countDistinct("order_id").alias("orders"),
            F.sum("price").cast("decimal(14,2)").alias("revenue"),
            F.round(F.avg("review_score"), 2).alias("avg_review_score"),
        )
    )
    return {"mart_monthly_sales": monthly, "mart_category_performance": category,
            "mart_delivery_by_state": delivery, "mart_seller_performance": sellers}


def build_gold(spark: SparkSession) -> dict[str, int]:
    orders = silver(spark, "orders")
    fact = build_fact_order_items(orders, silver(spark, "order_items"), silver(spark, "payments"), silver(spark, "reviews"))
    dims = {
        "dim_customer": silver(spark, "customers"),
        "dim_seller": silver(spark, "sellers"),
        "dim_product": silver(spark, "products"),
        "dim_date": build_dim_date(orders),
    }
    tables = {"fact_order_items": fact, **dims}
    counts = {}
    for name, df in tables.items():
        df.write.mode("overwrite").parquet(str(config.GOLD_DIR / name))
    written = {n: spark.read.parquet(str(config.GOLD_DIR / n)) for n in tables}
    marts = build_marts(written["fact_order_items"], written["dim_customer"], written["dim_product"], written["dim_seller"])
    for name, df in marts.items():
        df.write.mode("overwrite").parquet(str(config.GOLD_DIR / name))
    for name in [*tables, *marts]:
        counts[name] = spark.read.parquet(str(config.GOLD_DIR / name)).count()
        log.info("gold.%s: %s rows", name, counts[name])
    return counts
