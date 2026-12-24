"""Silver: clean, type-cast and de-duplicate each bronze table."""
import logging

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from pipeline import config

log = logging.getLogger(__name__)


def read_bronze(spark: SparkSession, table: str) -> DataFrame:
    # Reads all ingestion partitions; the latest ingestion wins during de-duplication.
    return spark.read.parquet(str(config.BRONZE_DIR / table))


def latest_per_key(df: DataFrame, keys: list[str], order_col: str = "_ingested_at") -> DataFrame:
    w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def clean_orders(df: DataFrame) -> DataFrame:
    ts_cols = ["order_purchase_timestamp", "order_approved_at", "order_delivered_carrier_date",
               "order_delivered_customer_date", "order_estimated_delivery_date"]
    for c in ts_cols:
        df = df.withColumn(c, F.to_timestamp(c))
    df = df.withColumn("order_status", F.lower(F.trim("order_status")))
    df = df.filter(F.col("order_id").isNotNull() & F.col("order_purchase_timestamp").isNotNull())
    return latest_per_key(df, ["order_id"]).select("order_id", "customer_id", "order_status", *ts_cols)


def clean_order_items(df: DataFrame) -> DataFrame:
    df = (
        df.withColumn("order_item_id", F.col("order_item_id").cast("int"))
        .withColumn("price", F.col("price").cast("decimal(10,2)"))
        .withColumn("freight_value", F.col("freight_value").cast("decimal(10,2)"))
        .withColumn("shipping_limit_date", F.to_timestamp("shipping_limit_date"))
        .filter(F.col("price") >= 0)
    )
    return latest_per_key(df, ["order_id", "order_item_id"]).select(
        "order_id", "order_item_id", "product_id", "seller_id", "shipping_limit_date", "price", "freight_value")


def clean_payments(df: DataFrame) -> DataFrame:
    """One row per order: total paid, number of installments and the main payment type."""
    df = (
        df.withColumn("payment_sequential", F.col("payment_sequential").cast("int"))
        .withColumn("payment_installments", F.col("payment_installments").cast("int"))
        .withColumn("payment_value", F.col("payment_value").cast("decimal(10,2)"))
    )
    df = latest_per_key(df, ["order_id", "payment_sequential"])
    main_type = latest_per_key(df, ["order_id"], order_col="payment_value").select(
        "order_id", F.col("payment_type").alias("main_payment_type"))
    totals = df.groupBy("order_id").agg(
        F.sum("payment_value").cast("decimal(12,2)").alias("payment_total"),
        F.max("payment_installments").alias("payment_installments"),
        F.count("*").alias("payment_count"),
    )
    return totals.join(main_type, "order_id", "left")


def clean_reviews(df: DataFrame) -> DataFrame:
    """Keep the most recent review per order (some orders were reviewed more than once)."""
    df = (
        df.withColumn("review_score", F.col("review_score").cast("int"))
        .withColumn("review_creation_date", F.to_timestamp("review_creation_date"))
        .withColumn("review_answer_timestamp", F.to_timestamp("review_answer_timestamp"))
        .filter(F.col("review_score").between(1, 5))
    )
    return latest_per_key(df, ["order_id"], order_col="review_answer_timestamp").select(
        "order_id", "review_id", "review_score", "review_creation_date", "review_answer_timestamp")


def clean_customers(df: DataFrame) -> DataFrame:
    df = (
        df.withColumn("customer_city", F.initcap(F.trim("customer_city")))
        .withColumn("customer_state", F.upper(F.trim("customer_state")))
    )
    return latest_per_key(df, ["customer_id"]).select(
        "customer_id", "customer_unique_id", "customer_zip_code_prefix", "customer_city", "customer_state")


def clean_sellers(df: DataFrame) -> DataFrame:
    df = (
        df.withColumn("seller_city", F.initcap(F.trim("seller_city")))
        .withColumn("seller_state", F.upper(F.trim("seller_state")))
    )
    return latest_per_key(df, ["seller_id"]).select(
        "seller_id", "seller_zip_code_prefix", "seller_city", "seller_state")


def clean_products(products: DataFrame, translation: DataFrame) -> DataFrame:
    """Fix the misspelled source columns, cast numbers and add the English category name."""
    translation = translation.select(
        F.col("\ufeffproduct_category_name").alias("product_category_name")
        if "\ufeffproduct_category_name" in translation.columns else F.col("product_category_name"),
        "product_category_name_english",
    )
    df = (
        products.withColumnRenamed("product_name_lenght", "product_name_length")
        .withColumnRenamed("product_description_lenght", "product_description_length")
    )
    for c in ["product_name_length", "product_description_length", "product_photos_qty",
              "product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm"]:
        df = df.withColumn(c, F.col(c).cast("int"))
    df = latest_per_key(df, ["product_id"]).join(translation, "product_category_name", "left")
    return df.withColumn(
        "product_category",
        F.coalesce("product_category_name_english", "product_category_name", F.lit("unknown")),
    ).select("product_id", "product_category", "product_name_length", "product_description_length",
             "product_photos_qty", "product_weight_g", "product_length_cm", "product_height_cm",
             "product_width_cm")


def build_silver(spark: SparkSession) -> dict[str, int]:
    tables = {
        "orders": clean_orders(read_bronze(spark, "orders")),
        "order_items": clean_order_items(read_bronze(spark, "order_items")),
        "payments": clean_payments(read_bronze(spark, "payments")),
        "reviews": clean_reviews(read_bronze(spark, "reviews")),
        "customers": clean_customers(read_bronze(spark, "customers")),
        "sellers": clean_sellers(read_bronze(spark, "sellers")),
        "products": clean_products(read_bronze(spark, "products"), read_bronze(spark, "category_translation")),
    }
    counts = {}
    for name, df in tables.items():
        df.write.mode("overwrite").parquet(str(config.SILVER_DIR / name))
        counts[name] = spark.read.parquet(str(config.SILVER_DIR / name)).count()
        log.info("silver.%s: %s rows", name, counts[name])
    return counts
