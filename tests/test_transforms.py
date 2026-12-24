"""Unit tests for the silver/gold transformations, using tiny in-memory DataFrames."""
from datetime import datetime

from pipeline import transform_gold as gold
from pipeline import transform_silver as silver


def test_clean_orders_dedupes_and_types(spark):
    rows = [
        ("o1", "c1", " Delivered ", "2018-01-01 10:00:00", None, None, "2018-01-05 10:00:00", "2018-01-10 00:00:00", datetime(2024, 1, 1)),
        ("o1", "c1", "shipped", "2018-01-01 10:00:00", None, None, None, "2018-01-10 00:00:00", datetime(2024, 1, 2)),
        (None, "c2", "delivered", "2018-01-01 10:00:00", None, None, None, None, datetime(2024, 1, 1)),
    ]
    schema = ("order_id string, customer_id string, order_status string, order_purchase_timestamp string, "
              "order_approved_at string, order_delivered_carrier_date string, order_delivered_customer_date string, "
              "order_estimated_delivery_date string, _ingested_at timestamp")
    out = silver.clean_orders(spark.createDataFrame(rows, schema)).collect()
    assert len(out) == 1                         # null key dropped, duplicate collapsed
    assert out[0].order_status == "shipped"      # latest ingestion wins
    assert isinstance(out[0].order_purchase_timestamp, datetime)


def test_payments_aggregated_per_order(spark):
    rows = [("o1", "1", "credit_card", "3", "100.00", datetime(2024, 1, 1)),
            ("o1", "2", "voucher", "1", "20.50", datetime(2024, 1, 1))]
    cols = ["order_id", "payment_sequential", "payment_type", "payment_installments", "payment_value", "_ingested_at"]
    out = silver.clean_payments(spark.createDataFrame(rows, cols)).collect()[0]
    assert float(out.payment_total) == 120.50
    assert out.payment_installments == 3
    assert out.main_payment_type == "credit_card"   # largest payment


def test_reviews_keep_latest_and_valid_scores(spark):
    rows = [("r1", "o1", "2", "2018-01-01 00:00:00", "2018-01-02 00:00:00"),
            ("r2", "o1", "5", "2018-01-03 00:00:00", "2018-01-04 00:00:00"),
            ("r3", "o2", "9", "2018-01-03 00:00:00", "2018-01-04 00:00:00")]
    cols = ["review_id", "order_id", "review_score", "review_creation_date", "review_answer_timestamp"]
    out = silver.clean_reviews(spark.createDataFrame(rows, cols)).collect()
    assert [(r.order_id, r.review_score) for r in out] == [("o1", 5)]


def test_products_get_english_category(spark):
    products = spark.createDataFrame(
        [("p1", "beleza_saude", "40", "300", "2", "500", "10", "10", "10", None),
         ("p2", None, None, None, None, None, None, None, None, None)],
        "product_id string, product_category_name string, product_name_lenght string, "
        "product_description_lenght string, product_photos_qty string, product_weight_g string, "
        "product_length_cm string, product_height_cm string, product_width_cm string, _ingested_at timestamp")
    translation = spark.createDataFrame([("beleza_saude", "health_beauty")],
                                        ["product_category_name", "product_category_name_english"])
    out = {r.product_id: r for r in silver.clean_products(products, translation).collect()}
    assert out["p1"].product_category == "health_beauty"
    assert out["p1"].product_name_length == 40
    assert out["p2"].product_category == "unknown"


def test_fact_delivery_metrics(spark):
    orders = spark.createDataFrame(
        [("o1", "c1", "delivered", datetime(2018, 1, 1), datetime(2018, 1, 12), datetime(2018, 1, 10))],
        ["order_id", "customer_id", "order_status", "order_purchase_timestamp",
         "order_delivered_customer_date", "order_estimated_delivery_date"])
    items = spark.createDataFrame([("o1", 1, "p1", "s1", 100.0, 15.0)],
                                  ["order_id", "order_item_id", "product_id", "seller_id", "price", "freight_value"])
    payments = spark.createDataFrame([("o1", "boleto", 1)], ["order_id", "main_payment_type", "payment_installments"])
    reviews = spark.createDataFrame([("o1", 2)], ["order_id", "review_score"])
    row = gold.build_fact_order_items(orders, items, payments, reviews).collect()[0]
    assert row.order_date_key == 20180101
    assert row.delivery_days == 11 and row.estimated_delivery_days == 9
    assert row.is_late is True
    assert float(row.item_total) == 115.0


def test_dim_date_covers_range(spark):
    orders = spark.createDataFrame([(datetime(2018, 1, 30), datetime(2018, 2, 2))],
                                   ["order_purchase_timestamp", "order_estimated_delivery_date"])
    rows = gold.build_dim_date(orders).orderBy("date").collect()
    assert [r.date_key for r in rows] == [20180130, 20180131, 20180201, 20180202]
    assert rows[0].month_name == "Jan"
