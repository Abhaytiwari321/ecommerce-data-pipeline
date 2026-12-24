"""Data quality checks. Critical failures stop the pipeline; warnings are only reported."""
import json
import logging
from dataclasses import asdict, dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline import config

log = logging.getLogger(__name__)


@dataclass
class CheckResult:
    layer: str
    table: str
    check: str
    passed: bool
    failed_rows: int
    severity: str  # "critical" or "warning"


class DataQualityError(Exception):
    pass


def not_null(df: DataFrame, cols: list[str]) -> int:
    cond = None
    for c in cols:
        cond = F.col(c).isNull() if cond is None else cond | F.col(c).isNull()
    return df.filter(cond).count()


def duplicates(df: DataFrame, keys: list[str]) -> int:
    return df.groupBy(*keys).count().filter("count > 1").count()


def orphans(child: DataFrame, parent: DataFrame, key: str) -> int:
    return child.select(key).distinct().join(parent.select(key).distinct(), key, "left_anti").count()


def run_checks(spark: SparkSession, layer: str = "silver") -> list[CheckResult]:
    base = config.SILVER_DIR if layer == "silver" else config.GOLD_DIR
    read = lambda name: spark.read.parquet(str(base / name))  # noqa: E731
    results: list[CheckResult] = []

    def add(table, check, failed, severity="critical"):
        results.append(CheckResult(layer, table, check, failed == 0, failed, severity))

    if layer == "silver":
        orders, items, customers = read("orders"), read("order_items"), read("customers")
        products, sellers, reviews = read("products"), read("sellers"), read("reviews")
        add("orders", "order_id unique", duplicates(orders, ["order_id"]))
        add("orders", "keys not null", not_null(orders, ["order_id", "customer_id", "order_purchase_timestamp"]))
        add("order_items", "(order_id, order_item_id) unique", duplicates(items, ["order_id", "order_item_id"]))
        add("order_items", "price and freight not negative",
            items.filter((F.col("price") < 0) | (F.col("freight_value") < 0)).count())
        add("order_items", "every item has an order", orphans(items, orders, "order_id"))
        add("order_items", "every item has a product", orphans(items, products, "product_id"))
        add("order_items", "every item has a seller", orphans(items, sellers, "seller_id"))
        add("orders", "every order has a customer", orphans(orders, customers, "customer_id"))
        add("reviews", "review_score between 1 and 5", reviews.filter(~F.col("review_score").between(1, 5)).count())
        add("orders", "delivered orders have a delivery date",
            orders.filter((F.col("order_status") == "delivered") & F.col("order_delivered_customer_date").isNull()).count(),
            "warning")
        add("orders", "delivery date not before purchase",
            orders.filter(F.col("order_delivered_customer_date") < F.col("order_purchase_timestamp")).count(), "warning")
    else:
        fact = read("fact_order_items")
        add("fact_order_items", "grain unique", duplicates(fact, ["order_id", "order_item_id"]))
        add("fact_order_items", "every row has a date in dim_date",
            fact.join(read("dim_date"), fact.order_date_key == F.col("date_key"), "left_anti").count())
        add("fact_order_items", "item_total = price + freight",
            fact.filter(F.col("item_total") != F.col("price") + F.col("freight_value")).count())
    return results


def assert_quality(spark: SparkSession, layer: str) -> list[CheckResult]:
    results = run_checks(spark, layer)
    config.REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    report_path = config.REPORTS_DIR / f"data_quality_{layer}.json"
    report_path.write_text(json.dumps([asdict(r) for r in results], indent=2))
    for r in results:
        log.info("[%s] %-9s %s.%s -> %s failed rows", "PASS" if r.passed else "FAIL",
                 r.severity, r.table, r.check, r.failed_rows)
    critical = [r for r in results if not r.passed and r.severity == "critical"]
    if critical:
        raise DataQualityError(f"{len(critical)} critical check(s) failed: {[c.check for c in critical]}")
    return results
