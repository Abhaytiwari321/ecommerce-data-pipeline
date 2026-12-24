"""Central settings for the pipeline. Everything can be overridden with environment variables."""
import os
from pathlib import Path

ROOT = Path(os.getenv("PIPELINE_ROOT", Path(__file__).resolve().parents[1]))
DATA_DIR = ROOT / "data"
BRONZE_DIR = DATA_DIR / "bronze"      # raw files exactly as received, stored as Parquet
SILVER_DIR = DATA_DIR / "silver"      # cleaned, typed, de-duplicated tables
GOLD_DIR = DATA_DIR / "gold"          # star schema + business marts
WAREHOUSE_DUCKDB = DATA_DIR / "warehouse" / "olist.duckdb"
REPORTS_DIR = ROOT / "reports"

SOURCE_BASE_URL = os.getenv(
    "SOURCE_BASE_URL",
    "https://raw.githubusercontent.com/olist/work-at-olist-data/master/datasets",
)

# source table name -> file name in the Olist public dataset
SOURCES = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
    "reviews": "olist_order_reviews_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
    "products": "olist_products_dataset.csv",
    "category_translation": "product_category_name_translation.csv",
}

POSTGRES_URL = os.getenv("POSTGRES_URL", "postgresql://postgres:postgres@localhost:5432/olist")
POSTGRES_SCHEMA = os.getenv("POSTGRES_SCHEMA", "analytics")

SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
SPARK_DRIVER_MEMORY = os.getenv("SPARK_DRIVER_MEMORY", "3g")
