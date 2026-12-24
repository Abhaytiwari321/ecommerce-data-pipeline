"""Load gold tables into PostgreSQL (warehouse) and a DuckDB file (used by the dashboard)."""
import io
import logging
from urllib.parse import urlparse

import duckdb
import pandas as pd

from pipeline import config

log = logging.getLogger(__name__)

GOLD_TABLES = [
    "dim_date", "dim_customer", "dim_seller", "dim_product", "fact_order_items",
    "mart_monthly_sales", "mart_category_performance", "mart_delivery_by_state", "mart_seller_performance",
]

PG_TYPES = {
    "Int32": "INTEGER", "Int64": "BIGINT", "Float64": "DOUBLE PRECISION", "float64": "DOUBLE PRECISION",
    "boolean": "BOOLEAN", "string": "TEXT", "object": "TEXT", "date32[day][pyarrow]": "DATE",
    "datetime64[ns]": "TIMESTAMP", "datetime64[us]": "TIMESTAMP", "datetime64[ms]": "TIMESTAMP",
}


def read_gold(table: str) -> pd.DataFrame:
    # numpy_nullable keeps NULLs in int/bool columns instead of turning them into floats/objects
    df = pd.read_parquet(config.GOLD_DIR / table, dtype_backend="numpy_nullable")
    for col in df.columns:
        if df[col].dtype == object:
            sample = df[col].dropna()
            if len(sample) and type(sample.iloc[0]).__name__ == "Decimal":
                df[col] = df[col].astype("Float64")
            elif len(sample) and type(sample.iloc[0]).__name__ == "date":
                df[col] = pd.to_datetime(df[col])
    return df


def load_postgres(url: str = config.POSTGRES_URL, schema: str = config.POSTGRES_SCHEMA) -> dict[str, int]:
    """Idempotent full refresh: each table is rebuilt inside one transaction using COPY."""
    import psycopg2

    p = urlparse(url)
    conn = psycopg2.connect(host=p.hostname, port=p.port or 5432, user=p.username,
                            password=p.password, dbname=p.path.lstrip("/"))
    counts = {}
    with conn, conn.cursor() as cur:
        cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        for table in GOLD_TABLES:
            df = read_gold(table)
            cols = ", ".join(f'"{c}" {PG_TYPES.get(str(t), "TEXT")}' for c, t in df.dtypes.items())
            cur.execute(f"DROP TABLE IF EXISTS {schema}.{table} CASCADE")
            cur.execute(f"CREATE TABLE {schema}.{table} ({cols})")
            buf = io.StringIO()
            df.to_csv(buf, index=False, header=False, na_rep="\\N")
            buf.seek(0)
            cur.copy_expert(f"COPY {schema}.{table} FROM STDIN WITH (FORMAT csv, NULL '\\N')", buf)
            counts[table] = len(df)
            log.info("postgres %s.%s: %s rows", schema, table, len(df))
        cur.execute(f"ALTER TABLE {schema}.fact_order_items ADD PRIMARY KEY (order_id, order_item_id)")
        cur.execute(f"ALTER TABLE {schema}.dim_customer ADD PRIMARY KEY (customer_id)")
        cur.execute(f"ALTER TABLE {schema}.dim_product ADD PRIMARY KEY (product_id)")
        cur.execute(f"ALTER TABLE {schema}.dim_seller ADD PRIMARY KEY (seller_id)")
        cur.execute(f"ALTER TABLE {schema}.dim_date ADD PRIMARY KEY (date_key)")
        cur.execute(f"CREATE INDEX ON {schema}.fact_order_items (order_date_key)")
    conn.close()
    return counts


def load_duckdb(path=config.WAREHOUSE_DUCKDB) -> dict[str, int]:
    path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(path))
    counts = {}
    for table in GOLD_TABLES:
        con.execute(f"CREATE OR REPLACE TABLE {table} AS SELECT * FROM read_parquet(?)",
                    [str(config.GOLD_DIR / table / "*.parquet")])
        counts[table] = con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
    con.close()
    return counts
