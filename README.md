# 📦 Olist E-commerce Data Pipeline

An end-to-end batch data pipeline that turns **550,000+ raw rows** of real Brazilian e-commerce data (Olist, 9 source tables) into an analytics-ready **star schema in PostgreSQL**. It uses PySpark (bronze/silver/gold layers), automated data quality checks, Apache Airflow for orchestration and a Streamlit dashboard.

**Live dashboard:** [olist-data-pipeline-abhay.streamlit.app](https://olist-data-pipeline-abhay.streamlit.app)

```mermaid
flowchart LR
    A[Olist CSVs<br/>GitHub] -->|extract| B[(Bronze<br/>raw Parquet<br/>partitioned by ingest date)]
    B -->|PySpark clean,<br/>type, de-duplicate| C[(Silver<br/>clean tables)]
    C --> Q1{Data quality<br/>checks}
    Q1 -->|pass| D[(Gold<br/>star schema + marts)]
    D --> Q2{Data quality<br/>checks}
    Q2 -->|pass| E[(PostgreSQL<br/>analytics schema)]
    Q2 -->|pass| F[(DuckDB)] --> G[Streamlit dashboard]
    H[[Airflow DAG<br/>daily 02:00]] -.orchestrates.-> B & C & D & E
```

## Highlights

- **Medallion architecture**: bronze keeps the raw data exactly as received (with `_source_file` and `_ingested_at` columns, partitioned by `ingest_date`); silver holds cleaned, typed and de-duplicated tables; gold holds the star schema and business marts.
- **PySpark transformations**: timestamp parsing, window-function de-duplication (latest record wins), payment aggregation per order, latest review per order, Portuguese → English category mapping, fixing misspelled source columns.
- **Dimensional model**: `fact_order_items` (grain: one row per item in an order) with `dim_customer`, `dim_product`, `dim_seller` and `dim_date`. Four marts: monthly sales, category performance, delivery performance by state, seller performance.
- **Data quality gate**: 14 checks (uniqueness, not-null keys, referential integrity, value ranges, business rules). A failing critical check stops the pipeline, so bad data never reaches the warehouse. Results are saved to `reports/`.
- **PostgreSQL load**: idempotent full refresh using `COPY`, with primary keys and an index on the date key.
- **Airflow DAG**: 7 tasks with retries and timeouts. It was tested end to end with `airflow dags test`, and all 7 tasks succeeded.
- **Tests**: 6 pytest unit tests for the transformation logic.
- **Fast**: the full pipeline runs in about 40 seconds on a laptop (2 CPU cores).

## Pipeline run (real numbers)

| Layer | Table | Rows |
|---|---|---|
| Bronze | 8 raw tables | 550,000+ |
| Silver | orders / order_items / customers / products / sellers | 99,441 / 112,650 / 99,441 / 32,951 / 3,095 |
| Silver | payments (1 row per order) / reviews (latest per order) | 99,440 / 98,673 |
| Gold | fact_order_items | 112,650 |
| Gold | dim_date (2016-09 → 2018-11) | 800 |

Data quality: all 12 critical checks passed. One warning was flagged: 8 orders are marked *delivered* but have no delivery date in the source.

## Data model

```mermaid
erDiagram
    fact_order_items }o--|| dim_customer : customer_id
    fact_order_items }o--|| dim_product : product_id
    fact_order_items }o--|| dim_seller : seller_id
    fact_order_items }o--|| dim_date : order_date_key
    fact_order_items {
        string order_id PK
        int order_item_id PK
        int order_date_key FK
        decimal price
        decimal freight_value
        decimal item_total
        string payment_type
        int review_score
        int delivery_days
        boolean is_late
    }
```

## Insights from the warehouse

SQL for each one is in [`sql/analytics_queries.sql`](sql/analytics_queries.sql) (window functions: `LAG`, running `SUM`, `DENSE_RANK`).

- **R$ 15.7M** revenue from **98,199** orders between Sep 2016 and Aug 2018. Monthly revenue grew from R$ 137K (Jan 2017) to about R$ 1.1M by 2018. November 2017 (Black Friday) was the single biggest month: +53% vs October.
- **Late deliveries destroy satisfaction**: late orders average **2.55 ★** compared with **4.21 ★** for on-time orders.
- 7.9% of delivered orders arrived late. Rio de Janeiro (13% late, 15.1 days on average) does much worse than São Paulo (5.8%, 8.7 days).
- Only **3.05%** of customers ordered more than once, so retention is the biggest growth lever.
- Credit card is used in 75.5% of orders, followed by boleto at 19.9%.
- Top categories by revenue: health & beauty, watches & gifts, bed/bath/table.

## Run it

**Option 1: locally (Python 3.10+, Java 11/17)**

```bash
pip install -r requirements.txt
# PostgreSQL connection (default: postgresql://postgres:postgres@localhost:5432/olist)
export POSTGRES_URL=postgresql://postgres:postgres@localhost:5432/olist
python -m pipeline.run_pipeline                    # downloads data and runs every step
python -m pipeline.run_pipeline --skip-postgres    # without a PostgreSQL server
python -m pipeline.run_pipeline --step gold        # a single step
pytest -q                                          # unit tests
streamlit run dashboard/app.py                     # dashboard
```

**Option 2: Docker (PostgreSQL + Airflow)**

```bash
docker compose up --build
# open http://localhost:8080 (admin / admin) and trigger "olist_ecommerce_pipeline"
```

## Project structure

```
pipeline/
  config.py            settings (paths, sources, PostgreSQL URL)
  extract.py           download sources -> bronze Parquet
  transform_silver.py  cleaning, typing, de-duplication
  transform_gold.py    star schema + marts
  quality.py           data quality checks (critical / warning)
  load.py              PostgreSQL (COPY) and DuckDB loaders
  run_pipeline.py      CLI: run all steps or one step
dags/olist_ecommerce_pipeline.py   Airflow DAG
sql/analytics_queries.sql          business questions in SQL
tests/                             pytest unit tests
dashboard/app.py                   Streamlit dashboard
reports/                           data quality reports, last run summary
Dockerfile, docker-compose.yml     local Airflow + PostgreSQL stack
```

## Tech stack

Python · PySpark · SQL · PostgreSQL · Apache Airflow · DuckDB · Parquet · Pandas · Docker · Pytest · Streamlit

## Dataset

[Olist Brazilian E-commerce public dataset](https://github.com/olist/work-at-olist-data): 99k orders placed between 2016 and 2018 on multiple marketplaces in Brazil. It is real anonymised commercial data.

## Author

**Abhay Tiwari** – [GitHub](https://github.com/Abhaytiwari321) · [LinkedIn](https://www.linkedin.com/in/abhay-tiwari-89a507256)
