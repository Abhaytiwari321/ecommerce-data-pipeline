"""Streamlit dashboard on top of the gold layer (DuckDB copy of the warehouse)."""
import json
from pathlib import Path

import altair as alt
import duckdb
import pandas as pd
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
DB = ROOT / "data" / "warehouse" / "olist.duckdb"

st.set_page_config(page_title="Olist E-commerce Data Pipeline", page_icon="📦", layout="wide")


@st.cache_resource
def conn():
    return duckdb.connect(str(DB), read_only=True)


def q(sql: str) -> pd.DataFrame:
    return conn().execute(sql).df()


st.title("📦 Olist E-commerce Data Pipeline")
st.caption("Raw CSVs → PySpark bronze / silver / gold → data quality checks → star schema in PostgreSQL. "
           "This dashboard reads the gold layer. Currency: Brazilian real (R$).")

years = q("SELECT DISTINCT year FROM dim_date d JOIN fact_order_items f ON f.order_date_key = d.date_key ORDER BY year")["year"].tolist()
year = st.sidebar.selectbox("Year", ["All", *years])
year_filter = "" if year == "All" else f"AND d.year = {int(year)}"
st.sidebar.markdown("---")
st.sidebar.markdown("**Data model**: `fact_order_items` + `dim_customer`, `dim_product`, `dim_seller`, `dim_date`")
st.sidebar.markdown("[GitHub repo](https://github.com/Abhaytiwari321/ecommerce-data-pipeline)")

base = f"""
FROM fact_order_items f
JOIN dim_date d ON d.date_key = f.order_date_key
WHERE f.order_status NOT IN ('canceled', 'unavailable') {year_filter}
"""
kpi = q(f"""
SELECT COUNT(DISTINCT f.order_id) AS orders, SUM(f.item_total) AS revenue,
       COUNT(DISTINCT c.customer_unique_id) AS customers, AVG(f.review_score) AS review,
       100 * AVG(CASE WHEN f.is_late THEN 1.0 WHEN f.is_late = FALSE THEN 0.0 END) AS late_pct
FROM fact_order_items f
JOIN dim_date d ON d.date_key = f.order_date_key
JOIN dim_customer c ON c.customer_id = f.customer_id
WHERE f.order_status NOT IN ('canceled', 'unavailable') {year_filter}
""").iloc[0]
c1, c2, c3, c4, c5, c6 = st.columns(6)
c1.metric("Revenue", f"R$ {kpi.revenue/1e6:.2f}M")
c2.metric("Orders", f"{int(kpi.orders):,}")
c3.metric("Customers", f"{int(kpi.customers):,}")
c4.metric("Avg order value", f"R$ {kpi.revenue / kpi.orders:.0f}")
c5.metric("Avg review", f"{kpi.review:.2f} / 5")
c6.metric("Late deliveries", f"{kpi.late_pct:.1f}%")

left, right = st.columns(2)
with left:
    st.subheader("Monthly revenue")
    monthly = q(f"SELECT strftime(f.order_purchase_timestamp, '%Y-%m') AS month, SUM(f.item_total) AS revenue {base} GROUP BY 1 ORDER BY 1")
    st.line_chart(monthly.set_index("month"), height=300)
with right:
    st.subheader("Top 10 categories by revenue")
    cats = q(f"""SELECT p.product_category AS category, SUM(f.price) AS revenue
                 {base.replace('WHERE', 'JOIN dim_product p ON p.product_id = f.product_id WHERE')}
                 GROUP BY 1 ORDER BY 2 DESC LIMIT 10""")
    chart = alt.Chart(cats).mark_bar().encode(
        x=alt.X("revenue:Q", title="Revenue (R$)"),
        y=alt.Y("category:N", sort="-x", title=None),
        tooltip=["category", alt.Tooltip("revenue:Q", format=",.0f")],
    ).properties(height=300)
    st.altair_chart(chart, use_container_width=True)

left, right = st.columns(2)
with left:
    st.subheader("Late delivery hurts reviews")
    late = q(f"""SELECT CASE WHEN f.is_late THEN 'Late' ELSE 'On time' END AS delivery,
                        COUNT(DISTINCT f.order_id) AS orders, ROUND(AVG(f.review_score), 2) AS avg_review
                 {base} AND f.is_late IS NOT NULL AND f.review_score IS NOT NULL GROUP BY 1""")
    st.dataframe(late, hide_index=True, width="stretch")
    st.bar_chart(late.set_index("delivery")["avg_review"], height=220)
with right:
    st.subheader("Delivery performance by state")
    states = q(f"""SELECT c.customer_state AS state, COUNT(DISTINCT f.order_id) AS orders,
                          ROUND(AVG(f.delivery_days), 1) AS avg_delivery_days,
                          ROUND(100 * AVG(CASE WHEN f.is_late THEN 1.0 ELSE 0.0 END), 1) AS late_pct
                   {base.replace('WHERE', 'JOIN dim_customer c ON c.customer_id = f.customer_id WHERE')}
                   AND f.delivery_days IS NOT NULL GROUP BY 1 ORDER BY orders DESC""")
    st.dataframe(states, hide_index=True, width="stretch", height=320)

st.subheader("Payment methods")
pay = q(f"SELECT f.payment_type, COUNT(DISTINCT f.order_id) AS orders {base} AND f.payment_type IS NOT NULL GROUP BY 1 ORDER BY 2 DESC")
st.bar_chart(pay.set_index("payment_type"), height=220)

with st.expander("Data quality checks (last pipeline run)"):
    for layer in ("silver", "gold"):
        path = ROOT / "reports" / f"data_quality_{layer}.json"
        if path.exists():
            df = pd.DataFrame(json.loads(path.read_text()))
            df["status"] = df["passed"].map({True: "✅ pass", False: "⚠️ fail"})
            st.markdown(f"**{layer.title()} layer**")
            st.dataframe(df[["table", "check", "severity", "failed_rows", "status"]], hide_index=True, width="stretch")

with st.expander("Warehouse tables"):
    tables = q("SELECT table_name, estimated_size AS rows FROM duckdb_tables() ORDER BY table_name")
    st.dataframe(tables, hide_index=True, width="stretch")
