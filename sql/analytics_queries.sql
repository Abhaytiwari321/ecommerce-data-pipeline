-- Business questions answered on the analytics schema (PostgreSQL).

-- 1. Monthly revenue with month-over-month growth and running total
SELECT month,
       revenue,
       ROUND((100.0 * (revenue - LAG(revenue) OVER (ORDER BY month))
             / NULLIF(LAG(revenue) OVER (ORDER BY month), 0))::numeric, 1)  AS mom_growth_pct,
       ROUND(SUM(revenue) OVER (ORDER BY month)::numeric, 2)               AS running_revenue
FROM analytics.mart_monthly_sales
WHERE month BETWEEN '2017-01' AND '2018-08'
ORDER BY month;

-- 2. Top 3 categories by revenue in each year (window function ranking)
WITH yearly AS (
    SELECT d.year, p.product_category, SUM(f.price) AS revenue
    FROM analytics.fact_order_items f
    JOIN analytics.dim_date d     ON d.date_key = f.order_date_key
    JOIN analytics.dim_product p  ON p.product_id = f.product_id
    WHERE f.order_status NOT IN ('canceled', 'unavailable')
    GROUP BY d.year, p.product_category
)
SELECT year, product_category, ROUND(revenue::numeric, 2) AS revenue, rnk
FROM (SELECT *, DENSE_RANK() OVER (PARTITION BY year ORDER BY revenue DESC) AS rnk FROM yearly) t
WHERE rnk <= 3
ORDER BY year, rnk;

-- 3. Does late delivery hurt review scores?
SELECT CASE WHEN is_late THEN 'late' ELSE 'on time' END AS delivery,
       COUNT(DISTINCT order_id)                         AS orders,
       ROUND(AVG(review_score)::numeric, 2)              AS avg_review_score
FROM analytics.fact_order_items
WHERE is_late IS NOT NULL AND review_score IS NOT NULL
GROUP BY 1;

-- 4. Repeat customers (same person, more than one order)
WITH per_customer AS (
    SELECT c.customer_unique_id, COUNT(DISTINCT f.order_id) AS orders
    FROM analytics.fact_order_items f
    JOIN analytics.dim_customer c ON c.customer_id = f.customer_id
    GROUP BY c.customer_unique_id
)
SELECT COUNT(*) FILTER (WHERE orders > 1)                         AS repeat_customers,
       COUNT(*)                                                    AS total_customers,
       ROUND(100.0 * COUNT(*) FILTER (WHERE orders > 1) / COUNT(*), 2) AS repeat_rate_pct
FROM per_customer;

-- 5. Payment method share
SELECT payment_type,
       COUNT(DISTINCT order_id) AS orders,
       ROUND(100.0 * COUNT(DISTINCT order_id) / SUM(COUNT(DISTINCT order_id)) OVER (), 1) AS share_pct
FROM analytics.fact_order_items
WHERE payment_type IS NOT NULL
GROUP BY payment_type
ORDER BY orders DESC;
