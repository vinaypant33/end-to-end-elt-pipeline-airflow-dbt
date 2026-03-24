-- materialized: table
-- depends_on: fct_orders, dim_customers
-- tests: unique(customer_id); not_null(customer_id, orders, lifetime_value)
-- Current customers with lifetime order count and value.
SELECT
    c.customer_id,
    c.city,
    c.segment,
    COUNT(o.order_id)                       AS orders,
    ROUND(COALESCE(SUM(o.net_amount), 0), 2) AS lifetime_value,
    MIN(o.order_date)                       AS first_order_date,
    MAX(o.order_date)                       AS last_order_date
FROM dim_customers c
LEFT JOIN fct_orders o ON o.customer_id = c.customer_id
WHERE c.is_current = 1
GROUP BY c.customer_id, c.city, c.segment
