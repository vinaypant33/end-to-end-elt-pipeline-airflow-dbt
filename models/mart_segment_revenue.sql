-- materialized: table
-- depends_on: fct_orders, dim_customers
-- tests: not_null(month, segment, net_revenue)
-- Monthly revenue by the segment the customer was in *when the order was
-- placed* (point-in-time join on the customer history).
SELECT
    SUBSTR(o.order_date, 1, 7)          AS month,
    c.segment,
    COUNT(*)                            AS orders,
    ROUND(SUM(o.net_amount), 2)         AS net_revenue,
    COUNT(DISTINCT o.customer_id)       AS customers
FROM fct_orders o
JOIN dim_customers c
  ON c.customer_id = o.customer_id
 AND o.created_at >= c.valid_from
 AND (c.valid_to IS NULL OR o.created_at < c.valid_to)
GROUP BY 1, 2
