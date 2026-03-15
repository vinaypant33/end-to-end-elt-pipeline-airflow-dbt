-- materialized: incremental
-- unique_key: order_date
-- strategy: delete_insert
-- partition_by: order_date
-- depends_on: fct_orders
-- tests: unique(order_date); not_null(order_date, orders, gross_revenue, net_revenue)
-- Daily revenue. An order can be cancelled days after it was placed, so every
-- run recomputes each order date touched by the new batches, not just "today".
SELECT
    order_date,
    COUNT(*)                                                 AS orders,
    SUM(status = 'cancelled')                                AS cancelled_orders,
    ROUND(SUM(amount), 2)                                    AS gross_revenue,
    ROUND(SUM(net_amount), 2)                                AS net_revenue,
    ROUND(SUM(CASE WHEN status = 'delivered' THEN net_amount ELSE 0 END), 2) AS delivered_revenue,
    COUNT(DISTINCT customer_id)                              AS customers
FROM fct_orders
WHERE order_date IN (SELECT DISTINCT order_date FROM fct_orders WHERE _batch_id > :last_batch)
GROUP BY order_date
