-- materialized: incremental
-- unique_key: order_id
-- strategy: merge
-- depends_on: raw_orders, stg_payments
-- tests: unique(order_id); not_null(order_id, customer_id, order_date, amount); accepted_values(status: placed, shipped, delivered, cancelled); relationships(customer_id -> dim_customers.customer_id)
-- One row per order, current status. Each run merges only orders whose raw
-- rows arrived after the last processed batch.
WITH new_versions AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC, _batch_id DESC) AS rn
    FROM raw_orders
    WHERE _batch_id > :last_batch
)
SELECT
    o.order_id,
    o.customer_id,
    DATE(o.created_at)                              AS order_date,
    o.status,
    ROUND(o.amount, 2)                              AS amount,
    CASE WHEN o.status = 'cancelled' THEN 0 ELSE ROUND(o.amount, 2) END AS net_amount,
    p.method                                        AS payment_method,
    p.status                                        AS payment_status,
    o.created_at,
    o.updated_at,
    o._batch_id
FROM new_versions o
LEFT JOIN stg_payments p ON p.order_id = o.order_id
WHERE o.rn = 1
