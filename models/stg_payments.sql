-- materialized: view
-- depends_on: raw_payments
-- tests: unique(payment_id); not_null(payment_id, order_id, amount); accepted_values(status: authorized, captured, refunded)
-- Latest extracted version of every payment.
SELECT payment_id, order_id, method, amount, status, created_at, updated_at, _batch_id
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY payment_id ORDER BY updated_at DESC, _batch_id DESC) AS rn
    FROM raw_payments
)
WHERE rn = 1
