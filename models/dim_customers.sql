-- materialized: snapshot
-- unique_key: customer_id
-- check_cols: city, segment
-- updated_at: updated_at
-- valid_from_first: created_at
-- depends_on: raw_customers
-- tests: not_null(customer_id, city, segment, valid_from); accepted_values(segment: consumer, small_business, enterprise); unique_current(customer_id)
-- Customer dimension with history (type 2): one row per customer version.
SELECT customer_id, name, email, city, segment, created_at, updated_at
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY updated_at DESC, _batch_id DESC) AS rn
    FROM raw_customers
    WHERE _batch_id > :last_batch
)
WHERE rn = 1
