# Design notes

## Why not just a model runner

The transformation step is the small part of an ELT pipeline. Most of the
work, and most of the incidents, sit around it: the source is not ready yet,
a connection drops mid-extract, yesterday's run failed and today's must not
skip its data, an order is cancelled a week after it was placed, someone
re-runs last Tuesday. This project puts its effort there.

## Orchestration (`elt/orchestrator`)

Airflow is not installed, so `DAG`, `PythonOperator`, `PythonSensor`,
`TriggerRule`, `>>`, XCom and the metadata database are re-implemented with
Airflow's names and semantics, cut down to one sequential executor:

| Airflow concept | Here |
|---|---|
| data interval, `ds`, catchup | `DAG.data_intervals`, `Scheduler.run_due` |
| task instance states | success, failed, up_for_retry, upstream_failed, skipped |
| `retries`, `retry_exponential_backoff` | `Scheduler._run_task`; waits go through an injectable `sleep` |
| `depends_on_past` | extract tasks wait for the same task in the previous interval |
| trigger rules | `all_success`, `all_done`, `one_failed`, `none_failed` |
| sensors (`poke_interval`, `timeout`, `soft_fail`) | `PythonSensor` |
| clear + re-run | `Scheduler.clear`, then the run resumes; successful tasks are kept |
| SLA misses | `sla_miss` table |

`dags/daily_elt.py` is the DAG file; with Airflow installed the operators
would be swapped for `airflow.operators.python` ones and the callables kept.

## Incremental loads (`elt/extract_load.py`)

* Cursor column `updated_at`; window `(previous watermark, interval end)`.
  The upper bound is the interval end, not "now", so a past interval can be
  re-run and gets the same window.
* Raw tables keep every extracted version. A version is `(key, updated_at)`
  and is inserted with `INSERT OR IGNORE`.
* First version deleted and re-inserted a run's rows on a re-run. Re-running
  2026-01-03 after 01-04 and 01-05 had loaded dropped raw rows from 587 to
  486: the source only has the *current* version of a row, so versions that
  later changed could not be extracted again. Fixed by never deleting.
* Every load gets a global, increasing `batch_id`. Models ask for
  `_batch_id > :last_batch`, which stays correct even when an old interval is
  re-run (a date-based filter would not).
* A new source column is added to the raw table (schema drift) instead of
  failing the load.

## Models (`models/*.sql`, `elt/transform.py`)

Plain SELECTs with a comment header instead of Jinja and `ref()`:

| model | materialization | why |
|---|---|---|
| `stg_payments` | view | latest version of each payment |
| `fct_orders` | incremental, merge on `order_id` | orders change status for days |
| `fct_daily_revenue` | incremental, delete+insert by `order_date` | a cancellation changes an old day; every touched day is recomputed |
| `dim_customers` | snapshot (type 2) on `city`, `segment` | revenue by the segment a customer had at order time |
| `mart_segment_revenue` | table | point-in-time join on `dim_customers` |
| `mart_customer_ltv` | table | current customers, lifetime value |

Dependencies come from the `depends_on` header and become DAG edges. Each
model has a `run_` and a `test_` task, and downstream models depend on the
*test* task, so a failing test stops bad data at that model.

## Data quality (`elt/quality.py`)

* Model tests from headers: unique, unique_current, not_null,
  accepted_values, relationships (adds a DAG edge to the referenced model).
* Source freshness against the interval end: warn after 6 h, fail after 26 h
  for orders and payments.
* Volume: warn when a load is under half the median of the previous seven.
* Reconciliation: net revenue in `fct_orders` = `fct_daily_revenue` =
  `mart_segment_revenue`. This check found a bug in the source simulator
  (orders placed for customers created later the same day, which dropped out
  of the point-in-time join: 975k vs 1,029k over January).

All results go to `_test_results`; `python -m elt report` summarizes them.
