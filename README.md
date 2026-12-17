# End to End ELT Pipeline (Airflow + dbt)

A daily ELT pipeline for an online shop's database: an Airflow-style DAG waits
for the source export, loads changed rows incrementally into a warehouse,
builds incremental and history-keeping SQL models, tests each model before
anything downstream reads it, and reports on freshness, volume, retries and
SLAs.

**My role:** Data Engineer

Airflow, dbt, Snowflake and BigQuery were not available where this was built.
What runs here instead:

* **Orchestration:** a small re-implementation of Airflow's model (DAG,
  operators, `>>`, data intervals, catchup, backfill, retries with exponential
  backoff, trigger rules, `depends_on_past`, sensors, XCom, a metadata
  database, clear/re-run) in `elt/orchestrator/`, about 500 lines.
* **Transformations:** SQL models on SQLite with view, table, incremental
  (merge or delete+insert) and type 2 snapshot materializations, configured
  in a comment header rather than dbt's Jinja.
* **Warehouse:** SQLite. Snowflake and BigQuery adapters are in
  `elt/adapters/` and are **untested** (no account or client library was used).

The source is a simulated shop database that keeps changing: new customers
and orders every day, orders moving from placed to shipped, delivered or
cancelled days later, customers changing city or segment.

## The DAG

```mermaid
flowchart LR
    wait[wait_for_source_export] --> elc[extract_load_customers] & elo[extract_load_orders] & elp[extract_load_payments]
    elc & elo & elp --> fresh[source_freshness] & vol[load_volume]
    fresh --> rdim[run_dim_customers] --> tdim[test_dim_customers]
    fresh --> rpay[run_stg_payments] --> tpay[test_stg_payments]
    tpay --> rfo[run_fct_orders] --> tfo[test_fct_orders]
    rdim --> tfo
    tfo --> rdr[run_fct_daily_revenue] --> tdr[test_fct_daily_revenue]
    tfo & tdim --> rseg[run_mart_segment_revenue] --> tseg[test_mart_segment_revenue]
    tfo & tdim --> rltv[run_mart_customer_ltv] --> tltv[test_mart_customer_ltv]
    tdim & tpay & tfo & tdr & tseg & tltv --> rec[reconcile_revenue]
    rec & vol -.one_failed.-> alert[notify_on_failure]
```

Model edges come from each model's `depends_on` header; a model waits for
the *tests* of what it reads, so a failing test stops bad data at that model.

## What it handles

| Situation | What happens |
|---|---|
| Source export for the day not finished | sensor pokes every 10 min for up to 6 h, then fails; everything downstream is `upstream_failed` and the failure alert fires |
| Connection drops during an extract | up to 3 retries, 30 s / 60 s / 120 s backoff |
| Yesterday's extract failed | today's extract waits (`depends_on_past`), so no data window is skipped |
| Order cancelled a week after it was placed | `fct_orders` merges the new version; `fct_daily_revenue` recomputes the order's original day |
| Customer moves city | `dim_customers` closes the old version and opens a new one; revenue by segment uses the segment at order time |
| Re-running an old day | same extract window, no duplicate rows, no lost versions |
| New column in the source | added to the raw table automatically |
| Invalid value in the source (e.g. status `lost`) | `test_fct_orders` fails, downstream models do not run |

Details and the reasoning behind them: [`docs/design.md`](docs/design.md).

## Run it

Python 3.9+, no packages (pytest for the tests).

```bash
python -m elt demo --days 90         # fresh start: simulate each day, then run the DAG for it
python -m elt status --last 14       # grid of runs x tasks
python -m elt report                 # tasks, retries, SLA misses, volume, data quality
python -m elt clear --date 2026-02-20 --task run_fct_orders   # then:
python -m elt backfill --start 2026-02-20 --end 2026-02-20
python -m elt query "SELECT * FROM fct_daily_revenue ORDER BY order_date DESC LIMIT 7"
python -m pytest -q
```

Files go to `./warehouse/` (`--dir` to change): `source.db`, `warehouse.db`,
`metadata.db`, `alerts.log`. `demo --flaky 0.1` (the default) makes 10% of
extract attempts fail, to exercise retries; retry waits are counted but not
slept unless you build the `Env` with `wait=True`.

## Layout

```
elt/source.py               simulated shop database (customers, orders, payments, export markers)
elt/orchestrator/dag.py     DAG, operators, trigger rules, data intervals
elt/orchestrator/scheduler.py  runs, retries/backoff, depends_on_past, resume, clear
elt/orchestrator/sensors.py PythonSensor
elt/orchestrator/metadata.py   dag_run, task_instance, task_try, xcom, sla_miss
elt/extract_load.py         incremental extract-load with watermarks and batch ids
elt/transform.py            model headers and materializations (view, table, merge, delete+insert, snapshot)
elt/quality.py              model tests, freshness, volume, reconciliation
elt/pipeline.py             the daily DAG
elt/report.py               markdown run report
elt/adapters/               Snowflake and BigQuery (untested)
dags/daily_elt.py           DAG file for an Airflow-style deployment
models/*.sql                6 models
tests/                      25 tests
```

## Results on the simulation

`python -m elt demo --days 90` (2026-01-01 to 2026-03-31, 10% of extract
attempts failing), on a Windows laptop:

| | |
|---|---|
| Daily runs | 90, all succeeded |
| Extract attempts retried | 25 (all recovered on retry) |
| Wall time | 70 s for all 90 runs (about 0.8 s per run, 20 tasks each) |
| Raw rows loaded | 15,243 order versions, 10,452 payment versions, 1,010 customer versions |
| `fct_orders` | 5,315 orders (448 cancelled), net revenue 3,053,095.37 |
| `dim_customers` | 1,010 versions for 902 customers |
| Data checks | 3,321 recorded, all passed (model tests, freshness, volume, reconciliation) |
| Revenue reconciliation | `fct_orders` = `fct_daily_revenue` = `mart_segment_revenue` |

The tests also check that the incremental models equal a full rebuild, that
`fct_orders` matches the source exactly after 21 days, and the failure paths
in the table above. Full report: [`docs/sample_report.md`](docs/sample_report.md).

Two real bugs were found by these checks and fixed: the source simulator
assigned some orders to customers created later the same day (revenue
reconciliation caught it), and re-running an old interval deleted raw row
versions that could not be extracted again (raw rows went from 587 to 486 in
the test).

## Next steps

- Run the same DAG on real Airflow (`PythonOperator` and `PythonSensor` map
  one to one) and a parallel executor for the three extract tasks
- Exercise the Snowflake/BigQuery adapters against a real account
- Soft deletes in the source (rows that disappear are invisible to an
  `updated_at` cursor today)
- Alert routing beyond a log file (Slack/e-mail)
