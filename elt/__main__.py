"""Command line.

    python -m elt demo --days 60              # simulate the shop day by day and run the DAG after each day
    python -m elt simulate --until 2026-03-01 # only advance the source database
    python -m elt run --until 2026-03-01      # run every due interval (catchup)
    python -m elt backfill --start 2026-01-05 --end 2026-01-07
    python -m elt clear --date 2026-01-05 --task extract_load_orders
    python -m elt status --last 10            # grid of runs x tasks
    python -m elt report --out docs/sample_report.md
    python -m elt query "SELECT * FROM fct_daily_revenue ORDER BY order_date DESC LIMIT 5"

Everything lives in --dir (default ./warehouse): source.db, warehouse.db,
metadata.db and alerts.log.
"""
import argparse
import datetime as dt
import os
import shutil
import time

from . import source
from .orchestrator import MetadataDB, Scheduler
from .orchestrator.scheduler import run_id_for
from .pipeline import build_dag
from .warehouse import Warehouse

START = dt.date(2026, 1, 1)
SYMBOLS = {"success": ".", "failed": "F", "upstream_failed": "^", "skipped": "-", "up_for_retry": "r",
           "running": ">", None: " "}


class Env:
    def __init__(self, directory: str, start: dt.date = START, params: dict = None, wait: bool = False):
        os.makedirs(directory, exist_ok=True)
        self.dir = directory
        self.source_path = os.path.join(directory, "source.db")
        self.warehouse_path = os.path.join(directory, "warehouse.db")
        self.dag = build_dag(self.source_path, self.warehouse_path, start,
                             alerts_path=os.path.join(directory, "alerts.log"))
        self.meta = MetadataDB(os.path.join(directory, "metadata.db"))
        self.waited = 0.0

        def sleep(seconds):
            self.waited += seconds
            if wait:
                time.sleep(seconds)

        self.scheduler = Scheduler(self.dag, self.meta, sleep=sleep, log=self.log, params=params or {})
        self.quiet = False

    def log(self, message: str) -> None:
        if not self.quiet or "failed" in message or "retry" in message:
            print(message)


def _date(s: str) -> dt.date:
    return dt.date.fromisoformat(s)


def _midnight_after(day: dt.date) -> dt.datetime:
    return dt.datetime.combine(day + dt.timedelta(days=1), dt.time())


def print_status(env: Env, last: int) -> None:
    runs = env.meta.runs(env.dag.dag_id)[-last:]
    tasks = env.dag.topological_order()
    width = max(len(t) for t in tasks)
    dates = [r["data_interval_start"][5:10] for r in runs]
    print(" " * width + "  " + " ".join(d[-2:] for d in dates))
    for t in tasks:
        cells = [SYMBOLS.get(env.meta.task_states(env.dag.dag_id, r["run_id"]).get(t), "?") for r in runs]
        print(f"{t:<{width}}  " + "  ".join(cells))
    print(f"{'run':<{width}}  " + "  ".join("." if r["state"] == "success" else "F" for r in runs))
    print("\n. success  F failed  ^ upstream failed  - skipped  r retrying")


def cmd_demo(args) -> None:
    if os.path.exists(args.dir):
        shutil.rmtree(args.dir)
    env = Env(args.dir, params={"flaky_extract": args.flaky})
    env.quiet = True
    src = source.connect(env.source_path)
    started = time.perf_counter()
    results = {}
    for i in range(args.days):
        day = START + dt.timedelta(days=i)
        source.simulate_day(src, day)
        results.update(env.scheduler.run_due(_midnight_after(day)))
    elapsed = time.perf_counter() - started
    ok = sum(v == "success" for v in results.values())
    tries = env.meta.conn.execute("SELECT COUNT(*) FROM task_try WHERE state = 'up_for_retry'").fetchone()[0]
    print(f"\n{len(results)} daily runs in {elapsed:.1f}s: {ok} succeeded, {len(results) - ok} failed; "
          f"{tries} task attempts retried (backoff that would have waited {env.waited:.0f}s)")
    wh = Warehouse(env.warehouse_path)
    for table in ["raw_customers", "raw_orders", "raw_payments", "fct_orders", "fct_daily_revenue",
                  "dim_customers", "mart_customer_ltv", "mart_segment_revenue"]:
        print(f"  {table:<22} {wh.scalar(f'SELECT COUNT(*) FROM {table}'):>7,} rows")
    tests = wh.query("SELECT status, COUNT(*) n FROM _test_results GROUP BY status")
    print("  test results: " + ", ".join(f"{t['status']} {t['n']}" for t in tests))
    print()
    print_status(env, args.show)


def cmd_simulate(args) -> None:
    env = Env(args.dir)
    src = source.connect(env.source_path)
    last = src.execute("SELECT MAX(day) FROM sync_log").fetchone()[0]
    first = _date(last) + dt.timedelta(days=1) if last else START
    for s in source.simulate(src, first, _date(args.until)):
        print(s)


def cmd_run(args) -> None:
    env = Env(args.dir, params={"flaky_extract": args.flaky})
    print(env.scheduler.run_due(_midnight_after(_date(args.until))))


def cmd_backfill(args) -> None:
    env = Env(args.dir, params={"full_refresh": args.full_refresh})
    print(env.scheduler.backfill(_date(args.start), _date(args.end)))


def cmd_clear(args) -> None:
    env = Env(args.dir)
    run_id = run_id_for(dt.datetime.combine(_date(args.date), dt.time()))
    print("cleared:", ", ".join(env.scheduler.clear(run_id, args.task, downstream=not args.only)))


def cmd_status(args) -> None:
    print_status(Env(args.dir), args.last)


def cmd_report(args) -> None:
    from .report import build_report

    env = Env(args.dir)
    text = build_report(env.meta, Warehouse(env.warehouse_path))
    if args.out:
        with open(args.out, "w", encoding="utf-8") as f:
            f.write(text)
        print(f"wrote {args.out}")
    else:
        print(text)


def cmd_query(args) -> None:
    rows = Warehouse(os.path.join(args.dir, "warehouse.db")).query(args.sql)
    if rows:
        print(" | ".join(rows[0]))
        for r in rows:
            print(" | ".join(str(v) for v in r.values()))


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(prog="elt", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dir", default="warehouse")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("demo", help="fresh start: simulate N days and run the DAG after each")
    p.add_argument("--days", type=int, default=60)
    p.add_argument("--flaky", type=float, default=0.1, help="chance an extract attempt fails")
    p.add_argument("--show", type=int, default=14, help="runs to show in the status grid")
    p.set_defaults(func=cmd_demo)

    p = sub.add_parser("simulate", help="advance the source database")
    p.add_argument("--until", required=True)
    p.set_defaults(func=cmd_simulate)

    p = sub.add_parser("run", help="run all due intervals up to a date")
    p.add_argument("--until", required=True)
    p.add_argument("--flaky", type=float, default=0.0)
    p.set_defaults(func=cmd_run)

    p = sub.add_parser("backfill", help="(re)run a date range")
    p.add_argument("--start", required=True)
    p.add_argument("--end", required=True)
    p.add_argument("--full-refresh", action="store_true", help="rebuild incremental models from all raw rows")
    p.set_defaults(func=cmd_backfill)

    p = sub.add_parser("clear", help="reset a task (and downstream) so the next run repeats it")
    p.add_argument("--date", required=True)
    p.add_argument("--task", required=True)
    p.add_argument("--only", action="store_true", help="do not clear downstream tasks")
    p.set_defaults(func=cmd_clear)

    p = sub.add_parser("status", help="grid of the latest runs")
    p.add_argument("--last", type=int, default=14)
    p.set_defaults(func=cmd_status)

    p = sub.add_parser("report", help="markdown run report: tasks, retries, SLA, volume, data quality")
    p.add_argument("--out")
    p.set_defaults(func=cmd_report)

    p = sub.add_parser("query", help="run SQL against the warehouse")
    p.add_argument("sql")
    p.set_defaults(func=cmd_query)

    args = ap.parse_args(argv)
    args.func(args)


if __name__ == "__main__":
    main()
