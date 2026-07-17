"""Data quality: model tests, source freshness, load volume and reconciliation.

Model tests come from the ``-- tests:`` header of each model, separated by
semicolons:

    unique(col)                         no duplicate values
    unique_current(col)                 unique among rows with is_current = 1 (snapshots)
    not_null(col, col, ...)             no NULLs
    accepted_values(col: a, b, c)       only the listed values
    relationships(col -> model.col)     every value exists in the other model

Each test is a query that counts offending rows; 0 means pass. Every result
is written to ``_test_results`` so the run report can show history.
"""
import datetime as dt
import re
import statistics
from dataclasses import dataclass

from .warehouse import Warehouse

TEST = re.compile(r"(\w+)\((.*)\)")
RELATION = re.compile(r"(\w+)\s*->\s*(\w+)\.(\w+)")

# hours since the newest source change before a warning / an error
FRESHNESS = {
    "raw_orders": (6, 26),
    "raw_payments": (6, 26),
    "raw_customers": (12, 48),
}

RESULTS = """
CREATE TABLE IF NOT EXISTS _test_results (
    run_id     TEXT NOT NULL,
    target     TEXT NOT NULL,
    test       TEXT NOT NULL,
    status     TEXT NOT NULL,          -- pass | warn | fail
    failures   REAL NOT NULL,
    detail     TEXT,
    checked_at TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (run_id, target, test)
);
"""


class DataTestFailed(Exception):
    pass


@dataclass
class DataTest:
    model: str
    name: str
    sql: str
    references: str = None  # other model a relationships test reads


def parse_tests(model_name: str, spec: str) -> list:
    tests = []
    for part in filter(None, (p.strip() for p in spec.split(";"))):
        m = TEST.fullmatch(part)
        if not m:
            raise ValueError(f"{model_name}: cannot parse test {part!r}")
        kind, args = m.group(1), m.group(2)
        if kind == "unique":
            tests.append(DataTest(model_name, part, f"""SELECT COUNT(*) FROM (SELECT {args} FROM {model_name}
                                  GROUP BY {args} HAVING COUNT(*) > 1)"""))
        elif kind == "unique_current":
            tests.append(DataTest(model_name, part, f"""SELECT COUNT(*) FROM (SELECT {args} FROM {model_name}
                                  WHERE is_current = 1 GROUP BY {args} HAVING COUNT(*) > 1)"""))
        elif kind == "not_null":
            for col in (c.strip() for c in args.split(",")):
                tests.append(DataTest(model_name, f"not_null({col})",
                                      f"SELECT COUNT(*) FROM {model_name} WHERE {col} IS NULL"))
        elif kind == "accepted_values":
            col, values = args.split(":", 1)
            quoted = ", ".join("'" + v.strip().replace("'", "''") + "'" for v in values.split(","))
            tests.append(DataTest(model_name, part, f"""SELECT COUNT(*) FROM {model_name}
                                  WHERE {col.strip()} NOT IN ({quoted})"""))
        elif kind == "relationships":
            r = RELATION.fullmatch(args.strip())
            if not r:
                raise ValueError(f"{model_name}: relationships needs 'col -> model.col', got {args!r}")
            col, other, other_col = r.groups()
            tests.append(DataTest(model_name, part, f"""SELECT COUNT(*) FROM {model_name} m
                                  WHERE m.{col} IS NOT NULL AND NOT EXISTS
                                  (SELECT 1 FROM {other} o WHERE o.{other_col} = m.{col})""", other))
        else:
            raise ValueError(f"{model_name}: unknown test {kind!r}")
    return tests


def _record(wh: Warehouse, run_id: str, target: str, test: str, status: str, failures: float, detail=None):
    wh.conn.execute(RESULTS)
    wh.conn.execute("INSERT OR REPLACE INTO _test_results (run_id, target, test, status, failures, detail) "
                    "VALUES (?, ?, ?, ?, ?, ?)", (run_id, target, test, status, failures, detail))


def run_tests(wh: Warehouse, tests: list, run_id: str = "manual", raise_on_fail: bool = True) -> list:
    results = []
    for t in tests:
        n = wh.scalar(t.sql)
        status = "pass" if n == 0 else "fail"
        _record(wh, run_id, t.model, t.name, status, n)
        results.append({"model": t.model, "test": t.name, "status": status, "failures": n})
    failed = [r for r in results if r["status"] == "fail"]
    if failed and raise_on_fail:
        raise DataTestFailed("; ".join(f"{r['model']}.{r['test']}: {r['failures']} rows" for r in failed))
    return results


def check_freshness(wh: Warehouse, interval_end: dt.datetime, run_id: str = "manual",
                    thresholds: dict = FRESHNESS) -> list:
    """Hours between the interval end and the newest change in each raw table."""
    results = []
    for table, (warn_h, error_h) in thresholds.items():
        newest = wh.scalar(f"SELECT MAX(updated_at) FROM {table}") if wh.exists(table) else None
        if newest is None:
            age_h, status = float("inf"), "fail"
        else:
            age_h = (interval_end - dt.datetime.fromisoformat(newest)).total_seconds() / 3600
            status = "fail" if age_h > error_h else "warn" if age_h > warn_h else "pass"
        _record(wh, run_id, table, "freshness", status, round(min(age_h, 1e9), 2),
                f"newest change {newest}, warn after {warn_h}h, error after {error_h}h")
        results.append({"table": table, "newest": newest, "age_h": round(age_h, 2), "status": status})
    failed = [r for r in results if r["status"] == "fail"]
    if failed:
        raise DataTestFailed("stale sources: " + ", ".join(f"{r['table']} ({r['age_h']}h)" for r in failed))
    return results


def check_volume(wh: Warehouse, run_id: str, window: int = 7, min_ratio: float = 0.5) -> list:
    """Warn when a run loaded far fewer rows than the median of the previous runs."""
    results = []
    for table in [r["source_table"] for r in wh.query("SELECT DISTINCT source_table FROM _load_log ORDER BY 1")]:
        row = wh.query("SELECT rows_loaded, interval_end FROM _load_log WHERE source_table = ? AND run_id = ?",
                       (table, run_id))
        if not row:
            continue
        history = [r["rows_loaded"] for r in wh.query(
            """SELECT rows_loaded FROM _load_log WHERE source_table = ? AND interval_end < ?
               ORDER BY interval_end DESC LIMIT ?""", (table, row[0]["interval_end"], window))]
        if len(history) < 3:
            continue
        baseline = statistics.median(history)
        ratio = row[0]["rows_loaded"] / baseline if baseline else 1.0
        status = "warn" if ratio < min_ratio else "pass"
        _record(wh, run_id, f"raw_{table}", "volume", status, round(ratio, 3),
                f"{row[0]['rows_loaded']} rows vs median {baseline}")
        results.append({"table": table, "rows": row[0]["rows_loaded"], "median": baseline, "status": status})
    return results


def reconcile(wh: Warehouse, run_id: str = "manual", tolerance: float = 0.01) -> dict:
    """Net revenue must agree between the order fact and the two marts built from it."""
    facts = wh.scalar("SELECT COALESCE(SUM(net_amount), 0) FROM fct_orders")
    daily = wh.scalar("SELECT COALESCE(SUM(net_revenue), 0) FROM fct_daily_revenue")
    segment = wh.scalar("SELECT COALESCE(SUM(net_revenue), 0) FROM mart_segment_revenue")
    worst = max(abs(facts - daily), abs(facts - segment))
    # each daily/monthly total is rounded to cents, so allow a cent per row
    allowed = tolerance * max(1, wh.scalar("SELECT COUNT(*) FROM fct_daily_revenue"))
    status = "pass" if worst <= allowed else "fail"
    _record(wh, run_id, "revenue", "reconciliation", status, round(worst, 2),
            f"fct_orders {facts:.2f}, daily {daily:.2f}, segment {segment:.2f}")
    result = {"fct_orders": round(facts, 2), "fct_daily_revenue": round(daily, 2),
              "mart_segment_revenue": round(segment, 2), "status": status}
    if status == "fail":
        raise DataTestFailed(f"revenue does not reconcile: {result}")
    return result
