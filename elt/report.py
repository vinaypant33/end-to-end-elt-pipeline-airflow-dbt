"""Run report: what the pipeline did, from the metadata and warehouse tables.

The questions an on-call data engineer asks in the morning: did every run
succeed, what was retried, which tasks are slow or missed their SLA, are the
sources fresh, did any data test fail, how much data moved.
"""
import statistics

from .orchestrator import MetadataDB
from .warehouse import Warehouse


def _table(headers, rows) -> list:
    out = ["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return out


def build_report(meta: MetadataDB, wh: Warehouse, dag_id: str = "daily_elt") -> str:
    runs = meta.runs(dag_id)
    lines = [f"# Pipeline report: {dag_id}", ""]
    if not runs:
        return "\n".join(lines + ["No runs yet."])
    ok = sum(r["state"] == "success" for r in runs)
    lines += [f"{len(runs)} runs from {runs[0]['data_interval_start'][:10]} to {runs[-1]['data_interval_start'][:10]}: "
              f"{ok} succeeded, {len(runs) - ok} failed.", ""]

    tries = [dict(r) for r in meta.conn.execute("SELECT * FROM task_try WHERE dag_id = ?", (dag_id,))]
    by_task = {}
    for t in tries:
        by_task.setdefault(t["task_id"], []).append(t)
    rows = []
    for task, ts in sorted(by_task.items(), key=lambda kv: -statistics.mean(t["duration_s"] or 0 for t in kv[1])):
        d = [t["duration_s"] or 0 for t in ts]
        retries = sum(t["state"] == "up_for_retry" for t in ts)
        failed = sum(t["state"] == "failed" for t in ts)
        rows.append((task, len(ts), retries, failed, f"{statistics.median(d) * 1000:.0f}", f"{max(d) * 1000:.0f}"))
    lines += ["## Tasks", ""] + _table(["task", "attempts", "retried", "failed", "median ms", "max ms"], rows) + [""]

    misses = meta.sla_misses(dag_id)
    lines += ["## SLA misses", ""]
    lines += _table(["run", "task", "duration s", "SLA s"],
                    [(m["run_id"], m["task_id"], m["duration_s"], m["sla_s"]) for m in misses]) if misses else ["None."]
    lines.append("")

    lines += ["## Data volume", ""]
    vol = wh.query("""SELECT source_table, SUM(rows_loaded) AS total, COUNT(*) AS runs FROM _load_log
                      GROUP BY source_table ORDER BY source_table""")
    rows = []
    for v in vol:
        daily = [r["rows_loaded"] for r in wh.query(
            "SELECT rows_loaded FROM _load_log WHERE source_table = ?", (v["source_table"],))]
        rows.append((v["source_table"], f"{v['total']:,}", v["runs"], statistics.median(daily), min(daily), max(daily)))
    lines += _table(["source", "rows loaded", "loads", "median/day", "min", "max"], rows) + [""]

    if wh.exists("_test_results"):
        lines += ["## Data quality", ""]
        summary = wh.query("""SELECT test LIKE 'freshness' AS f, status, COUNT(*) AS n FROM _test_results
                              GROUP BY 1, 2 ORDER BY 1, 2""")
        lines += _table(["check", "status", "count"],
                        [("freshness" if s["f"] else "tests / volume / reconciliation", s["status"], s["n"])
                         for s in summary]) + [""]
        failing = wh.query("""SELECT run_id, target, test, failures FROM _test_results WHERE status != 'pass'
                              ORDER BY run_id DESC LIMIT 10""")
        if failing:
            lines += ["Latest warnings and failures:", ""]
            lines += _table(["run", "target", "check", "value"],
                            [(f["run_id"], f["target"], f["test"], f["failures"]) for f in failing]) + [""]
        latest = wh.query("""SELECT target, failures AS age_h FROM _test_results WHERE test = 'freshness'
                             AND run_id = (SELECT MAX(run_id) FROM _test_results) ORDER BY target""")
        if latest:
            lines += ["Source age at the end of the latest interval: "
                      + ", ".join(f"{r['target']} {r['age_h']}h" for r in latest), ""]

    models = wh.query("SELECT model, last_batch_id, rows_affected FROM _model_state ORDER BY model")
    lines += ["## Models", ""] + _table(["model", "last batch", "rows in last run"],
                                        [(m["model"], m["last_batch_id"], m["rows_affected"]) for m in models])
    return "\n".join(lines) + "\n"
