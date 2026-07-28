"""The daily ELT DAG.

    wait_for_source_export
        -> extract_load_{customers, orders, payments}   (retries, depends_on_past)
        -> source_freshness, load_volume
        -> run_<model> -> test_<model>                  (one pair per SQL model)
        -> reconcile_revenue
    notify_on_failure runs only if something upstream failed.

Model tasks follow each model's ``depends_on`` header, and a model only runs
once the *tests* of the models it reads have passed, so bad data stops at the
first failing test instead of flowing into the marts.
"""
import datetime as dt
import random
from pathlib import Path

from . import quality, source
from .extract_load import SOURCES, extract_load
from .orchestrator import DAG, PythonOperator, PythonSensor, TriggerRule
from .transform import MODELS_DIR, load_models, run_model
from .warehouse import Warehouse

DEFAULT_ARGS = {
    "retries": 2,
    "retry_delay": dt.timedelta(seconds=30),
    "retry_exponential_backoff": True,
    "max_retry_delay": dt.timedelta(minutes=5),
}


def build_dag(source_path: str, warehouse_path: str, start_date: dt.date, models_dir: Path = MODELS_DIR,
              alerts_path: str = None) -> DAG:
    models = load_models(models_dir)

    def wh() -> Warehouse:
        return Warehouse(warehouse_path)

    def export_ready(ctx):
        conn = source.connect(source_path)
        try:
            return conn.execute("SELECT 1 FROM sync_log WHERE day = ?", (ctx["ds"],)).fetchone() is not None
        finally:
            conn.close()

    def el(ctx, table):
        # params["flaky_extract"]: probability that an attempt hits a dropped
        # connection, to exercise retries. Seeded by run and try, so repeatable.
        p = ctx["params"].get("flaky_extract", 0)
        if p and random.Random(f"{ctx['run_id']}-{table}-{ctx['try_number']}").random() < p:
            raise ConnectionError(f"source connection reset while reading {table}")
        src, w = source.connect(source_path), wh()
        try:
            return extract_load(src, w, table, ctx["run_id"], ctx["data_interval_end"])
        finally:
            src.close()
            w.close()

    def freshness(ctx):
        w = wh()
        try:
            return quality.check_freshness(w, ctx["data_interval_end"], ctx["run_id"])
        finally:
            w.close()

    def volume(ctx):
        w = wh()
        try:
            return quality.check_volume(w, ctx["run_id"])
        finally:
            w.close()

    def transform(ctx, name):
        w = wh()
        try:
            return run_model(w, models[name], ctx["run_id"], full_refresh=ctx["params"].get("full_refresh", False))
        finally:
            w.close()

    def test(ctx, name):
        w = wh()
        try:
            results = quality.run_tests(w, quality.parse_tests(name, models[name].tests), ctx["run_id"])
            return {"tests": len(results), "failed": 0}
        finally:
            w.close()

    def reconcile(ctx):
        w = wh()
        try:
            return quality.reconcile(w, ctx["run_id"])
        finally:
            w.close()

    def notify(ctx):
        lines = [f"{ctx['run_id']}: pipeline failed"]
        if alerts_path:
            with open(alerts_path, "a", encoding="utf-8") as f:
                f.write("\n".join(lines) + "\n")
        return lines

    with DAG("daily_elt", start_date=start_date, schedule="@daily", catchup=True, default_args=DEFAULT_ARGS,
             description="Shop database -> raw -> incremental models -> tested marts") as dag:
        wait = PythonSensor(task_id="wait_for_source_export", python_callable=export_ready,
                            poke_interval=600, timeout=6 * 3600, retries=0)
        loads = [PythonOperator(task_id=f"extract_load_{t}", python_callable=el, op_kwargs={"table": t},
                                depends_on_past=True, retries=3, sla=dt.timedelta(minutes=10))
                 for t in SOURCES]
        fresh = PythonOperator(task_id="source_freshness", python_callable=freshness)
        vol = PythonOperator(task_id="load_volume", python_callable=volume)
        wait >> loads
        loads >> fresh
        loads >> vol

        run_tasks, test_tasks = {}, {}
        for name, model in models.items():
            run_tasks[name] = PythonOperator(task_id=f"run_{name}", python_callable=transform,
                                             op_kwargs={"name": name}, retries=1, doc=model.sql)
            test_tasks[name] = PythonOperator(task_id=f"test_{name}", python_callable=test,
                                              op_kwargs={"name": name}, retries=0)
            run_tasks[name] >> test_tasks[name]
        for name, model in models.items():
            for dep in model.depends_on:
                (fresh if dep.startswith("raw_") else test_tasks[dep]) >> run_tasks[name]
            for t in quality.parse_tests(name, model.tests):
                if t.references:
                    run_tasks[t.references] >> test_tasks[name]

        recon = PythonOperator(task_id="reconcile_revenue", python_callable=reconcile, retries=0)
        list(test_tasks.values()) >> recon
        failure = PythonOperator(task_id="notify_on_failure", python_callable=notify,
                                 trigger_rule=TriggerRule.ONE_FAILED, retries=0)
        [recon, vol] >> failure
    return dag
