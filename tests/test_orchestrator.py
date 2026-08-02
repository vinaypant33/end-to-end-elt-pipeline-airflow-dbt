import datetime as dt

import pytest

from elt.orchestrator import DAG, MetadataDB, PythonOperator, PythonSensor, Scheduler, SkipTask, TriggerRule

D0 = dt.date(2026, 1, 1)


def make(fn_a=None, fn_b=None, **dag_kw):
    with DAG("t", start_date=D0, **dag_kw) as dag:
        a = PythonOperator(task_id="a", python_callable=fn_a or (lambda c: "A"))
        b = PythonOperator(task_id="b", python_callable=fn_b or (lambda c: c["ti"].xcom_pull("a")))
        alert = PythonOperator(task_id="alert", python_callable=lambda c: "sent",
                               trigger_rule=TriggerRule.ONE_FAILED)
        a >> b >> alert
    waits = []
    return dag, Scheduler(dag, MetadataDB(), sleep=waits.append, log=lambda m: None), waits


def test_dependency_operators_and_cycles():
    with DAG("d", start_date=D0) as dag:
        a, b, c, d = (PythonOperator(task_id=x, python_callable=print) for x in "abcd")
        a >> [b, c] >> d
    order = dag.topological_order()
    assert order[0] == "a" and order[-1] == "d"
    assert dag.downstream_closure("b") == {"b", "d"}
    d >> a
    with pytest.raises(ValueError, match="cycle"):
        dag.topological_order()


def test_duplicate_task_id_rejected():
    with DAG("d", start_date=D0):
        PythonOperator(task_id="x", python_callable=print)
        with pytest.raises(ValueError):
            PythonOperator(task_id="x", python_callable=print)


def test_data_intervals_only_complete_ones():
    with DAG("d", start_date=D0) as dag:
        pass
    intervals = dag.data_intervals(dt.datetime(2025, 1, 1), dt.datetime(2026, 1, 3, 12))
    assert [s.day for s, _ in intervals] == [1, 2]


def test_xcom_and_skipped_alert():
    dag, s, _ = make()
    assert s.backfill(D0, D0) == {"scheduled__2026-01-01T00:00:00": "success"}
    states = s.db.task_states("t", "scheduled__2026-01-01T00:00:00")
    assert states == {"a": "success", "b": "success", "alert": "skipped"}
    assert s.db.xcom_pull("t", "scheduled__2026-01-01T00:00:00", "b") == "A"


def test_retries_with_exponential_backoff():
    calls = []

    def flaky(ctx):
        calls.append(ctx["try_number"])
        if len(calls) < 3:
            raise ConnectionError("busy")

    dag, s, waits = make(flaky, default_args={"retries": 3, "retry_delay": dt.timedelta(seconds=10),
                                              "retry_exponential_backoff": True})
    assert s.backfill(D0, D0)["scheduled__2026-01-01T00:00:00"] == "success"
    assert calls == [1, 2, 3]
    assert waits == [10, 20]


def test_failure_marks_downstream_and_triggers_alert():
    dag, s, _ = make(fn_b=lambda c: 1 / 0)
    assert s.backfill(D0, D0)["scheduled__2026-01-01T00:00:00"] == "failed"
    states = s.db.task_states("t", "scheduled__2026-01-01T00:00:00")
    assert states["b"] == "failed" and states["alert"] == "success"


def test_rerun_resumes_and_clear_reruns():
    attempts = {"b": 0}

    def b(ctx):
        attempts["b"] += 1
        if attempts["b"] == 1:
            raise RuntimeError("first time")

    dag, s, _ = make(fn_b=b)
    run = "scheduled__2026-01-01T00:00:00"
    assert s.run_due(dt.datetime(2026, 1, 2)) == {run: "failed"}
    assert s.run_due(dt.datetime(2026, 1, 2)) == {run: "success"}
    assert s.run_due(dt.datetime(2026, 1, 2)) == {}  # nothing left to do
    assert s.clear(run, "a") == ["a", "alert", "b"]
    assert s.run_due(dt.datetime(2026, 1, 2)) == {run: "success"}
    assert attempts["b"] == 3


def test_depends_on_past_blocks_next_interval():
    fail_day_1 = {"on": True}

    def a(ctx):
        if ctx["ds"] == "2026-01-01" and fail_day_1["on"]:
            raise RuntimeError("bad day")

    with DAG("t", start_date=D0) as dag:
        PythonOperator(task_id="a", python_callable=a, depends_on_past=True)
    s = Scheduler(dag, MetadataDB(), sleep=lambda x: None, log=lambda m: None)
    results = s.run_due(dt.datetime(2026, 1, 3))
    assert list(results.values()) == ["failed", "failed"]
    assert s.db.task_states("t", "scheduled__2026-01-02T00:00:00")["a"] == "upstream_failed"
    fail_day_1["on"] = False
    assert set(s.run_due(dt.datetime(2026, 1, 3)).values()) == {"success"}


def test_catchup_false_runs_latest_only():
    with DAG("t", start_date=D0, catchup=False) as dag:
        PythonOperator(task_id="a", python_callable=lambda c: None)
    s = Scheduler(dag, MetadataDB(), log=lambda m: None)
    assert list(s.run_due(dt.datetime(2026, 1, 10))) == ["scheduled__2026-01-09T00:00:00"]


def test_sensor_pokes_then_times_out():
    pokes = {"n": 0}

    def ready(ctx):
        pokes["n"] += 1
        return pokes["n"] >= 3

    with DAG("t", start_date=D0) as dag:
        PythonSensor(task_id="ok", python_callable=ready, poke_interval=60, timeout=600)
        PythonSensor(task_id="never", python_callable=lambda c: False, poke_interval=60, timeout=180)
        PythonSensor(task_id="soft", python_callable=lambda c: False, poke_interval=60, timeout=60, soft_fail=True)
    waits = []
    s = Scheduler(dag, MetadataDB(), sleep=waits.append, log=lambda m: None)
    s.backfill(D0, D0)
    states = s.db.task_states("t", "scheduled__2026-01-01T00:00:00")
    assert states == {"ok": "success", "never": "failed", "soft": "skipped"}


def test_skip_exception():
    def skip(ctx):
        raise SkipTask("weekend")

    with DAG("t", start_date=D0) as dag:
        a = PythonOperator(task_id="a", python_callable=skip)
        b = PythonOperator(task_id="b", python_callable=lambda c: None)
        a >> b
    s = Scheduler(dag, MetadataDB(), log=lambda m: None)
    assert s.backfill(D0, D0)["scheduled__2026-01-01T00:00:00"] == "success"


def test_sla_miss_recorded():
    import time

    with DAG("t", start_date=D0) as dag:
        PythonOperator(task_id="slow", python_callable=lambda c: time.sleep(0.05), sla=dt.timedelta(seconds=0.01))
    s = Scheduler(dag, MetadataDB(), log=lambda m: None)
    s.backfill(D0, D0)
    assert [m["task_id"] for m in s.db.sla_misses("t")] == ["slow"]
