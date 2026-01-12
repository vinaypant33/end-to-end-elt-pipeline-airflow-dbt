"""A sequential scheduler/executor for one DAG.

* ``run_due(now)`` creates a run for every complete data interval that has no
  successful run yet (all of them with ``catchup=True``, only the latest
  otherwise) - like the Airflow scheduler loop.
* ``backfill(start, end)`` runs a date range explicitly.
* Running a run that already exists resumes it: tasks in ``success`` or
  ``skipped`` are kept, everything else runs again.
* Failed attempts are retried ``task.retries`` times, waiting ``retry_delay``
  (doubling with ``retry_exponential_backoff``). ``sleep`` is injectable so
  tests do not wait.
* Trigger rules decide whether a task runs given its upstream states;
  ``depends_on_past`` holds a task until the same task succeeded in the
  previous interval (needed for watermark-based incremental loads).
"""
import datetime as dt
import time
import traceback

from .dag import DAG, SkipTask, TriggerRule
from .metadata import MetadataDB

SUCCESS, FAILED, SKIPPED, UPSTREAM_FAILED, RUNNING, UP_FOR_RETRY = (
    "success", "failed", "skipped", "upstream_failed", "running", "up_for_retry")
DONE = {SUCCESS, SKIPPED}
FAILED_STATES = {FAILED, UPSTREAM_FAILED}


def run_id_for(start: dt.datetime) -> str:
    return f"scheduled__{start.isoformat()}"


def trigger_ok(rule: str, upstream: list):
    """True: run, False: mark upstream_failed, 'skip': mark skipped."""
    if rule == TriggerRule.ALL_DONE:
        return True
    failed = any(s in FAILED_STATES for s in upstream)
    if rule == TriggerRule.ONE_FAILED:
        return True if failed else "skip"
    if rule == TriggerRule.NONE_FAILED:
        return not failed
    return all(s in DONE for s in upstream)  # ALL_SUCCESS (skips count as done, as in Airflow)


class TaskInstance:
    """What a task sees as ``context["ti"]``: XCom access for its run."""

    def __init__(self, scheduler, run_id: str, task_id: str, try_number: int):
        self._s, self.run_id, self.task_id, self.try_number = scheduler, run_id, task_id, try_number

    def xcom_push(self, key: str, value) -> None:
        self._s.db.xcom_push(self._s.dag.dag_id, self.run_id, self.task_id, key, value)

    def xcom_pull(self, task_ids: str, key: str = "return_value"):
        return self._s.db.xcom_pull(self._s.dag.dag_id, self.run_id, task_ids, key)


class Scheduler:
    def __init__(self, dag: DAG, metadata: MetadataDB, sleep=time.sleep, log=print, params: dict = None):
        self.dag = dag
        self.db = metadata
        self.sleep = sleep
        self.log = log
        self.params = params or {}

    def _context(self, task, run_id, start, end, try_number) -> dict:
        return {
            "dag": self.dag, "task": task, "run_id": run_id,
            "data_interval_start": start, "data_interval_end": end,
            "logical_date": start, "ds": start.date().isoformat(),
            "ti": TaskInstance(self, run_id, task.task_id, try_number),
            "try_number": try_number, "params": self.params, "sleep": self.sleep,
        }

    def _attempt(self, task, run_id, start, end, try_number):
        context = self._context(task, run_id, start, end, try_number)
        started = time.perf_counter()
        try:
            result = task.execute(context)
            if result is not None:
                context["ti"].xcom_push("return_value", result)
            state, error = SUCCESS, None
        except SkipTask as e:
            state, error = SKIPPED, str(e) or None
        except Exception as e:
            state, error = FAILED, f"{type(e).__name__}: {e}\n{traceback.format_exc(limit=3)}"
        return state, error, time.perf_counter() - started

    def _run_task(self, task, run_id, start, end) -> str:
        dag_id = self.dag.dag_id
        first_try = self.db.try_number(dag_id, run_id, task.task_id) + 1
        try_number = first_try
        while True:
            self.db.set_task(dag_id, run_id, task.task_id, RUNNING)
            state, error, duration = self._attempt(task, run_id, start, end, try_number)
            retry = state == FAILED and try_number - first_try < task.retries
            recorded = UP_FOR_RETRY if retry else state
            self.db.set_task(dag_id, run_id, task.task_id, recorded, try_number=try_number,
                             duration_s=round(duration, 4), error=error)
            self.log(f"[{run_id}] {task.task_id} try {try_number}: {recorded}"
                     + (f" ({error.splitlines()[0]})" if error else ""))
            if state == SUCCESS and task.sla and duration > task.sla.total_seconds():
                self.db.record_sla_miss(dag_id, run_id, task.task_id, round(duration, 4), task.sla.total_seconds())
            if not retry:
                return state
            self.sleep(task.retry_wait(try_number - first_try + 1).total_seconds())
            try_number += 1

    def _previous_ok(self, task, start) -> bool:
        prev = start - self.dag.interval
        if prev < self.dag.start:
            return True
        return self.db.task_states(self.dag.dag_id, run_id_for(prev)).get(task.task_id) in DONE

    def run(self, start: dt.datetime, end: dt.datetime) -> str:
        run_id = run_id_for(start)
        dag_id = self.dag.dag_id
        self.db.upsert_run(dag_id, run_id, start, end, RUNNING)
        states = {t: s for t, s in self.db.task_states(dag_id, run_id).items() if s in DONE}
        for task_id in self.dag.topological_order():
            if task_id in states:
                continue
            task = self.dag.tasks[task_id]
            ok = trigger_ok(task.trigger_rule, [states.get(u) for u in task.upstream_task_ids])
            if ok is True and task.depends_on_past and not self._previous_ok(task, start):
                ok = False
                self.log(f"[{run_id}] {task_id}: waiting on the previous run (depends_on_past)")
            if ok is True:
                states[task_id] = self._run_task(task, run_id, start, end)
            else:
                states[task_id] = SKIPPED if ok == "skip" else UPSTREAM_FAILED
                self.db.set_task(dag_id, run_id, task_id, states[task_id])
        state = SUCCESS if all(s in DONE for s in states.values()) else FAILED
        self.db.finish_run(dag_id, run_id, state)
        return state

    def backfill(self, start: dt.date, end: dt.date) -> dict:
        """Run every interval that starts in [start, end]."""
        until = dt.datetime.combine(end, dt.time()) + self.dag.interval
        intervals = self.dag.data_intervals(dt.datetime.combine(start, dt.time()), until)
        return {run_id_for(s): self.run(s, e) for s, e in intervals}

    def run_due(self, now: dt.datetime) -> dict:
        intervals = self.dag.data_intervals(self.dag.start, now)
        if not self.dag.catchup:
            intervals = intervals[-1:]
        results = {}
        for s, e in intervals:
            if self.db.run_state(self.dag.dag_id, run_id_for(s)) != SUCCESS:
                results[run_id_for(s)] = self.run(s, e)
        return results

    def clear(self, run_id: str, task_id: str, downstream: bool = True) -> list:
        tasks = self.dag.downstream_closure(task_id) if downstream else {task_id}
        self.db.clear_tasks(self.dag.dag_id, run_id, sorted(tasks))
        return sorted(tasks)
