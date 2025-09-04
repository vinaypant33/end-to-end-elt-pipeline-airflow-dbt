"""A sequential scheduler/executor for one DAG.

* ``run_due(now)`` creates a run for every complete data interval that has no
  successful run yet (all of them with ``catchup=True``, only the latest
  otherwise) - like the Airflow scheduler loop.
* ``backfill(start, end)`` runs a date range explicitly.
* Running a run that already exists resumes it: tasks in ``success`` or
  ``skipped`` are kept, everything else runs again.
"""
import datetime as dt
import time
import traceback

from .dag import DAG, SkipTask
from .metadata import MetadataDB

SUCCESS, FAILED, SKIPPED, UPSTREAM_FAILED, RUNNING = "success", "failed", "skipped", "upstream_failed", "running"
DONE = {SUCCESS, SKIPPED}


def run_id_for(start: dt.datetime) -> str:
    return f"scheduled__{start.isoformat()}"


class Scheduler:
    def __init__(self, dag: DAG, metadata: MetadataDB, log=print):
        self.dag = dag
        self.db = metadata
        self.log = log

    def _context(self, task, run_id, start, end) -> dict:
        return {
            "dag": self.dag, "task": task, "run_id": run_id,
            "data_interval_start": start, "data_interval_end": end,
            "logical_date": start, "ds": start.date().isoformat(),
        }

    def _run_task(self, task, run_id, start, end) -> str:
        context = self._context(task, run_id, start, end)
        started = time.perf_counter()
        self.db.set_task(self.dag.dag_id, run_id, task.task_id, RUNNING, try_number=None)
        try:
            task.execute(context)
            state, error = SUCCESS, None
        except SkipTask as e:
            state, error = SKIPPED, str(e) or None
        except Exception as e:
            state, error = FAILED, f"{type(e).__name__}: {e}\n{traceback.format_exc(limit=3)}"
        duration = time.perf_counter() - started
        self.db.set_task(self.dag.dag_id, run_id, task.task_id, state, try_number=1,
                         duration_s=round(duration, 4), error=error)
        self.log(f"[{run_id}] {task.task_id}: {state}" + (f" ({error.splitlines()[0]})" if error else ""))
        return state

    def run(self, start: dt.datetime, end: dt.datetime) -> str:
        run_id = run_id_for(start)
        dag_id = self.dag.dag_id
        self.db.upsert_run(dag_id, run_id, start, end, RUNNING)
        states = {t: s for t, s in self.db.task_states(dag_id, run_id).items() if s in DONE}
        for task_id in self.dag.topological_order():
            if task_id in states:
                continue
            task = self.dag.tasks[task_id]
            upstream = [states.get(u) for u in task.upstream_task_ids]
            if all(s in DONE for s in upstream):
                states[task_id] = self._run_task(task, run_id, start, end)
            else:
                states[task_id] = UPSTREAM_FAILED
                self.db.set_task(dag_id, run_id, task_id, UPSTREAM_FAILED)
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
