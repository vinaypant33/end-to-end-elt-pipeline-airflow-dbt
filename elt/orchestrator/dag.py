"""DAG and task definitions, modelled on Airflow's API.

Airflow itself is not installed here, so this is a small re-implementation of
the parts the pipeline needs, with the same vocabulary so the DAG file reads
like an Airflow DAG:

    with DAG("daily_elt", schedule="@daily", start_date=date(2026, 1, 1)) as dag:
        extract = PythonOperator(task_id="extract", python_callable=fn)
        load = PythonOperator(task_id="load", python_callable=fn2)
        extract >> load
"""
import datetime as dt
import graphlib


class TriggerRule:
    ALL_SUCCESS = "all_success"    # default: every upstream task succeeded (or was skipped)
    ALL_DONE = "all_done"          # run whatever happened upstream (clean-up, reports)
    ONE_FAILED = "one_failed"      # run only if something upstream failed (alerting)
    NONE_FAILED = "none_failed"    # no upstream failure; skips are fine


_current_dag = []

SCHEDULES = {"@daily": dt.timedelta(days=1), "@hourly": dt.timedelta(hours=1), "@weekly": dt.timedelta(weeks=1)}


class DAG:
    def __init__(self, dag_id: str, start_date: dt.date, schedule="@daily", catchup: bool = True,
                 default_args: dict = None, description: str = ""):
        self.dag_id = dag_id
        self.start = (start_date if isinstance(start_date, dt.datetime)
                      else dt.datetime.combine(start_date, dt.time()))
        self.interval = SCHEDULES[schedule] if isinstance(schedule, str) else schedule
        self.catchup = catchup
        self.default_args = default_args or {}
        self.description = description
        self.tasks = {}

    def __enter__(self):
        _current_dag.append(self)
        return self

    def __exit__(self, *exc):
        _current_dag.pop()

    def add_task(self, task) -> None:
        if task.task_id in self.tasks:
            raise ValueError(f"duplicate task_id {task.task_id!r} in {self.dag_id}")
        self.tasks[task.task_id] = task
        task.dag = self

    def topological_order(self) -> list:
        graph = {t.task_id: set(t.upstream_task_ids) for t in self.tasks.values()}
        try:
            return list(graphlib.TopologicalSorter(graph).static_order())
        except graphlib.CycleError as e:
            raise ValueError(f"cycle in {self.dag_id}: {e.args[1]}") from None

    def downstream_closure(self, task_id: str) -> set:
        seen, todo = set(), [task_id]
        while todo:
            t = todo.pop()
            if t not in seen:
                seen.add(t)
                todo.extend(self.tasks[t].downstream_task_ids)
        return seen

    def data_intervals(self, after: dt.datetime, until: dt.datetime) -> list:
        """Every complete ``(start, end)`` interval with start >= after and end <= until."""
        out, start = [], max(self.start, after)
        offset = (start - self.start) % self.interval
        if offset:
            start += self.interval - offset
        while start + self.interval <= until:
            out.append((start, start + self.interval))
            start += self.interval
        return out


class BaseOperator:
    def __init__(self, task_id: str, retries: int = None, retry_delay: dt.timedelta = None,
                 retry_exponential_backoff: bool = None, max_retry_delay: dt.timedelta = None,
                 trigger_rule: str = TriggerRule.ALL_SUCCESS, sla: dt.timedelta = None, dag: DAG = None,
                 depends_on_past: bool = None, doc: str = ""):
        dag = dag or (_current_dag[-1] if _current_dag else None)
        if dag is None:
            raise RuntimeError(f"task {task_id!r} created outside a DAG")
        defaults = dag.default_args
        self.task_id = task_id
        self.retries = retries if retries is not None else defaults.get("retries", 0)
        self.retry_delay = retry_delay or defaults.get("retry_delay", dt.timedelta(seconds=30))
        self.retry_exponential_backoff = (retry_exponential_backoff if retry_exponential_backoff is not None
                                          else defaults.get("retry_exponential_backoff", False))
        self.max_retry_delay = max_retry_delay or defaults.get("max_retry_delay", dt.timedelta(minutes=10))
        self.trigger_rule = trigger_rule
        self.sla = sla or defaults.get("sla")
        self.depends_on_past = (depends_on_past if depends_on_past is not None
                                else defaults.get("depends_on_past", False))
        self.doc = doc
        self.upstream_task_ids = set()
        self.downstream_task_ids = set()
        dag.add_task(self)

    def execute(self, context: dict):
        raise NotImplementedError

    def retry_wait(self, try_number: int) -> dt.timedelta:
        """Wait before attempt ``try_number + 1``."""
        if not self.retry_exponential_backoff:
            return self.retry_delay
        return min(self.retry_delay * (2 ** (try_number - 1)), self.max_retry_delay)

    # dependency operators: a >> b, a >> [b, c], [a, b] >> c
    def set_downstream(self, others) -> None:
        for other in others if isinstance(others, (list, tuple)) else [others]:
            self.downstream_task_ids.add(other.task_id)
            other.upstream_task_ids.add(self.task_id)

    def __rshift__(self, other):
        self.set_downstream(other)
        return other

    def __lshift__(self, other):
        for o in other if isinstance(other, (list, tuple)) else [other]:
            o.set_downstream(self)
        return other

    def __rrshift__(self, other):
        for o in other:
            o.set_downstream(self)
        return self

    def __repr__(self):
        return f"<{type(self).__name__} {self.task_id}>"


class PythonOperator(BaseOperator):
    def __init__(self, task_id: str, python_callable, op_kwargs: dict = None, **kw):
        super().__init__(task_id, **kw)
        self.python_callable = python_callable
        self.op_kwargs = op_kwargs or {}

    def execute(self, context: dict):
        return self.python_callable(context, **self.op_kwargs)


class SkipTask(Exception):
    """Raise from a task to mark it skipped (Airflow's AirflowSkipException)."""
