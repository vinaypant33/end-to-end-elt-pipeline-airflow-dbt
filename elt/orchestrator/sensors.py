"""Sensors: tasks that wait for a condition outside the pipeline.

``PythonSensor`` calls ``python_callable(context)`` every ``poke_interval``
seconds until it returns something truthy, and fails with ``SensorTimeout``
after ``timeout`` seconds (or is skipped, with ``soft_fail=True``). Waiting
goes through the scheduler's ``sleep`` so tests run instantly; elapsed time
is counted in poke intervals for the same reason.
"""
from .dag import BaseOperator, SkipTask


class SensorTimeout(Exception):
    pass


class PythonSensor(BaseOperator):
    def __init__(self, task_id: str, python_callable, poke_interval: float = 60.0, timeout: float = 3600.0,
                 soft_fail: bool = False, **kw):
        super().__init__(task_id, **kw)
        self.python_callable = python_callable
        self.poke_interval = poke_interval
        self.timeout = timeout
        self.soft_fail = soft_fail

    def execute(self, context: dict):
        sleep = context.get("sleep", lambda s: None)
        waited, pokes = 0.0, 0
        while True:
            pokes += 1
            result = self.python_callable(context)
            if result:
                return {"pokes": pokes, "waited_s": waited}
            if waited + self.poke_interval > self.timeout:
                message = f"{self.task_id}: condition not met after {waited:.0f}s ({pokes} pokes)"
                if self.soft_fail:
                    raise SkipTask(message)
                raise SensorTimeout(message)
            sleep(self.poke_interval)
            waited += self.poke_interval
