import datetime as dt

import pytest

from elt import source
from elt.orchestrator import MetadataDB, Scheduler
from elt.pipeline import build_dag
from elt.warehouse import Warehouse

START = dt.date(2026, 1, 1)


class Env:
    """A source database, a warehouse and a scheduler in a temp directory."""

    def __init__(self, tmp_path, params=None):
        self.source_path = str(tmp_path / "source.db")
        self.warehouse_path = str(tmp_path / "warehouse.db")
        self.alerts_path = str(tmp_path / "alerts.log")
        self.src = source.connect(self.source_path)
        self.dag = build_dag(self.source_path, self.warehouse_path, START, alerts_path=self.alerts_path)
        self.meta = MetadataDB()
        self.waits = []
        self.logs = []
        self.scheduler = Scheduler(self.dag, self.meta, sleep=self.waits.append, log=self.logs.append,
                                   params=params or {})

    def day(self, n: int) -> dt.date:
        return START + dt.timedelta(days=n - 1)

    def simulate_and_run(self, days: int, first: int = 1) -> dict:
        results = {}
        for n in range(first, first + days):
            source.simulate_day(self.src, self.day(n))
            results.update(self.scheduler.run_due(dt.datetime.combine(self.day(n + 1), dt.time())))
        return results

    def wh(self) -> Warehouse:
        return Warehouse(self.warehouse_path)


@pytest.fixture()
def env(tmp_path):
    e = Env(tmp_path)
    yield e
    e.src.close()
