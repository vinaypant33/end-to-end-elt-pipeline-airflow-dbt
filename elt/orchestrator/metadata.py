"""The orchestrator's metadata database (Airflow's metastore, cut down).

Every DAG run and task attempt is recorded, which is what makes re-runs
idempotent (successful tasks are not repeated), lets ``clear`` re-run part of
a run, and backs the status grid and the run report.
"""
import datetime as dt
import json
import sqlite3

SCHEMA = """
CREATE TABLE IF NOT EXISTS dag_run (
    dag_id              TEXT NOT NULL,
    run_id              TEXT NOT NULL,
    data_interval_start TEXT NOT NULL,
    data_interval_end   TEXT NOT NULL,
    state               TEXT NOT NULL,
    start_date          TEXT,
    end_date            TEXT,
    PRIMARY KEY (dag_id, run_id)
);
CREATE TABLE IF NOT EXISTS task_instance (
    dag_id      TEXT NOT NULL,
    run_id      TEXT NOT NULL,
    task_id     TEXT NOT NULL,
    state       TEXT,
    try_number  INTEGER NOT NULL DEFAULT 0,
    start_date  TEXT,
    end_date    TEXT,
    duration_s  REAL,
    error       TEXT,
    PRIMARY KEY (dag_id, run_id, task_id)
);
CREATE TABLE IF NOT EXISTS task_try (
    dag_id      TEXT NOT NULL,
    run_id      TEXT NOT NULL,
    task_id     TEXT NOT NULL,
    try_number  INTEGER NOT NULL,
    state       TEXT NOT NULL,
    duration_s  REAL,
    error       TEXT
);
CREATE TABLE IF NOT EXISTS xcom (
    dag_id      TEXT NOT NULL,
    run_id      TEXT NOT NULL,
    task_id     TEXT NOT NULL,
    key         TEXT NOT NULL,
    value       TEXT,
    PRIMARY KEY (dag_id, run_id, task_id, key)
);
CREATE TABLE IF NOT EXISTS sla_miss (
    dag_id      TEXT NOT NULL,
    run_id      TEXT NOT NULL,
    task_id     TEXT NOT NULL,
    duration_s  REAL NOT NULL,
    sla_s       REAL NOT NULL,
    PRIMARY KEY (dag_id, run_id, task_id)
);
"""


def now_iso() -> str:
    return dt.datetime.now().isoformat(timespec="seconds")


class MetadataDB:
    def __init__(self, path: str = ":memory:"):
        self.conn = sqlite3.connect(path)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(SCHEMA)

    def upsert_run(self, dag_id, run_id, start, end, state) -> None:
        self.conn.execute(
            """INSERT INTO dag_run (dag_id, run_id, data_interval_start, data_interval_end, state, start_date)
               VALUES (?, ?, ?, ?, ?, ?)
               ON CONFLICT (dag_id, run_id) DO UPDATE SET state = excluded.state, end_date = NULL""",
            (dag_id, run_id, start.isoformat(), end.isoformat(), state, now_iso()))
        self.conn.commit()

    def finish_run(self, dag_id, run_id, state) -> None:
        self.conn.execute("UPDATE dag_run SET state = ?, end_date = ? WHERE dag_id = ? AND run_id = ?",
                          (state, now_iso(), dag_id, run_id))
        self.conn.commit()

    def run_state(self, dag_id, run_id):
        row = self.conn.execute("SELECT state FROM dag_run WHERE dag_id = ? AND run_id = ?",
                                (dag_id, run_id)).fetchone()
        return row[0] if row else None

    def runs(self, dag_id) -> list:
        return [dict(r) for r in self.conn.execute(
            "SELECT * FROM dag_run WHERE dag_id = ? ORDER BY data_interval_start", (dag_id,))]

    def task_states(self, dag_id, run_id) -> dict:
        return {r["task_id"]: r["state"] for r in self.conn.execute(
            "SELECT task_id, state FROM task_instance WHERE dag_id = ? AND run_id = ?", (dag_id, run_id))}

    def task_instances(self, dag_id, run_id=None) -> list:
        sql = "SELECT * FROM task_instance WHERE dag_id = ?" + (" AND run_id = ?" if run_id else "")
        return [dict(r) for r in self.conn.execute(sql, (dag_id, run_id) if run_id else (dag_id,))]

    def try_number(self, dag_id, run_id, task_id) -> int:
        row = self.conn.execute("SELECT try_number FROM task_instance WHERE dag_id = ? AND run_id = ? AND task_id = ?",
                                (dag_id, run_id, task_id)).fetchone()
        return row[0] if row else 0

    def set_task(self, dag_id, run_id, task_id, state, try_number=None, duration_s=None, error=None) -> None:
        self.conn.execute(
            """INSERT INTO task_instance (dag_id, run_id, task_id, state, try_number, start_date, duration_s, error)
               VALUES (?, ?, ?, ?, COALESCE(?, 0), ?, ?, ?)
               ON CONFLICT (dag_id, run_id, task_id) DO UPDATE SET
                   state = excluded.state,
                   try_number = COALESCE(?, task_instance.try_number),
                   end_date = CASE WHEN excluded.state IN ('success', 'failed', 'skipped', 'upstream_failed')
                                   THEN ? ELSE NULL END,
                   duration_s = excluded.duration_s,
                   error = excluded.error""",
            (dag_id, run_id, task_id, state, try_number, now_iso(), duration_s, error, try_number, now_iso()))
        if try_number:
            self.conn.execute("INSERT INTO task_try VALUES (?, ?, ?, ?, ?, ?, ?)",
                              (dag_id, run_id, task_id, try_number, state, duration_s, error))
        self.conn.commit()

    def clear_tasks(self, dag_id, run_id, task_ids) -> None:
        self.conn.executemany(
            "UPDATE task_instance SET state = NULL, error = NULL WHERE dag_id = ? AND run_id = ? AND task_id = ?",
            [(dag_id, run_id, t) for t in task_ids])
        self.conn.execute("UPDATE dag_run SET state = 'queued' WHERE dag_id = ? AND run_id = ?", (dag_id, run_id))
        self.conn.commit()

    def xcom_push(self, dag_id, run_id, task_id, key, value) -> None:
        self.conn.execute("INSERT OR REPLACE INTO xcom VALUES (?, ?, ?, ?, ?)",
                          (dag_id, run_id, task_id, key, json.dumps(value, default=str)))
        self.conn.commit()

    def xcom_pull(self, dag_id, run_id, task_id, key="return_value"):
        row = self.conn.execute("SELECT value FROM xcom WHERE dag_id = ? AND run_id = ? AND task_id = ? AND key = ?",
                                (dag_id, run_id, task_id, key)).fetchone()
        return json.loads(row[0]) if row else None

    def record_sla_miss(self, dag_id, run_id, task_id, duration_s, sla_s) -> None:
        self.conn.execute("INSERT OR REPLACE INTO sla_miss VALUES (?, ?, ?, ?, ?)",
                          (dag_id, run_id, task_id, duration_s, sla_s))
        self.conn.commit()

    def sla_misses(self, dag_id) -> list:
        return [dict(r) for r in self.conn.execute("SELECT * FROM sla_miss WHERE dag_id = ? ORDER BY run_id",
                                                   (dag_id,))]
