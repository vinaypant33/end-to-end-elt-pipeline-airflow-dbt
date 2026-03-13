"""The warehouse connection. SQLite locally; Snowflake and BigQuery would sit
behind the same small interface (see ``elt/adapters``, untested).

Besides the modelled tables the warehouse holds two bookkeeping tables:

* ``_load_log``  - one row per (source table, run): the high-watermark window
  that run extracted, how many rows it loaded, and a global, increasing
  ``batch_id`` that is also stamped on every raw row;
* ``_model_state`` - per incremental model, the highest batch it has processed.
"""
import sqlite3
from contextlib import contextmanager

META = """
CREATE TABLE IF NOT EXISTS _load_log (
    source_table   TEXT NOT NULL,
    run_id         TEXT NOT NULL,
    interval_end   TEXT NOT NULL,
    watermark_from TEXT NOT NULL,
    watermark_to   TEXT NOT NULL,
    rows_loaded    INTEGER NOT NULL,
    batch_id       INTEGER NOT NULL,
    loaded_at      TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (source_table, run_id)
);
CREATE TABLE IF NOT EXISTS _model_state (
    model          TEXT PRIMARY KEY,
    last_batch_id  INTEGER NOT NULL,
    last_run_id    TEXT,
    rows_affected  INTEGER,
    updated_at     TEXT NOT NULL DEFAULT (datetime('now'))
);
"""


class Warehouse:
    def __init__(self, path: str = ":memory:"):
        self.path = path
        self.conn = sqlite3.connect(path, isolation_level=None)
        self.conn.row_factory = sqlite3.Row
        self.conn.executescript(META)

    @contextmanager
    def transaction(self):
        self.conn.execute("BEGIN")
        try:
            yield self.conn
        except BaseException:
            self.conn.execute("ROLLBACK")
            raise
        self.conn.execute("COMMIT")

    def query(self, sql: str, params=()) -> list:
        return [dict(r) for r in self.conn.execute(sql, params)]

    def scalar(self, sql: str, params=()):
        row = self.conn.execute(sql, params).fetchone()
        return row[0] if row else None

    def exists(self, name: str) -> bool:
        return bool(self.scalar("SELECT 1 FROM sqlite_master WHERE name = ? AND type IN ('table', 'view')", (name,)))

    def columns(self, table: str) -> list:
        return [r["name"] for r in self.conn.execute(f"PRAGMA table_info({table})")]

    def close(self) -> None:
        self.conn.close()
