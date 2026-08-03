"""Incremental extract-load from the source database into raw warehouse tables.

Each source table is pulled by its ``updated_at`` cursor:

    updated_at > watermark_from  AND  updated_at < data_interval_end

``watermark_from`` is where the previous run (by interval) stopped, taken from
``_load_log``; the upper bound is the interval end, so re-running a past
interval extracts the same window again instead of "everything until now".

Raw tables are append-only history: every extracted version of a row is kept
with ``_run_id``, ``_batch_id`` and ``_extracted_at``. Batch ids only grow, even
when an old interval is re-run, so downstream incremental models can always
ask for "rows with a batch id above the last one I saw".

A row version is identified by (primary key, updated_at) and inserted with
INSERT OR IGNORE, so re-running a run never duplicates rows. It also never
deletes them: the source only holds the *current* version of a row, so a
version loaded by the original run may be impossible to extract again (an
early version of this module deleted and re-inserted the run's rows, and
lost those versions on re-runs). Insert and log row share one transaction.

New source columns are added to the raw table automatically (schema drift).
"""
import datetime as dt
import sqlite3

from .warehouse import Warehouse

SOURCES = {"customers": "customer_id", "orders": "order_id", "payments": "payment_id"}
EPOCH = "0000-00-00 00:00:00"
META_COLS = ["_run_id", "_batch_id", "_extracted_at"]


def _ts(value: dt.datetime) -> str:
    return value.strftime("%Y-%m-%d %H:%M:%S")


def _sync_schema(wh: Warehouse, raw: str, source_cols: list, key: str) -> list:
    """Create the raw table, or add columns the source has gained. Returns added columns."""
    if not wh.exists(raw):
        cols = ", ".join([f'"{c}"' for c in source_cols] + ["_run_id TEXT NOT NULL", "_batch_id INTEGER NOT NULL",
                                                         "_extracted_at TEXT NOT NULL"])
        wh.conn.execute(f"CREATE TABLE {raw} ({cols})")
        wh.conn.execute(f"CREATE UNIQUE INDEX ux_{raw}_version ON {raw} ({key}, updated_at)")
        wh.conn.execute(f"CREATE INDEX ix_{raw}_run ON {raw} (_run_id)")
        wh.conn.execute(f"CREATE INDEX ix_{raw}_batch ON {raw} (_batch_id)")
        return []
    added = [c for c in source_cols if c not in wh.columns(raw)]
    for c in added:
        wh.conn.execute(f'ALTER TABLE {raw} ADD COLUMN "{c}"')
    return added


def watermark_from(wh: Warehouse, table: str, run_id: str, interval_end: str) -> str:
    """Where this run starts: its own earlier start on a re-run, else the
    previous interval's end watermark."""
    again = wh.scalar("SELECT watermark_from FROM _load_log WHERE source_table = ? AND run_id = ?", (table, run_id))
    if again is not None:
        return again
    prev = wh.scalar("""SELECT watermark_to FROM _load_log WHERE source_table = ? AND interval_end < ?
                        ORDER BY interval_end DESC LIMIT 1""", (table, interval_end))
    return prev or EPOCH


def extract_load(source: sqlite3.Connection, wh: Warehouse, table: str, run_id: str,
                 interval_end: dt.datetime) -> dict:
    end = _ts(interval_end)
    start = watermark_from(wh, table, run_id, end)
    cur = source.execute(f"SELECT * FROM {table} WHERE updated_at > ? AND updated_at < ? ORDER BY updated_at",
                         (start, end))
    source_cols = [d[0] for d in cur.description]
    rows = cur.fetchall()
    raw = f"raw_{table}"
    extracted_at = dt.datetime.now().isoformat(timespec="seconds")
    new_watermark = max((r[source_cols.index("updated_at")] for r in rows), default=start)

    with wh.transaction() as conn:
        added = _sync_schema(wh, raw, source_cols, SOURCES[table])
        batch_id = conn.execute("SELECT COALESCE(MAX(batch_id), 0) + 1 FROM _load_log").fetchone()[0]
        cols = ", ".join(f'"{c}"' for c in source_cols + META_COLS)
        marks = ", ".join("?" for _ in source_cols + META_COLS)
        before = conn.total_changes
        conn.executemany(f"INSERT OR IGNORE INTO {raw} ({cols}) VALUES ({marks})",
                         [tuple(r) + (run_id, batch_id, extracted_at) for r in rows])
        inserted = conn.total_changes - before
        conn.execute("""INSERT OR REPLACE INTO _load_log
                        (source_table, run_id, interval_end, watermark_from, watermark_to, rows_loaded, batch_id)
                        VALUES (?, ?, ?, ?, ?, ?, ?)""",
                     (table, run_id, end, start, new_watermark, inserted, batch_id))
    return {"table": table, "rows": inserted, "already_loaded": len(rows) - inserted, "batch_id": batch_id,
            "watermark_from": start, "watermark_to": new_watermark, "new_columns": added}
