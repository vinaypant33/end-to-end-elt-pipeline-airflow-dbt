"""A simulated OLTP database for an online shop: the system we extract from.

Unlike a static dump, the source keeps changing, which is what makes an
incremental pipeline worth building:

* new customers and orders arrive every day;
* existing orders move through ``placed -> shipped -> delivered`` (or get
  cancelled) days later, and their ``updated_at`` moves with them;
* a few customers change city or segment (history the warehouse must keep);
* each finished day writes a row to ``sync_log``, the "export complete"
  marker the pipeline's sensor waits for.

Every day is generated from ``Random(f"{seed}-{day}")``, so the same days
always produce the same rows.
"""
import bisect
import datetime as dt
import random
import sqlite3

SCHEMA = """
CREATE TABLE IF NOT EXISTS customers (
    customer_id INTEGER PRIMARY KEY,
    name        TEXT NOT NULL,
    email       TEXT NOT NULL,
    city        TEXT NOT NULL,
    segment     TEXT NOT NULL,
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS orders (
    order_id    INTEGER PRIMARY KEY,
    customer_id INTEGER NOT NULL REFERENCES customers (customer_id),
    status      TEXT NOT NULL,
    amount      REAL NOT NULL,
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS payments (
    payment_id  INTEGER PRIMARY KEY,
    order_id    INTEGER NOT NULL REFERENCES orders (order_id),
    method      TEXT NOT NULL,
    amount      REAL NOT NULL,
    status      TEXT NOT NULL,
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS sync_log (
    day          TEXT PRIMARY KEY,
    completed_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_orders_updated ON orders (updated_at);
CREATE INDEX IF NOT EXISTS ix_customers_updated ON customers (updated_at);
CREATE INDEX IF NOT EXISTS ix_payments_updated ON payments (updated_at);
"""

CITIES = ["Pune", "Bengaluru", "Delhi", "Mumbai", "Hyderabad", "Chennai", "Kolkata"]
SEGMENTS = ["consumer", "small_business", "enterprise"]
METHODS = ["card", "upi", "netbanking", "wallet"]
FIRST = ["Asha", "Ravi", "Meera", "Karan", "Divya", "Arjun", "Nisha", "Vikram", "Priya", "Rohan"]
LAST = ["Shah", "Iyer", "Gupta", "Rao", "Menon", "Das", "Kapoor", "Nair", "Joshi", "Bose"]


def connect(path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.executescript(SCHEMA)
    return conn


def _ts(day: dt.date, rng: random.Random, after: str = None) -> str:
    t = dt.datetime.combine(day, dt.time()) + dt.timedelta(seconds=rng.randrange(6 * 3600, 23 * 3600))
    s = t.strftime("%Y-%m-%d %H:%M:%S")
    return max(s, after) if after else s


def _next_id(conn, table: str, col: str) -> int:
    return conn.execute(f"SELECT COALESCE(MAX({col}), 0) + 1 FROM {table}").fetchone()[0]


def simulate_day(conn: sqlite3.Connection, day: dt.date, seed: int = 7) -> dict:
    """Apply one day of activity. Re-running a day that is already in
    ``sync_log`` does nothing."""
    iso = day.isoformat()
    if conn.execute("SELECT 1 FROM sync_log WHERE day = ?", (iso,)).fetchone():
        return {"day": iso, "skipped": True}
    rng = random.Random(f"{seed}-{iso}")
    stats = {"day": iso, "new_customers": 0, "customer_changes": 0, "new_orders": 0, "order_updates": 0}

    # new customers
    cid = _next_id(conn, "customers", "customer_id")
    for _ in range(rng.randint(6, 14)):
        ts = _ts(day, rng)
        name = f"{rng.choice(FIRST)} {rng.choice(LAST)}"
        conn.execute("INSERT INTO customers VALUES (?, ?, ?, ?, ?, ?, ?)",
                     (cid, name, f"customer{cid}@example.com", rng.choice(CITIES),
                      rng.choices(SEGMENTS, [0.7, 0.22, 0.08])[0], ts, ts))
        cid += 1
        stats["new_customers"] += 1

    # a few customers move city or change segment
    existing = [r[0] for r in conn.execute("SELECT customer_id FROM customers WHERE created_at < ?", (iso,))]
    for c in rng.sample(existing, k=min(len(existing), rng.randint(0, 3))):
        field = rng.choice(["city", "segment"])
        value = rng.choice(CITIES if field == "city" else SEGMENTS)
        conn.execute(f"UPDATE customers SET {field} = ?, updated_at = ? WHERE customer_id = ? AND {field} != ?",
                     (value, _ts(day, rng), c, value))
        stats["customer_changes"] += conn.execute("SELECT changes()").fetchone()[0]

    # move open orders along
    open_orders = conn.execute(
        "SELECT order_id, status, updated_at FROM orders WHERE status IN ('placed', 'shipped') AND created_at < ?",
        (iso,)).fetchall()
    for o in open_orders:
        r = rng.random()
        if o["status"] == "placed":
            new = "cancelled" if r < 0.06 else "shipped" if r < 0.7 else None
        else:
            new = "delivered" if r < 0.55 else None
        if new is None:
            continue
        ts = _ts(day, rng, after=o["updated_at"])
        conn.execute("UPDATE orders SET status = ?, updated_at = ? WHERE order_id = ?", (new, ts, o["order_id"]))
        pay = {"delivered": "captured", "cancelled": "refunded"}.get(new)
        if pay:
            conn.execute("UPDATE payments SET status = ?, updated_at = ? WHERE order_id = ?", (pay, ts, o["order_id"]))
        stats["order_updates"] += 1

    # new orders, each from a customer who already existed when it was placed
    customers = conn.execute("SELECT created_at, customer_id FROM customers WHERE created_at <= ? "
                             "ORDER BY created_at", (iso + " 23:59:59",)).fetchall()
    created = [c[0] for c in customers]
    oid = _next_id(conn, "orders", "order_id")
    pid = _next_id(conn, "payments", "payment_id")
    weekend = day.weekday() >= 5
    for _ in range(rng.randint(50, 90) if weekend else rng.randint(35, 70)):
        ts = _ts(day, rng)
        eligible = bisect.bisect_right(created, ts)
        if not eligible:
            continue
        amount = round(rng.lognormvariate(6.2, 0.7), 2)
        conn.execute("INSERT INTO orders VALUES (?, ?, 'placed', ?, ?, ?)",
                     (oid, customers[rng.randrange(eligible)][1], amount, ts, ts))
        conn.execute("INSERT INTO payments VALUES (?, ?, ?, ?, 'authorized', ?, ?)",
                     (pid, oid, rng.choice(METHODS), amount, ts, ts))
        oid += 1
        pid += 1
        stats["new_orders"] += 1

    conn.execute("INSERT INTO sync_log VALUES (?, ?)", (iso, f"{iso} 23:59:59"))
    conn.commit()
    return stats


def simulate(conn: sqlite3.Connection, start: dt.date, end: dt.date, seed: int = 7) -> list:
    """Simulate every day from ``start`` to ``end`` inclusive."""
    out, day = [], start
    while day <= end:
        out.append(simulate_day(conn, day, seed))
        day += dt.timedelta(days=1)
    return out
