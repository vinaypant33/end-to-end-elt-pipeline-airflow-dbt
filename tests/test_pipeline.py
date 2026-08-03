import datetime as dt

import pytest

from elt import quality, source
from elt.extract_load import extract_load
from elt.transform import load_models, parse_model, run_model
from elt.warehouse import Warehouse

from conftest import Env


def test_full_pipeline_matches_source(env):
    results = env.simulate_and_run(21)
    assert set(results.values()) == {"success"} and len(results) == 21
    wh = env.wh()
    src_orders = {r["order_id"]: r["status"] for r in env.src.execute("SELECT order_id, status FROM orders")}
    fct = {r["order_id"]: r["status"] for r in wh.query("SELECT order_id, status FROM fct_orders")}
    assert fct == src_orders
    # raw keeps every version that was extracted; the fact keeps one per order
    assert wh.scalar("SELECT COUNT(*) FROM raw_orders") > len(src_orders)


def test_incremental_daily_revenue_equals_full_rebuild(env):
    env.simulate_and_run(15)
    wh = env.wh()
    incremental = {r["order_date"]: r["net_revenue"] for r in wh.query("SELECT * FROM fct_daily_revenue")}
    rebuilt = {r["d"]: r["n"] for r in wh.query(
        "SELECT order_date d, ROUND(SUM(net_amount), 2) n FROM fct_orders GROUP BY 1")}
    assert incremental == rebuilt


def test_customer_history_is_kept(env):
    env.simulate_and_run(25)
    wh = env.wh()
    assert wh.scalar("SELECT COUNT(*) FROM dim_customers") > wh.scalar(
        "SELECT COUNT(DISTINCT customer_id) FROM dim_customers")
    current = {r["customer_id"]: (r["city"], r["segment"]) for r in wh.query(
        "SELECT * FROM dim_customers WHERE is_current = 1")}
    src = {r["customer_id"]: (r["city"], r["segment"]) for r in env.src.execute("SELECT * FROM customers")}
    assert current == src
    gaps = wh.scalar("""SELECT COUNT(*) FROM dim_customers a JOIN dim_customers b
                        ON a.customer_id = b.customer_id AND a.valid_to = b.valid_from""")
    assert gaps == wh.scalar("SELECT COUNT(*) FROM dim_customers WHERE is_current = 0")


def test_rerunning_a_day_does_not_duplicate_or_lose_versions(env):
    env.simulate_and_run(5)
    wh = env.wh()
    before = wh.scalar("SELECT COUNT(*) FROM raw_orders"), wh.scalar("SELECT SUM(net_revenue) FROM fct_daily_revenue")
    run_id = "scheduled__2026-01-03T00:00:00"
    env.scheduler.clear(run_id, "extract_load_orders")
    assert env.scheduler.run(dt.datetime(2026, 1, 3), dt.datetime(2026, 1, 4)) == "success"
    after = wh.scalar("SELECT COUNT(*) FROM raw_orders"), wh.scalar("SELECT SUM(net_revenue) FROM fct_daily_revenue")
    assert before == after


def test_flaky_source_is_retried(tmp_path):
    e = Env(tmp_path, params={"flaky_extract": 0.4})
    assert set(e.simulate_and_run(6).values()) == {"success"}
    retried = [r for r in e.meta.conn.execute("SELECT * FROM task_try WHERE state = 'up_for_retry'")]
    assert retried and all(w > 0 for w in e.waits)


def test_missing_export_times_out_and_alerts(env):
    env.simulate_and_run(3)
    # day 4 never finishes exporting
    results = env.scheduler.run_due(dt.datetime(2026, 1, 5))
    assert results == {"scheduled__2026-01-04T00:00:00": "failed"}
    states = env.meta.task_states("daily_elt", "scheduled__2026-01-04T00:00:00")
    assert states["wait_for_source_export"] == "failed"
    assert states["run_fct_orders"] == "upstream_failed"
    assert states["notify_on_failure"] == "success"
    assert "pipeline failed" in open(env.alerts_path).read()
    assert len(env.waits) == 36  # 6 hours of 10-minute pokes


def test_bad_data_stops_at_first_failing_test(env):
    env.simulate_and_run(3)
    env.src.execute("UPDATE orders SET status = 'lost', updated_at = '2026-01-04 12:00:00' WHERE order_id = 5")
    env.src.commit()
    results = env.simulate_and_run(1, first=4)
    assert results == {"scheduled__2026-01-04T00:00:00": "failed"}
    states = env.meta.task_states("daily_elt", "scheduled__2026-01-04T00:00:00")
    assert states["test_fct_orders"] == "failed"
    assert states["run_fct_daily_revenue"] == "upstream_failed"
    failures = env.wh().query("SELECT * FROM _test_results WHERE status = 'fail'")
    assert [f["test"] for f in failures] == ["accepted_values(status: placed, shipped, delivered, cancelled)"]


def test_stale_source_fails_freshness():
    wh = Warehouse()
    wh.conn.execute("CREATE TABLE raw_orders (updated_at TEXT)")
    wh.conn.execute("INSERT INTO raw_orders VALUES ('2026-01-01 10:00:00')")
    with pytest.raises(quality.DataTestFailed, match="raw_orders"):
        quality.check_freshness(wh, dt.datetime(2026, 1, 3), thresholds={"raw_orders": (6, 26)})
    ok = quality.check_freshness(wh, dt.datetime(2026, 1, 1, 20), thresholds={"raw_orders": (6, 26)})
    assert ok[0]["status"] == "warn"


def test_schema_drift_adds_columns():
    src = source.connect(":memory:")
    source.simulate_day(src, dt.date(2026, 1, 1))
    wh = Warehouse()
    extract_load(src, wh, "orders", "r1", dt.datetime(2026, 1, 2))
    src.execute("ALTER TABLE orders ADD COLUMN channel TEXT")
    src.execute("UPDATE orders SET channel = 'app', updated_at = '2026-01-02 10:00:00' WHERE order_id = 1")
    result = extract_load(src, wh, "orders", "r2", dt.datetime(2026, 1, 3))
    assert result["new_columns"] == ["channel"] and result["rows"] == 1
    assert wh.scalar("SELECT channel FROM raw_orders WHERE _run_id = 'r2'") == "app"


def test_model_header_parsing_and_validation():
    m = parse_model("x", "-- materialized: incremental\n-- unique_key: id\n-- depends_on: raw_a, y\nSELECT 1 AS id")
    assert (m.materialized, m.unique_key, m.depends_on, m.sql) == ("incremental", "id", ["raw_a", "y"], "SELECT 1 AS id")
    with pytest.raises(ValueError):
        parse_model("x", "-- materialized: incremental\nSELECT 1")
    with pytest.raises(ValueError):
        parse_model("x", "-- materialized: view\nSELECT * FROM t WHERE b > :last_batch")
    assert set(load_models()) >= {"fct_orders", "dim_customers", "fct_daily_revenue"}


def test_test_parser():
    tests = quality.parse_tests("m", "unique(id); not_null(a, b); accepted_values(s: x, y); relationships(c -> o.id)")
    assert [t.name for t in tests] == ["unique(id)", "not_null(a)", "not_null(b)", "accepted_values(s: x, y)",
                                       "relationships(c -> o.id)"]
    assert tests[-1].references == "o"
    with pytest.raises(ValueError):
        quality.parse_tests("m", "between(a: 1, 2)")
