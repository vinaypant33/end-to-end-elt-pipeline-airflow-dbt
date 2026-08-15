from elt.__main__ import main


def test_demo_status_and_query(tmp_path, capsys):
    d = str(tmp_path / "wh")
    main(["--dir", d, "demo", "--days", "8", "--flaky", "0.2", "--show", "3"])
    out = capsys.readouterr().out
    assert "8 daily runs" in out and "8 succeeded" in out
    main(["--dir", d, "query", "SELECT COUNT(*) AS n FROM fct_daily_revenue"])
    assert capsys.readouterr().out.splitlines()[1] == "8"
    main(["--dir", d, "clear", "--date", "2026-01-03", "--task", "test_fct_orders"])
    main(["--dir", d, "backfill", "--start", "2026-01-03", "--end", "2026-01-03"])
    assert "'success'" in capsys.readouterr().out


def test_report(tmp_path, capsys):
    d = str(tmp_path / "wh")
    main(["--dir", d, "demo", "--days", "5", "--flaky", "0.3"])
    capsys.readouterr()
    out = tmp_path / "report.md"
    main(["--dir", d, "report", "--out", str(out)])
    text = out.read_text()
    for section in ["## Tasks", "## SLA misses", "## Data volume", "## Data quality", "## Models"]:
        assert section in text
    assert "5 runs" in text
