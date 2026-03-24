"""SQL transformations with incremental materializations.

dbt is not installed here. Instead of re-implementing dbt's ref() compiler,
each model is a plain SELECT whose behaviour is declared in a comment header,
and each model becomes one task in the Airflow-style DAG:

    -- materialized: incremental        view | table | incremental | snapshot
    -- unique_key: order_id              incremental/merge and snapshot
    -- strategy: merge                   merge | delete_insert
    -- partition_by: order_date          delete_insert: partitions to replace
    -- depends_on: raw_orders, stg_payments
    -- tests: unique(order_id); not_null(order_id, customer_id)
    -- check_cols: city, segment          snapshot: columns whose change opens a new version

Incremental models read only new raw rows through the bound parameter
``:last_batch`` (0 on the first run or a full refresh) and the framework
merges the result into the existing table.
"""
import re
from dataclasses import dataclass, field
from pathlib import Path

from .warehouse import Warehouse

MODELS_DIR = Path(__file__).resolve().parent.parent / "models"
HEADER = re.compile(r"^--\s*(\w+)\s*:\s*(.*?)\s*$")
MATERIALIZATIONS = {"view", "table", "incremental", "snapshot"}


@dataclass
class Model:
    name: str
    sql: str
    materialized: str = "view"
    unique_key: str = None
    strategy: str = "merge"
    partition_by: str = None
    depends_on: list = field(default_factory=list)
    tests: str = ""
    config: dict = field(default_factory=dict)


def parse_model(name: str, text: str) -> Model:
    config, body = {}, []
    for line in text.splitlines():
        m = HEADER.match(line)
        if m and not body:
            config[m.group(1)] = m.group(2)
        elif line.strip() or body:
            body.append(line)
    model = Model(name=name, sql="\n".join(body).strip().rstrip(";"), config=config,
                  materialized=config.get("materialized", "view"), unique_key=config.get("unique_key"),
                  strategy=config.get("strategy", "merge"), partition_by=config.get("partition_by"),
                  depends_on=[d.strip() for d in config.get("depends_on", "").split(",") if d.strip()],
                  tests=config.get("tests", ""))
    if model.materialized not in MATERIALIZATIONS:
        raise ValueError(f"{name}: unknown materialization {model.materialized!r}")
    if model.materialized in ("incremental", "snapshot") and not model.unique_key:
        raise ValueError(f"{name}: {model.materialized} models need a unique_key")
    if model.materialized == "view" and ":last_batch" in model.sql:
        raise ValueError(f"{name}: views cannot use :last_batch")
    return model


def load_models(models_dir: Path = MODELS_DIR) -> dict:
    models = {}
    for path in sorted(models_dir.glob("*.sql")):
        models[path.stem] = parse_model(path.stem, path.read_text())
    sources = {d for m in models.values() for d in m.depends_on if d.startswith("raw_")}
    unknown = {d for m in models.values() for d in m.depends_on} - models.keys() - sources
    if unknown:
        raise ValueError(f"depends_on names unknown models: {sorted(unknown)}")
    return models


def _last_batch(wh: Warehouse, model: str) -> int:
    return wh.scalar("SELECT last_batch_id FROM _model_state WHERE model = ?", (model,)) or 0


def _current_batch(wh: Warehouse) -> int:
    return wh.scalar("SELECT COALESCE(MAX(batch_id), 0) FROM _load_log")


def _save_state(conn, model: str, batch: int, run_id: str, rows: int) -> None:
    conn.execute("""INSERT INTO _model_state (model, last_batch_id, last_run_id, rows_affected)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT (model) DO UPDATE SET last_batch_id = excluded.last_batch_id,
                        last_run_id = excluded.last_run_id, rows_affected = excluded.rows_affected,
                        updated_at = datetime('now')""", (model, batch, run_id, rows))


def _create_table(conn, model: Model, params: dict) -> int:
    conn.execute(f"DROP TABLE IF EXISTS {model.name}")
    conn.execute(f"CREATE TABLE {model.name} AS {model.sql}", params)
    if model.unique_key:
        conn.execute(f"CREATE UNIQUE INDEX ux_{model.name} ON {model.name} ({model.unique_key})")
    return conn.execute(f"SELECT COUNT(*) FROM {model.name}").fetchone()[0]


def _stage_incoming(conn, model: Model, params: dict) -> list:
    """Materialize the model's new rows in a temp table; add any new columns
    to the target (on_schema_change = append_new_columns). Returns columns."""
    conn.execute("DROP TABLE IF EXISTS temp.__incoming")
    conn.execute(f"CREATE TEMP TABLE __incoming AS {model.sql}", params)
    cols = [r[1] for r in conn.execute("PRAGMA temp.table_info(__incoming)")]
    existing = {r[1] for r in conn.execute(f"PRAGMA main.table_info({model.name})")}
    for c in cols:
        if c not in existing:
            conn.execute(f"ALTER TABLE {model.name} ADD COLUMN {c}")
    return cols


def _merge(conn, model: Model, params: dict) -> int:
    cols = _stage_incoming(conn, model, params)
    keys = [k.strip() for k in model.unique_key.split(",")]
    col_list = ", ".join(cols)
    updates = ", ".join(f"{c} = excluded.{c}" for c in cols if c not in keys)
    conn.execute(f"""INSERT INTO {model.name} ({col_list}) SELECT {col_list} FROM temp.__incoming WHERE true
                     ON CONFLICT ({', '.join(keys)}) DO UPDATE SET {updates}""")
    return conn.execute("SELECT COUNT(*) FROM temp.__incoming").fetchone()[0]


def _delete_insert(conn, model: Model, params: dict) -> int:
    """Replace whole partitions: every ``partition_by`` value present in the
    new rows is deleted from the target and inserted again."""
    if not model.partition_by:
        raise ValueError(f"{model.name}: delete_insert needs partition_by")
    cols = ", ".join(_stage_incoming(conn, model, params))
    conn.execute(f"""DELETE FROM {model.name} WHERE {model.partition_by} IN
                     (SELECT DISTINCT {model.partition_by} FROM temp.__incoming)""")
    conn.execute(f"INSERT INTO {model.name} ({cols}) SELECT {cols} FROM temp.__incoming")
    return conn.execute("SELECT COUNT(*) FROM temp.__incoming").fetchone()[0]


def _snapshot(conn, model: Model, params: dict, first: bool) -> int:
    """Type 2 history: a change in any ``check_cols`` closes the current row
    (valid_to = the change's updated_at) and opens a new one. A key's first
    version is valid from ``valid_from_first`` (e.g. created_at), so
    point-in-time joins also work for facts older than the first extract."""
    key = model.unique_key
    checks = [c.strip() for c in model.config.get("check_cols", "").split(",") if c.strip()]
    if not checks:
        raise ValueError(f"{model.name}: snapshot needs check_cols")
    updated = model.config.get("updated_at", "updated_at")
    first_from = model.config.get("valid_from_first", updated)
    if first:
        conn.execute(f"DROP TABLE IF EXISTS {model.name}")
        conn.execute(f"""CREATE TABLE {model.name} AS SELECT *, {first_from} AS valid_from,
                         CAST(NULL AS TEXT) AS valid_to, 1 AS is_current FROM ({model.sql}) WHERE 0""", params)
        conn.execute(f"CREATE UNIQUE INDEX ux_{model.name} ON {model.name} ({key}, valid_from)")
    cols = _stage_incoming(conn, model, params)
    col_list = ", ".join(cols)
    changed = " OR ".join(f"i.{c} IS NOT t.{c}" for c in checks)
    conn.execute(f"""CREATE TEMP TABLE __changed AS
                     SELECT i.* FROM temp.__incoming i JOIN {model.name} t
                       ON t.{key} = i.{key} AND t.is_current = 1
                     WHERE ({changed}) AND i.{updated} > t.valid_from""")
    conn.execute(f"""UPDATE {model.name} SET is_current = 0,
                         valid_to = (SELECT c.{updated} FROM temp.__changed c WHERE c.{key} = {model.name}.{key})
                     WHERE is_current = 1 AND {key} IN (SELECT {key} FROM temp.__changed)""")
    conn.execute(f"""INSERT INTO {model.name} ({col_list}, valid_from, valid_to, is_current)
                     SELECT {col_list}, {updated}, NULL, 1 FROM temp.__changed""")
    inserted_new = conn.execute(f"""INSERT INTO {model.name} ({col_list}, valid_from, valid_to, is_current)
                     SELECT {col_list}, {first_from}, NULL, 1 FROM temp.__incoming i
                     WHERE NOT EXISTS (SELECT 1 FROM {model.name} t WHERE t.{key} = i.{key})""").rowcount
    versions = conn.execute("SELECT COUNT(*) FROM temp.__changed").fetchone()[0]
    conn.execute("DROP TABLE temp.__changed")
    return versions + inserted_new


def run_model(wh: Warehouse, model: Model, run_id: str = "manual", full_refresh: bool = False) -> dict:
    batch = _current_batch(wh)
    if model.materialized == "view":
        with wh.transaction() as conn:
            conn.execute(f"DROP VIEW IF EXISTS {model.name}")
            conn.execute(f"CREATE VIEW {model.name} AS {model.sql}")
        return {"model": model.name, "materialized": "view"}

    first = full_refresh or not wh.exists(model.name)
    params = {"last_batch": 0 if first else _last_batch(wh, model.name)}
    with wh.transaction() as conn:
        if model.materialized == "snapshot":
            rows, mode = _snapshot(conn, model, params, first), "snapshot"
        elif model.materialized == "table" or first:
            rows, mode = _create_table(conn, model, params), "full"
        elif model.strategy == "merge":
            rows, mode = _merge(conn, model, params), "merge"
        elif model.strategy == "delete_insert":
            rows, mode = _delete_insert(conn, model, params), "delete_insert"
        else:
            raise ValueError(f"{model.name}: unknown strategy {model.strategy!r}")
        _save_state(conn, model.name, batch, run_id, rows)
    return {"model": model.name, "materialized": model.materialized, "mode": mode, "rows": rows,
            "from_batch": params["last_batch"], "to_batch": batch}
