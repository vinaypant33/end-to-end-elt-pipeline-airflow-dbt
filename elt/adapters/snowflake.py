"""Snowflake adapter (UNTESTED - see package docstring).

Maps the local pieces onto Snowflake:

* raw loads: ``PUT`` a CSV of the extracted rows to the table stage and
  ``COPY INTO raw_<table>``; idempotency via MERGE on (key, updated_at)
  instead of SQLite's INSERT OR IGNORE;
* incremental merge models: ``MERGE INTO target USING (<model sql>) ...``;
* delete_insert models: ``DELETE ... WHERE partition IN (...)`` + ``INSERT``
  inside one transaction;
* ``:last_batch`` binds the same way (``%(last_batch)s`` with pyformat).

    pip install snowflake-connector-python
"""
import os


class SnowflakeWarehouse:
    def __init__(self, database: str = None, schema: str = "ANALYTICS", warehouse: str = "TRANSFORM_WH"):
        import snowflake.connector

        self.conn = snowflake.connector.connect(
            account=os.environ["SNOWFLAKE_ACCOUNT"],
            user=os.environ["SNOWFLAKE_USER"],
            authenticator=os.environ.get("SNOWFLAKE_AUTHENTICATOR", "externalbrowser"),
            database=database or os.environ.get("SNOWFLAKE_DATABASE", "ELT"),
            schema=schema,
            warehouse=warehouse,
        )

    def query(self, sql: str, params=None) -> list:
        cur = self.conn.cursor()
        cur.execute(sql.replace(":last_batch", "%(last_batch)s"), params or {})
        cols = [c[0].lower() for c in cur.description or []]
        return [dict(zip(cols, row)) for row in cur.fetchall()]

    def merge_model(self, name: str, sql: str, unique_key: str, columns: list, last_batch: int) -> None:
        updates = ", ".join(f"t.{c} = s.{c}" for c in columns if c != unique_key)
        cols = ", ".join(columns)
        values = ", ".join(f"s.{c}" for c in columns)
        self.query(f"""MERGE INTO {name} t USING ({sql}) s ON t.{unique_key} = s.{unique_key}
                       WHEN MATCHED THEN UPDATE SET {updates}
                       WHEN NOT MATCHED THEN INSERT ({cols}) VALUES ({values})""", {"last_batch": last_batch})

    def load_raw(self, table: str, csv_path: str, key: str) -> None:
        self.query(f"PUT file://{csv_path} @%raw_{table} OVERWRITE = TRUE")
        self.query(f"CREATE TEMPORARY TABLE incoming LIKE raw_{table}")
        self.query(f"COPY INTO incoming FROM @%raw_{table} FILE_FORMAT = (TYPE = CSV SKIP_HEADER = 1)")
        self.query(f"""MERGE INTO raw_{table} t USING incoming s
                       ON t.{key} = s.{key} AND t.updated_at = s.updated_at
                       WHEN NOT MATCHED THEN INSERT SELECT s.*""")
