"""BigQuery adapter (UNTESTED - see package docstring).

* raw loads: ``load_table_from_json`` into a staging table, then a MERGE on
  (key, updated_at) into ``raw_<table>`` (BigQuery has no INSERT OR IGNORE);
* ``:last_batch`` becomes the named query parameter ``@last_batch``;
* delete_insert models map well onto partitioned tables: replace the touched
  ``order_date`` partitions.

    pip install google-cloud-bigquery
"""


class BigQueryWarehouse:
    def __init__(self, project: str, dataset: str = "analytics"):
        from google.cloud import bigquery

        self.bq = bigquery
        self.client = bigquery.Client(project=project)
        self.dataset = f"{project}.{dataset}"

    def query(self, sql: str, params: dict = None) -> list:
        config = self.bq.QueryJobConfig(query_parameters=[
            self.bq.ScalarQueryParameter(k, "INT64", v) for k, v in (params or {}).items()])
        job = self.client.query(sql.replace(":last_batch", "@last_batch"), job_config=config)
        return [dict(row) for row in job.result()]

    def load_raw(self, table: str, rows: list, key: str) -> None:
        staging = f"{self.dataset}._staging_{table}"
        self.client.load_table_from_json(rows, staging, job_config=self.bq.LoadJobConfig(
            write_disposition="WRITE_TRUNCATE", autodetect=True)).result()
        self.query(f"""MERGE `{self.dataset}.raw_{table}` t USING `{staging}` s
                       ON t.{key} = s.{key} AND t.updated_at = s.updated_at
                       WHEN NOT MATCHED THEN INSERT ROW""")

    def replace_partitions(self, name: str, sql: str, partition_by: str, last_batch: int) -> None:
        self.query(f"""BEGIN TRANSACTION;
                       CREATE TEMP TABLE incoming AS {sql};
                       DELETE FROM `{self.dataset}.{name}` WHERE {partition_by} IN
                           (SELECT DISTINCT {partition_by} FROM incoming);
                       INSERT INTO `{self.dataset}.{name}` SELECT * FROM incoming;
                       COMMIT TRANSACTION;""", {"last_batch": last_batch})
