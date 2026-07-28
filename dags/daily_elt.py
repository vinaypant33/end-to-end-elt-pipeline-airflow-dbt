"""DAG file, in the place an Airflow deployment would look for it.

The local scheduler (``python -m elt``) builds the same DAG through
``elt.pipeline.build_dag``; paths come from the environment like an Airflow
connection would.
"""
import datetime as dt
import os

from elt.pipeline import build_dag

dag = build_dag(
    source_path=os.environ.get("ELT_SOURCE_DB", "warehouse/source.db"),
    warehouse_path=os.environ.get("ELT_WAREHOUSE_DB", "warehouse/warehouse.db"),
    start_date=dt.date.fromisoformat(os.environ.get("ELT_START_DATE", "2026-01-01")),
    alerts_path=os.environ.get("ELT_ALERTS_LOG", "warehouse/alerts.log"),
)
