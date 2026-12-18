from datetime import datetime, timedelta

try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
except ImportError:
    DAG = None
    PythonOperator = None

import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from src.pipeline import extract_day, load_gold, setup_logging, transform_day


def run_extract(ds, **context):
    setup_logging()
    return extract_day(ds, 2026201163, "http://localhost:8000", 5, 1.0)


def run_transform(ds, **context):
    setup_logging()
    return transform_day(ds).to_dict("records")


def run_load(ds, **context):
    setup_logging()
    return load_gold(ds)


if DAG is not None:
    default_args = {
        "owner": "M2026201163",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    }
    with DAG(
        dag_id="week4_M2026201163",
        default_args=default_args,
        description="Idempotent unreliable API pipeline",
        schedule="@daily",
        start_date=datetime(2026, 11, 1),
        end_date=datetime(2026, 11, 7),
        catchup=True,
        tags=["week4", "M2026201163"],
    ) as dag:
        extract = PythonOperator(
            task_id="extract", python_callable=run_extract,
        )
        transform = PythonOperator(
            task_id="transform", python_callable=run_transform,
        )
        load = PythonOperator(
            task_id="load", python_callable=run_load,
        )
        extract >> transform >> load
