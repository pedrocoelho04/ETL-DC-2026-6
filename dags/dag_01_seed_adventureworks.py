import sys, os
sys.path.insert(0, "/opt/airflow/etl")

from datetime import timedelta, datetime
import pendulum

START_DATE = pendulum.datetime(2026, 8, 3, tz="UTC")
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

from incremental_etl import task_seed_oltp

default_args = {
    "owner": "dc-etl",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="dag_01_seed_adventureworks",
    description="Origem OLTP simulada (AdventureWorks): schema + dados",
    default_args=default_args,
    schedule=None,
    start_date=START_DATE,
    catchup=False,
    tags=["etl-dc-2026-6"],
) as dag:

    seed = PythonOperator(
        task_id="seed_oltp_adventureworks",
        python_callable=task_seed_oltp,
        op_kwargs={},
    )