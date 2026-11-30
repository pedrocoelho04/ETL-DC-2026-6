
import sys, os
sys.path.insert(0, "/opt/airflow/etl")

from datetime import timedelta, datetime
import pendulum

START_DATE = pendulum.datetime(2026, 8, 3, tz="UTC")
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

from incremental_etl import task_load_fact_sales, task_refresh_kpis

default_args = {
    "owner": "dc-etl",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}

with DAG(
    dag_id="dag_03_dw_fact_and_kpis",
    description="Carga incremental do fato + atualizacao dos KPIs (views)",
    default_args=default_args,
    schedule=None,
    start_date=START_DATE,
    catchup=False,
    tags=["etl-dc-2026-6"],
) as dag:

    load_fact = PythonOperator(task_id="load_fct_sales_order_detail", python_callable=task_load_fact_sales)
    kpis      = PythonOperator(task_id="refresh_kpi_views",          python_callable=task_refresh_kpis)

    load_fact >> kpis