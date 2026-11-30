import sys, os
sys.path.insert(0, "/opt/airflow/etl")

from datetime import timedelta, datetime
import pendulum

START_DATE = pendulum.datetime(2026, 8, 3, tz="UTC")
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

from incremental_etl import (
    task_create_dw_schema,
    task_load_territory,
    task_load_subcategory,
    task_load_product,
    task_load_customer,
    task_load_salesperson,
    task_load_dim_date,
)

default_args = {
    "owner": "dc-etl",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}

with DAG(
    dag_id="dag_02_dw_schema_and_dimensions",
    description="Cria o star schema e carrega as dimensoes (incremental)",
    default_args=default_args,
    schedule=None,
    start_date=START_DATE,
    catchup=False,
    tags=["etl-dc-2026-6"],
) as dag:

    create_schema = PythonOperator(task_id="create_dw_schema", python_callable=task_create_dw_schema)

    load_territory   = PythonOperator(task_id="load_dim_territory",   python_callable=task_load_territory)
    load_subcat      = PythonOperator(task_id="load_dim_subcategory", python_callable=task_load_subcategory)
    load_product     = PythonOperator(task_id="load_dim_product",     python_callable=task_load_product)
    load_customer    = PythonOperator(task_id="load_dim_customer",    python_callable=task_load_customer)
    load_salesperson = PythonOperator(task_id="load_dim_salesperson", python_callable=task_load_salesperson)
    load_date        = PythonOperator(task_id="load_dim_date",        python_callable=task_load_dim_date)

    create_schema >> load_territory
    create_schema >> load_subcat
    create_schema >> load_date

    load_territory   >> load_customer
    load_territory   >> load_salesperson
    load_subcat      >> load_product
