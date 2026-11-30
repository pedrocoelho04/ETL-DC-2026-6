
import sys, os
sys.path.insert(0, "/opt/airflow/etl")

from datetime import timedelta, datetime
import pendulum

START_DATE = pendulum.datetime(2026, 8, 3, tz="UTC")
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

from incremental_etl import (
    task_simulate_new_sales,
    task_load_territory,
    task_load_subcategory,
    task_load_product,
    task_load_customer,
    task_load_salesperson,
    task_load_dim_date,
    task_load_fact_sales,
    task_refresh_kpis,
    task_report_watermarks,
    task_report_kpis,
)

default_args = {
    "owner": "dc-etl",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="dag_04_incremental_demo_and_reports",
    description="Demonstracao da ETL incremental + relatorios de evidencia",
    default_args=default_args,
    schedule=None,
    start_date=START_DATE,
    catchup=False,
    tags=["etl-dc-2026-6"],
) as dag:

    simulate = PythonOperator(task_id="simulate_new_sales_in_oltp", python_callable=task_simulate_new_sales)

    reload_territory   = PythonOperator(task_id="reload_dim_territory",   python_callable=task_load_territory)
    reload_subcat      = PythonOperator(task_id="reload_dim_subcategory", python_callable=task_load_subcategory)
    reload_product     = PythonOperator(task_id="reload_dim_product",     python_callable=task_load_product)
    reload_customer    = PythonOperator(task_id="reload_dim_customer",    python_callable=task_load_customer)
    reload_salesperson = PythonOperator(task_id="reload_dim_salesperson", python_callable=task_load_salesperson)
    reload_date        = PythonOperator(task_id="reload_dim_date",        python_callable=task_load_dim_date)

    reload_fact  = PythonOperator(task_id="reload_fct_sales_order_detail", python_callable=task_load_fact_sales)
    refresh_kpis = PythonOperator(task_id="refresh_kpi_views",             python_callable=task_refresh_kpis)

    report_wm   = PythonOperator(task_id="report_watermarks", python_callable=task_report_watermarks)
    report_kpis = PythonOperator(task_id="report_kpis",       python_callable=task_report_kpis)

    simulate >> reload_territory
    simulate >> reload_subcat
    simulate >> reload_date

    reload_territory   >> reload_customer
    reload_territory   >> reload_salesperson
    reload_subcat      >> reload_product

    [reload_customer, reload_salesperson, reload_product] >> reload_fact
    reload_fact >> refresh_kpis >> report_wm
    refresh_kpis >> report_kpis