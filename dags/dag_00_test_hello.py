from datetime import datetime
from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator

def hello():
    print("hello airflow", flush=True)

with DAG(
    dag_id="dag_00_test_hello",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
):
    PythonOperator(task_id="say_hello", python_callable=hello)