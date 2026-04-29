import datetime
import os

import airflow
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.operators.python import PythonOperator

SQL_DATABASE = os.environ["SQL_DATABASE"]

with airflow.DAG(
    "airflow_db_connection_example",
    start_date=datetime.datetime(2025, 1, 1),
    schedule=None,
    catchup=False) as dag:

    query_task = SQLExecuteQueryOperator(
        task_id="run_airflow_db_query",
        dag=dag,
        conn_id="airflow_db",
        database=SQL_DATABASE,
        sql="SELECT * FROM dag LIMIT 10;",
    )

    def print_result(**context):
        ti = context['task_instance']
        result = ti.xcom_pull(task_ids='run_airflow_db_query')
        print(f"SQL_DATABASE: {SQL_DATABASE}")
        print(f"Query Result: {result}")

    print_task = PythonOperator(
        task_id="print_airflow_db_query_result",
        python_callable=print_result,
        dag=dag,
    )

    query_task >> print_task