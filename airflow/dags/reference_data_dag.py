from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from spark_submit_helpers import run_spark_script

with DAG(
    dag_id="reference_data_dag",
    schedule="@daily",
    start_date=datetime(2026, 7, 1),
    catchup=False,
    max_active_runs=1,
    tags=["aviation-lakehouse", "reference-data"],
) as dag:

    bronze_reference = PythonOperator(
        task_id="bronze_reference_load",
        python_callable=run_spark_script,
        op_kwargs={"script_path": "/opt/spark_jobs/batch/bronze_reference_load.py"},
    )

    silver_reference = PythonOperator(
        task_id="silver_reference_load",
        python_callable=run_spark_script,
        op_kwargs={"script_path": "/opt/spark_jobs/batch/silver_reference_load.py"},
    )

    bronze_reference >> silver_reference
