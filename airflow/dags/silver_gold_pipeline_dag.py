from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from spark_submit_helpers import run_spark_script

with DAG(
    dag_id="silver_gold_pipeline_dag",
    schedule=timedelta(minutes=30),
    start_date=datetime(2026, 7, 1),
    catchup=False,
    max_active_runs=1,
    tags=["aviation-lakehouse", "silver", "gold"],
) as dag:

    silver_flights = PythonOperator(
        task_id="silver_flights_clean",
        python_callable=run_spark_script,
        op_kwargs={"script_path": "/opt/spark_jobs/batch/silver_flights_clean.py"},
    )

    silver_events = PythonOperator(
        task_id="silver_flight_events",
        python_callable=run_spark_script,
        op_kwargs={"script_path": "/opt/spark_jobs/batch/silver_flight_events.py"},
    )

    gold = PythonOperator(
        task_id="gold_aggregates",
        python_callable=run_spark_script,
        op_kwargs={"script_path": "/opt/spark_jobs/batch/gold_aggregates.py"},
    )

    current_positions = PythonOperator(
        task_id="gold_current_positions",
        python_callable=run_spark_script,
        op_kwargs={"script_path": "/opt/spark_jobs/batch/gold_current_positions.py"},
    )

    maintenance = PythonOperator(
        task_id="maintenance",
        python_callable=run_spark_script,
        op_kwargs={"script_path": "/opt/spark_jobs/batch/maintenance.py"},
    )

    silver_flights >> silver_events >> gold >> current_positions >> maintenance
