import re
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from spark_submit_helpers import run_spark_script

VARIABLE_KEY = "bronze_flight_positions_last_count"


def check_streaming_health(**context):
    log = run_spark_script("/opt/spark_jobs/batch/count_bronze_positions.py")
    match = re.search(r"ROW_COUNT:(\d+)", log)
    if not match:
        raise RuntimeError("Nao foi possivel extrair a contagem de linhas do log.")

    current_count = int(match.group(1))
    last_count = int(Variable.get(VARIABLE_KEY, default_var=-1))

    Variable.set(VARIABLE_KEY, current_count)

    if last_count == -1:
        print(f"Primeira checagem, contagem atual: {current_count}")
        return

    if current_count <= last_count:
        raise RuntimeError(
            f"bronze.flight_positions nao cresceu desde a ultima checagem "
            f"({last_count} -> {current_count}). Streaming pode estar parado."
        )

    print(f"OK: {last_count} -> {current_count}")


with DAG(
    dag_id="streaming_health_sensor_dag",
    schedule=timedelta(minutes=10),
    start_date=datetime(2026, 7, 1),
    catchup=False,
    max_active_runs=1,
    tags=["aviation-lakehouse", "monitoring"],
) as dag:

    check_health = PythonOperator(
        task_id="check_streaming_health",
        python_callable=check_streaming_health,
    )
