from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator

NOTEBOOK_PATH = "/Workspace/Users/<your-email>/taxi_pipeline"

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="taxi_pipeline_databricks",
    description="NYC taxi: bronze -> silver -> quality checks -> gold",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["databricks", "taxi"],
) as dag:

    run_pipeline = DatabricksSubmitRunOperator(
        task_id="run_taxi_pipeline",
        databricks_conn_id="databricks_default",
        json={
            "run_name": "taxi_pipeline_{{ ds }}",
            "notebook_task": {"notebook_path": NOTEBOOK_PATH},
        },
    )
