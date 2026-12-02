"""
Airflow DAG: taxi_pipeline_databricks

Databricks-ல இருக்கற taxi_pipeline notebook-ஐ தினமும் ஓட்டுது.
(Bronze -> Silver -> Quality checks -> Gold எல்லாம் அந்த notebook-குள்ளயே இருக்கு)

Setup:
  1. pip install apache-airflow-providers-databricks
  2. Airflow UI -> Admin -> Connections -> "databricks_default" உருவாக்குங்க
     (Host = Databricks workspace URL, Password = Personal Access Token)
  3. NOTEBOOK_PATH-ஐ உங்க workspace path-க்கு மாத்துங்க
"""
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
            # Serverless இல்லன்னா இங்க cluster config சேர்க்கணும்:
            # "existing_cluster_id": "<cluster-id>",
        },
    )
