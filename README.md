# Taxi Pipeline on Databricks

A medallion-architecture (Bronze → Silver → Gold) data pipeline built on Databricks with PySpark and Delta Lake, orchestrated by Apache Airflow.

## Architecture

```
Raw taxi data
     │
     ▼
 Bronze   – raw ingestion, stored as-is in Delta
     │
     ▼
 Silver   – cleaned, typed, deduplicated
     │
     ▼
 Quality checks – row counts, nulls, value ranges
     │
     ▼
 Gold     – aggregated, analytics-ready tables
```

## Repository Contents

| File | Description |
|------|-------------|
| `taxi_pipeline.py` | Databricks notebook (exported as `.py`) with all pipeline stages |
| `taxi_pipeline_dag.py` | Airflow DAG that runs the notebook daily |

## Stages

1. **Bronze** – Ingests raw data into a Delta table without transformation.
2. **Silver** – Cleans data: fixes data types, removes duplicates and invalid records.
3. **Quality checks** – Validates the Silver layer before it is promoted.
4. **Gold** – Builds aggregated tables for reporting and analysis.

## How to Run

### On Databricks
1. In your workspace, go to **Import** and upload `taxi_pipeline.py`.
2. Attach the notebook to a cluster (or serverless compute).
3. Run all cells.

### With Airflow
1. Install the provider: `pip install apache-airflow-providers-databricks`
2. Create an Airflow connection named `databricks_default` (workspace URL + personal access token).
3. Update `NOTEBOOK_PATH` in `taxi_pipeline_dag.py`.
4. Copy the DAG into your Airflow `dags/` folder and enable it.

## Tech Stack

- Databricks, PySpark, Delta Lake
- Apache Airflow
- Python

## Author

rajurajrm98-cmd
