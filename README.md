# Taxi Pipeline on Databricks

A medallion-architecture (Bronze → Silver → Gold) data pipeline built on Databricks with PySpark and Delta Lake, orchestrated by Apache Airflow.

## Architecture

Raw taxi data → Bronze → Silver → Quality checks → Gold

## Repository Contents

- `taxi_pipeline.py` – Databricks notebook with all pipeline stages
- `taxi_pipeline_dag.py` – Airflow DAG that runs the notebook daily

## Stages

1. **Bronze** – Ingests raw data into a Delta table without transformation.
2. **Silver** – Cleans data: fixes data types, removes duplicates and invalid records.
3. **Quality checks** – Validates the Silver layer before it is promoted.
4. **Gold** – Builds aggregated tables for reporting and analysis.

## Tech Stack

- Databricks, PySpark, Delta Lake
- Apache Airflow
- Python
