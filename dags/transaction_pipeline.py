"""Daily transaction pipeline: batch load, stream consume, dbt build."""

from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

PROJECT = "/opt/airflow/project"
ENV = {
    "DB_HOST": "postgres",
    "KAFKA_BOOTSTRAP": "redpanda:9092",
    "DBT_HOST": "postgres",
}

with DAG(
    dag_id="transaction_pipeline",
    description="Load bronze, consume Kafka stream, build dbt models",
    schedule="@daily",
    start_date=datetime(2026, 12, 28),
    catchup=False,
    tags=["transactions", "dbt", "kafka"],
) as dag:

    load_bronze = BashOperator(
        task_id="load_bronze",
        bash_command=f"cd {PROJECT} && python src/load_bronze.py",
        env=ENV,
    )

    consume_stream = BashOperator(
        task_id="consume_stream",
        bash_command=f"cd {PROJECT} && python src/consume_transactions.py",
        env=ENV,
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"cd {PROJECT} && /home/airflow/.local/bin/dbt build --profiles-dir . --log-path /tmp/dbt-logs --target-path /tmp/dbt-target",
        env=ENV,
    )

    load_bronze >> consume_stream >> dbt_build