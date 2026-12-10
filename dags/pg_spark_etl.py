from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

PYTHON = "/home/user/airflow-project/airflow_venv/bin/python"
SCRIPTS = "/home/user/airflow/scripts"
HOST = "PG_HOST=$(ip route show | awk '/default/ {print $3}')"
SF_ENV = "source /home/user/airflow/snowflake.env"

with DAG(
    dag_id="pg_spark_etl",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["spark", "postgres", "snowflake"],
) as dag:

    clean = BashOperator(
        task_id="clean_order_lines",
        bash_command=f"{HOST} {PYTHON} {SCRIPTS}/pg_clean.py",
    )

    revenue = BashOperator(
        task_id="build_category_revenue",
        bash_command=f"{HOST} {PYTHON} {SCRIPTS}/pg_revenue.py",
    )

    to_snowflake = BashOperator(
        task_id="load_to_snowflake",
        bash_command=f"{SF_ENV} && {HOST} {PYTHON} {SCRIPTS}/pg_snowflake.py",
    )

    clean >> revenue >> to_snowflake
