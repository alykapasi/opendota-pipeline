# airflow/dags/hero-meta_dag.py

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "opendota",
    "retries": 1,
    "retries_delay": timedelta(minutes=5),
}

def run_fetch_heroes():
    import sys
    sys.path.insert(0, "/opt/airflow/project")
    from ingestion.fetch_heroes import fetch_heroes, load_heroes
    from ingestion.utils import get_db_connection
    conn = get_db_connection()
    try:
        heroes = fetch_heroes()
        load_heroes(conn, heroes)
    finally:
        conn.close()

with DAG(
    dag_id="hero_meta_dag",
    description="Daily hero metadata refresh",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    tags=["opendota", "heroes"],
) as dag:
    
    fetch_and_load_heroes = PythonOperator(
        task_id="fetch_and_load_heroes",
        python_callable=run_fetch_heroes,
    )

    dbt_run_heroes = BashOperator(
        task_id="dbt_run_heroes",
        bash_command=(
            "cd /opt/airflow/project/dbt && "
            "dbt deps --profiles-dir . && "
            "dbt run --profiles-dir . --select stg_heroes dim_heroes"
        ),
    )

    dbt_test_heroes = BashOperator(
        task_id="dbt_test_heroes",
        bash_command=(
            "cd /opt/airflow/project/dbt && "
            "dbt test --profiles-dir . --select stg_heroes dim_heroes"
        ),
    )

    fetch_and_load_heroes >> dbt_run_heroes >> dbt_test_heroes