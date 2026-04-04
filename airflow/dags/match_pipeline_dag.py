# airflow/dags/match_pipeline_dag.py

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

default_args = {
    "owner": "opendota",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
}

def run_fetch_matches():
    import sys
    sys.path.insert(0, "/opt/airflow/project")
    from ingestion.fetch_matches import fetch_public_matches, load_matches
    from ingestion.utils import get_db_connection, get_watermark, update_watermark
    import logging

    logger = logging.getLogger(__name__)
    conn = get_db_connection()
    try:
        watermark = get_watermark(conn)
        logger.info(f"Current watermark: {watermark}")

        matches = fetch_public_matches(
            less_than_match_id=watermark if watermark > 0 else None
        )

        if not matches:
            logger.info(f"No new matches to load")
            return
        
        load_matches(conn, matches)
        new_watermark = min(m["match_id"] for m in matches)
        update_watermark(conn, new_watermark)
        logger.info(f"Watermark updated: {watermark} -> {new_watermark}")
    finally:
        conn.close()

with DAG(
    dag_id="match_pipeline_dag",
    description="Hourly match ingestion pipeline",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    tags=["opendota", "matches"],
) as dag:
    
    fetch_and_load_matches = PythonOperator(
        task_id="fetch_and_load_matches",
        python_callable=run_fetch_matches,
    )

    dbt_run_matches = BashOperator(
        task_id="dbt_run_matches",
        bash_command=(
            "cd /opt/airflow/project/dbt && "
            "dbt run --profiles-dir . --select stg_matches stg_match_heroes "
            "fct_matches fct_match_heroes"
        ),
    )

    dbt_test_matches = BashOperator(
        task_id="dbt_test_matches",
        bash_command=(
            "cd /opt/airflow/project/dbt && "
            "dbt test --profiles-dir . --select fct_matches fct_match_heroes"
        ),
    )

    fetch_and_load_matches >> dbt_run_matches >> dbt_test_matches