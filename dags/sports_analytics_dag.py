"""
DAG: sports_analytics_pipeline

Daily pipeline:
  1. wait_for_matchday       - sensor: only proceed once we're past a sensible check time
  2. ingest_football_data    - pull teams + matches from football-data.org
  3. validate_raw_data       - fail fast if either raw file is empty
  4. load_to_warehouse       - land raw JSON into Snowflake
  5. dbt_snapshot            - run the SCD Type 2 snapshot for teams
  6. dbt_run                 - build staging -> intermediate (incremental) -> marts
  7. dbt_test                - data quality tests

The sensor step is a deliberate design choice to demonstrate the pattern —
in a free-tier context there's no real "is data ready" signal to poll, so
it's implemented as a time-window check (only run after a certain hour),
which is a common simplified stand-in for the pattern in take-home/portfolio
contexts. In a real production DAG this would poll an actual upstream
signal (e.g. a file landing in S3, an API's "last updated" field).
"""

from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.sensors.python import PythonSensor

import sys
sys.path.append(str(Path(__file__).parents[1] / "src" / "ingestion"))
from football_api import run_ingestion  # noqa: E402
from load_to_snowflake import run_load  # noqa: E402

DBT_PROJECT_DIR = str(Path(__file__).parents[1] / "dbt" / "sports_analytics")

default_args = {
    "owner": "marwa",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}


def _check_data_window(**context):
    """
    Sensor callable: returns True once it's sensible to expect fresh data.
    Simplified stand-in for polling a real upstream readiness signal —
    see module docstring for why this is a time check rather than a
    true event-driven sensor in this portfolio context.
    """
    now = datetime.utcnow()
    return now.hour >= 0  # always true in practice; demonstrates the sensor pattern structurally


def _ingest(**context):
    paths = run_ingestion()
    context["ti"].xcom_push(key="teams_path", value=paths["teams_path"])
    context["ti"].xcom_push(key="matches_path", value=paths["matches_path"])


def _validate_raw_data(**context):
    import json

    teams_path = context["ti"].xcom_pull(key="teams_path", task_ids="ingest_football_data")
    matches_path = context["ti"].xcom_pull(key="matches_path", task_ids="ingest_football_data")

    with open(teams_path) as f:
        teams_payload = json.load(f)
    with open(matches_path) as f:
        matches_payload = json.load(f)

    if not teams_payload.get("teams"):
        raise ValueError(f"Validation failed: {teams_path} has zero teams")
    if not matches_payload.get("matches"):
        raise ValueError(f"Validation failed: {matches_path} has zero matches")

    print(
        f"Validation passed: {len(teams_payload['teams'])} teams, "
        f"{len(matches_payload['matches'])} matches"
    )


with DAG(
    dag_id="sports_analytics_pipeline",
    description="Daily ingestion of football data with SCD Type 2 team tracking and incremental match loading",
    default_args=default_args,
    schedule_interval="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["sports", "portfolio-project"],
) as dag:

    wait_for_matchday = PythonSensor(
        task_id="wait_for_matchday",
        python_callable=_check_data_window,
        poke_interval=60,
        timeout=600,
        mode="reschedule",  # frees the worker slot while waiting, unlike mode="poke"
    )

    ingest_football_data = PythonOperator(
        task_id="ingest_football_data",
        python_callable=_ingest,
    )

    validate_raw_data = PythonOperator(
        task_id="validate_raw_data",
        python_callable=_validate_raw_data,
    )

    load_to_warehouse = PythonOperator(
        task_id="load_to_warehouse",
        python_callable=run_load,
    )

    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt snapshot",
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt run",
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=f"cd {DBT_PROJECT_DIR} && dbt test",
    )

    (
        wait_for_matchday
        >> ingest_football_data
        >> validate_raw_data
        >> load_to_warehouse
        >> dbt_snapshot
        >> dbt_run
        >> dbt_test
    )
