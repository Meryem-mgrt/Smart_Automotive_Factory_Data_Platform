"""
DAG Phase 3 : seeds DBT -> staging -> marts -> tests
Fréquence : toutes les 30 minutes
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator

from airflow import DAG

DBT_DIR = "/opt/airflow/dbt"
DBT_ENV = {"DBT_PROFILES_DIR": DBT_DIR}

default_args = {
    "owner": "data-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "depends_on_past": False,
    "email_on_failure": False,
}

with DAG(
    dag_id="dbt_factory_pipeline",
    description="Exécute les seeds, le staging, les marts et les tests DBT de l'usine",
    schedule="*/30 * * * *",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["dbt", "phase3", "smart-factory"],
) as dag:
    seeds = BashOperator(
        task_id="dbt_seed",
        bash_command=f"cd {DBT_DIR} && dbt seed --profiles-dir {DBT_DIR} --full-refresh",
        env=DBT_ENV,
        append_env=True,
    )

    staging = BashOperator(
        task_id="dbt_run_staging",
        bash_command=f"cd {DBT_DIR} && dbt run --profiles-dir {DBT_DIR} --select staging --target dev",
        env=DBT_ENV,
        append_env=True,
    )

    marts = BashOperator(
        task_id="dbt_run_marts",
        bash_command=f"cd {DBT_DIR} && dbt run --profiles-dir {DBT_DIR} --select marts --target dev",
        env=DBT_ENV,
        append_env=True,
    )

    tests = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"cd {DBT_DIR} && dbt test --profiles-dir {DBT_DIR} "
            "--select staging marts --store-failures"
        ),
        env=DBT_ENV,
        append_env=True,
    )

    seeds >> staging >> marts >> tests
