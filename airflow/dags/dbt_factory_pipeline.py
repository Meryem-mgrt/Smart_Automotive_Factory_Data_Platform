"""
DAG Phase 3 : seeds DBT → staging → marts
Fréquence : toutes les 30 minutes (heure locale usine)
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

DBT_DIR = "/opt/airflow/dbt"
DBT_ENV = {
    "POSTGRES_HOST": "postgres",
    "POSTGRES_PORT": "5432",
    "POSTGRES_USER": "{{ conn.factory_db.login }}",
    "POSTGRES_PASSWORD": "{{ conn.factory_db.password }}",
    "POSTGRES_DB": "factory_dw",
    "DBT_PROFILES_DIR": DBT_DIR,
}

default_args = {
    "owner": "data-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "depends_on_past": False,
    "email_on_failure": False,
}

with DAG(
    dag_id="dbt_factory_pipeline",
    description="Exécute les seeds, le staging et les marts DBT de l'usine",
    schedule="*/30 * * * *",
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["dbt", "phase3", "smart-factory"],
) as dag:

    deps = BashOperator(
        task_id="dbt_deps",
        bash_command=f"cd {DBT_DIR} && dbt deps --profiles-dir {DBT_DIR}",
        env=DBT_ENV,
    )

    seeds = BashOperator(
        task_id="dbt_seed",
        bash_command=f"cd {DBT_DIR} && dbt seed --profiles-dir {DBT_DIR} --full-refresh",
        env=DBT_ENV,
    )

    staging = BashOperator(
        task_id="dbt_run_staging",
        bash_command=(
            f"cd {DBT_DIR} && dbt run --profiles-dir {DBT_DIR} "
            "--select staging --target dev"
        ),
        env=DBT_ENV,
    )

    marts = BashOperator(
        task_id="dbt_run_marts",
        bash_command=(
            f"cd {DBT_DIR} && dbt run --profiles-dir {DBT_DIR} "
            "--select marts --target dev"
        ),
        env=DBT_ENV,
    )

    tests = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"cd {DBT_DIR} && dbt test --profiles-dir {DBT_DIR} "
            "--select staging marts --store-failures"
        ),
        env=DBT_ENV,
    )

    deps >> seeds >> staging >> marts >> tests
