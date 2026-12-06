"""
DAG Phase 3 : staging -> marts -> tests DBT
Fréquence : toutes les 30 minutes
Les seeds (référentiels) sont chargés par le DAG séparé `dbt_seed_refs`.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator

from airflow import DAG

DBT_DIR = "/opt/airflow/dbt"  # projet DBT monté depuis ./dbt (voir docker-compose.yml)
DBT_ENV = {
    "DBT_PROFILES_DIR": DBT_DIR,  # profiles.yml se trouve dans le projet
    "DBT_TARGET_PATH": "/tmp/dbt_target",  # fichiers compilés hors du volume monté (évite les erreurs de droits)
    "DBT_LOG_PATH": "/tmp/dbt_logs",  # journaux DBT hors du volume monté
}

default_args = {
    "owner": "data-team",
    "retries": 2,  # 2 nouvelles tentatives en cas d'échec
    "retry_delay": timedelta(minutes=3),  # attente entre deux tentatives
    "depends_on_past": False,
    "email_on_failure": False,
}

with DAG(
    dag_id="dbt_factory_pipeline",
    description="Exécute le staging, les marts et les tests DBT de l'usine",
    schedule="*/30 * * * *",  # toutes les 30 minutes
    start_date=datetime(2026, 11, 1),
    catchup=False,  # ne rattrape pas les exécutions manquées
    max_active_runs=1,  # une seule exécution à la fois (évite les verrous PostgreSQL)
    default_args=default_args,
    tags=["dbt", "phase3", "smart-factory"],
) as dag:
    # 1) Staging : nettoie et type les données brutes (modèles incrémentaux)
    staging = BashOperator(
        task_id="dbt_run_staging",
        bash_command=f"cd {DBT_DIR} && dbt run --profiles-dir {DBT_DIR} --select staging --target dev",
        env=DBT_ENV,
        append_env=True,  # garde les variables POSTGRES_* du conteneur
    )

    # 2) Marts : dimensions, faits et KPI (TRS, MTBF/MTTR, Pareto)
    marts = BashOperator(
        task_id="dbt_run_marts",
        bash_command=f"cd {DBT_DIR} && dbt run --profiles-dir {DBT_DIR} --select marts --target dev",
        env=DBT_ENV,
        append_env=True,
    )

    # 3) Tests : qualité des données (unicité, clés étrangères, plages de valeurs)
    tests = BashOperator(
        task_id="dbt_test",
        bash_command=(
            f"cd {DBT_DIR} && dbt test --profiles-dir {DBT_DIR} "
            "--select staging marts --store-failures --target dev"
        ),
        env=DBT_ENV,
        append_env=True,
    )

    staging >> marts >> tests