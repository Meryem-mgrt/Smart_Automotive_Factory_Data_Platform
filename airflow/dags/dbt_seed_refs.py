"""
DAG Phase 3 : chargement des référentiels (seeds DBT -> schéma ref).
Lancé automatiquement une seule fois (@once), puis à la demande depuis l'interface Airflow
quand un CSV de dbt/seeds change. Évite de recréer les tables ref toutes les 30 minutes.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.operators.bash import BashOperator

from airflow import DAG

DBT_DIR = "/opt/airflow/dbt"  # projet DBT monté depuis ./dbt
DBT_ENV = {
    "DBT_PROFILES_DIR": DBT_DIR,  # profiles.yml se trouve dans le projet
    "DBT_TARGET_PATH": "/tmp/dbt_target",  # fichiers compilés hors du volume monté
    "DBT_LOG_PATH": "/tmp/dbt_logs",  # journaux DBT hors du volume monté
}

with DAG(
    dag_id="dbt_seed_refs",
    description="Charge les référentiels (seeds DBT) dans le schéma ref",
    schedule="@once",  # une exécution au premier démarrage, ensuite déclenchement manuel
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-team", "retries": 2, "retry_delay": timedelta(minutes=3)},
    tags=["dbt", "phase3", "smart-factory"],
) as dag:
    BashOperator(
        task_id="dbt_seed",
        # --full-refresh : recrée les tables ref à partir des CSV
        bash_command=f"cd {DBT_DIR} && dbt seed --profiles-dir {DBT_DIR} --full-refresh --target dev",
        env=DBT_ENV,
        append_env=True,
    )