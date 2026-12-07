"""
DAG Phase 4 : synchronise les 27 machines de l'usine vers Odoo (app Maintenance).
Source : ref.machines (entrepôt) -> maintenance.equipment (Odoo) + odoo_sync.equipment_map.
Idempotent : la clé de rapprochement est le numéro de série Odoo (= machine_id).
"""

from __future__ import annotations

import logging  # journaux visibles dans les logs de la tâche Airflow
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

log = logging.getLogger(__name__)  # logger du module

default_args = {
    "owner": "data-team",
    "retries": 2,  # 2 nouvelles tentatives en cas d'échec (Odoo temporairement indisponible)
    "retry_delay": timedelta(minutes=2),  # attente entre deux tentatives
}


@dag(
    dag_id="odoo_sync_equipment",
    description="Crée ou met à jour les machines de l'usine comme équipements Odoo",
    schedule="@daily",  # les machines changent rarement : une fois par jour suffit (déclenchement manuel possible)
    start_date=datetime(2026, 11, 1),
    catchup=False,  # ne rattrape pas les exécutions manquées
    max_active_runs=1,  # une seule exécution à la fois
    default_args=default_args,
    tags=["odoo", "phase4", "smart-factory"],
)
def odoo_sync_equipment():
    @task
    def sync_equipment() -> dict:
        from odoo_client import (
            OdooClient,  # importé ici : le dossier plugins est dans le chemin d'import d'Airflow
        )

        hook = PostgresHook(postgres_conn_id="factory_db")  # connexion définie dans docker-compose.yml
        machines = hook.get_records(
            "SELECT machine_id, line_id, machine_type, name FROM ref.machines ORDER BY machine_id"
        )
        if not machines:  # les référentiels ne sont pas chargés
            raise ValueError("ref.machines est vide : lance d'abord le DAG dbt_seed_refs")

        client = OdooClient()  # connexion à Odoo (variables ODOO_* du conteneur)
        ids = [m[0] for m in machines]  # liste des machine_id
        # Une seule requête pour retrouver les équipements déjà créés (clé = numéro de série)
        existing = {
            row["serial_no"]: row
            for row in client.search_read(
                "maintenance.equipment", [("serial_no", "in", ids)], ["serial_no", "name"]
            )
        }

        created = updated = 0  # compteurs pour le résumé
        for machine_id, line_id, machine_type, name in machines:
            wanted_name = f"{machine_id} - {name}"  # nom affiché dans Odoo
            note = f"Ligne {line_id} - type {machine_type}"  # information complémentaire
            if machine_id in existing:  # déjà dans Odoo : on met à jour seulement si le nom a changé
                odoo_id = existing[machine_id]["id"]
                if existing[machine_id]["name"] != wanted_name:
                    client.write("maintenance.equipment", [odoo_id], {"name": wanted_name, "note": note})
                    updated += 1
            else:  # absent d'Odoo : on le crée
                odoo_id = client.create(
                    "maintenance.equipment",
                    {"name": wanted_name, "serial_no": machine_id, "note": note},
                )
                created += 1
            # Garde la correspondance machine <-> équipement Odoo dans l'entrepôt (upsert)
            hook.run(
                """
                INSERT INTO odoo_sync.equipment_map (machine_id, odoo_equipment_id, synced_at)
                VALUES (%s, %s, now())
                ON CONFLICT (machine_id)
                DO UPDATE SET odoo_equipment_id = EXCLUDED.odoo_equipment_id, synced_at = now()
                """,
                parameters=(machine_id, odoo_id),
            )

        summary = {"machines": len(machines), "created": created, "updated": updated}
        log.info("Synchronisation équipements Odoo : %s", summary)  # visible dans les logs de la tâche
        return summary

    sync_equipment()  # déclare la tâche dans le DAG


odoo_sync_equipment()  # instancie le DAG pour qu'Airflow le détecte