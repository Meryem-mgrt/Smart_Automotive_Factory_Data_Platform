"""
DAG Phase 4 : pannes de l'entrepôt -> demandes de maintenance Odoo, puis retour du statut.
  1) enqueue_faults  : marts.fct_stops (pannes S01/S02)  -> odoo_sync.maintenance_requests (PENDING)
  2) push_requests   : PENDING / FAILED                  -> maintenance.request dans Odoo (PUSHED)
  3) refresh_status  : étape Odoo des demandes envoyées  -> odoo_stage, et DONE quand elles sont réparées
Idempotent à chaque niveau : clé source_key unique, et recherche dans Odoo avant toute création.
"""

from __future__ import annotations

import logging  # journaux visibles dans les logs de la tâche Airflow
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

log = logging.getLogger(__name__)  # logger du module

MIN_DURATION_S = 900  # une panne doit durer au moins 15 min pour créer une demande (baisse à 60 pour tester)
MAX_NEW_PER_RUN = 50  # nombre maximum de nouvelles demandes par passage (évite d'inonder Odoo)

default_args = {
    "owner": "data-team",
    "retries": 2,  # 2 nouvelles tentatives en cas d'échec
    "retry_delay": timedelta(minutes=2),  # attente entre deux tentatives
}


@dag(
    dag_id="odoo_push_maintenance",
    description="Crée les demandes de maintenance Odoo à partir des pannes, puis relit leur statut",
    schedule="*/10 * * * *",  # toutes les 10 minutes
    start_date=datetime(2026, 11, 1),
    catchup=False,  # ne rattrape pas les exécutions manquées
    max_active_runs=1,  # une seule exécution à la fois
    default_args=default_args,
    tags=["odoo", "phase4", "smart-factory"],
)
def odoo_push_maintenance():

    @task
    def enqueue_faults() -> dict:
        hook = PostgresHook(postgres_conn_id="factory_db")  # connexion définie dans docker-compose.yml
        # Priorité Odoo selon la durée : 3 (haute) >= 30 min, 2 (normale) >= 15 min, sinon 1 (basse)
        # Le texte de la description est construit avec || : aucun "%" dans le SQL (psycopg2 les prendrait pour des paramètres)
        sql = """
            INSERT INTO odoo_sync.maintenance_requests
                (source_key, machine_id, line_id, request_type, source, title, description, priority)
            SELECT
                'stop:' || s.stop_id,
                s.machine_id,
                s.line_id,
                'corrective',
                'FAULT',
                'Panne ' || s.machine_id || ' - ' || coalesce(sc.description, s.stop_code),
                'Début : ' || to_char(s.stop_start AT TIME ZONE 'Europe/Paris', 'YYYY-MM-DD HH24:MI')
                    || ' | Durée : ' || round(s.duration_s / 60.0)::int
                    || ' min | Code : ' || s.stop_code
                    || ' | Poste : ' || coalesce(s.shift_id, '?'),
                CASE WHEN s.duration_s >= 1800 THEN 3 WHEN s.duration_s >= 900 THEN 2 ELSE 1 END
            FROM marts.fct_stops s
            LEFT JOIN ref.stop_codes sc ON sc.stop_code = s.stop_code
            WHERE s.machine_state = 'FAULT'
              AND s.stop_code IN ('S01', 'S02')
              AND s.duration_s >= %s
            ORDER BY s.stop_start
            LIMIT %s
            ON CONFLICT (source_key) DO NOTHING
            RETURNING request_id
        """
        with hook.get_conn() as conn:  # le "with" valide (commit) la transaction en sortant
            with conn.cursor() as cur:
                cur.execute(sql, (MIN_DURATION_S, MAX_NEW_PER_RUN))  # les 2 seuls paramètres : durée minimale et limite
                rows = cur.fetchall()  # RETURNING ne renvoie que les lignes réellement insérées
        summary = {"new_requests": len(rows)}
        log.info("Pannes mises en file : %s", summary)
        return summary

    @task
    def push_requests() -> dict:
        from odoo_client import (  # dossier plugins dans le chemin d'import d'Airflow
            OdooClient,
            OdooError,
        )

        hook = PostgresHook(postgres_conn_id="factory_db")
        client = OdooClient()

        # Correspondance machine -> équipement Odoo (remplie par le DAG odoo_sync_equipment)
        equipment = dict(hook.get_records("SELECT machine_id, odoo_equipment_id FROM odoo_sync.equipment_map"))
        pending = hook.get_records(
            """
            SELECT request_id, source_key, machine_id, request_type, title, description, priority
            FROM odoo_sync.maintenance_requests
            WHERE status IN ('PENDING', 'FAILED')
            ORDER BY request_id
            LIMIT 100
            """
        )

        pushed = failed = 0  # compteurs pour le résumé
        for request_id, source_key, machine_id, request_type, title, description, priority in pending:
            try:
                if machine_id not in equipment:  # équipement jamais créé dans Odoo
                    raise OdooError("équipement absent de equipment_map : lance odoo_sync_equipment")
                name = f"[{source_key}] {title}"  # la clé dans le nom sert de repère d'idempotence
                found = client.search("maintenance.request", [("name", "like", f"[{source_key}]")], limit=1)
                odoo_id = found[0] if found else client.create(
                    "maintenance.request",
                    {
                        "name": name,  # titre de la demande
                        "equipment_id": equipment[machine_id],  # machine concernée
                        # Odoo ne connaît que corrective / preventive : une demande prédictive est préventive
                        "maintenance_type": "corrective" if request_type == "corrective" else "preventive",
                        "priority": str(priority),  # champ de type sélection : '0' à '3'
                        "description": description or "",  # détails de la panne
                    },
                )
                hook.run(
                    """
                    UPDATE odoo_sync.maintenance_requests
                    SET status = 'PUSHED', odoo_id = %s, pushed_at = now(), error_message = NULL
                    WHERE request_id = %s
                    """,
                    parameters=(odoo_id, request_id),
                )
                pushed += 1
            except OdooError as exc:  # une demande en échec ne bloque pas les autres
                hook.run(
                    "UPDATE odoo_sync.maintenance_requests SET status = 'FAILED', error_message = %s WHERE request_id = %s",
                    parameters=(str(exc)[:500], request_id),
                )
                failed += 1
                log.warning("Demande %s en échec : %s", source_key, exc)

        summary = {"pending": len(pending), "pushed": pushed, "failed": failed}
        log.info("Demandes envoyées à Odoo : %s", summary)
        return summary

    @task
    def refresh_status() -> dict:
        from odoo_client import OdooClient  # dossier plugins dans le chemin d'import d'Airflow

        hook = PostgresHook(postgres_conn_id="factory_db")
        ids = [r[0] for r in hook.get_records(
            "SELECT odoo_id FROM odoo_sync.maintenance_requests WHERE status = 'PUSHED' AND odoo_id IS NOT NULL"
        )]
        if not ids:  # rien à relire
            return {"checked": 0, "closed": 0}

        client = OdooClient()
        # Étapes Odoo : "done" vaut True pour l'étape qui marque la demande comme réparée
        stages = {s["id"]: s for s in client.search_read("maintenance.stage", [], ["name", "done"])}
        requests = client.search_read("maintenance.request", [("id", "in", ids)], ["stage_id"])

        closed = 0  # demandes passées à DONE pendant ce passage
        for req in requests:
            stage = stages.get(req["stage_id"][0]) if req["stage_id"] else None
            if not stage:  # demande sans étape
                continue
            if stage["done"]:  # réparée dans Odoo -> DONE dans l'entrepôt
                hook.run(
                    """
                    UPDATE odoo_sync.maintenance_requests
                    SET status = 'DONE', odoo_stage = %s, closed_at = coalesce(closed_at, now())
                    WHERE odoo_id = %s
                    """,
                    parameters=(stage["name"], req["id"]),
                )
                closed += 1
            else:  # toujours ouverte : on garde seulement l'étape à jour
                hook.run(
                    "UPDATE odoo_sync.maintenance_requests SET odoo_stage = %s WHERE odoo_id = %s",
                    parameters=(stage["name"], req["id"]),
                )

        summary = {"checked": len(requests), "closed": closed}
        log.info("Statuts relus depuis Odoo : %s", summary)
        return summary

    enqueue_faults() >> push_requests() >> refresh_status()  # ordre d'exécution des 3 tâches


odoo_push_maintenance()  # instancie le DAG pour qu'Airflow le détecte