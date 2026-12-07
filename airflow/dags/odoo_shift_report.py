"""
DAG Phase 4 : bilans de fin de poste (par ligne) -> note interne sur l'ordre de fabrication Odoo.
  1) build_reports : marts.oee_by_machine_shift -> odoo_sync.shift_reports (postes terminés uniquement)
  2) push_reports  : PENDING / FAILED -> message_post sur l'ordre de fabrication ouvert de la ligne
Idempotent : clé (jour, poste, ligne) en base, et repère [shift:...] recherché dans Odoo avant de poster.
"""

from __future__ import annotations

import logging  # journaux visibles dans les logs de la tâche Airflow
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

log = logging.getLogger(__name__)  # logger du module

MAX_PUSH_PER_RUN = 30  # nombre maximum de bilans envoyés à Odoo par passage

default_args = {
    "owner": "data-team",
    "retries": 2,  # 2 nouvelles tentatives en cas d'échec
    "retry_delay": timedelta(minutes=2),  # attente entre deux tentatives
}


@dag(
    dag_id="odoo_shift_report",
    description="Publie le bilan de chaque poste terminé sur l'ordre de fabrication Odoo de la ligne",
    schedule="*/30 * * * *",  # toutes les 30 minutes
    start_date=datetime(2026, 11, 1),
    catchup=False,  # ne rattrape pas les exécutions manquées
    max_active_runs=1,  # une seule exécution à la fois
    default_args=default_args,
    tags=["odoo", "phase4", "smart-factory"],
)
def odoo_shift_report():
    @task
    def build_reports() -> dict:
        hook = PostgresHook(postgres_conn_id="factory_db")  # connexion définie dans docker-compose.yml
        # Un poste est terminé quand un poste plus récent (jour, rang) existe dans les données.
        # Aucun "%" dans ce SQL : psycopg2 les prendrait pour des paramètres.
        sql = """
            WITH ranked AS (
                SELECT *, CASE shift_id WHEN 'MATIN' THEN 1 ELSE 2 END AS shift_rank
                FROM marts.oee_by_machine_shift
            ),
            latest AS (  -- poste le plus récent présent dans les données (donc encore en cours)
                SELECT date_day AS last_day, shift_rank AS last_rank
                FROM ranked
                ORDER BY date_day DESC, shift_rank DESC
                LIMIT 1
            )
            INSERT INTO odoo_sync.shift_reports
                (date_day, shift_id, line_id, good_qty, scrap_qty, oee, unplanned_stop_s)
            SELECT
                r.date_day,
                r.shift_id,
                r.line_id,
                SUM(r.good_pieces)::int,        -- pièces bonnes de la ligne sur le poste
                SUM(r.scrap_pieces)::int,       -- pièces rebutées
                ROUND(AVG(r.oee), 4),           -- TRS moyen des machines de la ligne
                SUM(r.unplanned_stop_s)::int    -- secondes d'arrêts non planifiés (toutes machines)
            FROM ranked r, latest l
            WHERE (r.date_day, r.shift_rank) < (l.last_day, l.last_rank)
            GROUP BY r.date_day, r.shift_id, r.line_id
            ON CONFLICT (date_day, shift_id, line_id) DO NOTHING
            RETURNING date_day
        """
        with hook.get_conn() as conn:  # le "with" valide (commit) la transaction en sortant
            with conn.cursor() as cur:
                cur.execute(sql)
                rows = cur.fetchall()  # RETURNING ne renvoie que les bilans réellement créés
        summary = {"new_reports": len(rows)}
        log.info("Bilans de poste créés : %s", summary)
        return summary

    @task
    def push_reports() -> dict:
        from odoo_client import (  # dossier plugins dans le chemin d'import d'Airflow
            OdooClient,
            OdooError,
        )

        hook = PostgresHook(postgres_conn_id="factory_db")
        client = OdooClient()

        pending = hook.get_records(
            """
            SELECT date_day, shift_id, line_id, good_qty, scrap_qty, oee, unplanned_stop_s
            FROM odoo_sync.shift_reports
            WHERE status IN ('PENDING', 'FAILED')
            ORDER BY date_day, shift_id, line_id
            LIMIT %s
            """,
            parameters=(MAX_PUSH_PER_RUN,),
        )

        pushed = waiting = failed = 0  # compteurs pour le résumé
        for date_day, shift_id, line_id, good_qty, scrap_qty, oee, stop_s in pending:
            key = (date_day, shift_id, line_id)  # clé de la ligne à mettre à jour
            try:
                # Ordre de fabrication ouvert de la ligne (le plus ancien), lu dans la copie de l'entrepôt
                order = hook.get_first(
                    """
                    SELECT odoo_id, name FROM odoo_sync.production_orders
                    WHERE line_id = %s AND state IN ('confirmed', 'progress')
                    ORDER BY odoo_id LIMIT 1
                    """,
                    parameters=(line_id,),
                )
                if not order:  # aucun ordre ouvert : le bilan reste en attente, il sera retenté
                    hook.run(
                        """
                        UPDATE odoo_sync.shift_reports SET error_message = %s
                        WHERE date_day = %s AND shift_id = %s AND line_id = %s
                        """,
                        parameters=(f"aucun ordre de fabrication ouvert pour {line_id}", *key),
                    )
                    waiting += 1
                    continue
                mo_id, mo_name = order

                marker = f"[shift:{date_day.isoformat()}:{shift_id}:{line_id}]"  # repère d'idempotence
                already = client.search(
                    "mail.message",
                    [("model", "=", "mrp.production"), ("res_id", "=", mo_id), ("body", "like", marker)],
                    limit=1,
                )
                if not already:  # première publication de ce bilan
                    total = good_qty + scrap_qty  # pièces produites
                    scrap_pct = round(100 * scrap_qty / total, 1) if total else 0.0  # taux de rebut
                    oee_pct = round(float(oee) * 100, 1) if oee is not None else 0.0  # TRS en pourcentage
                    body = (
                        f"<p><b>Bilan de poste</b> {marker}</p>"
                        f"<ul><li>Ligne : {line_id} - Poste : {shift_id} - Jour : {date_day.isoformat()}</li>"
                        f"<li>Pièces bonnes : {good_qty} - Rebuts : {scrap_qty} ({scrap_pct} %)</li>"
                        f"<li>TRS moyen : {oee_pct} %</li>"
                        f"<li>Arrêts non planifiés : {round(stop_s / 60)} min (cumul des machines)</li></ul>"
                    )
                    client.execute(  # note interne dans l'historique de l'ordre de fabrication
                        "mrp.production", "message_post", [mo_id],
                        body=body, message_type="comment", subtype_xmlid="mail.mt_note",
                    )

                hook.run(
                    """
                    UPDATE odoo_sync.shift_reports
                    SET status = 'PUSHED', odoo_ref = %s, pushed_at = now(), error_message = NULL
                    WHERE date_day = %s AND shift_id = %s AND line_id = %s
                    """,
                    parameters=(mo_name, *key),
                )
                pushed += 1
            except OdooError as exc:  # un bilan en échec ne bloque pas les autres
                hook.run(
                    """
                    UPDATE odoo_sync.shift_reports SET status = 'FAILED', error_message = %s
                    WHERE date_day = %s AND shift_id = %s AND line_id = %s
                    """,
                    parameters=(str(exc)[:500], *key),
                )
                failed += 1
                log.warning("Bilan %s en échec : %s", marker, exc)

        summary = {"pending": len(pending), "pushed": pushed, "waiting": waiting, "failed": failed}
        log.info("Bilans de poste envoyés à Odoo : %s", summary)
        return summary

    build_reports() >> push_reports()  # ordre d'exécution des 2 tâches


odoo_shift_report()  # instancie le DAG pour qu'Airflow le détecte