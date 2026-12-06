"""
DAG Phase 4 : copie les ordres de fabrication Odoo (mrp.production) vers odoo_sync.production_orders.
Synchronisation incrémentale (sur la date de modification Odoo) et idempotente (upsert sur l'id Odoo).
"""

from __future__ import annotations

import logging  # journaux visibles dans les logs de la tâche Airflow
import re  # extraction de la ligne (L1, L2, L3) depuis le champ "Origine"
from datetime import datetime, timedelta, timezone

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

log = logging.getLogger(__name__)  # logger du module

default_args = {
    "owner": "data-team",
    "retries": 2,  # 2 nouvelles tentatives en cas d'échec
    "retry_delay": timedelta(minutes=2),  # attente entre deux tentatives
}

ORDER_FIELDS = [  # colonnes demandées à Odoo
    "name", "product_id", "product_qty", "qty_produced", "state",
    "origin", "date_start", "date_finished", "write_date",
]


def _ts(value) -> str | None:
    """Odoo renvoie une date UTC 'AAAA-MM-JJ HH:MM:SS', ou False si vide : on prépare un timestamptz."""
    return f"{value}+00:00" if value else None


def _line_from_origin(origin) -> str | None:
    """Premier mot de l'origine s'il ressemble à une ligne : 'L1 DEMO' -> 'L1'."""
    match = re.match(r"^(L\d+)\b", str(origin or "").strip())
    return match.group(1) if match else None


def _variant_from_product(product_name: str) -> str | None:
    """Déduit la variante du nom du produit : 'Carrosserie SUV' -> 'SUV'."""
    upper = (product_name or "").upper()
    if "BERLINE" in upper:
        return "BERLINE"
    if "SUV" in upper:
        return "SUV"
    return None  # produit sans variante reconnue


@dag(
    dag_id="odoo_sync_production_orders",
    description="Copie les ordres de fabrication Odoo vers l'entrepôt (incrémental)",
    schedule="*/15 * * * *",  # toutes les 15 minutes
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,  # une seule exécution à la fois
    default_args=default_args,
    tags=["odoo", "phase4", "smart-factory"],
)
def odoo_sync_production_orders():
    @task
    def pull_orders() -> dict:
        from odoo_client import OdooClient  # dossier plugins dans le chemin d'import d'Airflow

        hook = PostgresHook(postgres_conn_id="factory_db")  # connexion définie dans docker-compose.yml
        client = OdooClient()  # connexion à Odoo

        # Repère de reprise : dernière modification Odoo déjà copiée (NULL au tout premier passage)
        last = hook.get_first("SELECT max(odoo_write_date) FROM odoo_sync.production_orders")[0]
        domain: list = []  # filtre Odoo : tout lire au premier passage
        if last:
            last_utc = last.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")  # format attendu par Odoo
            domain = [("write_date", ">=", last_utc)]  # >= : relit la dernière ligne, sans risque grâce à l'upsert

        orders = client.search_read("mrp.production", domain, ORDER_FIELDS, order="write_date asc")

        for order in orders:
            product_name = order["product_id"][1] if order["product_id"] else None  # [id, nom]
            hook.run(
                """
                INSERT INTO odoo_sync.production_orders
                    (odoo_id, name, product_name, variant, line_id, qty_planned, qty_produced,
                     state, scheduled_start, date_finished, odoo_write_date, synced_at)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, now())
                ON CONFLICT (odoo_id) DO UPDATE SET
                    name = EXCLUDED.name,
                    product_name = EXCLUDED.product_name,
                    variant = EXCLUDED.variant,
                    line_id = EXCLUDED.line_id,
                    qty_planned = EXCLUDED.qty_planned,
                    qty_produced = EXCLUDED.qty_produced,
                    state = EXCLUDED.state,
                    scheduled_start = EXCLUDED.scheduled_start,
                    date_finished = EXCLUDED.date_finished,
                    odoo_write_date = EXCLUDED.odoo_write_date,
                    synced_at = now()
                """,
                parameters=(
                    order["id"],
                    order["name"],
                    product_name,
                    _variant_from_product(product_name),
                    _line_from_origin(order["origin"]),
                    order["product_qty"],
                    order["qty_produced"],
                    order["state"],
                    _ts(order["date_start"]),
                    _ts(order["date_finished"]),
                    _ts(order["write_date"]),
                ),
            )

        summary = {"orders_read": len(orders)}
        log.info("Ordres de fabrication Odoo synchronisés : %s", summary)
        return summary

    pull_orders()  # déclare la tâche dans le DAG


odoo_sync_production_orders()  # instancie le DAG pour qu'Airflow le détecte