"""
DAG Phase 4 (démonstration) : crée 6 ordres de fabrication dans Odoo.
Déclenchement manuel uniquement. Idempotent : ne fait rien si des ordres de démonstration existent déjà.
Convention : le champ Odoo "Origine" commence par la ligne (L1, L2, L3) et contient "DEMO".
"""

from __future__ import annotations

import logging  # journaux visibles dans les logs de la tâche Airflow
from datetime import datetime

from airflow.decorators import dag, task

log = logging.getLogger(__name__)  # logger du module

# (ligne, variante, quantité) : 6 ordres de démonstration
DEMO_PLAN = [
    ("L1", "BERLINE", 60),
    ("L1", "SUV", 40),
    ("L2", "BERLINE", 60),
    ("L2", "SUV", 40),
    ("L3", "BERLINE", 50),
    ("L3", "SUV", 30),
]


@dag(
    dag_id="odoo_seed_demo_orders",
    description="Crée 6 ordres de fabrication de démonstration dans Odoo (manuel)",
    schedule=None,  # jamais planifié : on le déclenche à la main
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    tags=["odoo", "phase4", "smart-factory", "demo"],
)
def odoo_seed_demo_orders():
    @task
    def seed_orders() -> dict:
        from odoo_client import (  # dossier plugins dans le chemin d'import d'Airflow
            OdooClient,
            OdooError,
        )

        client = OdooClient()  # connexion à Odoo (variables ODOO_* du conteneur)

        # Idempotence : si des ordres de démonstration existent déjà, on ne recrée rien
        if client.search("mrp.production", [("origin", "like", "DEMO")], limit=1):
            log.info("Ordres de démonstration déjà présents : rien à faire")
            return {"created": 0, "skipped": True}

        # Un produit par variante (réutilise le produit s'il existe déjà)
        products: dict[str, int] = {}
        for variant in ("BERLINE", "SUV"):
            name = f"Carrosserie {variant}"  # le nom contient la variante (lue ensuite par le DAG de lecture)
            found = client.search("product.product", [("name", "=", name)], limit=1)
            products[variant] = found[0] if found else client.create(
                "product.product", {"name": name, "type": "consu"}  # "consu" = article consommable, sans gestion de stock
            )

        # Création des ordres de fabrication
        created: list[int] = []
        for line_id, variant, qty in DEMO_PLAN:
            order_id = client.create(
                "mrp.production",
                {
                    "product_id": products[variant],  # produit fabriqué
                    "product_qty": qty,  # quantité à produire
                    "origin": f"{line_id} DEMO",  # ligne + marqueur de démonstration
                },
            )
            created.append(order_id)

        # Confirmation des ordres (état "brouillon" -> "confirmé"), sans bloquer si Odoo la refuse
        try:
            client.execute("mrp.production", "action_confirm", created)
        except OdooError as exc:
            log.warning("Confirmation impossible, les ordres restent en brouillon : %s", exc)

        summary = {"created": len(created), "skipped": False}
        log.info("Ordres de démonstration créés dans Odoo : %s", summary)
        return summary

    seed_orders()  # déclare la tâche dans le DAG


odoo_seed_demo_orders()  # instancie le DAG pour qu'Airflow le détecte