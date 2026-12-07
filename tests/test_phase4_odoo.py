"""Tests de la Phase 4 : client Odoo (avec un faux serveur), structure des DAG, SQL et câblage Docker."""

import ast  # lecture du code des DAG sans les exécuter
import sys
import xmlrpc.client
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]  # racine du dépôt
DAGS_DIR = ROOT / "airflow" / "dags"  # dossier des DAG Airflow
sys.path.insert(0, str(ROOT / "airflow" / "plugins"))  # permet d'importer odoo_client comme le fait Airflow

import odoo_client  # noqa: E402  (import après la modification du chemin)


# ----------------------------------------------------------------------------------------
# Faux serveur Odoo : remplace xmlrpc.client.ServerProxy pour tester le client sans réseau
# ----------------------------------------------------------------------------------------
class FakeProxy:
    calls: list = []  # appels reçus par execute_kw (modèle, méthode, arguments, options)
    auth_result = 2  # valeur renvoyée par authenticate (False = identifiants refusés)
    exec_result = None  # valeur renvoyée par execute_kw
    exec_exc: Exception | None = None  # erreur levée par execute_kw, si définie

    def __init__(self, url, **kwargs):  # même signature que ServerProxy (url + options)
        self.url = url

    def version(self):  # endpoint "common"
        return {"server_version": "17.0"}

    def authenticate(self, db, login, password, context):  # endpoint "common"
        return FakeProxy.auth_result

    def execute_kw(self, db, uid, password, model, method, args, kwargs):  # endpoint "object"
        FakeProxy.calls.append((model, method, args, kwargs))  # mémorise l'appel pour les vérifications
        if FakeProxy.exec_exc:
            raise FakeProxy.exec_exc
        return FakeProxy.exec_result


@pytest.fixture
def client(monkeypatch):
    """Client Odoo branché sur le faux serveur, avec un état remis à zéro à chaque test."""
    FakeProxy.calls, FakeProxy.auth_result = [], 2
    FakeProxy.exec_result, FakeProxy.exec_exc = None, None
    monkeypatch.setattr(odoo_client.xmlrpc.client, "ServerProxy", FakeProxy)  # remplace le vrai client réseau
    return odoo_client.OdooClient(url="http://odoo:8069/", db="odoo", login="admin", password="pw")


def test_version_and_uid(client):
    assert client.version()["server_version"] == "17.0"
    assert client.uid == 2  # identifiant renvoyé par le faux serveur
    assert client.url == "http://odoo:8069"  # le "/" final est retiré


def test_authentication_refused_raises(client):
    FakeProxy.auth_result = False  # Odoo renvoie False si identifiant ou mot de passe incorrect
    with pytest.raises(odoo_client.OdooError, match="Authentification refusée"):
        client.uid


def test_create_returns_first_id(client):
    FakeProxy.exec_result = [42]  # Odoo 17 renvoie une liste d'identifiants
    assert client.create("maintenance.equipment", {"name": "L1-RB01"}) == 42
    assert FakeProxy.calls[-1][:2] == ("maintenance.equipment", "create")


def test_search_sends_limit_only_when_asked(client):
    FakeProxy.exec_result = [1]
    client.search("mrp.production", [("state", "=", "confirmed")])
    assert FakeProxy.calls[-1][3] == {}  # pas de limite demandée
    client.search("mrp.production", [], limit=1)
    assert FakeProxy.calls[-1][3] == {"limit": 1}  # limite transmise à Odoo


def test_odoo_fault_becomes_short_odoo_error(client):
    fault = xmlrpc.client.Fault(1, "Traceback (most recent call last):\n  File x\nValueError: boom")
    FakeProxy.exec_exc = fault  # erreur applicative renvoyée par Odoo
    with pytest.raises(odoo_client.OdooError, match="boom") as err:
        client.search("res.partner")
    assert "Traceback" not in str(err.value)  # seule la dernière ligne utile est gardée


# ----------------------------------------------------------------------------------------
# Structure des DAG
# ----------------------------------------------------------------------------------------
DAG_FILES = {
    "odoo_sync_equipment.py": "odoo_sync_equipment",
    "odoo_seed_demo_orders.py": "odoo_seed_demo_orders",
    "odoo_sync_production_orders.py": "odoo_sync_production_orders",
    "odoo_push_maintenance.py": "odoo_push_maintenance",
    "odoo_shift_report.py": "odoo_shift_report",
}


def _constants(dag_file: str) -> list[str]:
    """Toutes les chaînes littérales d'un fichier DAG (vérifie aussi que la syntaxe Python est valide)."""
    tree = ast.parse((DAGS_DIR / dag_file).read_text(encoding="utf-8"), filename=dag_file)
    return [n.value for n in ast.walk(tree) if isinstance(n, ast.Constant) and isinstance(n.value, str)]


@pytest.mark.parametrize("dag_file, dag_id", DAG_FILES.items())
def test_dag_files_parse_and_declare_their_id(dag_file, dag_id):
    assert dag_id in _constants(dag_file)


def test_enqueue_sql_has_only_its_two_parameters():
    """Régression : un "%s" parasite dans le SQL (ex. format()) fait planter psycopg2."""
    sql = [s for s in _constants("odoo_push_maintenance.py") if "INSERT INTO odoo_sync.maintenance_requests" in s]
    assert len(sql) == 1
    assert sql[0].count("%") == sql[0].count("%s") == 2  # durée minimale + limite, rien d'autre


def test_shift_report_sql_has_no_percent_sign():
    sql = [s for s in _constants("odoo_shift_report.py") if "INSERT INTO odoo_sync.shift_reports" in s]
    assert len(sql) == 1
    assert "%" not in sql[0]  # cette requête n'a aucun paramètre


# ----------------------------------------------------------------------------------------
# SQL, Docker et variables d'environnement
# ----------------------------------------------------------------------------------------
def test_odoo_sync_sql_creates_the_four_tables():
    sql = (ROOT / "infra" / "postgres" / "init" / "03_odoo_sync.sql").read_text(encoding="utf-8")
    for table in ("equipment_map", "production_orders", "maintenance_requests", "shift_reports"):
        assert f"CREATE TABLE IF NOT EXISTS odoo_sync.{table}" in sql


def test_compose_wires_odoo_and_airflow():
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert "image: odoo:17.0" in compose
    assert 'profiles: ["odoo"]' in compose
    assert "dbfilter" in compose  # la clé du fichier de config Odoo s'écrit sans underscore
    assert "--admin-passwd" not in compose  # option inexistante en ligne de commande
    airflow_block = compose.split("x-airflow-common:")[1].split("services:")[0]
    for var in ("ODOO_URL", "ODOO_DB", "ODOO_ADMIN_LOGIN", "ODOO_ADMIN_PASSWORD"):
        assert var in airflow_block  # les DAG lisent ces variables pour se connecter à Odoo


def test_env_example_declares_odoo_variables():
    lines = (ROOT / ".env.example").read_text(encoding="utf-8").splitlines()
    declared = {line.split("=")[0].strip() for line in lines if "=" in line and not line.startswith("#")}
    assert {"ODOO_PORT", "ODOO_DB", "ODOO_ADMIN_LOGIN", "ODOO_ADMIN_PASSWORD", "ODOO_MASTER_PASSWORD"} <= declared