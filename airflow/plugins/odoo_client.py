"""Client XML-RPC minimal pour Odoo, utilisé par les DAG Airflow (Phase 4)."""

from __future__ import annotations

import os  # lecture des variables d'environnement (ODOO_URL, ODOO_DB...)
import xmlrpc.client  # client XML-RPC de la bibliothèque standard
from typing import Any


class OdooError(Exception):
    """Erreur renvoyée par Odoo, ou problème de connexion avec Odoo."""


class _TimeoutTransport(xmlrpc.client.Transport):
    """Transport XML-RPC avec délai maximum (le transport standard n'en a pas)."""

    def __init__(self, timeout: float) -> None:
        super().__init__()  # initialise le transport standard
        self._timeout = timeout  # délai maximum en secondes

    def make_connection(self, host):  # appelé par xmlrpc pour ouvrir la connexion HTTP
        conn = super().make_connection(host)  # connexion HTTP standard
        conn.timeout = self._timeout  # applique le délai maximum
        return conn


def _short_error(message: str) -> str:
    """Garde la dernière ligne utile d'une erreur Odoo (les traces Python sont très longues)."""
    lines = [line.strip() for line in str(message).strip().splitlines() if line.strip()]
    return lines[-1][:500] if lines else "erreur inconnue"


class OdooClient:
    """Petit client pour lire et écrire dans Odoo via l'API externe XML-RPC."""

    def __init__(
        self,
        url: str | None = None,
        db: str | None = None,
        login: str | None = None,
        password: str | None = None,
        timeout: float = 30.0,
    ) -> None:
        # Valeurs par défaut : variables d'environnement définies dans docker-compose.yml
        self.url = (url or os.environ["ODOO_URL"]).rstrip("/")  # ex. http://odoo:8069
        self.db = db or os.environ["ODOO_DB"]  # base Odoo : odoo
        self.login = login or os.environ["ODOO_ADMIN_LOGIN"]  # identifiant
        self._password = password or os.environ["ODOO_ADMIN_PASSWORD"]  # mot de passe
        self._uid: int | None = None  # identifiant utilisateur, obtenu à la première connexion
        # Deux endpoints XML-RPC d'Odoo : "common" (connexion, version) et "object" (lecture/écriture)
        self._common = xmlrpc.client.ServerProxy(
            f"{self.url}/xmlrpc/2/common", transport=_TimeoutTransport(timeout), allow_none=True
        )
        self._models = xmlrpc.client.ServerProxy(
            f"{self.url}/xmlrpc/2/object", transport=_TimeoutTransport(timeout), allow_none=True
        )

    def version(self) -> dict[str, Any]:
        """Retourne la version d'Odoo (sert de test de connexion, sans mot de passe)."""
        try:
            return self._common.version()
        except (OSError, xmlrpc.client.ProtocolError, xmlrpc.client.Fault) as exc:
            raise OdooError(f"Odoo injoignable sur {self.url} : {exc}") from exc

    @property
    def uid(self) -> int:
        """Identifiant de l'utilisateur connecté (la connexion se fait au premier appel)."""
        if self._uid is None:  # pas encore connecté
            try:
                uid = self._common.authenticate(self.db, self.login, self._password, {})
            except (OSError, xmlrpc.client.ProtocolError, xmlrpc.client.Fault) as exc:
                raise OdooError(f"Connexion à Odoo impossible : {_short_error(str(exc))}") from exc
            if not uid:  # Odoo renvoie False si identifiant ou mot de passe incorrect
                raise OdooError(f"Authentification refusée pour '{self.login}' sur la base '{self.db}'")
            self._uid = int(uid)  # mémorise l'identifiant pour les appels suivants
        return self._uid

    def execute(self, model: str, method: str, *args: Any, **kwargs: Any) -> Any:
        """Appelle une méthode d'un modèle Odoo, ex. execute('res.partner', 'search', [[]])."""
        try:
            return self._models.execute_kw(
                self.db, self.uid, self._password, model, method, list(args), kwargs
            )
        except xmlrpc.client.Fault as exc:  # erreur applicative renvoyée par Odoo
            raise OdooError(f"{model}.{method} : {_short_error(exc.faultString)}") from exc
        except (OSError, xmlrpc.client.ProtocolError) as exc:  # réseau, délai dépassé...
            raise OdooError(f"{model}.{method} : {exc}") from exc

    # --- Raccourcis pour les opérations courantes -------------------------------------

    def search(self, model: str, domain: list | None = None, limit: int | None = None) -> list[int]:
        """Retourne les identifiants des enregistrements qui correspondent au filtre."""
        kwargs = {"limit": limit} if limit else {}  # n'envoie la limite que si elle est demandée
        return self.execute(model, "search", domain or [], **kwargs)

    def search_read(
        self,
        model: str,
        domain: list | None = None,
        fields: list[str] | None = None,
        limit: int | None = None,
        order: str | None = None,
    ) -> list[dict[str, Any]]:
        """Retourne les enregistrements (sous forme de dictionnaires) qui correspondent au filtre."""
        kwargs: dict[str, Any] = {"fields": fields or []}  # colonnes demandées
        if limit:
            kwargs["limit"] = limit  # nombre maximum de lignes
        if order:
            kwargs["order"] = order  # tri, ex. 'write_date asc'
        return self.execute(model, "search_read", domain or [], **kwargs)

    def create(self, model: str, values: dict[str, Any]) -> int:
        """Crée un enregistrement et retourne son identifiant."""
        return self.execute(model, "create", [values])[0]  # Odoo 17 renvoie une liste d'identifiants

    def write(self, model: str, ids: list[int], values: dict[str, Any]) -> bool:
        """Modifie des enregistrements existants."""
        return self.execute(model, "write", ids, values)