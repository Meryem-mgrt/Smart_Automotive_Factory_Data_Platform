"""Configuration de l'API d'ingestion depuis les variables d'environnement."""

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class ApiConfig:
    """Paramètres PostgreSQL, MQTT et écriture par lots."""

    pg_host: str = os.getenv("POSTGRES_HOST", "postgres")
    pg_port: int = int(os.getenv("POSTGRES_PORT", "5432"))
    pg_user: str = os.getenv("POSTGRES_USER", "factory")
    pg_password: str = os.getenv("POSTGRES_PASSWORD", "change_me_pg")
    pg_db: str = os.getenv("POSTGRES_DB", "factory_dw")

    mqtt_host: str = os.getenv("MQTT_HOST", "mosquitto")
    mqtt_port: int = int(os.getenv("MQTT_PORT", "1883"))
    mqtt_topic_root: str = os.getenv("MQTT_TOPIC_ROOT", "usine")
    mqtt_client_id: str = os.getenv("MQTT_CLIENT_ID", "sf_api_ingestor")

    batch_size: int = int(os.getenv("API_BATCH_SIZE", "1000"))
    flush_interval: float = float(os.getenv("API_FLUSH_INTERVAL", "1.0"))
    seeds_dir: Path = Path(os.getenv("SEEDS_DIR", "/app/seeds"))

    @property
    def dsn(self) -> str:
        """Chaîne de connexion PostgreSQL pour psycopg."""
        return (
            f"postgresql://{self.pg_user}:{self.pg_password}"
            f"@{self.pg_host}:{self.pg_port}/{self.pg_db}"
        )
