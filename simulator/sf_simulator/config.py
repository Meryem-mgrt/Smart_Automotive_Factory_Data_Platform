"""Configuration du simulateur chargée depuis les variables d'environnement."""

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class SimulatorConfig:
    """Paramètres d'exécution du simulateur MQTT."""

    mqtt_host: str = os.getenv("MQTT_HOST", "mosquitto")
    mqtt_port: int = int(os.getenv("MQTT_PORT", "1883"))
    mqtt_topic_root: str = os.getenv("MQTT_TOPIC_ROOT", "usine")
    interval_seconds: int = int(os.getenv("SIM_INTERVAL_SECONDS", "5"))
    speedup: float = float(os.getenv("SIM_SPEEDUP", "60"))
    anomaly_rate: float = float(os.getenv("SIM_ANOMALY_RATE", "0.02"))
    timezone: str = os.getenv("SIM_TIMEZONE", "Europe/Paris")
    start_at_shift_open: bool = os.getenv("SIM_START_AT_SHIFT_OPEN", "true").lower() in {
        "1",
        "true",
        "yes",
    }
    seeds_dir: Path = Path(os.getenv("SIM_SEEDS_DIR", "/app/seeds"))
    random_seed: int | None = (
        int(os.environ["SIM_RANDOM_SEED"]) if os.getenv("SIM_RANDOM_SEED") else None
    )
