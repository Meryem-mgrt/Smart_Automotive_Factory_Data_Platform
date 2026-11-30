"""Point d'entrée du simulateur : publie les messages sur Mosquitto en QoS 1."""

import json
import logging
import signal
import time
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import paho.mqtt.client as mqtt

from sf_simulator.config import SimulatorConfig
from sf_simulator.engine import FactorySimulator, _is_factory_open
from sf_simulator.seeds import load_catalog

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("sf_simulator")


def _initial_sim_clock(cfg: SimulatorConfig) -> datetime:
    tz = ZoneInfo(cfg.timezone)
    now_local = datetime.now(tz)
    if cfg.start_at_shift_open and not _is_factory_open(now_local):
        start_local = now_local.replace(hour=6, minute=0, second=0, microsecond=0)
        if now_local.hour < 6:
            return start_local.astimezone(UTC)
        # Si lancé le soir après 22h, démarre à 06h00 du jour même pour générer des données tout de suite
        return start_local.astimezone(UTC)
    return now_local.astimezone(UTC)


def run() -> None:
    """Boucle principale de simulation et publication MQTT."""
    cfg = SimulatorConfig()
    catalog = load_catalog(cfg.seeds_dir)
    sim = FactorySimulator(
        catalog=catalog,
        topic_root=cfg.mqtt_topic_root,
        interval_seconds=cfg.interval_seconds,
        anomaly_rate=cfg.anomaly_rate,
        tz_name=cfg.timezone,
        seed=cfg.random_seed,
    )

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id="sf_simulator",
    )
    client.reconnect_delay_set(min_delay=1, max_delay=30)

    running = True

    def _stop_handler(_signum: int, _frame: object) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _stop_handler)
    signal.signal(signal.SIGTERM, _stop_handler)

    while running:
        try:
            client.connect(cfg.mqtt_host, cfg.mqtt_port, keepalive=60)
            break
        except OSError as exc:
            logger.warning("En attente de Mosquitto (%s:%s): %s", cfg.mqtt_host, cfg.mqtt_port, exc)
            time.sleep(2)

    client.loop_start()
    sim_ts = _initial_sim_clock(cfg)
    real_sleep = cfg.interval_seconds / max(1.0, cfg.speedup)
    logger.info(
        "Simulateur démarré (%d machines, speedup=x%.1f, horloge initiale=%s)",
        len(catalog.machines),
        cfg.speedup,
        sim_ts.isoformat(),
    )

    try:
        while running:
            tick_start = time.monotonic()
            messages = sim.step(sim_ts)
            for msg in messages:
                client.publish(msg.topic, json.dumps(msg.payload), qos=1)
            sim_ts += timedelta(seconds=cfg.interval_seconds)
            elapsed = time.monotonic() - tick_start
            if real_sleep > elapsed:
                time.sleep(real_sleep - elapsed)
    finally:
        client.loop_stop()
        client.disconnect()
        logger.info("Simulateur arrêté proprement.")


if __name__ == "__main__":
    run()
