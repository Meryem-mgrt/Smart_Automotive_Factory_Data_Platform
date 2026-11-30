"""Consommateur MQTT persistant (QoS 1) avec file et écriture par lots."""

import logging
import queue
import threading
import time

import paho.mqtt.client as mqtt
from pydantic import ValidationError

from sf_api.config import ApiConfig
from sf_api.db import QueuedRecord, RawRepository
from sf_api.schemas import validate_mqtt_payload

logger = logging.getLogger("sf_api.mqtt")


class MqttIngestor:
    """S'abonne à `usine/+/+/#`, valide et écrit par lots dans PostgreSQL."""

    def __init__(self, cfg: ApiConfig, repo: RawRepository) -> None:
        self.cfg = cfg
        self.repo = repo
        self.queue: queue.Queue[QueuedRecord] = queue.Queue()
        self.connected: bool = False
        self._stop_event = threading.Event()
        self._writer_thread: threading.Thread | None = None

        self._client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=cfg.mqtt_client_id,
            protocol=mqtt.MQTTv311,
            clean_session=False,
        )
        self._client.reconnect_delay_set(min_delay=1, max_delay=30)
        self._client.on_connect = self._on_connect
        self._client.on_disconnect = self._on_disconnect
        self._client.on_message = self._on_message

    @property
    def queue_size(self) -> int:
        return self.queue.qsize()

    def _on_connect(
        self,
        client: mqtt.Client,
        _userdata: object,
        _flags: object,
        reason_code: object,
        _properties: object = None,
    ) -> None:
        self.connected = not getattr(reason_code, "is_failure", False)
        topic_filter = f"{self.cfg.mqtt_topic_root}/+/+/#"
        client.subscribe(topic_filter, qos=1)
        logger.info("Connecté à Mosquitto (%s), abonné à %s", reason_code, topic_filter)

    def _on_disconnect(
        self,
        _client: mqtt.Client,
        _userdata: object,
        _flags: object,
        _reason_code: object,
        _properties: object = None,
    ) -> None:
        self.connected = False
        logger.warning("Déconnecté de Mosquitto")

    def _on_message(
        self,
        _client: mqtt.Client,
        _userdata: object,
        msg: mqtt.MQTTMessage,
    ) -> None:
        try:
            msg_type, model, raw_dict = validate_mqtt_payload(
                msg.topic, msg.payload, self.cfg.mqtt_topic_root
            )
            self.queue.put(
                QueuedRecord(
                    kind=msg_type,
                    topic=msg.topic,
                    model=model,
                    raw_dict=raw_dict,
                )
            )
        except (ValueError, ValidationError, UnicodeDecodeError) as exc:
            raw_text = msg.payload.decode("utf-8", errors="replace")
            self.queue.put(
                QueuedRecord(
                    kind="rejected",
                    topic=msg.topic,
                    raw_text=raw_text,
                    error=str(exc),
                )
            )

    def _drain_batch(self) -> list[QueuedRecord]:
        batch: list[QueuedRecord] = []
        deadline = time.monotonic() + self.cfg.flush_interval
        while len(batch) < self.cfg.batch_size:
            remaining = deadline - time.monotonic()
            if remaining <= 0 and batch:
                break
            timeout = max(0.05, remaining) if remaining > 0 else 0.05
            try:
                item = self.queue.get(timeout=timeout)
                batch.append(item)
            except queue.Empty:
                if batch or self._stop_event.is_set():
                    break
        return batch

    def _writer_loop(self) -> None:
        while not self._stop_event.is_set() or not self.queue.empty():
            batch = self._drain_batch()
            if not batch:
                continue
            try:
                self.repo.flush_batch(batch)
            except Exception:
                logger.exception("Erreur lors de l'écriture du lot (%d msg)", len(batch))
                time.sleep(1.0)

    def start(self) -> None:
        """Démarre le thread d'écriture et la connexion MQTT."""
        self._stop_event.clear()
        self._writer_thread = threading.Thread(
            target=self._writer_loop, name="raw-batch-writer", daemon=True
        )
        self._writer_thread.start()
        self._client.connect_async(self.cfg.mqtt_host, self.cfg.mqtt_port, keepalive=60)
        self._client.loop_start()

    def stop(self) -> None:
        """Arrête proprement MQTT et vide les messages en attente."""
        self._client.loop_stop()
        self._client.disconnect()
        self._stop_event.set()
        if self._writer_thread is not None:
            self._writer_thread.join(timeout=10.0)
