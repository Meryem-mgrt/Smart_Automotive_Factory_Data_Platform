"""Modèles Pydantic de validation des 4 types de messages MQTT."""

import math
from datetime import UTC, datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

ALLOWED_STATES = ("RUN", "IDLE", "STOP", "FAULT", "MAINT")
VALID_TYPES = ("telemetry", "state", "production", "alarm")


class BaseMqttMessage(BaseModel):
    """Champs communs à tous les messages MQTT."""

    model_config = ConfigDict(extra="allow")

    message_id: UUID
    machine_id: str = Field(min_length=1, max_length=64)
    ligne: str = Field(min_length=1, max_length=32)
    timestamp: datetime

    @field_validator("timestamp")
    @classmethod
    def ensure_utc(cls, value: datetime) -> datetime:
        """Exige un horodatage avec fuseau horaire et le normalise en UTC."""
        if value.tzinfo is None:
            raise ValueError("timestamp doit inclure le fuseau horaire (ex. Z)")
        return value.astimezone(UTC)


class TelemetryMessage(BaseMqttMessage):
    """Mesures périodiques des capteurs d'une machine."""

    mesures: dict[str, float] = Field(min_length=1)
    cadence: float = Field(ge=0.0)
    etat: Literal["RUN", "IDLE", "STOP", "FAULT", "MAINT"]
    sim: dict[str, Any] | None = None

    @field_validator("mesures")
    @classmethod
    def check_finite_measures(cls, value: dict[str, float]) -> dict[str, float]:
        """Rejette les valeurs NaN ou infinies dans les capteurs."""
        for key, num in value.items():
            if not math.isfinite(num):
                raise ValueError(f"mesure non finie pour {key}")
        return value


class StateEventMessage(BaseMqttMessage):
    """Changement d'état d'une machine."""

    etat: Literal["RUN", "IDLE", "STOP", "FAULT", "MAINT"]
    code_arret: str | None = Field(default=None, max_length=16)


class ProductionEventMessage(BaseMqttMessage):
    """Événement de pièce produite (bonne ou rebut)."""

    variante: str = Field(min_length=1, max_length=32)
    resultat: Literal["BON", "REBUT"]
    code_defaut: str | None = Field(default=None, max_length=16)


class AlarmMessage(BaseMqttMessage):
    """Alarme levée lorsqu'une mesure dépasse un seuil."""

    gravite: Literal["INFO", "WARNING", "CRITICAL"]
    code_alarme: str = Field(min_length=1, max_length=32)
    message: str | None = None


MESSAGE_MODELS: dict[str, type[BaseMqttMessage]] = {
    "telemetry": TelemetryMessage,
    "state": StateEventMessage,
    "production": ProductionEventMessage,
    "alarm": AlarmMessage,
}


def parse_topic(topic: str, topic_root: str) -> tuple[str, str, str]:
    """Extrait `(ligne, machine_id, msg_type)` depuis un topic MQTT."""
    parts = topic.split("/")
    if len(parts) != 4 or parts[0] != topic_root:
        raise ValueError(f"Format de topic invalide: {topic}")
    _, line_id, machine_id, msg_type = parts
    if msg_type not in VALID_TYPES:
        raise ValueError(f"Type de message inconnu: {msg_type}")
    return line_id, machine_id, msg_type


def validate_mqtt_payload(
    topic: str,
    raw_bytes: bytes,
    topic_root: str = "usine",
) -> tuple[str, BaseMqttMessage, dict[str, Any]]:
    """Valide topic et JSON ; retourne `(msg_type, modele_valide, dict_brut)`."""
    line_id, machine_id, msg_type = parse_topic(topic, topic_root)
    text = raw_bytes.decode("utf-8")
    model_cls = MESSAGE_MODELS[msg_type]
    model = model_cls.model_validate_json(text)
    if model.ligne != line_id or model.machine_id != machine_id:
        raise ValueError(
            f"Incohérence topic ({line_id}/{machine_id}) vs payload ({model.ligne}/{model.machine_id})"
        )
    return msg_type, model, model.model_dump(mode="json")
