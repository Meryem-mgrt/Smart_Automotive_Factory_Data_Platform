"""Tests unitaires de validation et d'endpoints FastAPI (Phase 2)."""

import json
import sys
from pathlib import Path
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "api"))

from sf_api.config import ApiConfig  # noqa: E402
from sf_api.main import create_app  # noqa: E402
from sf_api.schemas import validate_mqtt_payload  # noqa: E402


class FakeRepo:
    """Faux dépôt PostgreSQL pour tester les endpoints sans base active."""

    def __init__(self, healthy: bool = True) -> None:
        self.healthy = healthy

    def ping(self) -> bool:
        return self.healthy

    def get_latest_measure(self, machine_id: str):
        if machine_id != "L1-RB03":
            return None
        return {
            "message_id": str(uuid4()),
            "machine_id": "L1-RB03",
            "line_id": "L1",
            "ts": "2026-11-09T07:15:05+00:00",
            "received_at": "2026-11-09T07:15:06+00:00",
            "payload": {"cadence": 1.1, "etat": "RUN"},
        }

    def get_raw_stats(self) -> dict[str, int]:
        return {
            "telemetry": 270,
            "state_events": 27,
            "production_events": 12,
            "alarms": 1,
            "rejected_messages": 0,
        }


class FakeIngestor:
    connected = True
    queue_size = 0


def test_validate_telemetry_and_state_and_production() -> None:
    mid = str(uuid4())
    tel = json.dumps(
        {
            "message_id": mid,
            "machine_id": "L1-RB03",
            "ligne": "L1",
            "timestamp": "2026-11-09T07:15:05Z",
            "mesures": {"temperature": 72.4, "vibration": 1.3, "courant": 12.8},
            "cadence": 1.1,
            "etat": "RUN",
        }
    ).encode("utf-8")
    msg_type, model, _ = validate_mqtt_payload("usine/L1/L1-RB03/telemetry", tel)
    assert msg_type == "telemetry"
    assert model.machine_id == "L1-RB03"

    prod = json.dumps(
        {
            "message_id": str(uuid4()),
            "machine_id": "L2-CB01",
            "ligne": "L2",
            "timestamp": "2026-11-09T07:16:00Z",
            "variante": "BERLINE",
            "resultat": "REBUT",
            "code_defaut": "D04",
        }
    ).encode("utf-8")
    msg_type, _, _ = validate_mqtt_payload("usine/L2/L2-CB01/production", prod)
    assert msg_type == "production"


def test_validate_rejects_bad_json_or_topic_mismatch() -> None:
    with pytest.raises(ValueError):
        validate_mqtt_payload("usine/L1/L1-RB03/telemetry", b"{not-json")

    mismatch = json.dumps(
        {
            "message_id": str(uuid4()),
            "machine_id": "L1-RB01",
            "ligne": "L1",
            "timestamp": "2026-11-09T07:15:05Z",
            "etat": "RUN",
            "code_arret": None,
        }
    ).encode("utf-8")
    with pytest.raises(ValueError):
        validate_mqtt_payload("usine/L1/L1-RB03/state", mismatch)


def test_api_endpoints() -> None:
    cfg = ApiConfig(seeds_dir=ROOT / "dbt" / "seeds")
    app = create_app(
        cfg=cfg,
        repo=FakeRepo(healthy=True),  # type: ignore[arg-type]
        ingestor=FakeIngestor(),  # type: ignore[arg-type]
        manage_lifecycle=False,
    )
    client = TestClient(app)

    res = client.get("/health")
    assert res.status_code == 200
    assert res.json()["status"] == "ok"

    machines = client.get("/machines")
    assert machines.status_code == 200
    assert len(machines.json()) == 27

    latest = client.get("/measures/latest?machine_id=L1-RB03")
    assert latest.status_code == 200
    assert latest.json()["machine_id"] == "L1-RB03"

    missing = client.get("/measures/latest?machine_id=INCONNUE")
    assert missing.status_code == 404

    stats = client.get("/stats")
    assert stats.status_code == 200
    assert stats.json()["telemetry"] == 270
