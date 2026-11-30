"""Tests unitaires du simulateur IoT (Phase 2)."""

import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "simulator"))

from sf_simulator.engine import FactorySimulator  # noqa: E402
from sf_simulator.seeds import load_catalog  # noqa: E402

SEEDS_DIR = ROOT / "dbt" / "seeds"


def test_catalog_loads_27_machines() -> None:
    catalog = load_catalog(SEEDS_DIR)
    assert len(catalog.machines) == 27
    assert catalog.cycle_factors["BERLINE"] == 1.0
    assert catalog.cycle_factors["SUV"] == 1.1


def test_simulator_night_closure_emits_no_telemetry() -> None:
    catalog = load_catalog(SEEDS_DIR)
    sim = FactorySimulator(catalog=catalog, tz_name="Europe/Paris", seed=42)
    # 02:00 UTC+1 (01:00 UTC en novembre) -> usine fermée
    night_ts = datetime(2026, 11, 9, 1, 0, 0, tzinfo=UTC)
    messages = sim.step(night_ts)
    assert messages == []
    assert not any(m.topic.endswith("/telemetry") for m in messages)


def test_simulator_open_shift_produces_telemetry_and_production() -> None:
    catalog = load_catalog(SEEDS_DIR)
    sim = FactorySimulator(catalog=catalog, anomaly_rate=0.0, tz_name="Europe/Paris", seed=7)
    # 08:00 Paris = 07:00 UTC en novembre
    ts = datetime(2026, 11, 9, 7, 0, 0, tzinfo=UTC)

    all_msgs = []
    # 18 pas de 5s = 90s -> assez pour au moins une pièce par machine
    for _ in range(18):
        all_msgs.extend(sim.step(ts))
        ts += timedelta(seconds=5)

    telemetry = [m for m in all_msgs if m.topic.endswith("/telemetry")]
    production = [m for m in all_msgs if m.topic.endswith("/production")]
    states = [m for m in all_msgs if m.topic.endswith("/state")]

    assert len(telemetry) == 27 * 18
    assert len(states) >= 27  # passage initial STOP -> RUN
    assert len(production) >= 27
    sample = telemetry[0].payload
    assert "sim" in sample
    assert sample["sim"]["phase"] == "normal"


def test_simulator_planned_break_s08() -> None:
    catalog = load_catalog(SEEDS_DIR)
    sim = FactorySimulator(catalog=catalog, anomaly_rate=0.0, tz_name="Europe/Paris", seed=1)
    # 10:05 Paris = 09:05 UTC en novembre -> pause planifiée S08
    break_ts = datetime(2026, 11, 9, 9, 5, 0, tzinfo=UTC)
    msgs = sim.step(break_ts)
    states = [m for m in msgs if m.topic.endswith("/state")]
    assert len(states) == 27
    assert all(m.payload["etat"] == "STOP" and m.payload["code_arret"] == "S08" for m in states)


def test_simulator_anomaly_rate_one_triggers_scenarios() -> None:
    catalog = load_catalog(SEEDS_DIR)
    sim = FactorySimulator(catalog=catalog, anomaly_rate=1.0, tz_name="Europe/Paris", seed=99)
    ts = datetime(2026, 11, 9, 7, 0, 0, tzinfo=UTC)
    # Au premier pas, passage à RUN ; ensuite, des anomalies démarrent
    sim.step(ts)
    triggered = False
    for i in range(1, 20):
        msgs = sim.step(ts + timedelta(seconds=5 * i))
        for m in msgs:
            if m.topic.endswith("/telemetry") and m.payload["sim"]["scenario"] is not None:
                triggered = True
                break
        if triggered:
            break
    assert triggered
