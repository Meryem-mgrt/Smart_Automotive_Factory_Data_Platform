"""Moteur de simulation de l'usine (calendrier, production, pannes et anomalies)."""

import random
from dataclasses import dataclass, field
from datetime import UTC, datetime, time, timedelta
from typing import Any
from uuid import uuid4
from zoneinfo import ZoneInfo

from sf_simulator.seeds import FactoryCatalog, MachineSpec, SensorProfile


@dataclass(frozen=True)
class ScenarioSpec:
    """Définition d'un scénario d'anomalie injectable."""

    name: str
    measure_key: str | None
    stop_code: str | None
    alarm_code: str
    drift_delta: float


SCENARIOS: dict[str, ScenarioSpec] = {
    "temp_drift": ScenarioSpec("temp_drift", "temperature", "S02", "ALM_TEMP_HIGH", 28.0),
    "bearing_wear": ScenarioSpec("bearing_wear", "vibration", "S01", "ALM_VIB_HIGH", 4.5),
    "overcurrent": ScenarioSpec("overcurrent", "courant", "S02", "ALM_CURR_HIGH", 10.0),
    "pressure_leak": ScenarioSpec("pressure_leak", "pression", "S01", "ALM_PRES_LOW", -3.2),
    "quality_burst": ScenarioSpec("quality_burst", None, None, "ALM_QUAL_BURST", 0.0),
}

BASE_SCRAP_RATE_BY_LINE: dict[str, float] = {"L1": 0.015, "L2": 0.025, "L3": 0.010}
PLANNED_BREAKS: tuple[tuple[time, time], ...] = (
    (time(10, 0), time(10, 30)),
    (time(18, 0), time(18, 30)),
)


@dataclass(frozen=True)
class MqttMessage:
    """Message prêt à être publié sur Mosquitto."""

    topic: str
    payload: dict[str, Any]


@dataclass
class MachineRuntime:
    """État interne d'une machine entre deux pas de simulation."""

    spec: MachineSpec
    state: str = "STOP"
    stop_code: str | None = None
    piece_elapsed_s: float = 0.0
    current_cycle_s: float = 0.0
    micro_stop_remaining_s: float = 0.0
    scenario: ScenarioSpec | None = None
    scenario_phase: str = "normal"  # normal | degrading | fault | quality_burst
    phase_elapsed_s: float = 0.0
    phase_duration_s: float = 0.0
    fault_duration_s: float = 0.0
    alarm_cooldowns: dict[str, datetime] = field(default_factory=dict)


def _utc_iso(ts: datetime) -> str:
    return ts.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _is_factory_open(local_dt: datetime) -> bool:
    t = local_dt.time()
    return time(6, 0) <= t < time(22, 0)


def _is_planned_break(local_dt: datetime) -> bool:
    t = local_dt.time()
    return any(start <= t < end for start, end in PLANNED_BREAKS)


def _current_variant(local_dt: datetime) -> str:
    block = max(0, (local_dt.hour - 6) // 2)
    return "BERLINE" if block % 2 == 0 else "SUV"


class FactorySimulator:
    """Simule les 27 machines et retourne les messages MQTT par pas de temps."""

    def __init__(
        self,
        catalog: FactoryCatalog,
        topic_root: str = "usine",
        interval_seconds: int = 5,
        anomaly_rate: float = 0.02,
        tz_name: str = "Europe/Paris",
        seed: int | None = None,
    ) -> None:
        self.catalog = catalog
        self.topic_root = topic_root
        self.interval_seconds = interval_seconds
        self.anomaly_rate = anomaly_rate
        self.tz = ZoneInfo(tz_name)
        self.rng = random.Random(seed)
        self.runtimes = [MachineRuntime(spec=m) for m in catalog.machines]

    def _topic(self, spec: MachineSpec, msg_type: str) -> str:
        return f"{self.topic_root}/{spec.line_id}/{spec.machine_id}/{msg_type}"

    def _base_payload(self, spec: MachineSpec, ts: datetime) -> dict[str, Any]:
        return {
            "message_id": str(uuid4()),
            "machine_id": spec.machine_id,
            "ligne": spec.line_id,
            "timestamp": _utc_iso(ts),
        }

    def _set_state(
        self,
        rt: MachineRuntime,
        new_state: str,
        stop_code: str | None,
        ts: datetime,
        out: list[MqttMessage],
    ) -> None:
        if rt.state == new_state and rt.stop_code == stop_code:
            return
        rt.state = new_state
        rt.stop_code = stop_code
        payload = self._base_payload(rt.spec, ts) | {
            "etat": new_state,
            "code_arret": stop_code,
        }
        out.append(MqttMessage(self._topic(rt.spec, "state"), payload))

    def _eligible_scenarios(self, spec: MachineSpec) -> list[ScenarioSpec]:
        keys = {s.measure_key for s in spec.sensors}
        return [
            sc
            for sc in SCENARIOS.values()
            if sc.measure_key is None or sc.measure_key in keys
        ]

    def _maybe_start_scenario(self, rt: MachineRuntime, ts: datetime, out: list[MqttMessage]) -> None:
        if rt.scenario is not None or rt.state != "RUN":
            return
        # Probabilité ramenée au pas de temps à partir du taux horaire configuré
        p_tick = 1.0 - (1.0 - self.anomaly_rate) ** (self.interval_seconds / 3600.0)
        if self.rng.random() >= p_tick:
            return
        sc = self.rng.choice(self._eligible_scenarios(rt.spec))
        rt.scenario = sc
        rt.phase_elapsed_s = 0.0
        if sc.name == "quality_burst":
            rt.scenario_phase = "quality_burst"
            rt.phase_duration_s = self.rng.uniform(15 * 60, 30 * 60)
            self._emit_alarm(rt, ts, "WARNING", sc.alarm_code, "Rafale de rebuts détectée", out)
        else:
            rt.scenario_phase = "degrading"
            rt.phase_duration_s = self.rng.uniform(20 * 60, 60 * 60)
            rt.fault_duration_s = self.rng.uniform(10 * 60, 40 * 60)

    def _advance_scenario(self, rt: MachineRuntime, dt_s: float, ts: datetime, out: list[MqttMessage]) -> None:
        if rt.scenario is None:
            return
        rt.phase_elapsed_s += dt_s
        if rt.scenario_phase == "degrading" and rt.phase_elapsed_s >= rt.phase_duration_s:
            rt.scenario_phase = "fault"
            rt.phase_elapsed_s = 0.0
            rt.phase_duration_s = rt.fault_duration_s
            self._set_state(rt, "FAULT", rt.scenario.stop_code, ts, out)
            self._emit_alarm(
                rt,
                ts,
                "CRITICAL",
                rt.scenario.alarm_code,
                f"Panne suite au scénario {rt.scenario.name}",
                out,
            )
        elif rt.scenario_phase in {"fault", "quality_burst"} and rt.phase_elapsed_s >= rt.phase_duration_s:
            rt.scenario = None
            rt.scenario_phase = "normal"
            rt.phase_elapsed_s = 0.0
            rt.phase_duration_s = 0.0
            self._set_state(rt, "RUN", None, ts, out)

    def _emit_alarm(
        self,
        rt: MachineRuntime,
        ts: datetime,
        severity: str,
        alarm_code: str,
        message: str,
        out: list[MqttMessage],
    ) -> None:
        key = f"{alarm_code}:{severity}"
        last = rt.alarm_cooldowns.get(key)
        if last is not None and (ts - last) < timedelta(seconds=60):
            return
        rt.alarm_cooldowns[key] = ts
        payload = self._base_payload(rt.spec, ts) | {
            "gravite": severity,
            "code_alarme": alarm_code,
            "message": message,
        }
        out.append(MqttMessage(self._topic(rt.spec, "alarm"), payload))

    def _sample_sensor(self, rt: MachineRuntime, sensor: SensorProfile) -> float:
        mid = (sensor.normal_min + sensor.normal_max) / 2.0
        half_span = (sensor.normal_max - sensor.normal_min) / 2.0
        if rt.state in {"STOP", "IDLE"}:
            # Valeurs au repos (température ambiante, vibration/courant/pression nuls ou bas)
            idle_val = sensor.normal_min * 0.4 if sensor.measure_key == "temperature" else 0.0
            return round(max(0.0, idle_val + self.rng.gauss(0.0, 0.15)), 2)

        value = mid + self.rng.gauss(0.0, half_span * 0.28)
        if rt.scenario and rt.scenario.measure_key == sensor.measure_key:
            progress = min(1.0, rt.phase_elapsed_s / max(1.0, rt.phase_duration_s))
            factor = progress if rt.scenario_phase == "degrading" else 1.0
            value += rt.scenario.drift_delta * factor
        return round(max(0.0, value), 2)

    def _check_sensor_alarms(
        self,
        rt: MachineRuntime,
        measures: dict[str, float],
        ts: datetime,
        out: list[MqttMessage],
    ) -> None:
        if rt.state in {"STOP", "IDLE"}:
            return
        for sensor in rt.spec.sensors:
            val = measures[sensor.measure_key]
            span = max(0.1, sensor.normal_max - sensor.normal_min)
            if val > sensor.normal_max or val < sensor.normal_min:
                overshoot = max(val - sensor.normal_max, sensor.normal_min - val)
                severity = "CRITICAL" if overshoot > 0.30 * span else "WARNING"
                code = f"ALM_{sensor.measure_key.upper()}"
                self._emit_alarm(
                    rt,
                    ts,
                    severity,
                    code,
                    f"{sensor.measure_key}={val} {sensor.unit} hors plage [{sensor.normal_min}, {sensor.normal_max}]",
                    out,
                )

    def _advance_production(
        self,
        rt: MachineRuntime,
        dt_s: float,
        variant: str,
        ts: datetime,
        out: list[MqttMessage],
    ) -> float:
        if rt.state != "RUN":
            return 0.0
        factor = self.catalog.cycle_factors.get(variant, 1.0)
        if rt.current_cycle_s <= 0.0:
            rt.current_cycle_s = rt.spec.theoretical_cycle_s * factor * (1.0 + self.rng.uniform(0.0, 0.12))
        rt.piece_elapsed_s += dt_s
        while rt.piece_elapsed_s >= rt.current_cycle_s:
            rt.piece_elapsed_s -= rt.current_cycle_s
            scrap_rate = 0.30 if rt.scenario_phase == "quality_burst" else BASE_SCRAP_RATE_BY_LINE.get(rt.spec.line_id, 0.02)
            is_scrap = self.rng.random() < scrap_rate
            defect_code = (
                self.rng.choice(self.catalog.defects_by_line[rt.spec.line_id])
                if is_scrap and rt.spec.line_id in self.catalog.defects_by_line
                else None
            )
            payload = self._base_payload(rt.spec, ts) | {
                "variante": variant,
                "resultat": "REBUT" if is_scrap else "BON",
                "code_defaut": defect_code,
            }
            out.append(MqttMessage(self._topic(rt.spec, "production"), payload))
            rt.current_cycle_s = rt.spec.theoretical_cycle_s * factor * (1.0 + self.rng.uniform(0.0, 0.12))
        return round(60.0 / rt.current_cycle_s, 2)

    def step(self, sim_ts: datetime) -> list[MqttMessage]:
        """Exécute un pas de simulation et renvoie tous les messages MQTT générés."""
        local_dt = sim_ts.astimezone(self.tz)
        dt_s = float(self.interval_seconds)
        messages: list[MqttMessage] = []

        if not _is_factory_open(local_dt):
            for rt in self.runtimes:
                rt.scenario = None
                rt.scenario_phase = "normal"
                rt.micro_stop_remaining_s = 0.0
                self._set_state(rt, "STOP", None, sim_ts, messages)
            return messages

        in_break = _is_planned_break(local_dt)
        variant = _current_variant(local_dt)

        for rt in self.runtimes:
            if in_break:
                self._set_state(rt, "STOP", "S08", sim_ts, messages)
            elif rt.state == "STOP":
                if rt.stop_code == "S05" and rt.micro_stop_remaining_s > 0:
                    rt.micro_stop_remaining_s -= dt_s
                    if rt.micro_stop_remaining_s <= 0:
                        self._set_state(rt, "RUN", None, sim_ts, messages)
                else:
                    self._set_state(rt, "RUN", None, sim_ts, messages)

            if not in_break:
                self._maybe_start_scenario(rt, sim_ts, messages)
                self._advance_scenario(rt, dt_s, sim_ts, messages)
                if (
                    rt.state == "RUN"
                    and rt.scenario is None
                    and self.rng.random() < (dt_s / 3600.0)
                ):
                    # ~1 micro-arrêt (S05) par heure et par machine (30 à 120 s)
                    rt.micro_stop_remaining_s = self.rng.uniform(30.0, 120.0)
                    self._set_state(rt, "STOP", "S05", sim_ts, messages)

            measures = {s.measure_key: self._sample_sensor(rt, s) for s in rt.spec.sensors}
            self._check_sensor_alarms(rt, measures, sim_ts, messages)
            cadence = self._advance_production(rt, dt_s, variant, sim_ts, messages)

            minutes_to_fault = (
                round(max(0.0, rt.phase_duration_s - rt.phase_elapsed_s) / 60.0, 2)
                if rt.scenario and rt.scenario_phase == "degrading"
                else None
            )
            telemetry_payload = self._base_payload(rt.spec, sim_ts) | {
                "mesures": measures,
                "cadence": cadence,
                "etat": rt.state,
                "sim": {
                    "scenario": rt.scenario.name if rt.scenario else None,
                    "phase": rt.scenario_phase,
                    "minutes_to_fault": minutes_to_fault,
                    "quality_burst": rt.scenario_phase == "quality_burst",
                },
            }
            messages.append(MqttMessage(self._topic(rt.spec, "telemetry"), telemetry_payload))

        return messages
