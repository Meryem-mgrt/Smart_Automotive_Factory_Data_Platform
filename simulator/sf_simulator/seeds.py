"""Chargement des référentiels CSV (machines, capteurs, variantes, défauts)."""

import csv
from dataclasses import dataclass
from pathlib import Path

MEASURE_KEY_MAP: dict[str, str] = {
    "temperature": "temperature",
    "vibration": "vibration",
    "current": "courant",
    "pressure": "pression",
}


@dataclass(frozen=True)
class SensorProfile:
    """Plage normale d'une mesure pour un type de machine."""

    measure_key: str
    unit: str
    normal_min: float
    normal_max: float


@dataclass(frozen=True)
class MachineSpec:
    """Définition d'une machine issue de machines.csv."""

    machine_id: str
    line_id: str
    machine_type: str
    name: str
    theoretical_cycle_s: float
    sensors: tuple[SensorProfile, ...]


@dataclass(frozen=True)
class FactoryCatalog:
    """Ensemble des référentiels nécessaires au simulateur."""

    machines: tuple[MachineSpec, ...]
    cycle_factors: dict[str, float]
    defects_by_line: dict[str, tuple[str, ...]]


def _read_csv(path: Path) -> list[dict[str, str]]:
    with path.open("r", encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def load_catalog(seeds_dir: Path) -> FactoryCatalog:
    """Charge les CSV depuis `seeds_dir` et assemble le catalogue usine."""
    profiles_by_type: dict[str, list[SensorProfile]] = {}
    for row in _read_csv(seeds_dir / "sensor_profiles.csv"):
        key = MEASURE_KEY_MAP.get(row["measure"], row["measure"])
        profiles_by_type.setdefault(row["machine_type"], []).append(
            SensorProfile(
                measure_key=key,
                unit=row["unit"],
                normal_min=float(row["normal_min"]),
                normal_max=float(row["normal_max"]),
            )
        )

    machines = tuple(
        MachineSpec(
            machine_id=row["machine_id"],
            line_id=row["line_id"],
            machine_type=row["machine_type"],
            name=row["name"],
            theoretical_cycle_s=float(row["theoretical_cycle_s"]),
            sensors=tuple(profiles_by_type.get(row["machine_type"], ())),
        )
        for row in _read_csv(seeds_dir / "machines.csv")
    )

    cycle_factors = {
        row["variant"]: float(row["cycle_factor"])
        for row in _read_csv(seeds_dir / "products.csv")
    }

    defects_tmp: dict[str, list[str]] = {}
    for row in _read_csv(seeds_dir / "defect_codes.csv"):
        defects_tmp.setdefault(row["line_id"], []).append(row["defect_code"])
    defects_by_line = {line: tuple(codes) for line, codes in defects_tmp.items()}

    return FactoryCatalog(
        machines=machines,
        cycle_factors=cycle_factors,
        defects_by_line=defects_by_line,
    )
