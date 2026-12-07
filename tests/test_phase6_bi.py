"""Tests structurels de la Phase 6 (Power BI & accès lecture seule)."""

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_powerbi_docs_and_dax_exist() -> None:
    readme = (ROOT / "powerbi" / "README.md").read_text(encoding="utf-8")
    dax = (ROOT / "powerbi" / "dax_measures.dax").read_text(encoding="utf-8")
    assert "bi_reader" in readme
    assert "oee_by_machine_shift" in readme
    assert "machine_health_latest" in readme
    assert "TRS OEE" in dax and "DIVIDE" in dax


def test_check_phase6_script_exists() -> None:
    script = (ROOT / "scripts" / "check_phase6.sh").read_text(encoding="utf-8")
    assert "bi_reader" in script and "raw.telemetry" in script
