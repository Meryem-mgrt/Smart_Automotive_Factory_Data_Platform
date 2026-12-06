"""Tests structurels de la Phase 3 (DBT + DAG Airflow)."""

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DBT_DIR = ROOT / "dbt"


def test_dbt_required_files_exist() -> None:
    expected_staging = {
        "stg_telemetry.sql",
        "stg_state_events.sql",
        "stg_production.sql",
        "stg_alarms.sql",
        "sources.yml",
        "schema.yml",
    }
    expected_marts = {
        "dim_machines.sql",
        "dim_dates.sql",
        "dim_stop_reasons.sql",
        "fct_production.sql",
        "fct_stops.sql",
        "fct_telemetry_5min.sql",
        "oee_by_machine_shift.sql",
        "oee_by_line_day.sql",
        "mtbf_mttr_by_machine.sql",
        "pareto_stops_by_code.sql",
        "pareto_defects_by_code.sql",
        "schema.yml",
        "sources_ref.yml",
    }
    staging_files = {p.name for p in (DBT_DIR / "models" / "staging").iterdir()}
    marts_files = {p.name for p in (DBT_DIR / "models" / "marts").iterdir()}

    assert expected_staging.issubset(staging_files)
    assert expected_marts.issubset(marts_files)
    assert (DBT_DIR / "dbt_project.yml").is_file()
    assert (DBT_DIR / "profiles.yml").is_file()
    assert (DBT_DIR / "macros" / "test_accepted_range.sql").is_file()


def test_airflow_dag_parses_cleanly() -> None:
    dag_path = ROOT / "airflow" / "dags" / "dbt_factory_pipeline.py"
    source = dag_path.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(dag_path))
    assert any(
        isinstance(node, ast.Constant) and node.value == "dbt_factory_pipeline"
        for node in ast.walk(tree)
    )
