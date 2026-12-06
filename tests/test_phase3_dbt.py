"""Tests structurels de la Phase 3 (DBT + DAGs Airflow + câblage Docker)."""

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]  # racine du dépôt
DBT_DIR = ROOT / "dbt"  # projet DBT
DAGS_DIR = ROOT / "airflow" / "dags"  # dossier des DAG Airflow


def _dag_ids(dag_file: str) -> set[str]:
    """Retourne toutes les chaînes littérales d'un fichier DAG (sert à retrouver les dag_id)."""
    source = (DAGS_DIR / dag_file).read_text(encoding="utf-8")  # lit le fichier
    tree = ast.parse(source, filename=dag_file)  # vérifie aussi que la syntaxe Python est valide
    return {
        node.value
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant) and isinstance(node.value, str)
    }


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
    assert (DBT_DIR / "macros" / "test_unique_combination.sql").is_file()


def test_airflow_dags_parse_cleanly() -> None:
    assert "dbt_factory_pipeline" in _dag_ids("dbt_factory_pipeline.py")
    assert "dbt_seed_refs" in _dag_ids("dbt_seed_refs.py")


def test_pipeline_dag_does_not_reload_seeds() -> None:
    """Les seeds sont dans un DAG séparé : le pipeline de 30 min ne doit plus les recréer."""
    source = (DAGS_DIR / "dbt_factory_pipeline.py").read_text(encoding="utf-8")
    assert "dbt seed" not in source


def test_airflow_image_is_built_with_dbt() -> None:
    """Sans `build:` sur le bloc commun Airflow, la commande dbt n'existe pas dans le conteneur."""
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    common_block = compose.split("x-airflow-common:")[1].split("services:")[0]  # bloc réutilisable
    assert "build:" in common_block
    assert "context: ./airflow" in common_block
    dockerfile = (ROOT / "airflow" / "Dockerfile").read_text(encoding="utf-8")
    assert "dbt-postgres" in dockerfile


def test_dbt_schemas_use_data_tests_key() -> None:
    """La clé `tests:` est dépréciée depuis dbt 1.8 : on utilise `data_tests:`."""
    for schema in (DBT_DIR / "models").rglob("schema.yml"):
        for line in schema.read_text(encoding="utf-8").splitlines():
            assert line.strip().split(":")[0] != "tests", f"clé 'tests:' dans {schema}"