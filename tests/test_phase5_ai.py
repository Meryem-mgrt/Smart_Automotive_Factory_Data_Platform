"""Tests structurels et unitaires de la Phase 5 (IA sans MLflow)."""

import ast  # vérifie que les fichiers Python sont syntaxiquement valides
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]  # racine du dépôt
sys.path.insert(0, str(ROOT / "airflow" / "plugins"))


def test_ml_files_exist_and_parse() -> None:
    for rel in ("airflow/dags/ml_pipeline.py", "airflow/plugins/ml_common.py"):
        ast.parse((ROOT / rel).read_text(encoding="utf-8"), filename=rel)


def test_ml_dags_declared() -> None:
    source = (ROOT / "airflow/dags/ml_pipeline.py").read_text(encoding="utf-8")
    assert "ml_train_models" in source
    assert "ml_score_machines" in source
    assert "enqueue_predictive_maintenance" in source


def test_ml_tables_declared() -> None:
    sql = (ROOT / "infra/postgres/init/05_ml_tables.sql").read_text(encoding="utf-8")
    for table in (
        "ml.model_store",
        "ml.anomaly_scores",
        "ml.failure_predictions",
        "ml.machine_health_latest",
    ):
        assert table in sql


def test_airflow_image_has_ml_libs() -> None:
    dockerfile = (ROOT / "airflow/Dockerfile").read_text(encoding="utf-8")
    assert "scikit-learn" in dockerfile and "xgboost" in dockerfile


def test_active_sensor_cols_excludes_all_nan_columns() -> None:
    import pandas as pd
    from ml_common import SENSOR_COLS, active_sensor_cols

    # Simule un convoyeur sans température ni pression (tout à NaN)
    df = pd.DataFrame(
        {
            "machine_id": ["L1-CV01", "L1-CV01"],
            "avg_temperature_c": [None, None],
            "max_temperature_c": [None, None],
            "avg_vibration_mms": [1.2, 1.4],
            "max_vibration_mms": [1.5, 1.8],
            "avg_current_a": [12.0, 12.5],
            "max_current_a": [13.0, 13.5],
            "avg_pressure_bar": [None, None],
            "min_pressure_bar": [None, None],
            "avg_cadence_ppm": [1.0, 1.0],
        }
    )
    df[SENSOR_COLS] = df[SENSOR_COLS].astype(float)
    active = active_sensor_cols(df)
    assert "avg_temperature_c" not in active
    assert "avg_pressure_bar" not in active
    assert active == [
        "avg_vibration_mms",
        "max_vibration_mms",
        "avg_current_a",
        "max_current_a",
        "avg_cadence_ppm",
    ]


def test_add_rolling_features_and_failure_label() -> None:
    import pandas as pd
    from ml_common import ROLL_COLS, add_failure_label, add_rolling_features

    class FakeHook:
        def get_records(self, _sql: str):
            return [("L1-RB01", "2026-12-01T09:00:00Z")]

    df = pd.DataFrame(
        {
            "machine_id": ["L1-RB01"] * 4,
            "bucket_5min": pd.to_datetime(
                [
                    "2026-12-01T07:30:00Z",
                    "2026-12-01T07:35:00Z",
                    "2026-12-01T07:40:00Z",
                    "2026-12-01T07:45:00Z",
                ],
                utc=True,
            ),
            "avg_temperature_c": [70.0, 71.0, 72.0, 74.0],
            "max_temperature_c": [71.0, 72.0, 73.0, 75.0],
            "avg_vibration_mms": [1.1, 1.2, 1.3, 1.4],
            "max_vibration_mms": [1.3, 1.4, 1.5, 1.6],
            "avg_current_a": [11.0, 11.5, 12.0, 12.5],
            "max_current_a": [12.0, 12.5, 13.0, 13.5],
            "avg_pressure_bar": [None, None, None, None],
            "min_pressure_bar": [None, None, None, None],
            "avg_cadence_ppm": [1.0, 1.0, 1.0, 1.0],
        }
    )
    feat_df = add_rolling_features(df)
    assert all(col in feat_df.columns for col in ROLL_COLS)
    labeled = add_failure_label(feat_df, FakeHook())
    assert labeled["label"].tolist() == [1, 1, 1, 1]
