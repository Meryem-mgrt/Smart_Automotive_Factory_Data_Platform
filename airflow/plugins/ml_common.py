"""Fonctions communes à l'entraînement et au scoring IA (Phase 5)."""

import io  # tampon mémoire pour sérialiser les modèles
import json  # pour écrire les métriques en JSON

import pandas as pd  # tableaux de données

# Mesures capteurs utilisées par le modèle d'anomalies (colonnes de marts.fct_telemetry_5min)
SENSOR_COLS = [
    "avg_temperature_c", "max_temperature_c",
    "avg_vibration_mms", "max_vibration_mms",
    "avg_current_a", "max_current_a",
    "avg_pressure_bar", "min_pressure_bar",
    "avg_cadence_ppm",
]
# Capteurs sur lesquels on calcule des tendances (moyenne glissante sur 1 h)
ROLL_SRC = ["avg_temperature_c", "avg_vibration_mms", "avg_current_a", "avg_pressure_bar"]
WINDOW = 12  # 12 fenêtres de 5 min = 1 heure
HORIZON = pd.Timedelta(hours=2)  # on prédit une panne dans les 2 prochaines heures
# Colonnes de tendance créées par add_rolling_features
ROLL_COLS = [f"{c}_{suffix}" for c in ROLL_SRC for suffix in ("roll_mean", "roll_std", "delta")]
# Variables finales du modèle de panne
FAIL_FEATURES = SENSOR_COLS + ROLL_COLS


def active_sensor_cols(df: pd.DataFrame) -> list[str]:
    """Retourne les colonnes capteurs qui ont au moins une mesure non nulle pour cette machine."""
    return [c for c in SENSOR_COLS if c in df.columns and df[c].notna().any()]


def load_buckets(hook, hours=None):
    """Lit les fenêtres de 5 min où la machine tourne sans panne ; hours=None = tout l'historique."""
    # Filtre relatif à la dernière fenêtre disponible (compatible avec SIM_SPEEDUP=60)
    time_filter = (
        f"AND bucket_5min >= (SELECT max(bucket_5min) - interval '{int(hours)} hours' "
        "FROM marts.fct_telemetry_5min)"
        if hours
        else ""
    )
    sql = f"""
        SELECT machine_id, bucket_5min, {', '.join(SENSOR_COLS)}
        FROM marts.fct_telemetry_5min
        WHERE run_samples > 0 AND fault_samples = 0 {time_filter}
        ORDER BY machine_id, bucket_5min
    """
    rows = hook.get_records(sql)  # liste de tuples
    df = pd.DataFrame(rows, columns=["machine_id", "bucket_5min"] + SENSOR_COLS)
    if df.empty:
        return df
    df[SENSOR_COLS] = df[SENSOR_COLS].astype(float)  # Decimal -> float
    df["bucket_5min"] = pd.to_datetime(df["bucket_5min"], utc=True).astype("datetime64[ns, UTC]")
    return df


def add_rolling_features(df):
    """Ajoute moyenne, écart-type et écart à la moyenne sur la dernière heure, par machine."""
    df = df.sort_values(["machine_id", "bucket_5min"]).reset_index(drop=True)
    grouped = df.groupby("machine_id")
    for col in ROLL_SRC:
        df[f"{col}_roll_mean"] = grouped[col].transform(lambda s: s.rolling(WINDOW, min_periods=3).mean())
        df[f"{col}_roll_std"] = grouped[col].transform(lambda s: s.rolling(WINDOW, min_periods=3).std())
        df[f"{col}_delta"] = df[col] - df[f"{col}_roll_mean"]  # valeur actuelle vs tendance
    df[ROLL_COLS] = df[ROLL_COLS].fillna(0.0)  # début d'historique : pas de tendance connue
    return df


def add_failure_label(df, hook):
    """label = 1 si une panne non planifiée (S01/S02) démarre dans les 2 h qui suivent la fenêtre."""
    rows = hook.get_records(
        "SELECT machine_id, stop_start FROM marts.fct_stops "
        "WHERE is_unplanned = 1 AND stop_code IN ('S01', 'S02')"
    )
    stops = pd.DataFrame(rows, columns=["machine_id", "stop_start"])
    if stops.empty:
        df["label"] = 0
        return df
    df = df.copy()
    df["bucket_5min"] = pd.to_datetime(df["bucket_5min"], utc=True).astype("datetime64[ns, UTC]")
    stops["stop_start"] = pd.to_datetime(stops["stop_start"], utc=True).astype("datetime64[ns, UTC]")
    # pour chaque fenêtre, on cherche la prochaine panne de la même machine
    merged = pd.merge_asof(
        df.sort_values("bucket_5min"),
        stops.sort_values("stop_start"),
        left_on="bucket_5min", right_on="stop_start",
        by="machine_id", direction="forward", allow_exact_matches=False,
    )
    merged["label"] = ((merged["stop_start"] - merged["bucket_5min"]) <= HORIZON).astype(int)
    return merged.drop(columns=["stop_start"]).sort_values(["machine_id", "bucket_5min"]).reset_index(drop=True)


def save_model(hook, name, obj, metrics):
    """Sérialise le modèle et l'enregistre dans ml.model_store (on garde les 5 derniers)."""
    import joblib
    import psycopg2

    buffer = io.BytesIO()
    joblib.dump(obj, buffer)  # modèle -> octets
    with hook.get_conn() as conn, conn.cursor() as cur:  # le with-block fait le commit
        cur.execute(
            "INSERT INTO ml.model_store (model_name, metrics, model_bytes) VALUES (%s, %s, %s)",
            (name, json.dumps(metrics), psycopg2.Binary(buffer.getvalue())),
        )
        cur.execute(
            "DELETE FROM ml.model_store WHERE model_name = %s AND trained_at NOT IN "
            "(SELECT trained_at FROM ml.model_store WHERE model_name = %s "
            "ORDER BY trained_at DESC LIMIT 5)",
            (name, name),
        )


def load_model(hook, name):
    """Recharge le modèle le plus récent ; None si aucun n'a encore été entraîné."""
    import joblib

    rows = hook.get_records(
        "SELECT model_bytes FROM ml.model_store WHERE model_name = %s ORDER BY trained_at DESC LIMIT 1",
        parameters=(name,),
    )
    if not rows:
        return None
    return joblib.load(io.BytesIO(bytes(rows[0][0])))  # memoryview -> bytes -> modèle
