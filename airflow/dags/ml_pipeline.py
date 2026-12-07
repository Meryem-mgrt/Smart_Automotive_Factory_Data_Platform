"""Phase 5 : entraînement quotidien et scoring toutes les 30 min des modèles IA."""

from datetime import timedelta  # délai entre deux tentatives

import pendulum  # dates avec fuseau
from airflow.exceptions import AirflowSkipException  # pour sauter une tâche proprement
from airflow.operators.python import PythonOperator  # exécute une fonction Python
from airflow.providers.postgres.hooks.postgres import PostgresHook  # accès PostgreSQL

from airflow import DAG  # objet DAG

CONN_ID = "factory_db"  # connexion Airflow utilisée par tous les DAG
MIN_ROWS_PER_MACHINE = 30  # il faut au moins 30 fenêtres (2 h 30) pour entraîner une machine
MIN_POSITIVES = 10  # il faut au moins 10 fenêtres « avant panne » pour entraîner XGBoost
MEDIUM_THRESHOLD = 0.5  # probabilité à partir de laquelle le risque est « medium »
HIGH_THRESHOLD = 0.8  # probabilité à partir de laquelle le risque est « high »


def train_anomaly():
    """Un IsolationForest par machine, appris sur ses capteurs actifs en fonctionnement normal."""
    from ml_common import active_sensor_cols, load_buckets, save_model
    from sklearn.ensemble import IsolationForest  # import ici : parsing du DAG plus rapide
    from sklearn.impute import SimpleImputer
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import StandardScaler

    hook = PostgresHook(postgres_conn_id=CONN_ID)
    df = load_buckets(hook)  # tout l'historique « sain »
    models = {}
    for machine_id, grp in df.groupby("machine_id"):
        cols = active_sensor_cols(grp)
        if len(grp) < MIN_ROWS_PER_MACHINE or not cols:
            continue  # pas assez de données ou aucun capteur actif
        pipe = Pipeline([
            ("imputer", SimpleImputer(strategy="median")),
            ("scaler", StandardScaler()),  # met les capteurs à la même échelle
            ("iforest", IsolationForest(n_estimators=100, contamination=0.02, random_state=42)),
        ])
        pipe.fit(grp[cols])  # apprend ce qu'est un comportement normal
        models[machine_id] = (cols, pipe)
    if not models:
        raise AirflowSkipException("Pas assez de télémétrie : laisse tourner le simulateur.")
    save_model(hook, "anomaly_iforest", models, {"machines": len(models), "rows": int(len(df))})
    print(f"Modèle d'anomalies entraîné pour {len(models)} machines ({len(df)} lignes).")


def train_failure():
    """XGBoost : probabilité de panne dans les 2 prochaines heures."""
    from ml_common import (
        FAIL_FEATURES,
        add_failure_label,
        add_rolling_features,
        load_buckets,
        save_model,
    )
    from sklearn.metrics import average_precision_score, roc_auc_score
    from xgboost import XGBClassifier

    hook = PostgresHook(postgres_conn_id=CONN_ID)
    df = load_buckets(hook)
    if df.empty:
        raise AirflowSkipException("Aucune télémétrie.")
    df = add_failure_label(add_rolling_features(df), hook)  # variables + étiquette
    positives = int(df["label"].sum())
    if positives < MIN_POSITIVES:
        raise AirflowSkipException(f"Seulement {positives} exemples de pré-panne (minimum {MIN_POSITIVES}).")
    df = df.sort_values("bucket_5min").reset_index(drop=True)  # tri chronologique
    cut = int(len(df) * 0.8)  # 80 % passé pour apprendre, 20 % plus récent pour tester
    train, test = df.iloc[:cut], df.iloc[cut:]
    pos, neg = int(train["label"].sum()), int((train["label"] == 0).sum())
    model = XGBClassifier(
        n_estimators=150, max_depth=4, learning_rate=0.1,
        scale_pos_weight=neg / max(pos, 1),  # les pannes sont rares : on compense
        eval_metric="logloss", n_jobs=2, random_state=42,
    )
    model.fit(train[FAIL_FEATURES], train["label"])
    metrics = {"rows": int(len(df)), "positives": positives}
    if test["label"].nunique() == 2:  # l'AUC n'existe que si le test contient les 2 classes
        proba = model.predict_proba(test[FAIL_FEATURES])[:, 1]
        metrics["roc_auc"] = float(roc_auc_score(test["label"], proba))
        metrics["avg_precision"] = float(average_precision_score(test["label"], proba))
    save_model(hook, "failure_xgb", model, metrics)
    print(f"Modèle de panne entraîné : {metrics}")


def score_anomaly():
    """Note les fenêtres récentes (2 h) et enregistre le score dans ml.anomaly_scores."""
    from ml_common import load_buckets, load_model
    from psycopg2.extras import execute_values  # insertion de plusieurs lignes d'un coup

    hook = PostgresHook(postgres_conn_id=CONN_ID)
    models = load_model(hook, "anomaly_iforest")
    if models is None:
        raise AirflowSkipException("Modèle d'anomalies pas encore entraîné.")
    df = load_buckets(hook, hours=2)
    rows = []
    for machine_id, grp in df.groupby("machine_id"):
        entry = models.get(machine_id)
        if entry is None:
            continue  # machine inconnue du modèle
        cols, pipe = entry
        scores = -pipe.decision_function(grp[cols])  # on inverse : grand = anormal
        flags = pipe.predict(grp[cols]) == -1  # -1 = anomalie pour IsolationForest
        for ts, score, flag in zip(grp["bucket_5min"], scores, flags):
            rows.append((machine_id, ts.to_pydatetime(), float(score), bool(flag)))
    if not rows:
        raise AirflowSkipException("Aucune fenêtre récente à noter (le simulateur tourne ?).")
    with hook.get_conn() as conn, conn.cursor() as cur:
        execute_values(
            cur,
            "INSERT INTO ml.anomaly_scores (machine_id, bucket_5min, anomaly_score, is_anomaly) VALUES %s "
            "ON CONFLICT (machine_id, bucket_5min) DO UPDATE SET "
            "anomaly_score = EXCLUDED.anomaly_score, is_anomaly = EXCLUDED.is_anomaly, scored_at = now()",
            rows,
        )
    print(f"{len(rows)} fenêtres notées.")


def score_failure():
    """Probabilité de panne par machine, calculée sur sa dernière fenêtre."""
    from ml_common import FAIL_FEATURES, add_rolling_features, load_buckets, load_model
    from psycopg2.extras import execute_values

    hook = PostgresHook(postgres_conn_id=CONN_ID)
    model = load_model(hook, "failure_xgb")
    if model is None:
        raise AirflowSkipException("Modèle de panne pas encore entraîné.")
    df = load_buckets(hook, hours=3)  # 3 h pour avoir la tendance sur 1 h
    if df.empty:
        raise AirflowSkipException("Aucune fenêtre récente.")
    last = add_rolling_features(df).groupby("machine_id").tail(1)  # dernière fenêtre de chaque machine
    probas = model.predict_proba(last[FAIL_FEATURES])[:, 1]
    rows = []
    for machine_id, ts, p in zip(last["machine_id"], last["bucket_5min"], probas):
        level = "high" if p >= HIGH_THRESHOLD else "medium" if p >= MEDIUM_THRESHOLD else "low"
        rows.append((machine_id, ts.to_pydatetime(), float(p), level))
    with hook.get_conn() as conn, conn.cursor() as cur:
        execute_values(
            cur,
            "INSERT INTO ml.failure_predictions (machine_id, as_of_bucket, fail_proba, risk_level) VALUES %s "
            "ON CONFLICT (machine_id, as_of_bucket) DO UPDATE SET "
            "fail_proba = EXCLUDED.fail_proba, risk_level = EXCLUDED.risk_level, scored_at = now()",
            rows,
        )
    print(f"{len(rows)} machines évaluées.")


def enqueue_predictive_maintenance():
    """Met en file Odoo les alertes IA de risque élevé (idempotent par machine et par jour)."""
    hook = PostgresHook(postgres_conn_id=CONN_ID)
    exists = hook.get_first("SELECT to_regclass('odoo_sync.maintenance_requests')")
    if not exists or exists[0] is None:
        raise AirflowSkipException("Table odoo_sync.maintenance_requests absente.")
    sql = """
        INSERT INTO odoo_sync.maintenance_requests
            (source_key, machine_id, line_id, request_type, source, title, description, priority)
        SELECT
            'ml:' || h.machine_id || ':' || to_char(h.as_of_bucket AT TIME ZONE 'Europe/Paris', 'YYYYMMDD'),
            h.machine_id,
            m.line_id,
            'predictive',
            'ML',
            'Alerte IA prédictive ' || h.machine_id,
            'Probabilité de panne à 2h : ' || round((h.fail_proba * 100)::numeric, 1)
                || ' % | Anomalies (1h) : ' || h.anomalies_last_hour,
            3
        FROM ml.machine_health_latest h
        LEFT JOIN marts.dim_machines m ON m.machine_id = h.machine_id
        WHERE h.risk_level = 'high'
        ON CONFLICT (source_key) DO NOTHING
        RETURNING request_id
    """
    with hook.get_conn() as conn, conn.cursor() as cur:
        cur.execute(sql)
        inserted = cur.fetchall()
    print(f"{len(inserted)} demande(s) de maintenance prédictive mise(s) en file Odoo.")


default_args = {"retries": 1, "retry_delay": timedelta(minutes=2)}  # une relance en cas d'échec

with DAG(
    dag_id="ml_train_models",  # entraînement : tous les jours à 02:00 UTC
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["ml"],
) as train_dag:
    t_anom = PythonOperator(task_id="train_anomaly", python_callable=train_anomaly)
    t_fail = PythonOperator(task_id="train_failure", python_callable=train_failure)
    t_anom >> t_fail  # l'un après l'autre (économise la mémoire)

with DAG(
    dag_id="ml_score_machines",  # scoring : à H+10 et H+40, après le pipeline dbt
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    schedule="10,40 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["ml"],
) as score_dag:
    s_anom = PythonOperator(task_id="score_anomaly", python_callable=score_anomaly)
    s_fail = PythonOperator(task_id="score_failure", python_callable=score_failure)
    s_odoo = PythonOperator(
        task_id="enqueue_predictive_maintenance",
        python_callable=enqueue_predictive_maintenance,
    )
    s_anom >> s_fail >> s_odoo
