-- Schéma ml : déjà créé dans 01_schemas.sql, on s'assure qu'il existe
CREATE SCHEMA IF NOT EXISTS ml;

-- Stock des modèles entraînés (le modèle est sérialisé en binaire avec joblib)
CREATE TABLE IF NOT EXISTS ml.model_store (
    model_name  text        NOT NULL,                 -- 'anomaly_iforest' ou 'failure_xgb'
    trained_at  timestamptz NOT NULL DEFAULT now(),   -- date d'entraînement
    metrics     jsonb,                                -- scores du modèle (AUC, nb de lignes...)
    model_bytes bytea       NOT NULL,                 -- le modèle lui-même
    PRIMARY KEY (model_name, trained_at)
);

-- Score d'anomalie par machine et par fenêtre de 5 minutes
CREATE TABLE IF NOT EXISTS ml.anomaly_scores (
    machine_id    text             NOT NULL,
    bucket_5min   timestamptz      NOT NULL,
    anomaly_score double precision NOT NULL,          -- plus il est grand, plus c'est anormal
    is_anomaly    boolean          NOT NULL,
    scored_at     timestamptz      NOT NULL DEFAULT now(),
    PRIMARY KEY (machine_id, bucket_5min)             -- relancer le DAG ne crée pas de doublons
);

-- Probabilité de panne (S01/S02) dans les 2 prochaines heures
CREATE TABLE IF NOT EXISTS ml.failure_predictions (
    machine_id   text             NOT NULL,
    as_of_bucket timestamptz      NOT NULL,           -- dernière fenêtre utilisée pour la prédiction
    fail_proba   double precision NOT NULL,
    risk_level   text             NOT NULL,           -- low / medium / high
    scored_at    timestamptz      NOT NULL DEFAULT now(),
    PRIMARY KEY (machine_id, as_of_bucket)
);

-- Vue pratique pour Power BI et le futur portail : dernier état de santé de chaque machine
CREATE OR REPLACE VIEW ml.machine_health_latest AS
SELECT DISTINCT ON (f.machine_id)
    f.machine_id,
    f.as_of_bucket,
    f.fail_proba,
    f.risk_level,
    (SELECT count(*) FROM ml.anomaly_scores a
      WHERE a.machine_id = f.machine_id
        AND a.is_anomaly
        AND a.bucket_5min >= f.as_of_bucket - interval '1 hour') AS anomalies_last_hour
FROM ml.failure_predictions f
ORDER BY f.machine_id, f.as_of_bucket DESC;

-- Lecture seule pour le compte BI (seulement s'il existe)
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bi_reader') THEN
        GRANT USAGE ON SCHEMA ml TO bi_reader;
        GRANT SELECT ON ALL TABLES IN SCHEMA ml TO bi_reader;
    END IF;
END
$$;