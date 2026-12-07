#!/usr/bin/env bash
# Vérifie la Phase 5 : tables ml, entraînement, scoring.
set -euo pipefail                      # stop à la première erreur
export MSYS_NO_PATHCONV=1              # évite la conversion de chemins de Git Bash
cd "$(dirname "$0")/.."                # se place à la racine du projet

# q "<SQL>" : exécute une requête dans PostgreSQL et renvoie le résultat brut
q() { docker compose exec -T postgres sh -c "psql -U \$POSTGRES_USER -d \$POSTGRES_DB -tA -c \"$1\"" | tr -d '\r'; }

echo "[1/4] Tables ml (application idempotente de 05_ml_tables.sql)..."
docker compose exec -T postgres sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"' < infra/postgres/init/05_ml_tables.sql >/dev/null
n=$(q "SELECT count(*) FROM information_schema.tables WHERE table_schema='ml'")
[ "$n" -ge 3 ] || { echo "Tables ml manquantes ($n/3)"; exit 1; }

echo "[2/4] Entraînement..."
docker compose exec -T airflow-scheduler airflow dags test ml_train_models >/dev/null
m=$(q "SELECT count(DISTINCT model_name) FROM ml.model_store")
[ "$m" -eq 2 ] || { echo "Modèles entraînés : $m/2 (voir les logs du DAG ml_train_models)"; exit 1; }

echo "[3/4] Scoring..."
docker compose exec -T airflow-scheduler airflow dags test ml_score_machines >/dev/null
a=$(q "SELECT count(*) FROM ml.anomaly_scores")
f=$(q "SELECT count(*) FROM ml.failure_predictions")
[ "$a" -gt 0 ] || { echo "Aucun score d'anomalie"; exit 1; }
[ "$f" -gt 0 ] || { echo "Aucune prédiction de panne"; exit 1; }

echo "[4/4] Vue de santé machine..."
v=$(q "SELECT count(*) FROM ml.machine_health_latest")
[ "$v" -gt 0 ] || { echo "Vue vide"; exit 1; }

echo "Phase 5 validée."