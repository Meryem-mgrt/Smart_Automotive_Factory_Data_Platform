#!/usr/bin/env bash
# Vérifie la Phase 6 : accès lecture seule bi_reader sur marts, ml et odoo_sync (et blocage de raw).
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/.."

set -a; source .env; set +a

ro() {
  docker compose exec -T -e PGPASSWORD="$READONLY_PASSWORD" postgres \
    psql -U bi_reader -d "$POSTGRES_DB" -tAc "$1" | tr -d '\r'
}

echo "[1/4] Lecture seule bi_reader sur marts..."
n_oee=$(ro "SELECT count(*) FROM marts.oee_by_line_day")
[ "$n_oee" -gt 0 ] || { echo "marts.oee_by_line_day vide"; exit 1; }
echo "  [OK] marts.oee_by_line_day ($n_oee lignes)"

echo "[2/4] Lecture seule bi_reader sur ml..."
n_ml=$(ro "SELECT count(*) FROM ml.machine_health_latest")
[ "$n_ml" -gt 0 ] || { echo "ml.machine_health_latest vide"; exit 1; }
echo "  [OK] ml.machine_health_latest ($n_ml machines)"

echo "[3/4] Lecture seule bi_reader sur odoo_sync..."
ro "SELECT count(*) FROM odoo_sync.maintenance_requests" >/dev/null
echo "  [OK] odoo_sync.maintenance_requests accessible"

echo "[4/4] Sécurité : raw interdit à bi_reader..."
if ro "SELECT count(*) FROM raw.telemetry" >/dev/null 2>&1; then
  echo "  [ERREUR] bi_reader ne doit pas lire raw !"
  exit 1
fi
echo "  [OK] raw bien protégé"

echo "Phase 6 prête pour Power BI Desktop."
