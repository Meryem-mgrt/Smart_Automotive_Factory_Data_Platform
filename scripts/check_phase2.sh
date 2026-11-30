#!/bin/bash
# =====================================================================
# check_phase2.sh : vérifie la Phase 2 (simulateur -> Mosquitto -> FastAPI -> raw.*)
# Usage : bash scripts/check_phase2.sh   (ou : make check2)
# =====================================================================

set -e
set -a; source .env; set +a

ok() { echo "  [OK] $1"; }

echo "1) API FastAPI : /health et /machines"
HEALTH=$(curl -fsS "http://localhost:${API_PORT:-8000}/health")
echo "  $HEALTH"
echo "$HEALTH" | grep -q '"database":"ok"' && ok "API connectée à PostgreSQL" || { echo "  [ERREUR] DB down"; exit 1; }
echo "$HEALTH" | grep -q '"mqtt":"connected"' && ok "API connectée à Mosquitto" || { echo "  [ERREUR] MQTT disconnected"; exit 1; }

MACHINES_COUNT=$(curl -fsS "http://localhost:${API_PORT:-8000}/machines" | python3 -c "import json,sys; print(len(json.load(sys.stdin)))" 2>/dev/null || \
  curl -fsS "http://localhost:${API_PORT:-8000}/machines" | grep -o '"machine_id"' | wc -l)
[ "$MACHINES_COUNT" -eq 27 ] && ok "27 machines exposées sur /machines" || { echo "  [ERREUR] $MACHINES_COUNT machines"; exit 1; }

echo "2) Ingestion en continu dans raw.*"
sleep 4
STATS=$(curl -fsS "http://localhost:${API_PORT:-8000}/stats")
echo "  stats: $STATS"
TEL_COUNT=$(docker compose exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "SELECT count(*) FROM raw.telemetry")
[ "$TEL_COUNT" -gt 0 ] && ok "raw.telemetry alimentée ($TEL_COUNT lignes)" || { echo "  [ERREUR] aucune télémétrie reçue"; exit 1; }

echo "3) Rejet des messages invalides -> raw.rejected_messages"
BEFORE_REJ=$(docker compose exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "SELECT count(*) FROM raw.rejected_messages")
docker compose exec -T mosquitto mosquitto_pub -t "usine/L1/L1-RB03/telemetry" -q 1 -m '{"invalid": true}'
sleep 2
AFTER_REJ=$(docker compose exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "SELECT count(*) FROM raw.rejected_messages")
[ "$AFTER_REJ" -gt "$BEFORE_REJ" ] && ok "message invalide enregistré dans raw.rejected_messages ($BEFORE_REJ -> $AFTER_REJ)" || { echo "  [ERREUR] rejet non enregistré"; exit 1; }

echo "Phase 2 validée."
