#!/bin/bash
# =====================================================================
# check_phase4.sh : vérifie la Phase 4 (Odoo + échanges avec l'entrepôt)
# Usage : bash scripts/check_phase4.sh
# Prérequis : `docker compose --profile odoo up -d` effectué, les DAG de la phase déjà lancés une fois.
# =====================================================================

set -e                                          # arrête le script à la première commande en erreur
# Git Bash (Windows) transforme les arguments qui commencent par "/" en chemins Windows : on désactive ce comportement
export MSYS_NO_PATHCONV=1
set -a; source <(tr -d '\r' < .env); set +a     # charge .env (en retirant les fins de ligne Windows)
ok() { echo "  [OK] $1"; }                      # affiche une ligne de succès
fail() { echo "  [ERREUR] $1"; exit 1; }        # affiche l'erreur et arrête le script

# Requête SQL dans le conteneur PostgreSQL (résultat brut, sans décor, sans retour chariot Windows)
sql() { docker compose exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "$1" | tr -d '\r'; }

# Python dans le conteneur Airflow, avec le client Odoo dans le chemin d'import
PY="docker compose exec -T -e PYTHONPATH=/opt/airflow/plugins airflow-scheduler python"
# Nombre d'enregistrements d'un modèle Odoo (argument 1 : nom du modèle)
odoo_count() { $PY -c "from odoo_client import OdooClient; print(len(OdooClient().search('$1')))" | tail -1 | tr -d '\r'; }

echo "1) Odoo répond depuis Airflow"
VERSION=$($PY -c "from odoo_client import OdooClient; print(OdooClient().version()['server_version'])" 2>/dev/null | tail -1 | tr -d '\r')
echo "$VERSION" | grep -q '^17\.0' && ok "Odoo $VERSION joignable" || fail "Odoo injoignable : lance 'docker compose --profile odoo up -d'"
UID_ODOO=$($PY -c "from odoo_client import OdooClient; print(OdooClient().uid)" 2>/dev/null | tail -1 | tr -d '\r')
[ -n "$UID_ODOO" ] && [ "$UID_ODOO" -gt 0 ] 2>/dev/null && ok "authentification Odoo réussie (uid $UID_ODOO)" || fail "authentification refusée : vérifie ODOO_ADMIN_LOGIN / ODOO_ADMIN_PASSWORD"

echo "2) Les 5 DAG Odoo sont visibles"
DAGS=$(docker compose exec -T airflow-scheduler airflow dags list 2>/dev/null)
for d in odoo_sync_equipment odoo_seed_demo_orders odoo_sync_production_orders odoo_push_maintenance odoo_shift_report; do
  echo "$DAGS" | grep -q "$d" && ok "DAG $d visible" || fail "DAG $d non trouvé"
done

echo "3) Schéma odoo_sync : 4 tables"
T=$(sql "SELECT count(*) FROM information_schema.tables WHERE table_schema='odoo_sync' AND table_name IN ('equipment_map','production_orders','maintenance_requests','shift_reports')")
[ "$T" -eq 4 ] && ok "4 tables présentes" || fail "$T tables sur 4"

echo "4) Équipements : 27 machines dans l'entrepôt et dans Odoo, sans doublon à la relance"
MAP=$(sql "SELECT count(*) FROM odoo_sync.equipment_map")
[ "$MAP" -eq 27 ] && ok "equipment_map : 27 machines" || fail "equipment_map : $MAP machines sur 27"
BEFORE=$(odoo_count maintenance.equipment)
[ "$BEFORE" -ge 27 ] && ok "Odoo : $BEFORE équipements" || fail "Odoo : $BEFORE équipements, 27 attendus"
docker compose exec -T airflow-scheduler airflow dags test odoo_sync_equipment >/dev/null 2>&1 || fail "odoo_sync_equipment a échoué"
AFTER=$(odoo_count maintenance.equipment)
[ "$BEFORE" -eq "$AFTER" ] && ok "relance idempotente (toujours $AFTER équipements)" || fail "doublons : $BEFORE puis $AFTER équipements"

echo "5) Ordres de fabrication copiés dans l'entrepôt"
PO=$(sql "SELECT count(*) FROM odoo_sync.production_orders")
[ "$PO" -ge 6 ] && ok "production_orders : $PO ordres" || fail "production_orders : $PO ordres, 6 attendus au moins"

echo "6) Demandes de maintenance : aucune en échec, au moins une envoyée"
MR_FAIL=$(sql "SELECT count(*) FROM odoo_sync.maintenance_requests WHERE status='FAILED'")
[ "$MR_FAIL" -eq 0 ] && ok "aucune demande FAILED" || fail "$MR_FAIL demandes FAILED (voir error_message)"
MR_OK=$(sql "SELECT count(*) FROM odoo_sync.maintenance_requests WHERE status IN ('PUSHED','DONE')")
[ "$MR_OK" -gt 0 ] && ok "$MR_OK demandes envoyées à Odoo" || fail "aucune demande envoyée à Odoo"

echo "7) Bilans de fin de poste : aucun en échec, au moins un envoyé"
SR_FAIL=$(sql "SELECT count(*) FROM odoo_sync.shift_reports WHERE status='FAILED'")
[ "$SR_FAIL" -eq 0 ] && ok "aucun bilan FAILED" || fail "$SR_FAIL bilans FAILED (voir error_message)"
SR_OK=$(sql "SELECT count(*) FROM odoo_sync.shift_reports WHERE status='PUSHED'")
[ "$SR_OK" -gt 0 ] && ok "$SR_OK bilans envoyés à Odoo" || fail "aucun bilan envoyé à Odoo"

echo "Phase 4 validée."