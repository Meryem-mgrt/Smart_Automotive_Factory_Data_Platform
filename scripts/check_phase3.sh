#!/bin/bash
# =====================================================================
# check_phase3.sh : vérifie la Phase 3 (seeds ref + staging + marts + DAG Airflow)
# Usage : bash scripts/check_phase3.sh   (ou : make check3)
# =====================================================================

set -e
set -a; source .env; set +a

ok() { echo "  [OK] $1"; }
fail() { echo "  [ERREUR] $1"; exit 1; }

echo "1) Seeds DBT : tables ref.*"
SEEDS_COUNT=$(docker compose exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc \
  "SELECT count(*) FROM information_schema.tables WHERE table_schema='ref' AND table_name IN ('machines','lines','products','shifts','stop_codes','defect_codes','sensor_profiles')")
[ "$SEEDS_COUNT" -eq 7 ] && ok "7 seeds ref présents" || fail "$SEEDS_COUNT seeds sur 7"

echo "2) Staging DBT : tables staging.*"
STG_COUNT=$(docker compose exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc \
  "SELECT count(*) FROM information_schema.tables WHERE table_schema='staging' AND table_name IN ('stg_telemetry','stg_state_events','stg_production','stg_alarms')")
[ "$STG_COUNT" -eq 4 ] && ok "4 tables staging présentes" || fail "$STG_COUNT tables staging sur 4"

echo "3) Marts DBT : tables marts.*"
MARTS_COUNT=$(docker compose exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc \
  "SELECT count(*) FROM information_schema.tables WHERE table_schema='marts' AND table_name IN ('dim_machines','dim_dates','dim_stop_reasons','fct_production','fct_stops','fct_telemetry_5min','oee_by_machine_shift','oee_by_line_day','mtbf_mttr_by_machine','pareto_stops_by_code','pareto_defects_by_code')")
[ "$MARTS_COUNT" -eq 11 ] && ok "11 tables marts présentes" || fail "$MARTS_COUNT tables marts sur 11"

echo "4) TRS/OEE : données présentes"
OEE_COUNT=$(docker compose exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc \
  "SELECT count(*) FROM marts.oee_by_machine_shift")
[ "$OEE_COUNT" -gt 0 ] && ok "oee_by_machine_shift alimentée ($OEE_COUNT lignes)" || fail "aucun TRS calculé"

echo "5) DAG Airflow : dbt_factory_pipeline visible"
DAG_STATUS=$(curl -fsS -u "${AIRFLOW_ADMIN_USER}:${AIRFLOW_ADMIN_PASSWORD}" \
  "http://localhost:8080/api/v1/dags/dbt_factory_pipeline" 2>/dev/null | python3 -c "import json,sys; d=json.load(sys.stdin); print(d.get('dag_id','NOT_FOUND'))" 2>/dev/null || echo "NOT_FOUND")
[ "$DAG_STATUS" = "dbt_factory_pipeline" ] && ok "DAG dbt_factory_pipeline visible dans Airflow" || fail "DAG non trouvé ($DAG_STATUS)"

echo "Phase 3 validée."
