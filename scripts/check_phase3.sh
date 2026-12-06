#!/bin/bash
# =====================================================================
# check_phase3.sh : vérifie la Phase 3 (DBT dans Airflow + seeds ref + staging + marts)
# Usage : bash scripts/check_phase3.sh   (ou : make check3)
# Prérequis : `make up` effectué et le simulateur a déjà produit des données dans raw.
# =====================================================================

set -e                          # arrête le script à la première commande en erreur
set -a; source .env; set +a     # charge les variables de .env (POSTGRES_USER, POSTGRES_DB...)

ok() { echo "  [OK] $1"; }                  # affiche une ligne de succès
fail() { echo "  [ERREUR] $1"; exit 1; }    # affiche l'erreur et arrête le script

# Petite fonction pour lancer une requête SQL dans le conteneur PostgreSQL (résultat brut, sans décor)
sql() { docker compose exec -T postgres psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "$1"; }

echo "1) DBT disponible dans le conteneur Airflow"
docker compose exec -T airflow-scheduler dbt --version >/dev/null 2>&1 \
  && ok "commande dbt trouvée dans airflow-scheduler" \
  || fail "dbt absent du conteneur Airflow : lance 'docker compose up -d --build'"

echo "2) DAGs Airflow visibles"
DAGS=$(docker compose exec -T airflow-scheduler airflow dags list 2>/dev/null)
echo "$DAGS" | grep -q "dbt_seed_refs"         && ok "DAG dbt_seed_refs visible"         || fail "DAG dbt_seed_refs non trouvé"
echo "$DAGS" | grep -q "dbt_factory_pipeline"  && ok "DAG dbt_factory_pipeline visible"  || fail "DAG dbt_factory_pipeline non trouvé"

echo "3) Exécution réelle des DAGs (seeds puis staging -> marts -> tests)"
docker compose exec -T airflow-scheduler airflow dags test dbt_seed_refs >/dev/null 2>&1 \
  && ok "dbt_seed_refs exécuté sans erreur" || fail "dbt_seed_refs a échoué (voir : airflow dags test dbt_seed_refs)"
docker compose exec -T airflow-scheduler airflow dags test dbt_factory_pipeline >/dev/null 2>&1 \
  && ok "dbt_factory_pipeline exécuté sans erreur (run + dbt test)" || fail "dbt_factory_pipeline a échoué (voir : airflow dags test dbt_factory_pipeline)"

echo "4) Seeds DBT : tables ref.*"
SEEDS_COUNT=$(sql "SELECT count(*) FROM information_schema.tables WHERE table_schema='ref' AND table_name IN ('machines','lines','products','shifts','stop_codes','defect_codes','sensor_profiles')")
[ "$SEEDS_COUNT" -eq 7 ] && ok "7 seeds ref présents" || fail "$SEEDS_COUNT seeds sur 7"

echo "5) Staging DBT : tables staging.*"
STG_COUNT=$(sql "SELECT count(*) FROM information_schema.tables WHERE table_schema='staging' AND table_name IN ('stg_telemetry','stg_state_events','stg_production','stg_alarms')")
[ "$STG_COUNT" -eq 4 ] && ok "4 tables staging présentes" || fail "$STG_COUNT tables staging sur 4"

echo "6) Marts DBT : tables marts.*"
MARTS_COUNT=$(sql "SELECT count(*) FROM information_schema.tables WHERE table_schema='marts' AND table_name IN ('dim_machines','dim_dates','dim_stop_reasons','fct_production','fct_stops','fct_telemetry_5min','oee_by_machine_shift','oee_by_line_day','mtbf_mttr_by_machine','pareto_stops_by_code','pareto_defects_by_code')")
[ "$MARTS_COUNT" -eq 11 ] && ok "11 tables marts présentes" || fail "$MARTS_COUNT tables marts sur 11"

echo "7) KPI : TRS/OEE et MTBF/MTTR alimentés"
OEE_COUNT=$(sql "SELECT count(*) FROM marts.oee_by_machine_shift")
[ "$OEE_COUNT" -gt 0 ] && ok "oee_by_machine_shift alimentée ($OEE_COUNT lignes)" || fail "aucun TRS calculé"
MTBF_COUNT=$(sql "SELECT count(*) FROM marts.mtbf_mttr_by_machine")
[ "$MTBF_COUNT" -eq 27 ] && ok "mtbf_mttr_by_machine : 27 machines" || fail "mtbf_mttr_by_machine : $MTBF_COUNT machines sur 27"

echo "Phase 3 validée."