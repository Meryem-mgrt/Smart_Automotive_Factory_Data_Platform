# =====================================================================
# Makefile : raccourcis du projet (toutes les commandes passent par Docker)
# =====================================================================
.PHONY: help up down ps logs psql check check2 check3 check5 check6 dbt test reset

help:  ## Liste les commandes
	@echo "make up     : démarre l'infrastructure (avec build si besoin)"
	@echo "make down   : arrête les conteneurs (données conservées)"
	@echo "make ps     : état des conteneurs"
	@echo "make logs   : journaux en direct"
	@echo "make psql   : console SQL dans la base factory_dw"
	@echo "make check  : vérifie la Phase 1 de bout en bout"
	@echo "make check2 : vérifie la Phase 2 (API + simulateur + raw)"
	@echo "make check3 : vérifie la Phase 3 (seeds + staging + marts + DAG)"
	@echo "make dbt    : exécute le pipeline DBT complet (seeds + run + test)"
	@echo "make test   : lance la suite de tests unitaires pytest"
	@echo "make reset  : DÉTRUIT les volumes (données perdues) et repart de zéro"

up:  ## Démarre tous les services en arrière-plan
	docker compose up -d --build

down:  ## Arrête les services sans supprimer les volumes
	docker compose down

ps:  ## Affiche l'état des services
	docker compose ps

logs:  ## Suit les journaux de tous les services
	docker compose logs -f --tail=100

psql:  ## Ouvre psql dans le conteneur PostgreSQL
	docker compose exec postgres sh -c 'psql -U $$POSTGRES_USER -d $$POSTGRES_DB'

check:  ## Lance le script de vérification Phase 1
	bash scripts/check_phase1.sh

check2:  ## Lance le script de vérification Phase 2
	bash scripts/check_phase2.sh

check3:  ## Lance le script de vérification Phase 3
	bash scripts/check_phase3.sh

check5:  ## Lance le script de vérification Phase 5
	bash scripts/check_phase5.sh

check6:  ## Lance le script de vérification Phase 6 (Power BI)
	bash scripts/check_phase6.sh

dbt:  ## Lance le pipeline DBT complet dans Docker
	docker compose -f docker-compose.yml -f dbt/docker-compose.dbt.yml \
	  --profile dbt run --rm dbt

test:  ## Lance les tests unitaires pytest
	pytest -q

reset:  ## Supprime conteneurs ET volumes (irréversible)
	docker compose down -v
