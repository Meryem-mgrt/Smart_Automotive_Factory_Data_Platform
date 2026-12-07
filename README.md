# Smart Factory — Plateforme Data & IoT pour une usine automobile

Plateforme Data Engineering pour **une usine automobile fictive** (3 lignes, 27 machines) :
simulateur IoT → MQTT → FastAPI → PostgreSQL → Airflow + DBT → Odoo (ERP/MES) → IA → Power BI,
puis chatbot, Keycloak (SSO) et application mobile.

## Architecture (flux principal)

```
Simulateur → Mosquitto (MQTT) → FastAPI → PostgreSQL (raw → staging → marts)
                                              ↑ Airflow + DBT (transforme)
                                              ↓ lecture seule
                          Power BI · Modèles IA · Chatbot · App mobile
Odoo ⇄ Airflow (API)        Keycloak = authentification (Phase 8)
```

## Phases

| Phase | Contenu | État |
| --- | --- | --- |
| 0 | Cadrage, dépôt, référentiels (seeds) | fait |
| 1 | Infrastructure Docker Compose | fait |
| 2 | Simulateur + ingestion MQTT/FastAPI | livrée, à tester avec `make check2` |
| 3 | Airflow + DBT (staging, marts, TRS/MTBF) | livrée, à tester avec `make check3` |
| 4 | Intégration Odoo | fait |
| 5 | IA (anomalies, maintenance prédictive) | fait |
| 6 | Power BI | livrée (guide + DAX dans `powerbi/`), à connecter dans Power BI Desktop |
| 7 | Chatbot | à faire |
| 8 | Keycloak | à faire |
| 9 | App mobile | à faire |
| 10 | Tests, documentation, soutenance | à faire |

## Structure du dépôt

| Dossier | Rôle |
| --- | --- |
| `docs/` | cadrage, architecture, décisions (`adr/`) |
| `infra/` | configuration Mosquitto, scripts SQL d'initialisation PostgreSQL, Keycloak |
| `simulator/` | simulateur de capteurs (Phase 2) |
| `api/` | FastAPI : ingestion MQTT et endpoints (Phase 2) |
| `dbt/` | seeds (référentiels), modèles staging et marts (Phase 3) |
| `airflow/dags/` | DAG d'orchestration (Phase 3) |
| `odoo/` | configuration et modules Odoo (Phase 4) |
| `ml/` | modèles IA et MLflow (Phase 5) |
| `chatbot/` | chatbot (Phase 7) |
| `mobile/` | application mobile (Phase 9) |
| `powerbi/` | fichier `.pbix` et captures (Phase 6) |
| `tests/` | tests d'intégration de bout en bout |

## Démarrage (Phases 1, 2 & 3)

```bash
cp .env.example .env     # puis changer les mots de passe
make up                  # démarre Mosquitto, PostgreSQL, Airflow, API et Simulateur
make check               # vérifie schémas, tables raw, MQTT et Airflow
make check2              # vérifie l'API FastAPI, le simulateur et l'ingestion dans raw
make dbt                 # exécute le pipeline DBT (seeds ref + staging + marts)
make check3              # vérifie seeds, staging, marts TRS/MTBF et DAG Airflow
```

- API FastAPI (Swagger) : http://localhost:8000/docs
- Airflow : http://localhost:8080 (compte défini dans `.env`)
- PostgreSQL : `localhost:5432`, base `factory_dw` ; compte lecture seule `bi_reader`
- MQTT : `localhost:1883`

## Conventions

- Branches : `main` (stable), `dev`, `feat/<sujet>`.
- Commits : `feat:`, `fix:`, `docs:` + message court.
- Tables et colonnes en anglais ; horodatages en UTC (`timestamptz`).
- Aucun secret dans le dépôt : tout passe par `.env`.
