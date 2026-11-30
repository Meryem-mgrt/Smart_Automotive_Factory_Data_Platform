# ADR 0001 — Choix de la stack

- Statut : validé
- Décision : MQTT (Mosquitto) + FastAPI + PostgreSQL + Airflow + DBT + Odoo Community, le tout en Docker Compose.
- Raisons : briques open source, courantes en entreprise, adaptées à un profil Data Engineer.
- Décisions tranchées (fin Phase 0) :
  - **BI** : Power BI Desktop en local (connecté à PostgreSQL en lecture seule via `bi_reader`).
  - **Chatbot (Phase 7)** : Streamlit + API LLM externe avec fonctions SQL prédéfinies en lecture seule sur `marts` (léger pour la machine locale et évite les hallucinations).
  - **Application mobile (Phase 9)** : Flutter.
