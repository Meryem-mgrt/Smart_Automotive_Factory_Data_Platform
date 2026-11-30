# api

Service **FastAPI** chargé de l'ingestion MQTT (QoS 1) vers la couche `raw` de PostgreSQL (`factory_dw`) et de la supervision.

## Rôle
- S'abonne en session persistante à `usine/+/+/#` sur Mosquitto.
- Valide chaque message avec Pydantic (`telemetry`, `state`, `production`, `alarm`).
- Rejette tout message invalide dans `raw.rejected_messages`.
- Écrit par paquets (jusqu'à `API_BATCH_SIZE=1000`) avec idempotence (`ON CONFLICT DO NOTHING`) et création automatique des partitions journalières (`raw.ensure_telemetry_partition`).

## Endpoints (http://localhost:8000/docs)
- `GET /health` : état PostgreSQL, Mosquitto et taille de la file d'attente.
- `GET /machines` : liste des 27 machines.
- `GET /measures/latest?machine_id=L1-RB03` : dernière télémétrie d'une machine.
- `GET /stats` : nombre de lignes dans chaque table `raw.*`.
