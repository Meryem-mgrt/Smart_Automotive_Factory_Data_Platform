"""Application FastAPI : ingestion MQTT et endpoints de supervision."""

import csv
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query, Response, status

from sf_api.config import ApiConfig
from sf_api.db import RawRepository
from sf_api.mqtt_consumer import MqttIngestor


def load_machines_csv(seeds_dir: Path) -> list[dict[str, Any]]:
    """Lit la liste des 27 machines depuis `machines.csv`."""
    path = seeds_dir / "machines.csv"
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8", newline="") as handle:
        rows = []
        for row in csv.DictReader(handle):
            rows.append(
                {
                    "machine_id": row["machine_id"],
                    "line_id": row["line_id"],
                    "machine_type": row["machine_type"],
                    "name": row["name"],
                    "theoretical_cycle_s": float(row["theoretical_cycle_s"]),
                }
            )
        return rows


def create_app(
    cfg: ApiConfig | None = None,
    repo: RawRepository | None = None,
    ingestor: MqttIngestor | None = None,
    manage_lifecycle: bool = True,
) -> FastAPI:
    """Construit l'instance FastAPI (injectable pour les tests)."""
    config = cfg or ApiConfig()
    repository = repo or RawRepository(config.dsn)
    consumer = ingestor or MqttIngestor(config, repository)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        if manage_lifecycle:
            repository.open()
            consumer.start()
        try:
            yield
        finally:
            if manage_lifecycle:
                consumer.stop()
                repository.close()

    app = FastAPI(
        title="Smart Factory Ingestion API",
        version="0.2.0",
        description="Ingestion MQTT (QoS 1) vers PostgreSQL (couche raw) et supervision.",
        lifespan=lifespan,
    )

    @app.get("/health")
    def health(response: Response) -> dict[str, Any]:
        db_ok = repository.ping()
        mqtt_ok = consumer.connected
        if not db_ok:
            response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return {
            "status": "ok" if (db_ok and mqtt_ok) else "degraded",
            "database": "ok" if db_ok else "down",
            "mqtt": "connected" if mqtt_ok else "disconnected",
            "queue_size": consumer.queue_size,
        }

    @app.get("/machines")
    def list_machines() -> list[dict[str, Any]]:
        machines = load_machines_csv(config.seeds_dir)
        if not machines:
            raise HTTPException(status_code=404, detail="Fichier machines.csv introuvable")
        return machines

    @app.get("/measures/latest")
    def latest_measure(machine_id: str = Query(..., min_length=1)) -> dict[str, Any]:
        latest = repository.get_latest_measure(machine_id)
        if latest is None:
            raise HTTPException(
                status_code=404,
                detail=f"Aucune mesure trouvée pour {machine_id}",
            )
        return latest

    @app.get("/stats")
    def stats() -> dict[str, int]:
        return repository.get_raw_stats()

    return app


app = create_app()
