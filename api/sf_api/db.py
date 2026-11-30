"""Couche d'accès PostgreSQL (pool, écriture par lots idempotente et requêtes)."""

import json
from dataclasses import dataclass
from datetime import date
from typing import Any

import psycopg
import psycopg_pool
from psycopg_pool import ConnectionPool

from sf_api.schemas import (
    AlarmMessage,
    BaseMqttMessage,
    ProductionEventMessage,
    StateEventMessage,
)


@dataclass(frozen=True)
class QueuedRecord:
    """Enregistrement prêt pour insertion par lots dans `raw.*`."""

    kind: str  # telemetry | state | production | alarm | rejected
    topic: str
    model: BaseMqttMessage | None = None
    raw_dict: dict[str, Any] | None = None
    raw_text: str | None = None
    error: str | None = None


class RawRepository:
    """Gère les insertions par lots dans `raw.*` et les lectures de l'API."""

    def __init__(self, dsn: str) -> None:
        self.pool = ConnectionPool(conninfo=dsn, min_size=1, max_size=5, open=False)
        self._known_partitions: set[date] = set()

    def open(self) -> None:
        self.pool.open(wait=True)

    def close(self) -> None:
        self.pool.close()

    def ping(self) -> bool:
        try:
            with self.pool.connection() as conn:
                conn.execute("SELECT 1")
        except (psycopg.Error, psycopg_pool.PoolError, OSError):
            return False
        else:
            return True

    def flush_batch(self, records: list[QueuedRecord]) -> None:
        """Écrit un lot hétérogène dans `raw.*` en une seule transaction."""
        if not records:
            return

        telemetry_rows: list[tuple[Any, ...]] = []
        state_rows: list[tuple[Any, ...]] = []
        prod_rows: list[tuple[Any, ...]] = []
        alarm_rows: list[tuple[Any, ...]] = []
        rejected_rows: list[tuple[Any, ...]] = []
        partition_days: set[date] = set()

        for rec in records:
            if rec.kind == "rejected":
                rejected_rows.append((rec.topic, rec.raw_text, rec.error or "Validation error"))
                continue
            assert rec.model is not None and rec.raw_dict is not None
            payload_json = json.dumps(rec.raw_dict)
            m = rec.model
            if rec.kind == "telemetry":
                partition_days.add(m.timestamp.date())
                telemetry_rows.append(
                    (str(m.message_id), m.machine_id, m.ligne, m.timestamp, payload_json)
                )
            elif rec.kind == "state" and isinstance(m, StateEventMessage):
                state_rows.append(
                    (
                        str(m.message_id),
                        m.machine_id,
                        m.ligne,
                        m.timestamp,
                        m.etat,
                        m.code_arret,
                        payload_json,
                    )
                )
            elif rec.kind == "production" and isinstance(m, ProductionEventMessage):
                prod_rows.append(
                    (
                        str(m.message_id),
                        m.machine_id,
                        m.ligne,
                        m.timestamp,
                        m.variante,
                        m.resultat,
                        m.code_defaut,
                        payload_json,
                    )
                )
            elif rec.kind == "alarm" and isinstance(m, AlarmMessage):
                alarm_rows.append(
                    (
                        str(m.message_id),
                        m.machine_id,
                        m.ligne,
                        m.timestamp,
                        m.gravite,
                        m.code_alarme,
                        m.message,
                        payload_json,
                    )
                )

        with self.pool.connection() as conn:
            with conn.cursor() as cur:
                for day in sorted(partition_days - self._known_partitions):
                    cur.execute("SELECT raw.ensure_telemetry_partition(%s)", (day,))
                    self._known_partitions.add(day)

                if telemetry_rows:
                    cur.executemany(
                        """
                        INSERT INTO raw.telemetry (message_id, machine_id, line_id, ts, payload)
                        VALUES (%s, %s, %s, %s, %s::jsonb)
                        ON CONFLICT (message_id, ts) DO NOTHING
                        """,
                        telemetry_rows,
                    )
                if state_rows:
                    cur.executemany(
                        """
                        INSERT INTO raw.state_events (message_id, machine_id, line_id, ts, state, stop_code, payload)
                        VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb)
                        ON CONFLICT (message_id) DO NOTHING
                        """,
                        state_rows,
                    )
                if prod_rows:
                    cur.executemany(
                        """
                        INSERT INTO raw.production_events (message_id, machine_id, line_id, ts, variant, result, defect_code, payload)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                        ON CONFLICT (message_id) DO NOTHING
                        """,
                        prod_rows,
                    )
                if alarm_rows:
                    cur.executemany(
                        """
                        INSERT INTO raw.alarms (message_id, machine_id, line_id, ts, severity, alarm_code, message, payload)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                        ON CONFLICT (message_id) DO NOTHING
                        """,
                        alarm_rows,
                    )
                if rejected_rows:
                    cur.executemany(
                        """
                        INSERT INTO raw.rejected_messages (topic, payload, error)
                        VALUES (%s, %s, %s)
                        """,
                        rejected_rows,
                    )
            conn.commit()

    def get_latest_measure(self, machine_id: str) -> dict[str, Any] | None:
        """Retourne la dernière télémétrie enregistrée pour une machine."""
        with self.pool.connection() as conn:
            row = conn.execute(
                """
                SELECT message_id::text, machine_id, line_id, ts, received_at, payload
                FROM raw.telemetry
                WHERE machine_id = %s
                ORDER BY ts DESC
                LIMIT 1
                """,
                (machine_id,),
            ).fetchone()
        if row is None:
            return None
        return {
            "message_id": row[0],
            "machine_id": row[1],
            "line_id": row[2],
            "ts": row[3].isoformat(),
            "received_at": row[4].isoformat(),
            "payload": row[5],
        }

    def get_raw_stats(self) -> dict[str, int]:
        """Retourne le nombre de lignes par table de la couche `raw`."""
        tables = (
            "telemetry",
            "state_events",
            "production_events",
            "alarms",
            "rejected_messages",
        )
        counts: dict[str, int] = {}
        with self.pool.connection() as conn:
            for table in tables:
                val = conn.execute(f"SELECT count(*) FROM raw.{table}").fetchone()
                counts[table] = int(val[0]) if val else 0
        return counts
