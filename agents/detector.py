"""
detector.py — Detector Agent
Consumes anomaly events from Kafka, looks up runbooks from MongoDB Atlas,
creates incidents, and publishes them to Kafka.
"""

import os
import sys
import json
from uuid import uuid4
from time import time_ns
from pathlib import Path

from dotenv import load_dotenv

# Load env from project root .env
load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env"))

# Import shared Kafka helpers from the same agents/ directory
sys.path.insert(0, os.path.dirname(__file__))
from shared import get_producer, get_consumer, delivery_report

# ---------------------------------------------------------------------------
# Runbook lookup — loaded from local JSON (Atlas workshop-user is read-only)
# ---------------------------------------------------------------------------
RUNBOOKS_PATH = Path(__file__).parent.parent / "data" / "runbooks.json"

with open(RUNBOOKS_PATH) as _f:
    _RUNBOOKS: dict = json.load(_f)


def lookup_runbook(anomaly_type: str) -> dict | None:
    return _RUNBOOKS.get(anomaly_type)


# ---------------------------------------------------------------------------
# Kafka producers
# ---------------------------------------------------------------------------
incident_producer = get_producer("incidents")
dashboard_producer = get_producer("dashboard_updates")

# ---------------------------------------------------------------------------
# In-memory dedup: (service, anomaly_type) → incident_id
# Prevents creating a second OPEN incident for the same service+type combo.
# ---------------------------------------------------------------------------
open_incidents: dict[tuple, str] = {}


def millis() -> int:
    """Current UTC time in milliseconds."""
    return time_ns() // 1_000_000


def process_anomaly(anomaly: dict) -> None:
    service: str = anomaly["service"]
    anomaly_type: str = anomaly["anomaly_type"]
    severity: str = anomaly["severity"]
    anomaly_id: str = anomaly["anomaly_id"]

    dedup_key = (service, anomaly_type)

    # --- Dedup check ---
    if dedup_key in open_incidents:
        existing_id = open_incidents[dedup_key]
        print(
            f"[DETECTOR] SKIP — {existing_id} already OPEN for "
            f"{service} / {anomaly_type}"
        )
        return

    # --- MongoDB runbook lookup ---
    doc = lookup_runbook(anomaly_type)
    runbook_title: str | None = doc.get("title") if doc else None

    # --- Build incident ---
    incident_id = f"INC-{uuid4().hex[:8].upper()}"
    now = millis()

    incident: dict = {
        "incident_id": incident_id,
        "created_at": now,
        "updated_at": now,
        "service": service,
        "anomaly_type": anomaly_type,
        "severity": severity,
        "status": "OPEN",
        "anomaly_id": anomaly_id,
        "runbook_title": runbook_title,
    }

    # --- Produce to incidents topic ---
    incident_producer.produce(
        topic="incidents",
        key=incident_id,
        value=incident,
        on_delivery=delivery_report,
    )
    incident_producer.poll(0)

    # --- Build and produce DashboardUpdate ---
    dashboard_update: dict = {
        "entity_type": "INCIDENT",
        "entity_id": incident_id,
        "action": "CREATED",
        "timestamp": now,
        "payload": json.dumps(incident),
    }

    dashboard_producer.produce(
        topic="dashboard-updates",
        key=incident_id,
        value=dashboard_update,
        on_delivery=delivery_report,
    )
    dashboard_producer.poll(0)

    # --- Track open incident ---
    open_incidents[dedup_key] = incident_id

    print(
        f"[DETECTOR] {incident_id} | {service} | {anomaly_type} "
        f"| severity={severity} | runbook={runbook_title}"
    )


def main() -> None:
    consumer = get_consumer("anomalies", "detector-group", "anomalies")

    print("[DETECTOR] Started — waiting for anomaly events …")

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():
                print(f"[DETECTOR] Consumer error: {msg.error()}")
                continue

            anomaly = msg.value()
            if anomaly is None:
                continue

            try:
                process_anomaly(anomaly)
            except Exception as exc:  # noqa: BLE001
                print(f"[DETECTOR] Error processing anomaly: {exc}")

    except KeyboardInterrupt:
        print("\n[DETECTOR] Shutting down …")
    finally:
        # Flush any buffered messages before exiting
        incident_producer.flush()
        dashboard_producer.flush()
        consumer.close()
        print("[DETECTOR] Consumer closed.")


if __name__ == "__main__":
    main()
