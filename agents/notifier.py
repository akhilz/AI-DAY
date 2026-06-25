"""
notifier.py — Kafka consumer agent: resolutions → MCP send_email → notifications + dashboard-updates
"""

import os
import sys
import json
import time
import requests
from uuid import uuid4

from dotenv import load_dotenv

load_dotenv(os.path.join(os.path.dirname(__file__), "..", ".env"))

sys.path.insert(0, os.path.dirname(__file__))
from shared import get_producer, get_consumer, delivery_report

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
MCP_URL = os.environ["MCP_URL"]
MCP_TOKEN = os.environ["MCP_TOKEN"]
ALERT_EMAIL = os.environ["ALERT_EMAIL"]


# ---------------------------------------------------------------------------
# MCP email helper
# ---------------------------------------------------------------------------
def send_email_via_mcp(anomaly_id: str, service: str, anomaly_type: str,
                        severity: str, llm_reasoning: str,
                        recommended_action: str) -> bool:
    """
    POST to MCP server to send a real email alert.
    The response is SSE (text/event-stream); we treat HTTP 200 as success.
    Returns True if the email was sent, False on any error.
    """
    headers = {
        "Authorization": f"Bearer {MCP_TOKEN}",
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
    }
    body = {
        "jsonrpc": "2.0",
        "method": "tools/call",
        "id": 1,
        "params": {
            "name": "send_email",
            "arguments": {
                "to": ALERT_EMAIL,
                "subject": f"[INCIDENT] {service}: {anomaly_type} ({severity})",
                "body": (
                    f"{llm_reasoning}\n\n"
                    f"Recommended Action: {recommended_action}\n"
                    f"Anomaly ID: {anomaly_id}"
                ),
            },
        },
    }

    try:
        resp = requests.post(MCP_URL, headers=headers, json=body, timeout=15)
        if resp.status_code == 200:
            # Try to parse the first SSE data: line for errors, but treat
            # HTTP 200 as definitive success regardless of SSE parse result.
            for line in resp.text.splitlines():
                line = line.strip()
                if line.startswith("data:"):
                    payload = line[len("data:"):].strip()
                    try:
                        parsed = json.loads(payload)
                        if "error" in parsed:
                            print(
                                f"[NOTIFIER] MCP returned error in SSE: {parsed['error']}"
                            )
                            return False
                    except json.JSONDecodeError:
                        pass  # non-JSON SSE line — ignore
                    break
            return True
        else:
            print(
                f"[NOTIFIER] MCP HTTP error {resp.status_code}: {resp.text[:200]}"
            )
            return False
    except requests.RequestException as exc:
        print(f"[NOTIFIER] MCP request failed: {exc}")
        return False


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------
def main():
    producer_notif = get_producer("notifications")
    producer_dash = get_producer("dashboard_updates")
    consumer = get_consumer("resolutions", "notifier-group", "resolutions")

    print("[NOTIFIER] Starting — consuming from 'resolutions' topic …")
    try:
        while True:
            msg = consumer.poll(timeout=1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"[NOTIFIER] Consumer error: {msg.error()}")
                continue

            resolution = msg.value()
            if resolution is None:
                continue

            # ---------------------------------------------------------------
            # Unpack resolution fields
            # ---------------------------------------------------------------
            resolution_id = resolution.get("resolution_id", "")
            anomaly_id = resolution.get("anomaly_id", "")
            service = resolution.get("service", "")
            anomaly_type = resolution.get("anomaly_type", "")
            severity = resolution.get("severity", "")
            llm_reasoning = resolution.get("llm_reasoning", "")
            recommended_action = resolution.get("recommended_action", "")
            confidence = resolution.get("confidence", "")
            resolved_at = resolution.get("resolved_at", int(time.time() * 1000))

            millis = int(time.time() * 1000)

            # ---------------------------------------------------------------
            # Send email via MCP
            # ---------------------------------------------------------------
            email_ok = send_email_via_mcp(
                anomaly_id=anomaly_id,
                service=service,
                anomaly_type=anomaly_type,
                severity=severity,
                llm_reasoning=llm_reasoning,
                recommended_action=recommended_action,
            )
            status = "SENT" if email_ok else "FAILED"

            # ---------------------------------------------------------------
            # Build Notification record
            # ---------------------------------------------------------------
            notification_id = f"notif-{uuid4().hex[:8]}"
            notification_dict = {
                "notification_id": notification_id,
                "anomaly_id": anomaly_id,
                "sent_at": millis,
                "channel": "EMAIL",
                "message": (
                    f"[{severity}] {service} {anomaly_type}: {recommended_action}"
                ),
                "status": status,
            }

            # Produce Notification to 'notifications' topic
            producer_notif.produce(
                topic="notifications",
                key=notification_id,
                value=notification_dict,
                on_delivery=delivery_report,
            )
            producer_notif.poll(0)

            # ---------------------------------------------------------------
            # DashboardUpdate — NOTIFICATION CREATED
            # ---------------------------------------------------------------
            dash_notif = {
                "entity_type": "NOTIFICATION",
                "entity_id": notification_id,
                "action": "CREATED",
                "timestamp": millis,
                "payload": json.dumps(notification_dict),
            }
            producer_dash.produce(
                topic="dashboard-updates",
                key=notification_id,
                value=dash_notif,
                on_delivery=delivery_report,
            )
            producer_dash.poll(0)

            # ---------------------------------------------------------------
            # DashboardUpdate — RESOLUTION CREATED
            # ---------------------------------------------------------------
            resolution_dict = {
                "resolution_id": resolution_id,
                "anomaly_id": anomaly_id,
                "resolved_at": resolved_at,
                "service": service,
                "anomaly_type": anomaly_type,
                "severity": severity,
                "llm_reasoning": llm_reasoning,
                "recommended_action": recommended_action,
                "confidence": confidence,
            }
            dash_res = {
                "entity_type": "RESOLUTION",
                "entity_id": resolution_id,
                "action": "CREATED",
                "timestamp": millis,
                "payload": json.dumps(resolution_dict),
            }
            producer_dash.produce(
                topic="dashboard-updates",
                key=resolution_id,
                value=dash_res,
                on_delivery=delivery_report,
            )
            producer_dash.poll(0)

            # Flush both producers to ensure delivery
            producer_notif.flush()
            producer_dash.flush()

            # ---------------------------------------------------------------
            # Console output
            # ---------------------------------------------------------------
            print(
                f"[NOTIFIER] Email {'sent' if email_ok else 'FAILED'} | "
                f"{anomaly_id} | action={recommended_action} | to={ALERT_EMAIL}"
            )

    except KeyboardInterrupt:
        print("\n[NOTIFIER] Shutting down …")
    finally:
        consumer.close()
        print("[NOTIFIER] Consumer closed.")


if __name__ == "__main__":
    main()
