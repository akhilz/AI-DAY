from confluent_kafka import DeserializingConsumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import StringDeserializer
from dotenv import load_dotenv
import os
import json
import time
import pandas as pd
import streamlit as st

load_dotenv("/Users/i323686/aihack/.env")

# ── Kafka / Schema Registry ───────────────────────────────────────────────────

@st.cache_resource
def init_consumer():
    sr_client = SchemaRegistryClient({
        "url": os.getenv("SCHEMA_REGISTRY_URL"),
        "basic.auth.user.info": f"{os.getenv('SR_API_KEY')}:{os.getenv('SR_API_SECRET')}",
    })
    with open("/Users/i323686/aihack/schemas/dashboard_updates.avsc") as f:
        schema_str = f.read()
    deserializer = AvroDeserializer(sr_client, schema_str)
    consumer = DeserializingConsumer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS"),
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "PLAIN",
        "sasl.username": os.getenv("KAFKA_API_KEY"),
        "sasl.password": os.getenv("KAFKA_API_SECRET"),
        "group.id": "dashboard-group",
        "auto.offset.reset": "earliest",
        "value.deserializer": deserializer,
        "key.deserializer": StringDeserializer("utf_8"),
    })
    consumer.subscribe(["dashboard-updates"])
    return consumer


# ── Session state ─────────────────────────────────────────────────────────────

if "incidents" not in st.session_state:
    st.session_state.incidents = {}        # entity_id -> dict

if "resolutions" not in st.session_state:
    st.session_state.resolutions = {}

if "notifications" not in st.session_state:
    st.session_state.notifications = {}

if "anomaly_count" not in st.session_state:
    st.session_state.anomaly_count = 0


# ── Poll ──────────────────────────────────────────────────────────────────────

def poll_updates(consumer):
    for _ in range(20):
        msg = consumer.poll(timeout=0.1)
        if msg is None or msg.error():
            continue
        val = msg.value()
        if val is None:
            continue
        try:
            payload = json.loads(val["payload"])
            entity_type = val["entity_type"]
            entity_id = val["entity_id"]
            if entity_type == "INCIDENT":
                st.session_state.incidents[entity_id] = payload
            elif entity_type == "RESOLUTION":
                st.session_state.resolutions[entity_id] = payload
            elif entity_type == "NOTIFICATION":
                st.session_state.notifications[entity_id] = payload
            elif entity_type == "ANOMALY":
                st.session_state.anomaly_count += 1
        except Exception:
            pass


# ── Page config ───────────────────────────────────────────────────────────────

st.set_page_config(
    page_title="Agentic Incident Response",
    layout="wide",
    page_icon="🚨",
)

st.title("🚨 Real-Time Agentic Incident Response")
st.caption("Powered by Confluent Cloud · Flink SQL AI · Schema Registry · MongoDB · MCP")

# ── Poll Kafka ────────────────────────────────────────────────────────────────

consumer = init_consumer()
poll_updates(consumer)

# ── Row 1 — metrics ───────────────────────────────────────────────────────────

col1, col2, col3, col4 = st.columns(4)

with col1:
    st.metric("🔴 Active Incidents", len(st.session_state.incidents))

with col2:
    st.metric("🤖 AI Resolutions", len(st.session_state.resolutions))

with col3:
    sent_count = len(
        [n for n in st.session_state.notifications.values() if n.get("status") == "SENT"]
    )
    st.metric("📧 Emails Sent", sent_count)

with col4:
    st.metric("⚡ Anomalies Detected", st.session_state.anomaly_count)

st.divider()

# ── Row 2 — tabs ──────────────────────────────────────────────────────────────

tab_incidents, tab_resolutions, tab_notifications = st.tabs(
    ["🔴 Incidents", "🤖 AI Resolutions", "📧 Notifications"]
)

# ── Incidents tab ─────────────────────────────────────────────────────────────

with tab_incidents:
    if not st.session_state.incidents:
        st.info(
            "Waiting for incidents... Start log_producer.py with --scenario high_error_rate"
        )
    else:
        incident_columns = [
            "incident_id",
            "service",
            "severity",
            "status",
            "anomaly_type",
            "runbook_title",
        ]
        rows = []
        for record in st.session_state.incidents.values():
            rows.append({col: record.get(col, "") for col in incident_columns})
        df_incidents = pd.DataFrame(rows, columns=incident_columns)
        st.dataframe(df_incidents, use_container_width=True)

# ── AI Resolutions tab ────────────────────────────────────────────────────────

with tab_resolutions:
    if not st.session_state.resolutions:
        st.info("Waiting for Flink AI resolutions...")
    else:
        resolution_columns = [
            "resolution_id",
            "service",
            "anomaly_type",
            "recommended_action",
            "severity",
        ]
        rows = []
        for record in st.session_state.resolutions.values():
            rows.append({col: record.get(col, "") for col in resolution_columns})
        df_resolutions = pd.DataFrame(rows, columns=resolution_columns)
        st.dataframe(df_resolutions, use_container_width=True)

        st.subheader("LLM Reasoning Details")
        for entity_id, record in st.session_state.resolutions.items():
            label = record.get("resolution_id") or entity_id
            reasoning = record.get("llm_reasoning", "")
            with st.expander(f"Resolution: {label}"):
                if reasoning:
                    st.write(reasoning)
                else:
                    st.write("_No LLM reasoning available._")

# ── Notifications tab ─────────────────────────────────────────────────────────

with tab_notifications:
    if not st.session_state.notifications:
        st.info("Waiting for email notifications...")
    else:
        notification_columns = [
            "notification_id",
            "channel",
            "status",
            "message",
        ]
        rows = []
        for record in st.session_state.notifications.values():
            rows.append({col: record.get(col, "") for col in notification_columns})
        df_notifications = pd.DataFrame(rows, columns=notification_columns)
        st.dataframe(df_notifications, use_container_width=True)

# ── Footer ────────────────────────────────────────────────────────────────────

st.caption(
    f"Last updated: {pd.Timestamp.now().strftime('%H:%M:%S')} · Auto-refreshing every 3s"
)

# ── Auto-refresh ──────────────────────────────────────────────────────────────

time.sleep(3)
st.rerun()
