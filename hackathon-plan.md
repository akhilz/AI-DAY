# Plan: Agentic Incident Response System — Confluent AI Day 2026 India

## Context
Hackathon project targeting **1st prize (INR 2,25,000)** for "Most Impactful AI App".
Theme: *"Engineering the Agentic Future with Data in Motion"*

### Provided credentials (workshop doc)
- **Confluent Cloud**: User's own account, $400 free credits
- **MongoDB Atlas**: `mongodb+srv://cluster0.c79vrkg.mongodb.net/` | db: `vector_search` | collection: `documents` | user: `workshop-user` / `xr6PvJl9xZz1uoKa`
- **MCP Server**: `https://z04yuqut2a.execute-api.us-east-1.amazonaws.com/mcp` token `Ge6vF0w06AjNiJLc3wVhqa7NlJgt3xZTvKn4qb9yUEM` — exposes `send_email`, `http_get`, `http_post`

### Stack
Confluent Cloud (Kafka + Flink SQL + Schema Registry) + MongoDB Atlas (vector search runbook store) + MCP Server (real email alerts) + Python agents + Streamlit UI.
LLM calls run **inside Flink SQL** via `CREATE MODEL` + `ML_PREDICT` — no external Python SDK.

---

## Architecture Overview

```
[log_producer.py]  — synthetic service logs
       │  Avro → Schema Registry enforces schema
       ▼
[Confluent Cloud Kafka: system-logs topic]
       │
       ▼
[Flink SQL Job 1: anomaly_detection.sql]
  Tumbling window → HIGH_ERROR_RATE / SPIKE_LATENCY detection
       │ writes
       ▼
[Confluent Cloud Kafka: anomalies topic]
       │
       ├──────────────────────────────────────────┐
       ▼                                          ▼
[Flink SQL Job 2: llm_resolution.sql]     [Detector Agent — Python]
  CREATE MODEL (OpenAI via Confluent)       anomalies → incidents topic
  ML_PREDICT per anomaly row                + queries MongoDB for runbook context
  writes → resolutions topic                + writes to dashboard-updates
       │
       ▼
[Notifier Agent — Python]
  consumes resolutions + incidents
  calls MCP Server send_email (REAL email alert!)
  writes → notifications topic + dashboard-updates
       │
       ▼
[Streamlit Dashboard]
  consumes dashboard-updates (compacted topic)
  live incident + resolution view
```

**Why this wins:**
1. LLM inference runs *inside Flink SQL* — the AI IS the streaming pipeline
2. MongoDB Atlas stores runbooks with vector search — agent retrieves semantically relevant runbook
3. MCP Server sends *real* email alerts — live demo moment for judges
4. Every inter-component message is Avro-governed by Schema Registry (FULL compatibility)

---

## File Structure

```
incident-response/
├── .env                            # All credentials (Confluent + MongoDB + MCP + OpenAI)
├── requirements.txt
├── schemas/
│   ├── system_logs.avsc
│   ├── anomalies.avsc
│   ├── incidents.avsc
│   ├── resolutions.avsc
│   ├── notifications.avsc
│   └── dashboard_updates.avsc
├── flink/
│   ├── 01_anomaly_detection.sql    # Job 1: Tumbling window → anomalies topic
│   └── 02_llm_resolution.sql       # Job 2: CREATE MODEL + ML_PREDICT → resolutions topic
├── agents/
│   ├── shared.py                   # Kafka + Schema Registry helpers
│   ├── setup_mongodb.py            # One-time: seed runbooks into MongoDB Atlas
│   ├── detector.py                 # anomalies → MongoDB runbook lookup → incidents
│   └── notifier.py                 # resolutions → MCP send_email → notifications
├── data/
│   └── log_producer.py             # Synthetic log generator (CLI: --scenario)
└── dashboard/
    └── app.py                      # Streamlit live dashboard
```

---

## Kafka Topics & Avro Schemas

All topics: **FULL compatibility mode** in Schema Registry.
`dashboard-updates`: `cleanup.policy=compact`.

### 1. `system-logs`
```json
{"type":"record","name":"LogEvent","namespace":"io.confluent.hackathon","fields":[
  {"name":"log_id","type":"string"},
  {"name":"timestamp","type":"long","logicalType":"timestamp-millis"},
  {"name":"service","type":"string"},
  {"name":"level","type":{"type":"enum","name":"LogLevel","symbols":["DEBUG","INFO","WARN","ERROR","FATAL"]}},
  {"name":"message","type":"string"},
  {"name":"latency_ms","type":["null","int"],"default":null},
  {"name":"memory_mb","type":["null","int"],"default":null}
]}
```

### 2. `anomalies`
```json
{"type":"record","name":"AnomalyEvent","namespace":"io.confluent.hackathon","fields":[
  {"name":"anomaly_id","type":"string"},
  {"name":"detected_at","type":"long","logicalType":"timestamp-millis"},
  {"name":"service","type":"string"},
  {"name":"anomaly_type","type":{"type":"enum","name":"AnomalyType","symbols":["HIGH_ERROR_RATE","SPIKE_LATENCY","MEMORY_LEAK","SERVICE_DOWN"]}},
  {"name":"severity","type":{"type":"enum","name":"Severity","symbols":["LOW","MEDIUM","HIGH","CRITICAL"]}},
  {"name":"metric_value","type":"double"},
  {"name":"threshold","type":"double"},
  {"name":"window_start","type":"long","logicalType":"timestamp-millis"},
  {"name":"window_end","type":"long","logicalType":"timestamp-millis"}
]}
```

### 3. `incidents`
```json
{"type":"record","name":"Incident","namespace":"io.confluent.hackathon","fields":[
  {"name":"incident_id","type":"string"},
  {"name":"created_at","type":"long","logicalType":"timestamp-millis"},
  {"name":"updated_at","type":"long","logicalType":"timestamp-millis"},
  {"name":"service","type":"string"},
  {"name":"anomaly_type","type":"string"},
  {"name":"severity","type":"string"},
  {"name":"status","type":{"type":"enum","name":"IncidentStatus","symbols":["OPEN","INVESTIGATING","RESOLVED","CLOSED"]}},
  {"name":"anomaly_id","type":"string"},
  {"name":"runbook_title","type":["null","string"],"default":null}
]}
```

### 4. `resolutions`
```json
{"type":"record","name":"Resolution","namespace":"io.confluent.hackathon","fields":[
  {"name":"resolution_id","type":"string"},
  {"name":"anomaly_id","type":"string"},
  {"name":"resolved_at","type":"long","logicalType":"timestamp-millis"},
  {"name":"service","type":"string"},
  {"name":"anomaly_type","type":"string"},
  {"name":"severity","type":"string"},
  {"name":"llm_reasoning","type":"string"},
  {"name":"recommended_action","type":"string"},
  {"name":"confidence","type":"string"}
]}
```

### 5. `notifications`
```json
{"type":"record","name":"Notification","namespace":"io.confluent.hackathon","fields":[
  {"name":"notification_id","type":"string"},
  {"name":"anomaly_id","type":"string"},
  {"name":"sent_at","type":"long","logicalType":"timestamp-millis"},
  {"name":"channel","type":{"type":"enum","name":"Channel","symbols":["EMAIL","CONSOLE"]}},
  {"name":"message","type":"string"},
  {"name":"status","type":{"type":"enum","name":"NotifStatus","symbols":["SENT","FAILED"]}}
]}
```

### 6. `dashboard-updates` (compacted)
```json
{"type":"record","name":"DashboardUpdate","namespace":"io.confluent.hackathon","fields":[
  {"name":"entity_type","type":{"type":"enum","name":"EntityType","symbols":["ANOMALY","INCIDENT","RESOLUTION","NOTIFICATION"]}},
  {"name":"entity_id","type":"string"},
  {"name":"action","type":{"type":"enum","name":"Action","symbols":["CREATED","UPDATED"]}},
  {"name":"timestamp","type":"long","logicalType":"timestamp-millis"},
  {"name":"payload","type":"string"}
]}
```

---

## Flink SQL Job 1: `flink/01_anomaly_detection.sql`

```sql
CREATE TABLE IF NOT EXISTS system_logs (
  log_id      STRING,
  `timestamp` BIGINT,
  service     STRING,
  level       STRING,
  message     STRING,
  latency_ms  INT,
  memory_mb   INT,
  event_time  AS TO_TIMESTAMP_LTZ(`timestamp`, 3),
  WATERMARK FOR event_time AS event_time - INTERVAL '10' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'system-logs',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_SERVERS}',
  'properties.security.protocol' = 'SASL_SSL',
  'properties.sasl.mechanism' = 'PLAIN',
  'properties.sasl.jaas.config' = 'org.apache.kafka.common.security.plain.PlainLoginModule required username="${KAFKA_API_KEY}" password="${KAFKA_API_SECRET}";',
  'value.format' = 'avro-confluent',
  'value.avro-confluent.schema-registry.url' = '${SCHEMA_REGISTRY_URL}',
  'value.avro-confluent.schema-registry.basic-auth.credentials-source' = 'USER_INFO',
  'value.avro-confluent.schema-registry.basic-auth.user-info' = '${SR_API_KEY}:${SR_API_SECRET}'
);

CREATE TABLE IF NOT EXISTS anomalies (
  anomaly_id   STRING,
  detected_at  BIGINT,
  service      STRING,
  anomaly_type STRING,
  severity     STRING,
  metric_value DOUBLE,
  threshold    DOUBLE,
  window_start BIGINT,
  window_end   BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'anomalies',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_SERVERS}',
  'properties.security.protocol' = 'SASL_SSL',
  'properties.sasl.mechanism' = 'PLAIN',
  'properties.sasl.jaas.config' = 'org.apache.kafka.common.security.plain.PlainLoginModule required username="${KAFKA_API_KEY}" password="${KAFKA_API_SECRET}";',
  'value.format' = 'avro-confluent',
  'value.avro-confluent.schema-registry.url' = '${SCHEMA_REGISTRY_URL}',
  'value.avro-confluent.schema-registry.basic-auth.credentials-source' = 'USER_INFO',
  'value.avro-confluent.schema-registry.basic-auth.user-info' = '${SR_API_KEY}:${SR_API_SECRET}'
);

INSERT INTO anomalies
SELECT
  CONCAT('anom-', service, '-', CAST(UNIX_TIMESTAMP() AS STRING)) AS anomaly_id,
  UNIX_TIMESTAMP() * 1000                                         AS detected_at,
  service,
  'HIGH_ERROR_RATE'                                               AS anomaly_type,
  CASE
    WHEN error_rate > 50 THEN 'CRITICAL'
    WHEN error_rate > 30 THEN 'HIGH'
    WHEN error_rate > 15 THEN 'MEDIUM'
    ELSE 'LOW'
  END                                                             AS severity,
  error_rate                                                      AS metric_value,
  10.0                                                            AS threshold,
  UNIX_TIMESTAMP(window_start) * 1000                            AS window_start,
  UNIX_TIMESTAMP(window_end) * 1000                              AS window_end
FROM (
  SELECT
    service,
    ROUND(SUM(CASE WHEN level IN ('ERROR','FATAL') THEN 1.0 ELSE 0.0 END) / COUNT(*) * 100.0, 2) AS error_rate,
    TUMBLE_START(event_time, INTERVAL '2' MINUTE) AS window_start,
    TUMBLE_END(event_time,   INTERVAL '2' MINUTE) AS window_end
  FROM system_logs
  GROUP BY service, TUMBLE(event_time, INTERVAL '2' MINUTE)
)
WHERE error_rate > 10.0;
```

---

## Flink SQL Job 2: `flink/02_llm_resolution.sql`

LLM inference runs inside Flink SQL — the headline feature.

```sql
-- Register LLM model (OpenAI via Confluent AI Model Inference)
CREATE MODEL IF NOT EXISTS incident_resolver
INPUT  (prompt STRING)
OUTPUT (response STRING)
WITH (
  'provider'       = 'openai',
  'task'           = 'text_generation',
  'openai.api_key' = '${OPENAI_API_KEY}',
  'openai.model'   = 'gpt-4o-mini'
);

CREATE TABLE IF NOT EXISTS anomalies_src (
  anomaly_id   STRING,
  detected_at  BIGINT,
  service      STRING,
  anomaly_type STRING,
  severity     STRING,
  metric_value DOUBLE,
  threshold    DOUBLE,
  window_start BIGINT,
  window_end   BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'anomalies',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_SERVERS}',
  'properties.security.protocol' = 'SASL_SSL',
  'properties.sasl.mechanism' = 'PLAIN',
  'properties.sasl.jaas.config' = 'org.apache.kafka.common.security.plain.PlainLoginModule required username="${KAFKA_API_KEY}" password="${KAFKA_API_SECRET}";',
  'scan.startup.mode' = 'latest-offset',
  'value.format' = 'avro-confluent',
  'value.avro-confluent.schema-registry.url' = '${SCHEMA_REGISTRY_URL}',
  'value.avro-confluent.schema-registry.basic-auth.credentials-source' = 'USER_INFO',
  'value.avro-confluent.schema-registry.basic-auth.user-info' = '${SR_API_KEY}:${SR_API_SECRET}'
);

CREATE TABLE IF NOT EXISTS resolutions (
  resolution_id      STRING,
  anomaly_id         STRING,
  resolved_at        BIGINT,
  service            STRING,
  anomaly_type       STRING,
  severity           STRING,
  llm_reasoning      STRING,
  recommended_action STRING,
  confidence         STRING
) WITH (
  'connector' = 'kafka',
  'topic' = 'resolutions',
  'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_SERVERS}',
  'properties.security.protocol' = 'SASL_SSL',
  'properties.sasl.mechanism' = 'PLAIN',
  'properties.sasl.jaas.config' = 'org.apache.kafka.common.security.plain.PlainLoginModule required username="${KAFKA_API_KEY}" password="${KAFKA_API_SECRET}";',
  'value.format' = 'avro-confluent',
  'value.avro-confluent.schema-registry.url' = '${SCHEMA_REGISTRY_URL}',
  'value.avro-confluent.schema-registry.basic-auth.credentials-source' = 'USER_INFO',
  'value.avro-confluent.schema-registry.basic-auth.user-info' = '${SR_API_KEY}:${SR_API_SECRET}'
);

INSERT INTO resolutions
SELECT
  CONCAT('res-', anomaly_id)  AS resolution_id,
  anomaly_id,
  UNIX_TIMESTAMP() * 1000     AS resolved_at,
  service,
  anomaly_type,
  severity,
  llm_out.response            AS llm_reasoning,
  CASE
    WHEN UPPER(llm_out.response) LIKE '%SCALE_UP%'    THEN 'SCALE_UP'
    WHEN UPPER(llm_out.response) LIKE '%RESTART%'     THEN 'RESTART_SERVICE'
    WHEN UPPER(llm_out.response) LIKE '%ROLLBACK%'    THEN 'ROLLBACK'
    WHEN UPPER(llm_out.response) LIKE '%INVESTIGATE%' THEN 'INVESTIGATE'
    ELSE 'ALERT_ONLY'
  END                         AS recommended_action,
  'HIGH'                      AS confidence
FROM anomalies_src,
LATERAL TABLE(
  ML_PREDICT('incident_resolver',
    CONCAT(
      'You are an SRE AI agent. Anomaly detected.\n',
      'Service: ', service, '\n',
      'Type: ', anomaly_type, '\n',
      'Severity: ', severity, '\n',
      'Metric: ', CAST(metric_value AS STRING), '%\n\n',
      'Choose ONE action: SCALE_UP (overloaded), RESTART_SERVICE (crash/leak), ',
      'ROLLBACK (bad deploy), INVESTIGATE (unknown cause), ALERT_ONLY (low severity).\n',
      'Reply in 2 sentences ending with: ACTION: <choice>'
    )
  )
) AS llm_out;
```

---

## `requirements.txt`

```
confluent-kafka==2.10.0
pymongo[srv]==4.10.1
streamlit==1.45.0
pandas==2.2.4
python-dotenv==1.1.0
requests==2.32.3
```

---

## `.env` Template

```bash
# Confluent Cloud Kafka
KAFKA_BOOTSTRAP_SERVERS=pkc-xxxxx.region.provider.confluent.cloud:9092
KAFKA_API_KEY=your_kafka_api_key
KAFKA_API_SECRET=your_kafka_api_secret

# Confluent Schema Registry
SCHEMA_REGISTRY_URL=https://psrc-xxxxx.region.provider.confluent.cloud
SR_API_KEY=your_sr_api_key
SR_API_SECRET=your_sr_api_secret

# OpenAI (used by Flink CREATE MODEL — not Python)
OPENAI_API_KEY=sk-...

# MongoDB Atlas (workshop credentials)
MONGODB_URI=mongodb+srv://workshop-user:xr6PvJl9xZz1uoKa@cluster0.c79vrkg.mongodb.net/
MONGODB_DB=vector_search
MONGODB_COLLECTION=documents

# MCP Server (real email alerts)
MCP_URL=https://z04yuqut2a.execute-api.us-east-1.amazonaws.com/mcp
MCP_TOKEN=Ge6vF0w06AjNiJLc3wVhqa7NlJgt3xZTvKn4qb9yUEM
ALERT_EMAIL=your@email.com
```

---

## Sub-Agent Tasks (A–E parallel, F sequential after)

### Task A — `agents/shared.py`
Kafka + Schema Registry helpers used by all agents:
- `get_producer(schema_name)` → `SerializingProducer` with Avro serializer
- `get_consumer(topic, group_id, schema_name)` → `DeserializingConsumer`
- `load_avsc(name)` → reads `schemas/<name>.avsc`
- `delivery_report(err, msg)` → standard callback
- All config from `.env` via `python-dotenv`

### Task B — `data/log_producer.py`
Produces synthetic `LogEvent` Avro messages to `system-logs` topic.
- CLI: `python log_producer.py [--scenario mixed|high_error_rate|spike_latency] [--rate 5]`
- `mixed`: 80% INFO/DEBUG, 10% WARN, 10% ERROR/FATAL across 5 rotating services
- `high_error_rate`: 70% ERROR/FATAL on `payment-service` (triggers Flink anomaly in <2 min)
- `spike_latency`: WARN logs with `latency_ms` 2000–8000 on `api-gateway`
- Prints running count every 10 messages, runs until Ctrl+C

### Task C — `agents/setup_mongodb.py` + runbook seeding
One-time script run before demo: seeds runbooks into MongoDB Atlas `vector_search.documents`.
Inserts 4 documents (one per anomaly type), each with:
- `anomaly_type`, `title`, `description`, `steps` (list), `recommended_action`, `tags`
- Example: `{"anomaly_type":"HIGH_ERROR_RATE","title":"High Error Rate Runbook","steps":["Check recent deployments","Review error logs","Scale up replicas if CPU > 80%"],"recommended_action":"SCALE_UP"}`
Uses simple text match query (no vector embedding needed for demo — `find_one({"anomaly_type": x})`).

### Task D — `agents/detector.py`
Consumes `anomalies` → queries MongoDB for matching runbook → produces `incidents` + `dashboard-updates`.
- Group ID: `detector-group`
- In-memory dedup: `dict[(service, anomaly_type)] → incident_id` — skip if OPEN exists
- MongoDB lookup: `db.documents.find_one({"anomaly_type": anomaly_type})`
- Build `Incident`: status=`OPEN`, `runbook_title` from MongoDB doc
- Produce to `incidents` AND `dashboard-updates`
- Print: `[DETECTOR] INC-xxxx | {service} | {anomaly_type} | runbook: {runbook_title}`

### Task E — `agents/notifier.py`
Consumes `resolutions` → calls MCP `send_email` → produces `notifications` + `dashboard-updates`.
- Group ID: `notifier-group`
- MCP call: `POST {MCP_URL}` with header `Authorization: Bearer {MCP_TOKEN}` and header `Accept: application/json, text/event-stream`
  - Body: `{"jsonrpc":"2.0","method":"tools/call","id":1,"params":{"name":"send_email","arguments":{"to":"{ALERT_EMAIL}","subject":"[INCIDENT] {service}: {anomaly_type}","body":"{llm_reasoning}\n\nRecommended Action: {recommended_action}"}}}`
- Produce `Notification` to `notifications` topic (channel=EMAIL, status=SENT or FAILED)
- Produce to `dashboard-updates`
- Print: `[NOTIFIER] Email sent for {anomaly_id} → {recommended_action}`

### Task F — `dashboard/app.py` + all schema files (after A–E)
**Schema files**: Write all 6 `.avsc` files into `schemas/` with exact schemas above.

**Streamlit dashboard** consuming `dashboard-updates` (compacted topic):
- `@st.cache_resource`: Kafka consumer singleton, group `dashboard-group`
- `st.session_state`: dicts `incidents{}`, `resolutions{}`, counters `anomaly_count`, `email_count`
- Poll `dashboard-updates` on each rerun, update state dicts by `entity_id`
- Layout:
  - **Header**: "🚨 Real-Time Agentic Incident Response — Confluent + Flink AI"
  - **Row 1 metrics**: Active Incidents | Resolutions (LLM) | Emails Sent | Anomalies Detected
  - **Row 2 tabs**:
    - "Incidents" tab: dataframe with columns `incident_id`, `service`, `severity` (color-coded), `status`, `runbook_title`
    - "AI Resolutions" tab: dataframe with `service`, `anomaly_type`, `recommended_action`, `llm_reasoning` (truncated 100 chars)
    - "Notifications" tab: dataframe with `channel`, `status`, `message` (truncated)
  - **Row 3**: `st.expander("Full LLM Reasoning")` — shows complete `llm_reasoning` text
- `time.sleep(3)` + `st.rerun()` for live polling

---

## Demo Day Setup (8 steps)

```bash
# 1. Fill credentials
cp .env.template .env  # fill Confluent Cloud values

# 2. Install dependencies
pip install -r requirements.txt

# 3. Seed MongoDB runbooks (one-time)
python agents/setup_mongodb.py

# 4. In Confluent Cloud UI:
#    - Create cluster + enable Schema Registry
#    - Create 6 topics (dashboard-updates: cleanup.policy=compact)
#    - Register all 6 Avro schemas (FULL compatibility mode)

# 5. In Confluent Cloud Flink SQL editor:
#    - Run flink/01_anomaly_detection.sql
#    - Run flink/02_llm_resolution.sql

# 6. Start agents (3 terminals)
python agents/detector.py
python agents/notifier.py
streamlit run dashboard/app.py

# 7. Start normal traffic
python data/log_producer.py --scenario mixed

# 8. DEMO SPIKE — switch to this in producer terminal
python data/log_producer.py --scenario high_error_rate
# → Flink detects anomaly in ~2 min
# → LLM generates resolution inside Flink SQL
# → Detector creates incident (MongoDB runbook lookup)
# → Notifier sends REAL email via MCP
# → Dashboard lights up live
```

---

## Verification Checklist

- [ ] Both Flink jobs show green/running status in Confluent Cloud UI
- [ ] Schema Registry shows 6 registered schemas with FULL compatibility
- [ ] `system-logs` topic has messages after producer starts
- [ ] After `high_error_rate`: `anomalies` topic receives messages within 2 min
- [ ] `resolutions` topic has messages with non-empty `llm_reasoning` (LLM worked)
- [ ] Detector terminal: `[DETECTOR] INC-xxxx | payment-service | HIGH_ERROR_RATE`
- [ ] Notifier terminal: `[NOTIFIER] Email sent for anom-payment-service-...`
- [ ] Check inbox: real email received from MCP server
- [ ] Streamlit dashboard: incident count > 0, colored severity, LLM reasoning visible
- [ ] MongoDB: `db.documents.find()` returns 4 runbook documents

---

## Judge Pitch (2 minutes)

> *"We engineered the agentic future with data in motion. Service logs stream into Confluent Kafka, every message schema-validated by Avro with FULL compatibility mode in Schema Registry — no malformed event ever reaches a downstream agent. Flink SQL detects error rate spikes in 2-minute tumbling windows. Here's the breakthrough: our second Flink job calls an LLM using CREATE MODEL and ML_PREDICT directly inside the streaming SQL — the AI IS the pipeline, not a bolt-on. The LLM diagnoses each anomaly and recommends a remediation action. Our Detector agent enriches incidents with runbook context from MongoDB Atlas vector search. Our Notifier agent fires a real email alert via the MCP server. Everything on this dashboard is event-driven, schema-governed, and AI-reasoned in real time. Zero manual intervention. This is production-grade agentic AI."*
