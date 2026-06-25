-- ============================================================
-- Flink SQL Job 2: LLM-Powered Resolution
-- Run each statement SEPARATELY. Open new tab for each.
-- connector='confluent' always. Table name = Kafka topic name.
-- ============================================================

-- Statement 1: Create OpenAI connection (run once via CLI — already done)
-- confluent flink connection create openai-conn --cloud aws --region ap-south-1
--   --type openai --endpoint https://api.openai.com/v1/chat/completions --api-key <KEY>

-- Statement 2: Register LLM model via Confluent AI Model Inference
CREATE MODEL IF NOT EXISTS incident_resolver
INPUT  (prompt STRING)
OUTPUT (response STRING)
WITH (
  'provider'             = 'openai',
  'task'                 = 'text_generation',
  'openai.connection'    = 'openai-conn',
  'openai.model_version' = 'gpt-4o-mini'
);

-- Statement 2: Create anomalies source table
CREATE TABLE anomalies_src (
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
  'connector'         = 'confluent',
  'scan.startup.mode' = 'latest-offset',
  'value.format'      = 'avro-registry'
);

-- Statement 3: Create resolutions sink table
CREATE TABLE resolutions (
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
  'connector'    = 'confluent',
  'value.format' = 'avro-registry'
);

-- Statement 4: Streaming LLM resolution job (stays running continuously)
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
