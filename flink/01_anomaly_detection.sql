-- ============================================================
-- Flink SQL Job 1: Anomaly Detection
-- Run each statement SEPARATELY in Confluent Cloud Flink SQL editor.
-- connector='confluent' always. Table name = Kafka topic name.
-- Topics with hyphens must be backtick-quoted.
-- ============================================================

-- Statement 1: Create source table — name matches topic 'system-logs'
CREATE TABLE `system-logs` (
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
  'connector'         = 'confluent',
  'scan.startup.mode' = 'earliest-offset',
  'value.format'      = 'avro-registry'
);

-- Statement 2: Create sink table — name matches topic 'anomalies'
CREATE TABLE anomalies (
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
  'connector'    = 'confluent',
  'value.format' = 'avro-registry'
);

-- Statement 3: Streaming anomaly detection job (stays running continuously)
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
  CAST(EXTRACT(EPOCH FROM window_start) * 1000 AS BIGINT)        AS window_start,
  CAST(EXTRACT(EPOCH FROM window_end)   * 1000 AS BIGINT)        AS window_end
FROM (
  SELECT
    service,
    ROUND(SUM(CASE WHEN level IN ('ERROR','FATAL') THEN 1.0 ELSE 0.0 END) / COUNT(*) * 100.0, 2) AS error_rate,
    window_start,
    window_end
  FROM TABLE(
    TUMBLE(TABLE `system-logs`, DESCRIPTOR(event_time), INTERVAL '2' MINUTE)
  )
  GROUP BY service, window_start, window_end
)
WHERE error_rate > 10.0;
