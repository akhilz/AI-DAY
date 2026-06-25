"""
log_producer.py — Produces synthetic Avro log events to Confluent Cloud topic `system-logs`.

Usage:
    python log_producer.py [--scenario {mixed,high_error_rate,spike_latency}] [--rate RATE]
"""

import argparse
import os
import random
import time
import uuid
from pathlib import Path

from dotenv import load_dotenv
from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import StringSerializer

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

ENV_PATH = Path("/Users/i323686/aihack/.env")
SCHEMA_PATH = Path("/Users/i323686/aihack/schemas/system_logs.avsc")
TOPIC = "system-logs"

SERVICES = [
    "payment-service",
    "api-gateway",
    "auth-service",
    "order-service",
    "inventory-service",
]

# Human-readable log messages keyed by level
MESSAGES = {
    "DEBUG": [
        "Cache lookup completed in {ms}ms",
        "Request context initialized for trace {trace}",
        "DB connection pool: {n} active, {m} idle",
        "Deserialized payload in {ms}ms",
        "Feature flag evaluated: featureX=false",
    ],
    "INFO": [
        "Request processed successfully in {ms}ms",
        "User {uid} authenticated via OAuth2",
        "Order {oid} created and queued for processing",
        "Inventory check passed for SKU-{sku}",
        "Health check responded OK",
    ],
    "WARN": [
        "Response time {ms}ms exceeds threshold of 1000ms",
        "Retry attempt {n}/3 for downstream call",
        "Connection pool nearing capacity: {n}/{m} in use",
        "Slow query detected: {ms}ms on table orders",
        "Rate limit approaching for client {uid}",
    ],
    "ERROR": [
        "Unhandled exception in request handler: NullPointerException",
        "Payment gateway returned HTTP 502 after {n} retries",
        "Database connection timeout after {ms}ms",
        "Failed to deserialize message from topic {topic}: schema mismatch",
        "Authentication token validation failed for user {uid}",
    ],
    "FATAL": [
        "Out of memory — JVM heap exhausted, shutting down",
        "Cannot connect to primary database after {n} attempts",
        "Critical configuration missing: PAYMENT_API_KEY not set",
        "Disk write failure — data directory full",
        "Uncaught exception in main thread, process terminating",
    ],
}


def _render_message(level: str) -> str:
    """Return a plausible log message string for the given level."""
    template = random.choice(MESSAGES[level])
    return template.format(
        ms=random.randint(5, 9000),
        trace=uuid.uuid4().hex[:8],
        n=random.randint(1, 50),
        m=random.randint(50, 200),
        uid=f"user-{random.randint(1000, 9999)}",
        oid=f"ORD-{random.randint(100000, 999999)}",
        sku=random.randint(1000, 9999),
        topic="system-logs",
    )


# ---------------------------------------------------------------------------
# Scenario generators
# ---------------------------------------------------------------------------

def _event_mixed() -> dict:
    roll = random.random()
    if roll < 0.60:
        level = "INFO"
    elif roll < 0.80:
        level = "DEBUG"
    elif roll < 0.90:
        level = "WARN"
    elif roll < 0.98:
        level = "ERROR"
    else:
        level = "FATAL"

    return {
        "service": random.choice(SERVICES),
        "level": level,
        "latency_ms": random.randint(10, 500),
        "memory_mb": random.randint(128, 1024),
    }


def _event_high_error_rate() -> dict:
    roll = random.random()
    if roll < 0.55:
        level = "ERROR"
    elif roll < 0.70:
        level = "FATAL"
    else:
        level = "INFO"

    return {
        "service": "payment-service",
        "level": level,
        "latency_ms": random.randint(200, 3000),
        "memory_mb": random.randint(256, 2048),
    }


def _event_spike_latency() -> dict:
    return {
        "service": "api-gateway",
        "level": "WARN",
        "latency_ms": random.randint(2000, 8000),
        "memory_mb": random.randint(128, 512),
    }


SCENARIO_GENERATORS = {
    "mixed": _event_mixed,
    "high_error_rate": _event_high_error_rate,
    "spike_latency": _event_spike_latency,
}

# ---------------------------------------------------------------------------
# Avro record builder
# ---------------------------------------------------------------------------

def build_record(scenario: str) -> dict:
    """Build a LogEvent dict ready for Avro serialization (nullable union schema)."""
    gen = SCENARIO_GENERATORS[scenario]
    base = gen()
    return {
        "log_id":     base["service"] + "-" + str(uuid.uuid4()),
        "timestamp":  int(time.time() * 1000),
        "service":    base["service"],
        "level":      base["level"],
        "message":    _render_message(base["level"]),
        "latency_ms": base.get("latency_ms"),
        "memory_mb":  base.get("memory_mb"),
    }


# ---------------------------------------------------------------------------
# Avro serialization helpers
# ---------------------------------------------------------------------------

def dict_to_log_event(obj: dict, ctx) -> dict:
    """
    Confluent AvroSerializer requires a to_dict callable.
    The schema uses a union [null, int] for nullable fields, so None is valid.
    """
    return obj


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Synthetic log event producer for Confluent Cloud.")
    parser.add_argument(
        "--scenario",
        choices=["mixed", "high_error_rate", "spike_latency"],
        default="mixed",
        help="Log generation scenario (default: mixed)",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=5.0,
        help="Messages per second (default: 5)",
    )
    return parser.parse_args()


def build_producer(schema_str: str) -> SerializingProducer:
    """Construct a SerializingProducer wired to Confluent Cloud."""
    bootstrap = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    api_key = os.environ["KAFKA_API_KEY"]
    api_secret = os.environ["KAFKA_API_SECRET"]
    sr_url = os.environ["SCHEMA_REGISTRY_URL"]
    sr_api_key = os.environ["SR_API_KEY"]
    sr_api_secret = os.environ["SR_API_SECRET"]

    sr_client = SchemaRegistryClient(
        {
            "url": sr_url,
            "basic.auth.user.info": f"{sr_api_key}:{sr_api_secret}",
        }
    )

    avro_serializer = AvroSerializer(
        schema_registry_client=sr_client,
        schema_str=schema_str,
        to_dict=dict_to_log_event,
    )

    producer_config = {
        "bootstrap.servers": bootstrap,
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "PLAIN",
        "sasl.username": api_key,
        "sasl.password": api_secret,
        "key.serializer": StringSerializer("utf_8"),
        "value.serializer": avro_serializer,
    }

    return SerializingProducer(producer_config)


def delivery_report(err, msg):
    """Callback invoked once a message is acknowledged or fails."""
    if err is not None:
        print(f"[PRODUCER] Delivery failed: {err}")


def main():
    load_dotenv(ENV_PATH)
    args = parse_args()

    schema_str = SCHEMA_PATH.read_text()
    producer = build_producer(schema_str)

    interval = 1.0 / args.rate
    count = 0

    print(f"[PRODUCER] Starting | scenario={args.scenario} | rate={args.rate} msg/s")
    print("[PRODUCER] Press Ctrl+C to stop.\n")

    try:
        while True:
            record = build_record(args.scenario)
            producer.produce(
                topic=TOPIC,
                key=record["service"],
                value=record,
                on_delivery=delivery_report,
            )
            producer.poll(0)
            count += 1

            if count % 10 == 0:
                print(f"[PRODUCER] Sent {count} messages | scenario={args.scenario}")

            time.sleep(interval)

    except KeyboardInterrupt:
        print(f"\n[PRODUCER] Interrupted. Flushing remaining messages...")

    finally:
        producer.flush()
        print(f"[PRODUCER] Done. Total messages sent: {count}")


if __name__ == "__main__":
    main()
