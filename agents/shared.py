"""
shared.py — Common helpers for all Kafka consumer/producer agents.

Loads configuration from /Users/i323686/aihack/.env and provides
pre-configured Confluent Cloud clients (Schema Registry, SerializingProducer,
DeserializingConsumer).
"""

import os
from pathlib import Path

from dotenv import load_dotenv

from confluent_kafka import SerializingProducer, DeserializingConsumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer, AvroDeserializer
from confluent_kafka.serialization import StringSerializer, StringDeserializer

# ---------------------------------------------------------------------------
# Load environment variables from the project root .env
# ---------------------------------------------------------------------------
_ENV_PATH = Path("/Users/i323686/aihack/.env")
load_dotenv(dotenv_path=_ENV_PATH)

_SCHEMAS_DIR = Path("/Users/i323686/aihack/schemas")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def load_avsc(name: str) -> str:
    """Read and return the contents of /Users/i323686/aihack/schemas/<name>.avsc."""
    schema_path = _SCHEMAS_DIR / f"{name}.avsc"
    return schema_path.read_text(encoding="utf-8")


def get_sr_client() -> SchemaRegistryClient:
    """Return a SchemaRegistryClient configured from environment variables."""
    sr_url = os.environ["SCHEMA_REGISTRY_URL"]
    sr_api_key = os.environ["SR_API_KEY"]
    sr_api_secret = os.environ["SR_API_SECRET"]

    sr_conf = {
        "url": sr_url,
        "basic.auth.user.info": f"{sr_api_key}:{sr_api_secret}",
    }
    return SchemaRegistryClient(sr_conf)


def _kafka_base_conf() -> dict:
    """Return the shared SASL_SSL / Confluent Cloud broker configuration."""
    return {
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanisms": "PLAIN",
        "sasl.username": os.environ["KAFKA_API_KEY"],
        "sasl.password": os.environ["KAFKA_API_SECRET"],
    }


def get_producer(schema_name: str) -> SerializingProducer:
    """
    Return a SerializingProducer that uses:
      - StringSerializer  for the message key
      - AvroSerializer    for the message value (schema loaded from <schema_name>.avsc)
    """
    sr_client = get_sr_client()
    schema_str = load_avsc(schema_name)

    avro_serializer = AvroSerializer(
        schema_registry_client=sr_client,
        schema_str=schema_str,
    )

    producer_conf = {
        **_kafka_base_conf(),
        "key.serializer": StringSerializer("utf_8"),
        "value.serializer": avro_serializer,
    }
    return SerializingProducer(producer_conf)


def get_consumer(topic: str, group_id: str, schema_name: str) -> DeserializingConsumer:
    """
    Return a DeserializingConsumer subscribed to *topic* that uses:
      - StringDeserializer  for the message key
      - AvroDeserializer    for the message value (schema loaded from <schema_name>.avsc)

    The consumer starts from the latest offset for new groups (auto.offset.reset=latest).
    """
    sr_client = get_sr_client()
    schema_str = load_avsc(schema_name)

    avro_deserializer = AvroDeserializer(
        schema_registry_client=sr_client,
        schema_str=schema_str,
    )

    consumer_conf = {
        **_kafka_base_conf(),
        "group.id": group_id,
        "auto.offset.reset": "latest",
        "key.deserializer": StringDeserializer("utf_8"),
        "value.deserializer": avro_deserializer,
    }

    consumer = DeserializingConsumer(consumer_conf)
    consumer.subscribe([topic])
    return consumer


def delivery_report(err, msg) -> None:
    """Delivery callback for SerializingProducer.produce()."""
    if err is not None:
        print(f"[delivery_report] Delivery failed for record {msg.key()}: {err}")
    else:
        print(
            f"[delivery_report] Record {msg.key()} successfully delivered to "
            f"{msg.topic()} [{msg.partition()}] at offset {msg.offset()}"
        )
