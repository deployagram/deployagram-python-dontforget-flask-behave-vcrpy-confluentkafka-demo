"""Test data, and the When step's publisher: a suggestion as Avro on the topic, with the schema in the Schema Registry."""

import json
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

# The cross-org topic. ":" is not legal in a Kafka topic name, so "__COLON__" stands in for it.
TOPIC = "ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic"
EMAILER_URL = "http://localhost:9001"
EMAIL_PATH = "/Emailer/email"
# The names Deployagram records the calls by: DontForget calls the Emailer, namespaced as the Emailer is.
CALLER = "DontForget"
EMAILER = "ORG_ctm_01m2zttafctbr81r36aem7z8qw:Emailer"
SCHEMA_PATH = Path(__file__).resolve().parent.parent / "schemas" / "dont_forget_message.avsc"

BOOK = {"name": "Refactoring", "edition": "1st", "format": "paperback", "authors": ["Fowler Martin", "Beck Kent"]}

SUBJECT = "Don't forget to check this out!"
BODY = "We think you've recently considered Refactoring (Fowler, Beck). The 1st edition is available in paperback!"


def expected_email(address: str) -> dict:
    return {"email": address, "subject": SUBJECT, "body": BODY}


def publish_suggestion(kafka_stack, address: str) -> None:
    """Writes a suggestion for `address` to the topic as Avro, and waits for Kafka to confirm it."""
    registry = SchemaRegistryClient({"url": kafka_stack.schema_registry_url})
    serializer = AvroSerializer(registry, SCHEMA_PATH.read_text(encoding="utf-8"))
    value = {"email": address, "suggestion": BOOK}
    producer = Producer({"bootstrap.servers": kafka_stack.bootstrap_servers})
    producer.produce(
        TOPIC,
        key=address,
        value=serializer(value, SerializationContext(TOPIC, MessageField.VALUE)),
        on_delivery=_must_deliver,
    )
    if producer.flush(10):
        raise RuntimeError("Kafka did not confirm the suggestion")


def _must_deliver(error, _message):
    if error is not None:
        raise RuntimeError(f"Kafka did not confirm the suggestion: {error}")


def body_as_dict(raw) -> dict:
    return json.loads(raw.decode("utf-8") if isinstance(raw, bytes) else raw)
