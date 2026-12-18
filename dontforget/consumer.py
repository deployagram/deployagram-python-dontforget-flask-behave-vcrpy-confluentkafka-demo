"""Reads Avro suggestions from the suggestions topic, and emails each one to the Emailer, from a background thread."""

import threading
import uuid

import requests
from confluent_kafka import Consumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from dontforget.email import email_for
from dontforget.emailer import EmailerClient

TOPIC = "ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic"
POLL_SECONDS = 1.0


def build_consumer(bootstrap_servers: str, group_id: str) -> Consumer:
    """A consumer that starts from the earliest message, and commits as it goes."""
    return Consumer({
        "bootstrap.servers": bootstrap_servers,
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    })


class RunningDontForget:
    """A running DontForget. `stop()` ends the loop and closes the consumer, and re-raises any error the loop stopped with."""

    def __init__(self, stop_requested: threading.Event):
        self._stop_requested = stop_requested
        self._thread = None
        self.error = None

    def stop(self) -> None:
        self._stop_requested.set()
        if self._thread is not None:
            self._thread.join(timeout=30)
        if self.error is not None:
            raise self.error


def start_dontforget(*, bootstrap_servers: str, schema_registry_url: str, emailer_base_url: str,
                     session: requests.Session, consumer=None, group_id: str | None = None) -> RunningDontForget:
    """Starts reading from the topic. `consumer` is a confluent-kafka consumer; the default is built here. It can be given so
    that a test can wrap it. Returns once the consumer is subscribed."""
    registry = SchemaRegistryClient({"url": schema_registry_url})
    deserializer = AvroDeserializer(registry)
    if consumer is None:
        consumer = build_consumer(bootstrap_servers, group_id or "boot-dont-forget-" + uuid.uuid4().hex)
    consumer.subscribe([TOPIC])
    emailer = EmailerClient(session, emailer_base_url)
    stop_requested = threading.Event()
    running = RunningDontForget(stop_requested)

    def loop():
        try:
            while not stop_requested.is_set():
                message = consumer.poll(POLL_SECONDS)
                if message is None or message.error() is not None:
                    continue
                handle(message, deserializer, emailer)
        except Exception as error:  # the loop stops, and the error is raised by stop(), so a failed email is not skipped silently
            running.error = error
        finally:
            consumer.close()

    thread = threading.Thread(target=loop, name="dontforget-consumer", daemon=True)
    running._thread = thread
    thread.start()
    return running


def handle(message, deserializer: AvroDeserializer, emailer: EmailerClient) -> None:
    value = deserializer(message.value(), SerializationContext(TOPIC, MessageField.VALUE))
    emailer.send(email_for(value["email"], value["suggestion"]))
