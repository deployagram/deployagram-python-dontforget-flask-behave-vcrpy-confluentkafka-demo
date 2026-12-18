"""Starts DontForget: the consumer on the topic, and the Flask host for its status route."""

import os
import threading

import requests

from dontforget.app import create_app
from dontforget.consumer import start_dontforget


def run() -> None:
    running = start_dontforget(
        bootstrap_servers=os.environ.get("KAFKA_BROKERS", "localhost:9092"),
        schema_registry_url=os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8081"),
        emailer_base_url=os.environ.get("EMAILER_BASE_URL", "http://localhost:9001"),
        session=requests.Session(),
    )
    try:
        create_app().run(host="127.0.0.1", port=int(os.environ.get("PORT", "8083")))
    finally:
        running.stop()


if __name__ == "__main__":
    run()
