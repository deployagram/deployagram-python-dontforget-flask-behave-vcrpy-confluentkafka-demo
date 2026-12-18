"""Starts Kafka once for the run, and gives each scenario its own Emailer session, recorded by a VCR.py cassette."""

import os

import requests
import vcr

from tests.kafka_stack import KafkaStack
from tests.support import EMAIL_PATH

CASSETTE = "tests/cassettes/suggestion_email.yaml"
# "none" replays the recorded Emailer call and never calls a real Emailer. To record again, run with DONTFORGET_VCR_RECORD_MODE=once.
RECORD_MODE = os.environ.get("DONTFORGET_VCR_RECORD_MODE", "none")


def only_the_emailer(request):
    """Only the Emailer's calls are recorded. The Schema Registry's port changes on every run, so its calls cannot be replayed."""
    return request if request.path == EMAIL_PATH else None


recorder = vcr.VCR(before_record_request=only_the_emailer)


def before_all(context):
    context.kafka = KafkaStack().__enter__()


def after_all(context):
    context.kafka.__exit__(None, None, None)


def before_scenario(context, scenario):
    context.cassette = recorder.use_cassette(CASSETTE, record_mode=RECORD_MODE)
    context.cassette.__enter__()
    context.session = requests.Session()
    context.sent_bodies = []
    context.session.hooks["response"].append(
        lambda response, *args, **kwargs: context.sent_bodies.append(response.request.body))


def after_scenario(context, scenario):
    if hasattr(context, "dontforget"):
        context.dontforget.stop()
    context.cassette.__exit__(None, None, None)
