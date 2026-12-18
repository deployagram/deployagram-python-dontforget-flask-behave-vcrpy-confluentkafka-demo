"""Starts the run's stack once: the Collector, then Kafka, attached to the Kafka network. Gives each scenario its own Emailer
session, recorded by a VCR.py cassette and by Deployagram."""

import os

import requests
import vcr
from deployagram_behave import DeployagramRun
from deployagram_kafka import KAFKA_COLLECTOR_ENVIRONMENT, connect_kafka, disconnect_kafka
from deployagram_vcrpy import RecordingVcr

from tests.kafka_stack import KAFKA_NETWORK_BROKER, KafkaStack
from tests.support import CALLER, EMAIL_PATH, EMAILER

CASSETTE = "tests/cassettes/suggestion_email.yaml"
# "none" replays the recorded Emailer call and never calls a real Emailer. To record again, run with DONTFORGET_VCR_RECORD_MODE=once.
RECORD_MODE = os.environ.get("DONTFORGET_VCR_RECORD_MODE", "none")
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def only_the_emailer(request):
    """Only the Emailer's calls are recorded. The Schema Registry's port changes on every run, so its calls cannot be replayed."""
    return request if request.path == EMAIL_PATH else None


recorder = vcr.VCR(before_record_request=only_the_emailer)


def before_all(context):
    context.deployagram = DeployagramRun.start(ROOT, name=CALLER, collector_env=KAFKA_COLLECTOR_ENVIRONMENT)
    context.kafka = KafkaStack().__enter__()
    try:
        connect_kafka(context.deployagram.environment, network=context.kafka.network.name, broker_address=KAFKA_NETWORK_BROKER)
    except BaseException:
        context.kafka.__exit__(None, None, None)
        context.deployagram.stop()
        raise


def after_all(context):
    try:
        disconnect_kafka(context.deployagram.environment, network=context.kafka.network.name)
    finally:
        context.kafka.__exit__(None, None, None)
        context.deployagram.stop()


def before_scenario(context, scenario):
    context.cassette = recorder.use_cassette(CASSETTE, record_mode=RECORD_MODE)
    context.cassette.__enter__()
    logger = context.deployagram.logger()
    context.session = RecordingVcr(logger, caller=CALLER, callee=EMAILER).install(requests.Session())
    context.sent_bodies = []
    context.session.hooks["response"].append(
        lambda response, *args, **kwargs: context.sent_bodies.append(response.request.body))


def after_scenario(context, scenario):
    if hasattr(context, "dontforget"):
        context.dontforget.stop()
    context.cassette.__exit__(None, None, None)
    context.deployagram.mark_scenario_end(scenario)
