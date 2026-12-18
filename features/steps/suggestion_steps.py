import time
import uuid

from behave import given, when, then
from deployagram_confluent_kafka import RecordingConsumer

from dontforget.consumer import build_consumer, start_dontforget
from tests.support import CALLER, EMAILER_URL, body_as_dict, expected_email, publish_suggestion


@given("DontForget is reading the suggestions topic")
def step_dontforget_reading(context):
    consumer = build_consumer(context.kafka.bootstrap_servers, "boot-dont-forget-" + uuid.uuid4().hex)
    context.dontforget = start_dontforget(
        bootstrap_servers=context.kafka.bootstrap_servers,
        schema_registry_url=context.kafka.schema_registry_url,
        emailer_base_url=EMAILER_URL,
        session=context.session,
        consumer=RecordingConsumer(consumer, context.deployagram.logger(), CALLER),
    )


@when('a suggestion for "{address}" is published to the topic')
def step_publish(context, address):
    publish_suggestion(context.kafka, address)


@then('the Emailer is called once, with the email for "{address}"')
def step_emailer_called(context, address):
    deadline = time.monotonic() + 15
    while not context.sent_bodies and time.monotonic() < deadline:
        time.sleep(0.1)
    assert len(context.sent_bodies) == 1, f"the Emailer was called {len(context.sent_bodies)} times"
    assert body_as_dict(context.sent_bodies[0]) == expected_email(address)
