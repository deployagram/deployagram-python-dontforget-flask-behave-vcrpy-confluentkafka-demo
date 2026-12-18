# Deployagram Python DontForget Demo (Flask, behave, VCR.py, confluent-kafka)

A Python service that reads suggestions from a Kafka topic that another organisation publishes to, and emails each reader through the
Emailer. DontForget is an HTTP client (of the Emailer) and a Kafka consumer. The tests are behave (Gherkin) scenarios.

## What it does

* It reads Avro messages from `ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic`. Kafka does not allow `:` in a topic
  name, so the topic name uses `__COLON__` in its place. The schema is `schemas/dont_forget_message.avsc`, and the consumer starts from the
  earliest message.
* For each message it posts an email to the Emailer: `POST /Emailer/email` with `Accept: application/json`, and a body of
  `{ email, subject, body }`.
* The body names the book and the first word of each author's name, for example "We think you've recently considered Refactoring
  (Fowler, Beck). The 1st edition is available in paperback!"
* A failed Emailer call stops the consumer loop, and the error is raised by `stop()`. A failed email is not skipped silently.

DontForget has no business endpoints. The Flask app is its host, and its one route, `GET /DontForget/status`, reports that it is reading.

## Tech

* Python 3.13, Flask, `requests` (a session, so the calls can be recorded), confluent-kafka with the Avro deserializer
* behave for the Gherkin scenarios (`features/`), VCR.py for the Emailer's answer (`tests/cassettes/`)
* Testcontainers starts Kafka and a Schema Registry in Docker for the tests. Docker must be running

## Project layout

```
dontforget/
    app.py        the Flask host, with GET /DontForget/status
    consumer.py   reads the topic on a background thread, and emails each suggestion
    email.py      the email for a suggestion, and the author surnames
    emailer.py    POST /Emailer/email, through a requests session
    main.py       runs DontForget: the consumer and the Flask host
features/
    suggestion_email.feature   the scenario, in Gherkin
    environment.py             starts the Collector and Kafka for the run, and the VCR cassette and session for each scenario
    steps/suggestion_steps.py  the given, when and then steps
tests/
    cassettes/suggestion_email.yaml   the Emailer's recorded answer
    kafka_stack.py                    the Testcontainers set-up for Kafka and the Schema Registry, on a network of its own
    support.py                        the test data, and the publisher that writes the suggestion as Avro
schemas/dont_forget_message.avsc      the Avro schema of the message on the topic
```

## Run the application

It needs a Kafka broker, a Schema Registry, and an Emailer to call. The settings come from the environment: `KAFKA_BROKERS` (default
`localhost:9092`), `SCHEMA_REGISTRY_URL` (default `http://localhost:8081`), `EMAILER_BASE_URL` (default `http://localhost:9001`), and
`PORT` for the status route (default `8083`).

```bash
.venv/bin/python -m dontforget.main
```

## Run the tests

```bash
python3.13 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python -m behave
```

The tests replay the Emailer's answer from `tests/cassettes/suggestion_email.yaml`. They do not need an Emailer. The cassette is recorded
against a real Emailer, and only the Emailer's call is recorded, because the Schema Registry's port changes on every run. To record it again,
start the Emailer demo on port 9001 and run:

```bash
DONTFORGET_VCR_RECORD_MODE=once .venv/bin/python -m behave
```

## Deployagram

The tests are instrumented with Deployagram. The calls are recorded on the Collector:

| Call | How it is recorded |
|---|---|
| Kafka → DontForget (the consumed message) | `deployagram-confluent-kafka` `RecordingConsumer` records each message as it is read, before DontForget handles it |
| DontForget → Emailer (the HTTP call) | `deployagram-vcrpy` `RecordingVcr` records each call from a response hook on the `requests` session, in both record and replay mode |

* `features/environment.py` starts the Collector in Kafka runtime mode, then Kafka and the Schema Registry on a Docker network, and
  attaches the Collector to that network. If one Collector is already running, the run uses it, and it must be in runtime mode.
* There is no Proxy, so the run does not start one. The Emailer is named `ORG_ctm_01m2zttafctbr81r36aem7z8qw:Emailer`.
* Each scenario's end is marked as `DontForget.<scenario name>` (`deployagram-behave`).
* `.github/workflows/prod-release.yml` starts a Collector before the build, marks the test run complete, runs the contract query, flushes the
  run to Deployagram Cloud, and runs the contract check.

To run the tests with Deployagram, copy the `.env` and `.deployagram` files into this folder. Neither is checked in.

The `deployagram-*` packages (`deployagram-environment`, `deployagram-kafka`, `deployagram-confluent-kafka`, `deployagram-vcrpy`, `deployagram-behave`, `deployagram-core`, `deployagram-logger-client`) are pinned in `requirements.txt`, so `pip install -r requirements.txt` installs them from PyPI.

## License Files

You will need to obtain a license to be able to use Deployagram. This can be done through the deployagram.com site.
