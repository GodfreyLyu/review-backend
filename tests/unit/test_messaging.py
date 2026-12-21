# Purpose: Check reference-only jobs, version checks, relay confirmation and Kafka security options.
# Notes: Producer and storage are doubles; mark sent after confirmation and exclude source code.
import json
from types import SimpleNamespace
from uuid import uuid4

import pytest

from app.messaging.events import InvalidEvent, decode_job
from app.messaging.kafka import kafka_config
from app.relay.main import Relay

pytestmark = pytest.mark.unit


# Purpose: Build a fresh valid reference-only review event for message and relay unit tests.
# References: tests/unit/test_messaging.py:
# test_event_contains_only_references_and_rejects_wrong_key_or_business_content,
# test_invalid_schema_and_execution_version_are_poison and relay delivery cases.
def envelope():
    return dict(
        event_id=str(uuid4()),
        review_id=str(uuid4()),
        trace_id=str(uuid4()),
        schema_version=1,
        execution_version="review-v1",
        attempt=1,
        created_at=123.0,
    )


# Purpose: Accept reference-only events and reject mismatched Kafka keys or embedded source code.
# References: pytest collection in tests/unit/test_messaging.py.
def test_event_contains_only_references_and_rejects_wrong_key_or_business_content():
    data = envelope()
    assert decode_job(json.dumps(data).encode(), data["review_id"].encode()).attempt == 1
    with pytest.raises(InvalidEvent, match="invalid_key"):
        decode_job(json.dumps(data).encode(), b"other")
    data["source_code"] = "private source"
    with pytest.raises(InvalidEvent, match="unexpected_fields"):
        decode_job(json.dumps(data).encode(), data["review_id"].encode())


# Purpose: Reject unsupported versions and invalid attempt or timestamp values as poison envelopes.
# References: pytest collection in tests/unit/test_messaging.py.
@pytest.mark.parametrize(
    "field,value",
    [
        ("attempt", True),
        ("attempt", 0),
        ("schema_version", 2),
        ("execution_version", "new"),
        ("created_at", float("nan")),
    ],
)
def test_invalid_schema_and_execution_version_are_poison(field, value):
    data = envelope()
    data[field] = value
    with pytest.raises(InvalidEvent):
        decode_job(json.dumps(data).encode(), data["review_id"].encode())


class RelayStore:
    # Purpose: Initialize the list of outbox event IDs marked sent by the relay under test.
    # References: tests/unit/test_messaging.py:
    # test_relay_marks_sent_only_after_broker_confirmation, test_failed_delivery_does_not_mark_sent
    # and test_poison_dlq_without_review_id_uses_event_id_as_kafka_key.
    def __init__(self):
        self.sent = []

    # Purpose: Record that the relay marked an event sent after broker confirmation.
    # References: app/relay/main.py: Relay.publish via the injected RelayStore double.
    def mark_outbox_sent(self, event_id, owner):
        self.sent.append(event_id)
        return True


class Producer:
    # Purpose: Initialize captured messages and the optional delivery error for the producer double.
    # References: tests/unit/test_messaging.py:
    # test_relay_marks_sent_only_after_broker_confirmation, test_failed_delivery_does_not_mark_sent
    # and test_poison_dlq_without_review_id_uses_event_id_as_kafka_key.
    def __init__(self, error=None):
        self.error = error
        self.published = []

    # Purpose: Capture the outgoing event and retain its delivery-confirmation callback.
    # References: app/relay/main.py: Relay.publish via the injected Producer double.
    def produce(self, topic, key, value, on_delivery):
        self.published.append((topic, key, value))
        self.callback = on_delivery

    # Purpose: Invoke the captured delivery callback once with the configured success or error.
    # References: app/relay/main.py: Relay.publish via the injected Producer double.
    def poll(self, timeout):
        callback, self.callback = self.callback, None
        callback(self.error, None)


# Purpose: Mark the outbox event sent only after the producer reports successful broker delivery.
# References: pytest collection in tests/unit/test_messaging.py.
def test_relay_marks_sent_only_after_broker_confirmation():
    store, kafka = RelayStore(), Producer()
    relay = Relay(store, SimpleNamespace(environment="test"), kafka)
    data = envelope()
    row = dict(
        event_id=data["event_id"], review_id=data["review_id"], topic="review.jobs.v1", payload=data
    )
    assert relay.publish(row)
    assert store.sent == [data["event_id"]]
    assert kafka.published[0][1] == data["review_id"].encode()


# Purpose: Leave the outbox event unsent when the producer reports a delivery failure.
# References: pytest collection in tests/unit/test_messaging.py.
def test_failed_delivery_does_not_mark_sent():
    store, kafka = RelayStore(), Producer(error=RuntimeError("unavailable"))
    relay = Relay(store, SimpleNamespace(environment="test"), kafka)
    data = envelope()
    with pytest.raises(RuntimeError, match="unconfirmed"):
        relay.publish(
            dict(
                event_id=data["event_id"],
                review_id=data["review_id"],
                topic="review.jobs.v1",
                payload=data,
            )
        )
    assert store.sent == []


# Purpose: Use event_id as the Kafka key for a poison DLQ event without a review reference.
# References: pytest collection in tests/unit/test_messaging.py.
def test_poison_dlq_without_review_id_uses_event_id_as_kafka_key():
    store, kafka = RelayStore(), Producer()
    relay = Relay(store, SimpleNamespace(environment="test"), kafka)
    event_id = str(uuid4())
    assert relay.publish(
        dict(
            event_id=event_id,
            review_id=None,
            topic="review.jobs.dlq.v1",
            payload={"event_id": event_id, "reason": "invalid_key"},
        )
    )
    assert kafka.published[0][1] == event_id.encode()


# Purpose: Map SASL_SSL credentials, mechanism and CA configuration into Kafka client options.
# References: pytest collection in tests/unit/test_messaging.py.
def test_kafka_security_configuration_supports_sasl_tls():
    settings = SimpleNamespace(
        kafka_bootstrap_servers="broker:9093",
        kafka_security_protocol="SASL_SSL",
        kafka_sasl_username="worker",
        kafka_sasl_password=SimpleNamespace(get_secret_value=lambda: "secret"),
        kafka_sasl_mechanism="SCRAM-SHA-512",
        kafka_ssl_ca_location="/run/ca.pem",
    )
    config = kafka_config(settings)
    assert config["security.protocol"] == "SASL_SSL"
    assert config["ssl.ca.location"] == "/run/ca.pem"
