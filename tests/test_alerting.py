"""Unit tests for Week 4 alert delivery and risk evaluation."""

from __future__ import annotations

import json
import smtplib
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from atmo_sync.alerting import (
    AlertConfig,
    AlertDeliveryError,
    AlertDispatcher,
    evaluate_event_risk,
)
from atmo_sync.consumers.alerting import RiskAlertConsumer
from atmo_sync.consumers.base import (
    ConsumerConfig,
    ConsumerError,
    ConsumerOutcome,
)
from atmo_sync.simulator import SensorSimulator


class FakeResponse:
    def __init__(self, status: int = 204) -> None:
        self.status = status


class FakeMessage:
    def __init__(self, event: dict, offset: int = 0) -> None:
        self._value = json.dumps(event).encode("utf-8")
        self._offset = offset

    def value(self) -> bytes:
        return self._value

    def topic(self) -> str:
        return "sensor-events-validated"

    def partition(self) -> int:
        return 0

    def offset(self) -> int:
        return self._offset

    def error(self):
        return None


class FakeKafkaConsumer:
    def __init__(self, messages=(), commit_results=()) -> None:
        self.messages = list(messages)
        self.commit_results = list(commit_results)
        self.commits = []
        self.closed = False

    def subscribe(self, _topics) -> None:
        pass

    def poll(self, _timeout):
        return self.messages.pop(0) if self.messages else None

    def commit(self, *, message, asynchronous):
        self.commits.append((message, asynchronous))
        if self.commit_results:
            return self.commit_results.pop(0)
        return []

    def close(self) -> None:
        self.closed = True


class RecordingDispatcher:
    def __init__(self, fail_first: bool = False) -> None:
        self.delivered = []
        self.fail_first = fail_first

    def deliver(self, event, classification, reasons):
        self.delivered.append((event, classification, list(reasons)))
        if self.fail_first and len(self.delivered) == 1:
            raise AlertDeliveryError("notification unavailable")
        return {"slack": True, "email": False}


class FakeSMTP:
    def __init__(self, *, fail_on_send: bool = False) -> None:
        self.fail_on_send = fail_on_send
        self.started_tls = False
        self.credentials = None
        self.messages = []

    def __enter__(self):
        return self

    def __exit__(self, _exc_type, _exc_value, _traceback):
        return False

    def starttls(self, *, context) -> None:
        self.started_tls = context is not None

    def login(self, username, password) -> None:
        self.credentials = (username, password)

    def send_message(self, message) -> None:
        if self.fail_on_send:
            raise smtplib.SMTPException("SMTP delivery failed")
        self.messages.append(message)

def sample_event() -> dict:
    return SensorSimulator(seed=42).generate_events(steps=1)[0]


def high_risk_event() -> dict:
    event = sample_event()
    event["readings"]["humidity_pct"] = 95.0
    event["readings"]["vibration_g"] = 6.0
    return event


def make_consumer(client, dispatcher) -> RiskAlertConsumer:
    return RiskAlertConsumer(
        ConsumerConfig(group_id="alert-test"),
        consumer_client=client,
        dispatcher=dispatcher,
    )


def test_evaluate_event_risk_uses_documented_bands():
    classification, reasons = evaluate_event_risk(high_risk_event())

    assert classification == "HIGH"
    assert len(reasons) == 2


def test_evaluate_event_risk_marks_missing_or_invalid_as_not_assessable():
    event = sample_event()
    event["readings"]["humidity_pct"] = None

    classification, reasons = evaluate_event_risk(event)

    assert classification == "NOT_ASSESSABLE"
    assert "humidity missing or invalid" in reasons


def test_smtp_configuration_uses_documented_recipients_and_legacy_alias():
    with patch.dict(
        "os.environ",
        {
            "ATMOSYNC_ALERT_SMTP_TO": " first@example.com, second@example.com ",
            "ATMOSYNC_ALERT_EMAIL_TO": "legacy@example.com",
        },
        clear=True,
    ):
        config = AlertConfig.from_environment()

    assert config.smtp_to == ("first@example.com", "second@example.com")

    with patch.dict(
        "os.environ",
        {"ATMOSYNC_ALERT_EMAIL_TO": "legacy@example.com"},
        clear=True,
    ):
        legacy_config = AlertConfig.from_environment()

    assert legacy_config.smtp_to == ("legacy@example.com",)


def test_alert_dispatcher_posts_slack_payload():
    event = sample_event()
    posted = []

    def fake_urlopen(request, timeout):
        posted.append((request, timeout))
        return FakeResponse()

    dispatcher = AlertDispatcher(
        AlertConfig(slack_webhook_url="https://example.invalid/hook"),
        urlopen=fake_urlopen,
    )

    result = dispatcher.deliver(event, "MEDIUM", ["temperature outside monitoring range"])

    assert result == {"slack": True, "email": False}
    assert len(posted) == 1
    assert posted[0][0].method == "POST"
    assert posted[0][1] == 10


def test_alert_dispatcher_sends_smtp_to_configured_recipients():
    event = sample_event()
    smtp = FakeSMTP()
    dispatcher = AlertDispatcher(
        AlertConfig(
            smtp_host="smtp.example.test",
            smtp_port=587,
            smtp_username="atmosync",
            smtp_password="test-password",
            smtp_from="alerts@example.test",
            smtp_to=("ops@example.test", "quality@example.test"),
        ),
        smtp_class=lambda _host, _port: smtp,
    )

    result = dispatcher.deliver(event, "MEDIUM", ["test reason"])

    assert result == {"slack": False, "email": True}
    assert smtp.started_tls
    assert smtp.credentials == ("atmosync", "test-password")
    assert smtp.messages[0]["To"] == "ops@example.test, quality@example.test"


def test_no_transport_is_an_explicit_delivery_failure():
    with pytest.raises(AlertDeliveryError, match="no alert notification transport"):
        AlertDispatcher(AlertConfig()).deliver(sample_event(), "MEDIUM", ["reason"])


def test_incomplete_smtp_configuration_is_an_explicit_failure():
    dispatcher = AlertDispatcher(AlertConfig(smtp_host="smtp.example.test"))

    with pytest.raises(AlertDeliveryError, match="requires a host, sender"):
        dispatcher.deliver(sample_event(), "MEDIUM", ["reason"])


def test_slack_delivery_failure_is_reported():
    def fail_request(_request, *, timeout):
        assert timeout == 10
        raise OSError("Slack unavailable")

    dispatcher = AlertDispatcher(
        AlertConfig(slack_webhook_url="https://example.invalid/hook"),
        urlopen=fail_request,
    )

    with pytest.raises(AlertDeliveryError, match="Slack webhook delivery failed"):
        dispatcher.deliver(sample_event(), "MEDIUM", ["reason"])


def test_slack_http_failure_is_reported():
    dispatcher = AlertDispatcher(
        AlertConfig(slack_webhook_url="https://example.invalid/hook"),
        urlopen=lambda _request, **_kwargs: FakeResponse(status=503),
    )

    with pytest.raises(AlertDeliveryError, match="HTTP 503"):
        dispatcher.deliver(sample_event(), "MEDIUM", ["reason"])


def test_smtp_delivery_failure_is_reported():
    smtp = FakeSMTP(fail_on_send=True)
    dispatcher = AlertDispatcher(
        AlertConfig(
            smtp_host="smtp.example.test",
            smtp_from="alerts@example.test",
            smtp_to=("ops@example.test",),
        ),
        smtp_class=lambda _host, _port: smtp,
    )

    with pytest.raises(AlertDeliveryError, match="SMTP delivery failed"):
        dispatcher.deliver(sample_event(), "MEDIUM", ["reason"])


def test_no_transport_does_not_commit_alert_offset():
    client = FakeKafkaConsumer([FakeMessage(high_risk_event())])
    consumer = RiskAlertConsumer(
        ConsumerConfig(group_id="alert-no-transport"),
        consumer_client=client,
        alert_config=AlertConfig(),
    )

    with pytest.raises(ConsumerError, match="offset was not committed"):
        consumer.process_one(0.01)

    assert client.commits == []


def test_slack_failure_does_not_commit_alert_offset():
    client = FakeKafkaConsumer([FakeMessage(high_risk_event())])

    def fail_request(_request, *, timeout):
        assert timeout == 10
        raise OSError("Slack unavailable")

    dispatcher = AlertDispatcher(
        AlertConfig(slack_webhook_url="https://example.invalid/hook"),
        urlopen=fail_request,
    )
    consumer = make_consumer(client, dispatcher)

    with pytest.raises(ConsumerError, match="offset was not committed"):
        consumer.process_one(0.01)

    assert client.commits == []


def test_smtp_failure_does_not_commit_alert_offset():
    client = FakeKafkaConsumer([FakeMessage(high_risk_event())])
    dispatcher = AlertDispatcher(
        AlertConfig(
            smtp_host="smtp.example.test",
            smtp_from="alerts@example.test",
            smtp_to=("ops@example.test",),
        ),
        smtp_class=lambda _host, _port: FakeSMTP(fail_on_send=True),
    )
    consumer = make_consumer(client, dispatcher)

    with pytest.raises(ConsumerError, match="offset was not committed"):
        consumer.process_one(0.01)

    assert client.commits == []


def test_delivery_failure_is_retried_on_redelivery_before_offset_commit():
    event = high_risk_event()
    record = FakeMessage(event)
    client = FakeKafkaConsumer([record, record])
    dispatcher = RecordingDispatcher(fail_first=True)
    consumer = make_consumer(client, dispatcher)

    with pytest.raises(ConsumerError, match="offset was not committed"):
        consumer.process_one(0.01)
    assert client.commits == []

    assert consumer.process_one(0.01) == ConsumerOutcome.PROCESSED
    assert len(dispatcher.delivered) == 2
    assert len(client.commits) == 1


def test_same_process_commit_retry_suppresses_duplicate_alert():
    event = high_risk_event()
    record = FakeMessage(event)
    client = FakeKafkaConsumer(
        [record, record],
        commit_results=[
            [SimpleNamespace(error=RuntimeError("commit failed"))],
            [],
        ],
    )
    dispatcher = RecordingDispatcher()
    consumer = make_consumer(client, dispatcher)

    with pytest.raises(ConsumerError, match="offset commit failed"):
        consumer.process_one(0.01)
    assert len(dispatcher.delivered) == 1

    assert consumer.process_one(0.01) == ConsumerOutcome.DUPLICATE
    assert len(dispatcher.delivered) == 1
    assert len(client.commits) == 2


def test_uncommitted_alert_may_be_resent_after_consumer_restart():
    event = high_risk_event()
    record = FakeMessage(event)
    dispatcher = RecordingDispatcher()
    first_client = FakeKafkaConsumer(
        [record],
        commit_results=[[SimpleNamespace(error=RuntimeError("commit failed"))]],
    )
    first_consumer = make_consumer(first_client, dispatcher)

    with pytest.raises(ConsumerError, match="offset commit failed"):
        first_consumer.process_one(0.01)
    first_consumer.close()

    restarted_client = FakeKafkaConsumer([record])
    restarted_consumer = make_consumer(restarted_client, dispatcher)

    assert restarted_consumer.process_one(0.01) == ConsumerOutcome.PROCESSED
    assert len(dispatcher.delivered) == 2
