"""Kafka consumer that sends alerts for provisional high-risk events."""

from __future__ import annotations

import logging
from typing import Any

from ..alerting import (
    AlertConfig,
    AlertDeliveryError,
    AlertDispatcher,
    evaluate_event_risk,
)
from .base import (
    ConsumerConfig,
    ConsumerError,
    DEFAULT_ALERT_GROUP_ID,
    KafkaEventConsumer,
)
from .consumer_cli import run_consumer_cli

LOGGER = logging.getLogger(__name__)


class RiskAlertConsumer(KafkaEventConsumer):
    """Dispatch one alert for each newly processed non-low-risk event."""

    def __init__(
        self,
        config: ConsumerConfig | None = None,
        *,
        consumer_client: Any | None = None,
        dispatcher: AlertDispatcher | None = None,
        alert_config: AlertConfig | None = None,
    ) -> None:
        self.dispatcher = dispatcher or AlertDispatcher(
            alert_config or AlertConfig.from_environment()
        )
        super().__init__(
            config or ConsumerConfig(group_id=DEFAULT_ALERT_GROUP_ID),
            event_handler=self._alert_event,
            consumer_client=consumer_client,
        )

    def _alert_event(self, event: dict[str, Any]) -> None:
        classification, reasons = evaluate_event_risk(event)
        if classification == "LOW":
            LOGGER.info(
                "risk_alert_suppressed",
                extra={
                    "event_id": event["event_id"],
                    "risk_classification": classification,
                },
            )
            return
        try:
            self.dispatcher.deliver(event, classification, reasons)
        except AlertDeliveryError as error:
            raise ConsumerError(
                "risk alert delivery failed; Kafka offset was not committed"
            ) from error


def main(argv: list[str] | None = None) -> int:
    return run_consumer_cli(
        RiskAlertConsumer,
        default_group_id=DEFAULT_ALERT_GROUP_ID,
        group_env_var="ATMOSYNC_ALERT_CONSUMER_GROUP_ID",
        description="Send Slack/email alerts for high-risk monitoring events.",
        argv=argv,
    )


if __name__ == "__main__":
    raise SystemExit(main())
