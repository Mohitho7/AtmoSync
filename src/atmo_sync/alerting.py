"""Risk evaluation and outbound alert delivery for validated sensor events."""

from __future__ import annotations

import json
import logging
import os
import smtplib
import ssl
from dataclasses import dataclass
from email.message import EmailMessage
from typing import Callable, Iterable
from urllib.request import Request, urlopen

LOGGER = logging.getLogger(__name__)


class AlertDeliveryError(RuntimeError):
    """Raised when an alert has no usable transport or delivery fails."""


@dataclass(frozen=True)
class AlertConfig:
    slack_webhook_url: str | None = None
    smtp_host: str | None = None
    smtp_port: int = 587
    smtp_username: str | None = None
    smtp_password: str | None = None
    smtp_from: str | None = None
    smtp_to: tuple[str, ...] = ()
    smtp_use_tls: bool = True

    @classmethod
    def from_environment(cls) -> "AlertConfig":
        smtp_recipients = os.getenv("ATMOSYNC_ALERT_SMTP_TO")
        if smtp_recipients is None:
            smtp_recipients = os.getenv("ATMOSYNC_ALERT_EMAIL_TO", "")
        smtp_to = tuple(
            address.strip()
            for address in smtp_recipients.split(",")
            if address.strip()
        )
        return cls(
            slack_webhook_url=os.getenv("ATMOSYNC_ALERT_SLACK_WEBHOOK") or None,
            smtp_host=os.getenv("ATMOSYNC_ALERT_SMTP_HOST") or None,
            smtp_port=int(os.getenv("ATMOSYNC_ALERT_SMTP_PORT", "587")),
            smtp_username=os.getenv("ATMOSYNC_ALERT_SMTP_USERNAME") or None,
            smtp_password=os.getenv("ATMOSYNC_ALERT_SMTP_PASSWORD") or None,
            smtp_from=os.getenv("ATMOSYNC_ALERT_SMTP_FROM") or None,
            smtp_to=smtp_to,
            smtp_use_tls=os.getenv(
                "ATMOSYNC_ALERT_SMTP_USE_TLS", "true"
            ).strip().lower()
            in {"1", "true", "yes", "on"},
        )


def evaluate_event_risk(
    event: dict,
    *,
    temperature_min_c: float = -20.0,
    temperature_max_c: float = 40.0,
    humidity_min_pct: float = 20.0,
    humidity_max_pct: float = 90.0,
    vibration_max_g: float = 5.0,
) -> tuple[str, list[str]]:
    """Apply the documented provisional monitoring thresholds."""
    readings = event.get("readings")
    if not isinstance(readings, dict):
        return "NOT_ASSESSABLE", ["missing readings"]

    temperature = readings.get("temperature_c")
    humidity = readings.get("humidity_pct")
    vibration = readings.get("vibration_g")
    reasons: list[str] = []
    invalid_reason = False
    breach_count = 0

    if not isinstance(temperature, (int, float)) or isinstance(temperature, bool):
        reasons.append("temperature missing or invalid")
        invalid_reason = True
    elif not temperature_min_c <= temperature <= temperature_max_c:
        reasons.append("temperature outside monitoring range")
        breach_count += 1

    if not isinstance(humidity, (int, float)) or isinstance(humidity, bool):
        reasons.append("humidity missing or invalid")
        invalid_reason = True
    elif not humidity_min_pct <= humidity <= humidity_max_pct:
        reasons.append("humidity outside monitoring band")
        breach_count += 1

    if not isinstance(vibration, (int, float)) or isinstance(vibration, bool):
        reasons.append("vibration missing or invalid")
        invalid_reason = True
    elif vibration < 0:
        reasons.append("vibration invalid")
        invalid_reason = True
    elif vibration > vibration_max_g:
        reasons.append("vibration above monitoring threshold")
        breach_count += 1

    if invalid_reason:
        return "NOT_ASSESSABLE", reasons
    if breach_count >= 2:
        return "HIGH", reasons
    if breach_count == 1:
        return "MEDIUM", reasons
    return "LOW", []


def format_alert_message(event: dict, classification: str, reasons: Iterable[str]) -> str:
    reason_text = ", ".join(reasons) or "no threshold breach"
    readings = event.get("readings", {})
    return (
        f"AtmoSync {classification} risk: event={event.get('event_id')} "
        f"shipment={event.get('shipment_id')} container={event.get('container_id')} "
        f"temperature_c={readings.get('temperature_c')} "
        f"humidity_pct={readings.get('humidity_pct')} "
        f"vibration_g={readings.get('vibration_g')}; {reason_text}"
    )


class AlertDispatcher:
    """Best-effort Slack and SMTP delivery with explicit transport errors."""

    def __init__(
        self,
        config: AlertConfig | None = None,
        *,
        urlopen: Callable[..., object] = urlopen,
        smtp_class: Callable[..., smtplib.SMTP] = smtplib.SMTP,
    ) -> None:
        self.config = config or AlertConfig.from_environment()
        self._urlopen = urlopen
        self._smtp_class = smtp_class

    def deliver(self, event: dict, classification: str, reasons: Iterable[str]) -> dict[str, bool]:
        message = format_alert_message(event, classification, reasons)
        result = {"slack": False, "email": False}
        smtp_configured_values = (
            self.config.smtp_host,
            self.config.smtp_from,
            self.config.smtp_to,
            self.config.smtp_username,
            self.config.smtp_password,
        )
        smtp_partially_configured = any(smtp_configured_values)
        smtp_configured = bool(
            self.config.smtp_host and self.config.smtp_from and self.config.smtp_to
        )

        if smtp_partially_configured and not smtp_configured:
            raise AlertDeliveryError(
                "SMTP transport requires a host, sender, and at least one recipient"
            )
        if bool(self.config.smtp_username) != bool(self.config.smtp_password):
            raise AlertDeliveryError(
                "SMTP username and password must be configured together"
            )
        if not self.config.slack_webhook_url and not smtp_configured:
            raise AlertDeliveryError("no alert notification transport is configured")

        if self.config.slack_webhook_url:
            payload = json.dumps({"text": message}).encode("utf-8")
            request = Request(
                self.config.slack_webhook_url,
                data=payload,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            try:
                response = self._urlopen(request, timeout=10)
            except OSError as error:
                raise AlertDeliveryError("Slack webhook delivery failed") from error
            response_status = getattr(response, "status", 200)
            if response_status >= 400:
                raise AlertDeliveryError(
                    f"Slack webhook returned HTTP {response_status}"
                )
            result["slack"] = True

        if self.config.smtp_host and self.config.smtp_from and self.config.smtp_to:
            email = EmailMessage()
            email["Subject"] = f"AtmoSync risk alert: {classification}"
            email["From"] = self.config.smtp_from
            email["To"] = ", ".join(self.config.smtp_to)
            email.set_content(
                message
                + "\n\nThis is a provisional rule-based monitoring alert, "
                "not a cargo-safety determination."
            )
            context = ssl.create_default_context()
            try:
                with self._smtp_class(
                    self.config.smtp_host, self.config.smtp_port
                ) as smtp:
                    if self.config.smtp_use_tls:
                        smtp.starttls(context=context)
                    if self.config.smtp_username:
                        smtp.login(self.config.smtp_username, self.config.smtp_password)
                    smtp.send_message(email)
            except (OSError, smtplib.SMTPException) as error:
                raise AlertDeliveryError("SMTP delivery failed") from error
            result["email"] = True

        if not any(result.values()):
            raise AlertDeliveryError("alert was not delivered to any transport")

        LOGGER.info(
            "risk_alert_delivered",
            extra={
                "event_id": event.get("event_id"),
                "risk_classification": classification,
                "slack": result["slack"],
                "email": result["email"],
            },
        )
        return result
