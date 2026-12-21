"""Offline adapters for the current dbt event, risk, and summary models.

The adapter only maps supplied rows. It does not connect to a warehouse or
derive spoilage, market, routing, or financial predictions.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, ClassVar, TypeVar
from uuid import UUID


class DbtAdapterError(ValueError):
    """Raised when a dbt row or related rows violate their contract."""


@dataclass(frozen=True)
class SensorEvent:
    """One event-grain row adapted from STG_SENSOR_EVENTS."""

    grain: ClassVar[str] = "event"

    event_id: str
    shipment_id: str
    container_id: str
    sensor_id: str
    event_timestamp: datetime
    commodity: str | None
    commodity_key: str | None
    latitude: Decimal | None
    longitude: Decimal | None
    temperature_c: Decimal | None
    humidity_pct: Decimal | None
    vibration_g: Decimal | None
    kafka_topic: str
    kafka_partition: int
    kafka_offset: int
    kafka_source_key: str
    ingested_at: datetime
    payload_sha256: str


@dataclass(frozen=True)
class ContainerRisk:
    """One event-grain provisional condition-risk row from MART_CONTAINER_RISK."""

    grain: ClassVar[str] = "event"

    event_id: str
    shipment_id: str
    container_id: str
    sensor_id: str
    event_timestamp: datetime
    temperature_c: Decimal | None
    humidity_pct: Decimal | None
    vibration_g: Decimal | None
    temperature_status: str
    humidity_status: str
    vibration_status: str
    data_quality_status: str
    temperature_risk_points: Decimal
    humidity_risk_points: Decimal
    vibration_risk_points: Decimal
    risk_score: Decimal | None
    risk_classification: str
    kafka_topic: str
    kafka_partition: int
    kafka_offset: int
    kafka_source_key: str


@dataclass(frozen=True)
class ShipmentRiskSummary:
    """One shipment/container-grain aggregate from MART_SHIPMENT_RISK_SUMMARY.

    This model has aggregate event counts, not one Kafka source key.
    """

    grain: ClassVar[str] = "shipment_container"

    shipment_id: str
    container_id: str
    total_events: int
    distinct_shipments: int
    distinct_containers: int
    distinct_sensors: int
    abnormal_temperature_events: int | None
    abnormal_humidity_events: int | None
    abnormal_vibration_events: int | None
    high_risk_events: int | None
    medium_risk_events: int | None
    low_risk_events: int | None
    data_quality_issue_events: int | None
    commodity_price_matched_events: int
    commodity_price_unmatched_events: int


@dataclass(frozen=True)
class DbtAnalyticsSnapshot:
    """Validated row collections retaining their distinct model grains."""

    event_rows: tuple[SensorEvent, ...]
    risk_rows: tuple[ContainerRisk, ...]
    shipment_summaries: tuple[ShipmentRiskSummary, ...]


_TEMPERATURE_STATUSES = frozenset(
    {"MISSING", "INVALID_NUMERIC", "ABNORMAL", "NORMAL"}
)
_HUMIDITY_STATUSES = frozenset({"MISSING", "INVALID", "ABNORMAL", "NORMAL"})
_VIBRATION_STATUSES = frozenset({"MISSING", "INVALID", "ABNORMAL", "NORMAL"})
_DATA_QUALITY_STATUSES = frozenset(
    {"MISSING_REQUIRED_READING", "INVALID_READING", "COMPLETE"}
)
_RISK_CLASSIFICATIONS = frozenset({"NOT_ASSESSABLE", "LOW", "MEDIUM", "HIGH"})
_NULLABLE_SUMMARY_COUNTS = frozenset(
    {
        "abnormal_temperature_events",
        "abnormal_humidity_events",
        "abnormal_vibration_events",
        "high_risk_events",
        "medium_risk_events",
        "low_risk_events",
        "data_quality_issue_events",
    }
)

_FieldParser = Callable[[Any, str], Any]
_FieldSchema = Mapping[str, tuple[_FieldParser, bool]]


def _columns(row: Mapping[str, Any], model: str) -> dict[str, Any]:
    if not isinstance(row, Mapping):
        raise DbtAdapterError(f"{model} row must be a mapping")

    result: dict[str, Any] = {}
    for column, value in row.items():
        if not isinstance(column, str):
            raise DbtAdapterError(f"{model} column names must be strings")
        name = column.casefold()
        if name in result:
            raise DbtAdapterError(
                f"{model} row contains duplicate case-insensitive column {column!r}"
            )
        result[name] = value
    return result


def _value(
    row: Mapping[str, Any], field: str, model: str, *, nullable: bool = False
) -> Any:
    if field not in row:
        raise DbtAdapterError(f"{model}.{field} column is required")
    value = row[field]
    if value is None and not nullable:
        raise DbtAdapterError(f"{model}.{field} must not be null")
    return value


def _text(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise DbtAdapterError(f"{field} must be a non-empty string")
    return value


def _decimal(value: Any, field: str) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
        raise DbtAdapterError(f"{field} must be a finite numeric value")
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError) as error:
        raise DbtAdapterError(f"{field} must be a finite numeric value") from error
    if not result.is_finite():
        raise DbtAdapterError(f"{field} must be a finite numeric value")
    return result


def _integer(value: Any, field: str) -> int:
    number = _decimal(value, field)
    if number != number.to_integral_value():
        raise DbtAdapterError(f"{field} must be an integer")
    result = int(number)
    if result < 0:
        raise DbtAdapterError(f"{field} must be at least 0")
    return result


def _utc_datetime(value: Any, field: str) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(
                value[:-1] + "+00:00" if value.endswith("Z") else value
            )
        except ValueError as error:
            raise DbtAdapterError(
                f"{field} must be a valid ISO-8601 timestamp"
            ) from error
    else:
        raise DbtAdapterError(f"{field} must be a datetime or ISO-8601 timestamp")

    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise DbtAdapterError(f"{field} must include a timezone")
    return parsed.astimezone(timezone.utc)


def _uuid(value: Any, field: str) -> str:
    text = _text(value, field)
    try:
        parsed = UUID(text)
    except ValueError as error:
        raise DbtAdapterError(f"{field} must be a UUID") from error
    if str(parsed) != text.lower():
        raise DbtAdapterError(f"{field} must use canonical UUID format")
    return text


def _choice(allowed: frozenset[str]) -> _FieldParser:
    def parse(value: Any, field: str) -> str:
        result = _text(value, field)
        if result not in allowed:
            raise DbtAdapterError(f"{field} has unsupported value {result!r}")
        return result

    return parse


def _map_fields(
    row: Mapping[str, Any], model: str, schema: _FieldSchema
) -> dict[str, Any]:
    columns = _columns(row, model)
    result = {}
    for field, (parser, nullable) in schema.items():
        value = _value(columns, field, model, nullable=nullable)
        result[field] = (
            None if value is None else parser(value, f"{model}.{field}")
        )
    return result


def _validate_source_key(values: Mapping[str, Any], model: str) -> None:
    expected = (
        f"{values['kafka_topic']}:{values['kafka_partition']}:"
        f"{values['kafka_offset']}"
    )
    if values["kafka_source_key"] != expected:
        raise DbtAdapterError(
            f"{model}.kafka_source_key does not match Kafka topic/partition/offset"
        )


_EVENT_SCHEMA: _FieldSchema = {
    "event_id": (_uuid, False),
    "shipment_id": (_text, False),
    "container_id": (_text, False),
    "sensor_id": (_text, False),
    "event_timestamp": (_utc_datetime, False),
    "commodity": (_text, True),
    "commodity_key": (_text, True),
    "latitude": (_decimal, True),
    "longitude": (_decimal, True),
    "temperature_c": (_decimal, True),
    "humidity_pct": (_decimal, True),
    "vibration_g": (_decimal, True),
    "kafka_topic": (_text, False),
    "kafka_partition": (_integer, False),
    "kafka_offset": (_integer, False),
    "kafka_source_key": (_text, False),
    "ingested_at": (_utc_datetime, False),
    "payload_sha256": (_text, False),
}

_RISK_SCHEMA: _FieldSchema = {
    "event_id": (_uuid, False),
    "shipment_id": (_text, False),
    "container_id": (_text, False),
    "sensor_id": (_text, False),
    "event_timestamp": (_utc_datetime, False),
    "temperature_c": (_decimal, True),
    "humidity_pct": (_decimal, True),
    "vibration_g": (_decimal, True),
    "temperature_status": (_choice(_TEMPERATURE_STATUSES), False),
    "humidity_status": (_choice(_HUMIDITY_STATUSES), False),
    "vibration_status": (_choice(_VIBRATION_STATUSES), False),
    "data_quality_status": (_choice(_DATA_QUALITY_STATUSES), False),
    "temperature_risk_points": (_decimal, False),
    "humidity_risk_points": (_decimal, False),
    "vibration_risk_points": (_decimal, False),
    "risk_score": (_decimal, True),
    "risk_classification": (_choice(_RISK_CLASSIFICATIONS), False),
    "kafka_topic": (_text, False),
    "kafka_partition": (_integer, False),
    "kafka_offset": (_integer, False),
    "kafka_source_key": (_text, False),
}

_SUMMARY_REQUIRED_COUNTS = (
    "total_events",
    "distinct_shipments",
    "distinct_containers",
    "distinct_sensors",
    "commodity_price_matched_events",
    "commodity_price_unmatched_events",
)
_SUMMARY_SCHEMA: _FieldSchema = {
    "shipment_id": (_text, False),
    "container_id": (_text, False),
    **{field: (_integer, False) for field in _SUMMARY_REQUIRED_COUNTS},
    **{field: (_integer, True) for field in _NULLABLE_SUMMARY_COUNTS},
}


def map_sensor_event(row: Mapping[str, Any]) -> SensorEvent:
    """Map one STG_SENSOR_EVENTS row without changing its event grain."""
    values = _map_fields(row, "stg_sensor_events", _EVENT_SCHEMA)
    _validate_source_key(values, "stg_sensor_events")
    for field, low, high in (
        ("latitude", Decimal(-90), Decimal(90)),
        ("longitude", Decimal(-180), Decimal(180)),
    ):
        value = values[field]
        if value is not None and not low <= value <= high:
            raise DbtAdapterError(
                f"stg_sensor_events.{field} must be between {low} and {high}"
            )
    return SensorEvent(**values)


def map_container_risk(row: Mapping[str, Any]) -> ContainerRisk:
    """Map one MART_CONTAINER_RISK row; this is not a spoilage prediction."""
    model = "mart_container_risk"
    values = _map_fields(row, model, _RISK_SCHEMA)
    _validate_source_key(values, model)

    classification = values["risk_classification"]
    data_quality = values["data_quality_status"]
    score = values["risk_score"]
    if score is not None and not Decimal(0) <= score <= Decimal(100):
        raise DbtAdapterError(f"{model}.risk_score must be between 0 and 100")
    if (classification == "NOT_ASSESSABLE") != (score is None):
        raise DbtAdapterError(
            f"{model}.risk_score must be null exactly when risk is NOT_ASSESSABLE"
        )
    if (classification == "NOT_ASSESSABLE") == (data_quality == "COMPLETE"):
        raise DbtAdapterError(
            f"{model}.risk_classification and data_quality_status are inconsistent"
        )

    risk_points = tuple(
        values[field]
        for field in (
            "temperature_risk_points",
            "humidity_risk_points",
            "vibration_risk_points",
        )
    )
    if any(value < 0 for value in risk_points):
        raise DbtAdapterError(f"{model} risk point contributions must not be negative")
    if score is not None and score != sum(risk_points, Decimal(0)):
        raise DbtAdapterError(
            f"{model}.risk_score must equal the sum of risk point contributions"
        )
    return ContainerRisk(**values)


def map_shipment_summary(row: Mapping[str, Any]) -> ShipmentRiskSummary:
    """Map one MART_SHIPMENT_RISK_SUMMARY row at shipment/container grain."""
    model = "mart_shipment_risk_summary"
    values = _map_fields(row, model, _SUMMARY_SCHEMA)
    total = values["total_events"]
    if total < 1:
        raise DbtAdapterError(f"{model}.total_events must be at least 1")
    if values["distinct_shipments"] != 1 or values["distinct_containers"] != 1:
        raise DbtAdapterError(
            f"{model} row must represent exactly one shipment/container"
        )
    if values["distinct_sensors"] < 1:
        raise DbtAdapterError(f"{model}.distinct_sensors must be at least 1")
    if values["distinct_sensors"] > total:
        raise DbtAdapterError(f"{model}.distinct_sensors cannot exceed total_events")

    price_counts = (
        values["commodity_price_matched_events"],
        values["commodity_price_unmatched_events"],
    )
    if sum(price_counts) != total:
        raise DbtAdapterError(
            f"{model} price-match counts must reconcile to total_events"
        )
    risk_counts = tuple(
        values[field] for field in ("high_risk_events", "medium_risk_events", "low_risk_events")
    )
    if all(value is not None for value in risk_counts) and sum(risk_counts) > total:
        raise DbtAdapterError(
            f"{model} assessable risk counts cannot exceed total_events"
        )
    for field in (
        "abnormal_temperature_events",
        "abnormal_humidity_events",
        "abnormal_vibration_events",
        "data_quality_issue_events",
    ):
        value = values[field]
        if value is not None and value > total:
            raise DbtAdapterError(f"{model}.{field} cannot exceed total_events")
    return ShipmentRiskSummary(**values)


T = TypeVar("T")
K = TypeVar("K")


def _unique_by(rows: Iterable[T], key: Callable[[T], K], model: str) -> dict[K, T]:
    result: dict[K, T] = {}
    for row in rows:
        row_key = key(row)
        if row_key in result:
            raise DbtAdapterError(f"{model} contains duplicate key {row_key!r}")
        result[row_key] = row
    return result


def _validate_event_risk(event: SensorEvent, risk: ContainerRisk) -> None:
    identity_fields = (
        "event_id",
        "shipment_id",
        "container_id",
        "sensor_id",
        "event_timestamp",
    )
    if any(getattr(event, field) != getattr(risk, field) for field in identity_fields):
        raise DbtAdapterError(
            f"event/risk identity mismatch for {event.kafka_source_key}"
        )
    readings = ("temperature_c", "humidity_pct", "vibration_g")
    if any(getattr(event, field) != getattr(risk, field) for field in readings):
        raise DbtAdapterError(
            f"event/risk readings mismatch for {event.kafka_source_key}"
        )

    statuses = {
        "temperature_c": (
            risk.temperature_status,
            {"MISSING", "INVALID_NUMERIC"},
        ),
        "humidity_pct": (risk.humidity_status, {"MISSING", "INVALID"}),
        "vibration_g": (risk.vibration_status, {"MISSING", "INVALID"}),
    }
    for field, (status, null_statuses) in statuses.items():
        value = getattr(event, field)
        if value is None and status not in null_statuses:
            raise DbtAdapterError(
                f"null {field.removesuffix('_c').removesuffix('_pct').removesuffix('_g')} "
                f"reading has an incompatible risk status for {event.kafka_source_key}"
            )
        if value is not None and status == "MISSING":
            raise DbtAdapterError(
                f"numeric {field} reading has an incompatible risk status "
                f"for {event.kafka_source_key}"
            )
    if (
        event.temperature_c is not None
        and risk.temperature_status == "INVALID_NUMERIC"
    ):
        raise DbtAdapterError(
            f"numeric temperature reading has an incompatible risk status "
            f"for {event.kafka_source_key}"
        )

    humidity_invalid = event.humidity_pct is not None and not (
        Decimal(0) <= event.humidity_pct <= Decimal(100)
    )
    if humidity_invalid and risk.humidity_status != "INVALID":
        raise DbtAdapterError(
            f"humidity outside its valid range is not marked INVALID "
            f"for {event.kafka_source_key}"
        )
    if (
        event.humidity_pct is not None
        and not humidity_invalid
        and risk.humidity_status == "INVALID"
    ):
        raise DbtAdapterError(
            f"valid humidity reading is marked INVALID for {event.kafka_source_key}"
        )
    vibration_invalid = event.vibration_g is not None and event.vibration_g < 0
    if vibration_invalid and risk.vibration_status != "INVALID":
        raise DbtAdapterError(
            f"negative vibration is not marked INVALID for {event.kafka_source_key}"
        )
    if (
        event.vibration_g is not None
        and not vibration_invalid
        and risk.vibration_status == "INVALID"
    ):
        raise DbtAdapterError(
            f"non-negative vibration reading is marked INVALID "
            f"for {event.kafka_source_key}"
        )

    reading_statuses = (
        risk.temperature_status,
        risk.humidity_status,
        risk.vibration_status,
    )
    if "MISSING" in reading_statuses:
        expected_quality = "MISSING_REQUIRED_READING"
    elif any(status in {"INVALID_NUMERIC", "INVALID"} for status in reading_statuses):
        expected_quality = "INVALID_READING"
    else:
        expected_quality = "COMPLETE"
    if risk.data_quality_status != expected_quality:
        raise DbtAdapterError(
            f"data quality status does not reconcile with reading statuses "
            f"for {event.kafka_source_key}"
        )


def _validate_summary(
    summary: ShipmentRiskSummary,
    events: list[SensorEvent],
    risks: list[ContainerRisk],
    group: tuple[str, str],
) -> None:
    if summary.total_events != len(events):
        raise DbtAdapterError(
            f"summary total_events does not reconcile for shipment/container {group!r}"
        )
    if summary.distinct_sensors != len({event.sensor_id for event in events}):
        raise DbtAdapterError(
            f"summary distinct_sensors does not reconcile for shipment/container {group!r}"
        )
    expected_counts = {
        "abnormal_temperature_events": sum(
            risk.temperature_status == "ABNORMAL" for risk in risks
        ),
        "abnormal_humidity_events": sum(
            risk.humidity_status == "ABNORMAL" for risk in risks
        ),
        "abnormal_vibration_events": sum(
            risk.vibration_status == "ABNORMAL" for risk in risks
        ),
        "high_risk_events": sum(risk.risk_classification == "HIGH" for risk in risks),
        "medium_risk_events": sum(
            risk.risk_classification == "MEDIUM" for risk in risks
        ),
        "low_risk_events": sum(risk.risk_classification == "LOW" for risk in risks),
        "data_quality_issue_events": sum(
            risk.data_quality_status != "COMPLETE" for risk in risks
        ),
    }
    for field, expected in expected_counts.items():
        actual = getattr(summary, field)
        if actual is not None and actual != expected:
            raise DbtAdapterError(
                f"summary {field} does not reconcile for shipment/container {group!r}"
            )
    price_counts = (
        summary.commodity_price_matched_events,
        summary.commodity_price_unmatched_events,
    )
    if all(value is not None for value in price_counts) and sum(price_counts) != len(events):
        raise DbtAdapterError(
            "summary commodity-price counts do not reconcile for "
            f"shipment/container {group!r}"
        )


def adapt_dbt_rows(
    event_rows: Iterable[Mapping[str, Any]],
    risk_rows: Iterable[Mapping[str, Any]],
    summary_rows: Iterable[Mapping[str, Any]],
) -> DbtAnalyticsSnapshot:
    """Map and reconcile dbt rows without changing source grains.

    Event and risk rows must correspond one-to-one by Kafka source key.
    Shipment summaries are checked by (shipment_id, container_id); they do
    not receive an invented event-level lineage key.
    """
    events = tuple(map_sensor_event(row) for row in event_rows)
    risks = tuple(map_container_risk(row) for row in risk_rows)
    summaries = tuple(map_shipment_summary(row) for row in summary_rows)

    events_by_key = _unique_by(events, lambda row: row.kafka_source_key, "stg_sensor_events")
    risks_by_key = _unique_by(risks, lambda row: row.kafka_source_key, "mart_container_risk")
    if events_by_key.keys() != risks_by_key.keys():
        missing_risk = sorted(events_by_key.keys() - risks_by_key.keys())
        missing_event = sorted(risks_by_key.keys() - events_by_key.keys())
        raise DbtAdapterError(
            "event/risk source keys do not reconcile "
            f"(missing risk={missing_risk}, missing event={missing_event})"
        )

    event_ids = _unique_by(events, lambda row: row.event_id, "stg_sensor_events event_id")
    risk_ids = _unique_by(risks, lambda row: row.event_id, "mart_container_risk event_id")
    if event_ids.keys() != risk_ids.keys():
        raise DbtAdapterError("event_id values do not reconcile between models")

    events_by_group: dict[tuple[str, str], list[SensorEvent]] = defaultdict(list)
    risks_by_group: dict[tuple[str, str], list[ContainerRisk]] = defaultdict(list)
    for event in events:
        risk = risks_by_key[event.kafka_source_key]
        _validate_event_risk(event, risk)
        events_by_group[(event.shipment_id, event.container_id)].append(event)
        risks_by_group[(risk.shipment_id, risk.container_id)].append(risk)

    summaries_by_group = _unique_by(
        summaries,
        lambda row: (row.shipment_id, row.container_id),
        "mart_shipment_risk_summary",
    )
    if events_by_group.keys() != summaries_by_group.keys():
        missing_summary = sorted(events_by_group.keys() - summaries_by_group.keys())
        missing_events = sorted(summaries_by_group.keys() - events_by_group.keys())
        raise DbtAdapterError(
            "shipment summary groups do not reconcile "
            f"(missing summary={missing_summary}, missing events={missing_events})"
        )
    for group, group_events in events_by_group.items():
        _validate_summary(
            summaries_by_group[group], group_events, risks_by_group[group], group
        )

    return DbtAnalyticsSnapshot(events, risks, summaries)
