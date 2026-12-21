"""Deterministic, batch-safe processing for validated dbt analytics rows."""

from __future__ import annotations

import csv
import re
from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from .analytics_adapter import (
    ContainerRisk,
    DbtAdapterError,
    DbtAnalyticsSnapshot,
    SensorEvent,
    adapt_dbt_rows,
    map_container_risk,
    map_sensor_event,
    map_shipment_summary,
)


class AnalyticsInputError(ValueError):
    """Raised when a batch or optional analytics input is malformed."""


@dataclass(frozen=True)
class DbtAnalyticsBatch:
    """Raw dbt rows for one batch; validation is performed by the A1 adapter."""

    event_rows: Iterable[Mapping[str, Any]]
    risk_rows: Iterable[Mapping[str, Any]]
    summary_rows: Iterable[Mapping[str, Any]]


@dataclass(frozen=True)
class CommodityPrice:
    commodity_key: str
    price: Decimal
    currency: str
    effective_date: date
    unit: str | None


@dataclass(frozen=True)
class CommodityPriceMatch:
    event_id: str
    kafka_source_key: str
    status: str
    reason: str | None
    price: Decimal | None
    currency: str | None
    effective_date: date | None
    unit: str | None


@dataclass(frozen=True)
class ProcessedSensorEvent:
    event: SensorEvent
    risk: ContainerRisk
    previous_temperature_c: Decimal | None
    temperature_change_c: Decimal | None
    temperature_change_status: str
    price_match: CommodityPriceMatch


@dataclass(frozen=True)
class SensorStatistics:
    shipment_id: str
    container_id: str
    sensor_id: str
    event_count: int
    temperature_count: int
    temperature_min_c: Decimal | None
    temperature_max_c: Decimal | None
    temperature_mean_c: Decimal | None
    humidity_count: int
    humidity_min_pct: Decimal | None
    humidity_max_pct: Decimal | None
    humidity_mean_pct: Decimal | None
    vibration_count: int
    vibration_min_g: Decimal | None
    vibration_max_g: Decimal | None
    vibration_mean_g: Decimal | None


@dataclass(frozen=True)
class ShipmentRiskSummary:
    shipment_id: str
    container_id: str
    total_events: int
    distinct_sensors: int
    abnormal_temperature_events: int
    abnormal_humidity_events: int
    abnormal_vibration_events: int
    high_risk_events: int
    medium_risk_events: int
    low_risk_events: int
    not_assessable_events: int
    data_quality_issue_events: int
    matched_price_events: int | None
    unmatched_price_events: int | None


@dataclass(frozen=True)
class Readiness:
    status: str
    missing_inputs: tuple[str, ...]


@dataclass(frozen=True)
class ArbitrageInputs:
    cargo_quantity: Decimal | int | float | None = None
    cargo_unit: str | None = None
    market_price: Decimal | int | float | None = None
    market_currency: str | None = None
    price_unit: str | None = None
    route_distance_km: Decimal | int | float | None = None
    route_eta_hours: Decimal | int | float | None = None
    transport_cost: Decimal | int | float | None = None
    rerouting_cost: Decimal | int | float | None = None
    cost_currency: str | None = None
    expected_loss_amount: Decimal | int | float | None = None
    loss_currency: str | None = None


@dataclass(frozen=True)
class AnalyticsResult:
    processed_events: tuple[ProcessedSensorEvent, ...]
    sensor_statistics: tuple[SensorStatistics, ...]
    shipment_summaries: tuple[ShipmentRiskSummary, ...]
    market_opportunity_readiness: Readiness
    arbitrage_readiness: Readiness


_CURRENCY = re.compile(r"^[A-Z]{3}$")
_VALID_READING_STATUSES = frozenset({"NORMAL", "ABNORMAL"})


def _decimal(value: Any, field: str) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
        raise AnalyticsInputError(f"{field} must be a finite numeric value")
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError) as error:
        raise AnalyticsInputError(f"{field} must be a finite numeric value") from error
    if not result.is_finite():
        raise AnalyticsInputError(f"{field} must be a finite numeric value")
    return result


def _parse_effective_date(value: Any, field: str) -> date:
    if isinstance(value, datetime):
        if value.tzinfo is None or value.utcoffset() is None:
            raise AnalyticsInputError(f"{field} datetime must include a timezone")
        return value.astimezone(timezone.utc).date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value)
        except ValueError as error:
            raise AnalyticsInputError(f"{field} must be an ISO date") from error
    raise AnalyticsInputError(f"{field} must be an ISO date or datetime")


def _price_row(row: Mapping[str, Any], index: int) -> CommodityPrice:
    if not isinstance(row, Mapping):
        raise AnalyticsInputError(f"commodity price row {index} must be a mapping")
    values: dict[str, Any] = {}
    for column, value in row.items():
        if not isinstance(column, str):
            raise AnalyticsInputError(
                f"commodity price row {index} column names must be strings"
            )
        key = column.casefold()
        if key in values:
            raise AnalyticsInputError(
                f"commodity price row {index} has duplicate case-insensitive "
                f"column {column!r}"
            )
        values[key] = value
    if "commodity_key" not in values and "commodity" in values:
        values["commodity_key"] = values["commodity"]
    if "effective_date" not in values and "price_effective_date" in values:
        values["effective_date"] = values["price_effective_date"]
    if "price_unit" not in values and "unit" in values:
        values["price_unit"] = values["unit"]

    required = (
        "commodity_key",
        "price_usd_per_unit",
        "currency",
        "effective_date",
    )
    missing = [field for field in required if field not in values or values[field] is None]
    if missing:
        raise AnalyticsInputError(
            f"commodity price row {index} is missing required fields: "
            f"{', '.join(missing)}"
        )
    commodity_key = values["commodity_key"]
    if not isinstance(commodity_key, str) or not commodity_key.strip():
        raise AnalyticsInputError(
            f"commodity price row {index}.commodity_key must be non-empty text"
        )
    price = _decimal(values["price_usd_per_unit"], f"commodity price row {index}.price")
    if price <= 0:
        raise AnalyticsInputError(
            f"commodity price row {index}.price_usd_per_unit must be greater than 0"
        )
    currency = values["currency"]
    if not isinstance(currency, str) or not _CURRENCY.fullmatch(currency):
        raise AnalyticsInputError(
            f"commodity price row {index}.currency must be a three-letter "
            "uppercase currency code"
        )
    unit = values.get("price_unit")
    if unit is not None and (not isinstance(unit, str) or not unit.strip()):
        raise AnalyticsInputError(
            f"commodity price row {index}.price_unit must be non-empty text or null"
        )
    return CommodityPrice(
        commodity_key=commodity_key.strip().casefold(),
        price=price,
        currency=currency,
        effective_date=_parse_effective_date(
            values["effective_date"], f"commodity price row {index}.effective_date"
        ),
        unit=unit.strip() if isinstance(unit, str) else None,
    )


def _parse_prices(
    rows: Iterable[Mapping[str, Any]] | None,
) -> tuple[CommodityPrice, ...] | None:
    if rows is None:
        return None
    try:
        materialized = tuple(rows)
    except TypeError as error:
        raise AnalyticsInputError("commodity price rows must be iterable") from error
    parsed = tuple(
        _price_row(row, index) for index, row in enumerate(materialized)
    )
    return tuple(
        sorted(
            set(parsed),
            key=lambda price: (
                price.commodity_key,
                price.effective_date,
                price.price,
                price.currency,
                price.unit or "",
            ),
        )
    )


def _match_price(
    event: SensorEvent, prices: tuple[CommodityPrice, ...] | None
) -> CommodityPriceMatch:
    if prices is None:
        return CommodityPriceMatch(
            event.event_id,
            event.kafka_source_key,
            "NOT_PROVIDED",
            "commodity price rows were not supplied",
            None,
            None,
            None,
            None,
        )
    if event.commodity_key is None:
        return CommodityPriceMatch(
            event.event_id,
            event.kafka_source_key,
            "UNMATCHED",
            "MISSING_COMMODITY_KEY",
            None,
            None,
            None,
            None,
        )
    key = event.commodity_key.strip().casefold()
    candidates = tuple(price for price in prices if price.commodity_key == key)
    if not candidates:
        return CommodityPriceMatch(
            event.event_id,
            event.kafka_source_key,
            "UNMATCHED",
            "NO_COMMODITY_MATCH",
            None,
            None,
            None,
            None,
        )
    effective = tuple(
        price
        for price in candidates
        if price.effective_date <= event.event_timestamp.date()
    )
    if not effective:
        return CommodityPriceMatch(
            event.event_id,
            event.kafka_source_key,
            "UNMATCHED",
            "NO_PRICE_EFFECTIVE_ON_OR_BEFORE_EVENT",
            None,
            None,
            None,
            None,
        )
    newest_date = max(price.effective_date for price in effective)
    newest = tuple(price for price in effective if price.effective_date == newest_date)
    if len(newest) != 1:
        return CommodityPriceMatch(
            event.event_id,
            event.kafka_source_key,
            "AMBIGUOUS",
            "MULTIPLE_QUOTES_ON_EFFECTIVE_DATE",
            None,
            None,
            newest_date,
            None,
        )
    quote = newest[0]
    return CommodityPriceMatch(
        event.event_id,
        event.kafka_source_key,
        "MATCHED",
        None,
        quote.price,
        quote.currency,
        quote.effective_date,
        quote.unit,
    )


def _event_order(event: SensorEvent) -> tuple[datetime, str, int, int]:
    return (
        event.event_timestamp,
        event.kafka_topic,
        event.kafka_partition,
        event.kafka_offset,
    )


def _value_statistics(
    values: list[Decimal],
) -> tuple[int, Decimal | None, Decimal | None, Decimal | None]:
    if not values:
        return 0, None, None, None
    return (
        len(values),
        min(values),
        max(values),
        sum(values, Decimal(0)) / Decimal(len(values)),
    )


def _build_statistics(
    events: tuple[tuple[SensorEvent, ContainerRisk], ...],
) -> tuple[SensorStatistics, ...]:
    grouped: dict[
        tuple[str, str, str], list[tuple[SensorEvent, ContainerRisk]]
    ] = defaultdict(list)
    for event, risk in events:
        grouped[(event.shipment_id, event.container_id, event.sensor_id)].append(
            (event, risk)
        )

    results: list[SensorStatistics] = []
    for (shipment_id, container_id, sensor_id), rows in sorted(grouped.items()):
        temperature = [
            event.temperature_c
            for event, risk in rows
            if event.temperature_c is not None
            and risk.temperature_status in _VALID_READING_STATUSES
        ]
        humidity = [
            event.humidity_pct
            for event, risk in rows
            if event.humidity_pct is not None
            and risk.humidity_status in _VALID_READING_STATUSES
        ]
        vibration = [
            event.vibration_g
            for event, risk in rows
            if event.vibration_g is not None
            and risk.vibration_status in _VALID_READING_STATUSES
        ]
        t_count, t_min, t_max, t_mean = _value_statistics(temperature)
        h_count, h_min, h_max, h_mean = _value_statistics(humidity)
        v_count, v_min, v_max, v_mean = _value_statistics(vibration)
        results.append(
            SensorStatistics(
                shipment_id,
                container_id,
                sensor_id,
                len(rows),
                t_count,
                t_min,
                t_max,
                t_mean,
                h_count,
                h_min,
                h_max,
                h_mean,
                v_count,
                v_min,
                v_max,
                v_mean,
            )
        )
    return tuple(results)


def _build_shipment_summaries(
    events: tuple[tuple[SensorEvent, ContainerRisk], ...],
    price_matches: Mapping[str, CommodityPriceMatch],
    prices_provided: bool,
    source_price_counts: Mapping[tuple[str, str], tuple[int, int] | None],
) -> tuple[ShipmentRiskSummary, ...]:
    grouped: dict[tuple[str, str], list[tuple[SensorEvent, ContainerRisk]]] = defaultdict(list)
    for event, risk in events:
        grouped[(event.shipment_id, event.container_id)].append((event, risk))

    summaries: list[ShipmentRiskSummary] = []
    for (shipment_id, container_id), rows in sorted(grouped.items()):
        risks = [risk for _, risk in rows]
        if prices_provided:
            matched = sum(
                price_matches[event.event_id].status == "MATCHED"
                for event, _ in rows
            )
            unmatched = len(rows) - matched
        else:
            counts = source_price_counts.get((shipment_id, container_id))
            matched, unmatched = counts if counts is not None else (None, None)
        summaries.append(
            ShipmentRiskSummary(
                shipment_id=shipment_id,
                container_id=container_id,
                total_events=len(rows),
                distinct_sensors=len({event.sensor_id for event, _ in rows}),
                abnormal_temperature_events=sum(
                    risk.temperature_status == "ABNORMAL" for risk in risks
                ),
                abnormal_humidity_events=sum(
                    risk.humidity_status == "ABNORMAL" for risk in risks
                ),
                abnormal_vibration_events=sum(
                    risk.vibration_status == "ABNORMAL" for risk in risks
                ),
                high_risk_events=sum(
                    risk.risk_classification == "HIGH" for risk in risks
                ),
                medium_risk_events=sum(
                    risk.risk_classification == "MEDIUM" for risk in risks
                ),
                low_risk_events=sum(
                    risk.risk_classification == "LOW" for risk in risks
                ),
                not_assessable_events=sum(
                    risk.risk_classification == "NOT_ASSESSABLE" for risk in risks
                ),
                data_quality_issue_events=sum(
                    risk.data_quality_status != "COMPLETE" for risk in risks
                ),
                matched_price_events=matched,
                unmatched_price_events=unmatched,
            )
        )
    return tuple(summaries)


def _readiness() -> tuple[Readiness, Readiness]:
    return (
        Readiness(
            "UNAVAILABLE",
            (
                "time-appropriate quotes from distinct destination markets",
                "compatible cargo and price units and currency",
                "market location and feasible route distance/ETA",
                "transport and rerouting costs",
            ),
        ),
        Readiness(
            "UNAVAILABLE",
            (
                "cargo quantity and compatible unit",
                "market prices and currency",
                "feasible route distance and ETA",
                "transport and rerouting costs",
                "defensible expected spoilage/loss estimate",
            ),
        ),
    )


def assess_arbitrage_inputs(inputs: ArbitrageInputs) -> Readiness:
    """Report input sufficiency only; no profit calculation or recommendation."""
    if not isinstance(inputs, ArbitrageInputs):
        raise AnalyticsInputError("inputs must be an ArbitrageInputs value")
    required = (
        "cargo_quantity",
        "cargo_unit",
        "market_price",
        "market_currency",
        "price_unit",
        "route_distance_km",
        "route_eta_hours",
        "transport_cost",
        "rerouting_cost",
        "cost_currency",
        "expected_loss_amount",
        "loss_currency",
    )
    missing = tuple(field for field in required if getattr(inputs, field) is None)
    if missing:
        return Readiness("UNAVAILABLE", missing)

    invalid: list[str] = []
    numeric_fields = (
        "cargo_quantity",
        "market_price",
        "route_distance_km",
        "route_eta_hours",
        "transport_cost",
        "rerouting_cost",
        "expected_loss_amount",
    )
    numeric: dict[str, Decimal] = {}
    for field in numeric_fields:
        try:
            numeric[field] = _decimal(getattr(inputs, field), field)
        except AnalyticsInputError:
            invalid.append(field)
    for field in (
        "cargo_quantity",
        "market_price",
        "route_distance_km",
        "route_eta_hours",
    ):
        if field in numeric and numeric[field] <= 0:
            invalid.append(field)
    for field in ("transport_cost", "rerouting_cost", "expected_loss_amount"):
        if field in numeric and numeric[field] < 0:
            invalid.append(field)
    for field in ("cargo_unit", "price_unit"):
        value = getattr(inputs, field)
        if not isinstance(value, str) or not value.strip():
            invalid.append(field)
    currency_fields = ("market_currency", "cost_currency", "loss_currency")
    currencies = [getattr(inputs, field) for field in currency_fields]
    for field, currency in zip(currency_fields, currencies):
        if not isinstance(currency, str) or not _CURRENCY.fullmatch(currency):
            invalid.append(field)
    if all(
        isinstance(currency, str) and _CURRENCY.fullmatch(currency)
        for currency in currencies
    ):
        if len(set(currencies)) != 1:
            return Readiness(
                "INCOMPATIBLE_CURRENCY",
                ("market, transport/rerouting, and loss currency must match",),
            )
    if (
        isinstance(inputs.cargo_unit, str)
        and isinstance(inputs.price_unit, str)
        and inputs.cargo_unit.strip() != inputs.price_unit.strip()
    ):
        return Readiness(
            "INCOMPATIBLE_UNIT",
            ("cargo quantity unit must match the market price unit",),
        )
    if invalid:
        return Readiness("INVALID_INPUT", tuple(sorted(set(invalid))))
    return Readiness(
        "INPUTS_COMPLETE_UNVERIFIED",
        ("no validated business calculation or rerouting feasibility model exists",),
    )


def _validate_indexed_rows(
    rows: Iterable[Mapping[str, Any]],
    mapper: Callable[[Mapping[str, Any]], Any],
    batch_index: int,
    label: str,
) -> tuple[Mapping[str, Any], ...]:
    try:
        materialized = tuple(rows)
    except TypeError as error:
        raise AnalyticsInputError(
            f"batch {batch_index} {label} rows must be iterable"
        ) from error
    for row_index, row in enumerate(materialized):
        try:
            mapper(row)
        except DbtAdapterError as error:
            raise AnalyticsInputError(
                f"batch {batch_index} {label} row {row_index}: {error}"
            ) from error
    return materialized


def process_dbt_batches(
    batches: Iterable[DbtAnalyticsBatch],
    *,
    commodity_price_rows: Iterable[Mapping[str, Any]] | None = None,
    temperature_change_threshold_c: Decimal = Decimal("5.0"),
) -> AnalyticsResult:
    """Adapt, reconcile, and process multiple dbt batches deterministically."""
    snapshots: list[DbtAnalyticsSnapshot] = []
    for batch_index, batch in enumerate(batches):
        if not isinstance(batch, DbtAnalyticsBatch):
            raise AnalyticsInputError(
                f"batch {batch_index} must be a DbtAnalyticsBatch"
            )
        event_rows = _validate_indexed_rows(
            batch.event_rows, map_sensor_event, batch_index, "event"
        )
        risk_rows = _validate_indexed_rows(
            batch.risk_rows, map_container_risk, batch_index, "risk"
        )
        summary_rows = _validate_indexed_rows(
            batch.summary_rows, map_shipment_summary, batch_index, "summary"
        )
        try:
            snapshots.append(adapt_dbt_rows(event_rows, risk_rows, summary_rows))
        except DbtAdapterError as error:
            raise AnalyticsInputError(f"batch {batch_index}: {error}") from error

    return process_batches(
        snapshots,
        commodity_price_rows=commodity_price_rows,
        temperature_change_threshold_c=temperature_change_threshold_c,
    )


def process_batches(
    batches: Iterable[DbtAnalyticsSnapshot],
    *,
    commodity_price_rows: Iterable[Mapping[str, Any]] | None = None,
    temperature_change_threshold_c: Decimal = Decimal("5.0"),
) -> AnalyticsResult:
    """Process validated adapter snapshots; exact event replays are idempotent."""
    threshold = _decimal(
        temperature_change_threshold_c, "temperature_change_threshold_c"
    )
    if threshold < 0:
        raise AnalyticsInputError("temperature_change_threshold_c must not be negative")
    prices = _parse_prices(commodity_price_rows)

    by_event_id: dict[str, tuple[SensorEvent, ContainerRisk]] = {}
    by_source_key: dict[str, tuple[SensorEvent, ContainerRisk]] = {}
    source_price_counts: dict[tuple[str, str], tuple[int, int] | None] = {}
    source_keys_by_group: dict[tuple[str, str], set[str]] = defaultdict(set)
    seen_summary_batches: dict[
        tuple[tuple[str, str], frozenset[str]], tuple[int, int]
    ] = {}
    for batch_index, snapshot in enumerate(batches):
        if not isinstance(snapshot, DbtAnalyticsSnapshot):
            raise AnalyticsInputError(
                f"batch {batch_index} must be a DbtAnalyticsSnapshot from the A1 adapter"
            )
        risks_by_key = {risk.kafka_source_key: risk for risk in snapshot.risk_rows}
        if len(risks_by_key) != len(snapshot.risk_rows):
            raise AnalyticsInputError(
                f"batch {batch_index} contains duplicate Kafka source coordinates"
            )
        for event in snapshot.event_rows:
            risk = risks_by_key.get(event.kafka_source_key)
            if risk is None:
                raise AnalyticsInputError(
                    f"batch {batch_index} has no risk row for {event.kafka_source_key}"
                )
            pair = (event, risk)
            prior_by_id = by_event_id.get(event.event_id)
            prior_by_key = by_source_key.get(event.kafka_source_key)
            if prior_by_id is None and prior_by_key is None:
                by_event_id[event.event_id] = pair
                by_source_key[event.kafka_source_key] = pair
                continue
            if prior_by_id == pair and prior_by_key == pair:
                continue
            raise AnalyticsInputError(
                "conflicting duplicate event_id or Kafka source coordinates: "
                f"event_id={event.event_id!r}, source_key={event.kafka_source_key!r}"
            )
        batch_events_by_group: dict[tuple[str, str], set[str]] = defaultdict(set)
        for event in snapshot.event_rows:
            batch_events_by_group[(event.shipment_id, event.container_id)].add(
                event.kafka_source_key
            )
        for summary in snapshot.shipment_summaries:
            group = (summary.shipment_id, summary.container_id)
            source_keys = frozenset(batch_events_by_group[group])
            summary_batch = (group, source_keys)
            counts = (
                summary.commodity_price_matched_events,
                summary.commodity_price_unmatched_events,
            )
            previous_counts = seen_summary_batches.get(summary_batch)
            if previous_counts is not None:
                if previous_counts != counts:
                    raise AnalyticsInputError(
                        "replayed shipment summary has conflicting price-match "
                        f"counts for {group!r}"
                    )
                continue
            seen_summary_batches[summary_batch] = counts
            seen_keys = source_keys_by_group[group]
            if seen_keys.intersection(source_keys):
                source_price_counts[group] = None
            elif group not in source_price_counts:
                source_price_counts[group] = counts
            elif source_price_counts[group] is not None:
                prior_counts = source_price_counts[group]
                source_price_counts[group] = (
                    prior_counts[0] + counts[0],
                    prior_counts[1] + counts[1],
                )
            seen_keys.update(source_keys)

    event_risk_pairs = tuple(
        sorted(
            by_event_id.values(),
            key=lambda pair: (
                pair[0].shipment_id,
                pair[0].container_id,
                pair[0].sensor_id,
                _event_order(pair[0]),
                pair[0].event_id,
            ),
        )
    )

    previous_by_sensor: dict[tuple[str, str, str], Decimal] = {}
    processed: list[ProcessedSensorEvent] = []
    price_matches: dict[str, CommodityPriceMatch] = {}
    for event, risk in event_risk_pairs:
        group = (event.shipment_id, event.container_id, event.sensor_id)
        temperature = event.temperature_c
        if (
            temperature is None
            or risk.temperature_status not in _VALID_READING_STATUSES
        ):
            previous = None
            change = None
            change_status = "NO_VALID_TEMPERATURE"
        else:
            previous = previous_by_sensor.get(group)
            if previous is None:
                change = None
                change_status = "FIRST_OBSERVATION"
            else:
                change = temperature - previous
                change_status = (
                    "LARGE_CHANGE"
                    if abs(change) > threshold
                    else "WITHIN_THRESHOLD"
                )
            previous_by_sensor[group] = temperature
        match = _match_price(event, prices)
        price_matches[event.event_id] = match
        processed.append(
            ProcessedSensorEvent(
                event,
                risk,
                previous,
                change,
                change_status,
                match,
            )
        )

    market_readiness, arbitrage_readiness = _readiness()
    return AnalyticsResult(
        processed_events=tuple(processed),
        sensor_statistics=_build_statistics(event_risk_pairs),
        shipment_summaries=_build_shipment_summaries(
            event_risk_pairs,
            price_matches,
            prices is not None,
            source_price_counts,
        ),
        market_opportunity_readiness=market_readiness,
        arbitrage_readiness=arbitrage_readiness,
    )


def _csv_value(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return str(value)


def _write_csv(
    path: Path, fieldnames: tuple[str, ...], rows: Iterable[Mapping[str, Any]]
) -> None:
    with path.open("w", encoding="utf-8", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=fieldnames, extrasaction="raise")
        writer.writeheader()
        for row in rows:
            writer.writerow(
                {field: _csv_value(row.get(field)) for field in fieldnames}
            )


def write_csv_reports(
    result: AnalyticsResult, output_dir: str | Path
) -> dict[str, Path]:
    """Write deterministic CSV reports with fixed schemas and no invented rows."""
    destination = Path(output_dir)
    destination.mkdir(parents=True, exist_ok=True)

    processed_fields = (
        "event_id",
        "shipment_id",
        "container_id",
        "sensor_id",
        "event_timestamp",
        "commodity",
        "commodity_key",
        "latitude",
        "longitude",
        "temperature_c",
        "humidity_pct",
        "vibration_g",
        "previous_temperature_c",
        "temperature_change_c",
        "temperature_change_status",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_source_key",
        "ingested_at",
        "payload_sha256",
    )
    risk_fields = (
        "event_id",
        "shipment_id",
        "container_id",
        "sensor_id",
        "event_timestamp",
        "temperature_c",
        "humidity_pct",
        "vibration_g",
        "temperature_status",
        "humidity_status",
        "vibration_status",
        "data_quality_status",
        "temperature_risk_points",
        "humidity_risk_points",
        "vibration_risk_points",
        "risk_score",
        "risk_classification",
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_source_key",
    )
    statistics_fields = tuple(SensorStatistics.__dataclass_fields__)
    summary_fields = tuple(ShipmentRiskSummary.__dataclass_fields__)
    price_fields = tuple(CommodityPriceMatch.__dataclass_fields__)
    market_fields = (
        "shipment_id",
        "container_id",
        "commodity_key",
        "market_id",
        "market_price",
        "currency",
        "unit",
        "quantity",
        "route_distance_km",
        "route_eta_hours",
    )
    arbitrage_fields = (
        "shipment_id",
        "container_id",
        "destination_market_id",
        "gross_revenue",
        "expected_losses",
        "transport_costs",
        "rerouting_costs",
        "net_benefit",
        "currency",
        "recommendation",
        "status",
    )
    status_fields = ("analysis", "status", "missing_inputs")

    paths = {
        "processed_sensor_data": destination / "processed_sensor_data.csv",
        "condition_risk": destination / "condition_risk.csv",
        "sensor_statistics": destination / "sensor_statistics.csv",
        "shipment_risk_summary": destination / "shipment_risk_summary.csv",
        "commodity_price_matching": destination / "commodity_price_matching.csv",
        "market_opportunities": destination / "market_opportunities.csv",
        "arbitrage_opportunities": destination / "arbitrage_opportunities.csv",
        "pipeline_status": destination / "pipeline_status.csv",
    }

    _write_csv(
        paths["processed_sensor_data"],
        processed_fields,
        (
            {
                **{
                    field: getattr(row.event, field)
                    for field in (
                        "event_id",
                        "shipment_id",
                        "container_id",
                        "sensor_id",
                        "event_timestamp",
                        "commodity",
                        "commodity_key",
                        "latitude",
                        "longitude",
                        "temperature_c",
                        "humidity_pct",
                        "vibration_g",
                        "kafka_topic",
                        "kafka_partition",
                        "kafka_offset",
                        "kafka_source_key",
                        "ingested_at",
                        "payload_sha256",
                    )
                },
                "previous_temperature_c": row.previous_temperature_c,
                "temperature_change_c": row.temperature_change_c,
                "temperature_change_status": row.temperature_change_status,
            }
            for row in result.processed_events
        ),
    )
    _write_csv(
        paths["condition_risk"],
        risk_fields,
        (
            {field: getattr(row.risk, field) for field in risk_fields}
            for row in result.processed_events
        ),
    )
    _write_csv(
        paths["sensor_statistics"],
        statistics_fields,
        (
            {
                field: getattr(row, field)
                for field in statistics_fields
            }
            for row in result.sensor_statistics
        ),
    )
    _write_csv(
        paths["shipment_risk_summary"],
        summary_fields,
        (
            {
                field: getattr(row, field)
                for field in summary_fields
            }
            for row in result.shipment_summaries
        ),
    )
    _write_csv(
        paths["commodity_price_matching"],
        price_fields,
        (
            {
                field: getattr(row.price_match, field)
                for field in price_fields
            }
            for row in result.processed_events
        ),
    )
    _write_csv(paths["market_opportunities"], market_fields, ())
    _write_csv(paths["arbitrage_opportunities"], arbitrage_fields, ())
    _write_csv(
        paths["pipeline_status"],
        status_fields,
        (
            {
                "analysis": "market_opportunities",
                "status": result.market_opportunity_readiness.status,
                "missing_inputs": "; ".join(
                    result.market_opportunity_readiness.missing_inputs
                ),
            },
            {
                "analysis": "arbitrage_opportunities",
                "status": result.arbitrage_readiness.status,
                "missing_inputs": "; ".join(result.arbitrage_readiness.missing_inputs),
            },
        ),
    )
    return paths
