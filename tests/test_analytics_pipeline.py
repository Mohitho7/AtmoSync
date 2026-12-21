"""Batch analytics pipeline tests using hand-checked dbt-contract fixtures."""

from __future__ import annotations

import csv
import tempfile
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from uuid import UUID

from atmo_sync.analytics_adapter import adapt_dbt_rows
from atmo_sync.analytics_pipeline import (
    AnalyticsInputError,
    ArbitrageInputs,
    DbtAnalyticsBatch,
    assess_arbitrage_inputs,
    process_batches,
    process_dbt_batches,
    write_csv_reports,
)


def event_row(
    index: int,
    *,
    timestamp: str = "2026-11-10T08:00:00+02:00",
    temperature: Decimal | None = Decimal("12"),
    humidity: Decimal | None = Decimal("50"),
    vibration: Decimal | None = Decimal("0.1"),
    commodity_key: str | None = "mango",
    shipment_id: str = "SHIP-1",
    container_id: str = "CONT-1",
    sensor_id: str = "SENSOR-1",
) -> dict:
    event_id = str(UUID(int=index + 1))
    return {
        "event_id": event_id,
        "shipment_id": shipment_id,
        "container_id": container_id,
        "sensor_id": sensor_id,
        "event_timestamp": timestamp,
        "commodity": "mango" if commodity_key else None,
        "commodity_key": commodity_key,
        "latitude": Decimal("19.076"),
        "longitude": Decimal("72.8777"),
        "temperature_c": temperature,
        "humidity_pct": humidity,
        "vibration_g": vibration,
        "kafka_topic": "sensor-events-validated",
        "kafka_partition": 0,
        "kafka_offset": index,
        "kafka_source_key": f"sensor-events-validated:0:{index}",
        "ingested_at": datetime(2026, 11, 10, 6, 1, tzinfo=timezone.utc),
        "payload_sha256": f"{index:064x}",
    }


def risk_row(event: dict, **overrides) -> dict:
    values = {
        "event_id": event["event_id"],
        "shipment_id": event["shipment_id"],
        "container_id": event["container_id"],
        "sensor_id": event["sensor_id"],
        "event_timestamp": event["event_timestamp"],
        "temperature_c": event["temperature_c"],
        "humidity_pct": event["humidity_pct"],
        "vibration_g": event["vibration_g"],
        "temperature_status": "NORMAL",
        "humidity_status": "NORMAL",
        "vibration_status": "NORMAL",
        "data_quality_status": "COMPLETE",
        "temperature_risk_points": Decimal("0"),
        "humidity_risk_points": Decimal("0"),
        "vibration_risk_points": Decimal("0"),
        "risk_score": Decimal("0"),
        "risk_classification": "LOW",
        "kafka_topic": event["kafka_topic"],
        "kafka_partition": event["kafka_partition"],
        "kafka_offset": event["kafka_offset"],
        "kafka_source_key": event["kafka_source_key"],
    }
    values.update(overrides)
    return values


def batch_for(events: list[dict], risks: list[dict] | None = None) -> DbtAnalyticsBatch:
    risks = risks or [risk_row(event) for event in events]
    groups: dict[tuple[str, str], list[tuple[dict, dict]]] = {}
    risks_by_id = {risk["event_id"]: risk for risk in risks}
    for event in events:
        groups.setdefault((event["shipment_id"], event["container_id"]), []).append(
            (event, risks_by_id[event["event_id"]])
        )
    summaries = []
    for (shipment_id, container_id), rows in groups.items():
        group_risks = [risk for _, risk in rows]
        summaries.append(
            {
                "shipment_id": shipment_id,
                "container_id": container_id,
                "total_events": len(rows),
                "distinct_shipments": 1,
                "distinct_containers": 1,
                "distinct_sensors": len({event["sensor_id"] for event, _ in rows}),
                "abnormal_temperature_events": sum(
                    risk["temperature_status"] == "ABNORMAL" for risk in group_risks
                ),
                "abnormal_humidity_events": sum(
                    risk["humidity_status"] == "ABNORMAL" for risk in group_risks
                ),
                "abnormal_vibration_events": sum(
                    risk["vibration_status"] == "ABNORMAL" for risk in group_risks
                ),
                "high_risk_events": sum(
                    risk["risk_classification"] == "HIGH" for risk in group_risks
                ),
                "medium_risk_events": sum(
                    risk["risk_classification"] == "MEDIUM" for risk in group_risks
                ),
                "low_risk_events": sum(
                    risk["risk_classification"] == "LOW" for risk in group_risks
                ),
                "data_quality_issue_events": sum(
                    risk["data_quality_status"] != "COMPLETE" for risk in group_risks
                ),
                "commodity_price_matched_events": 0,
                "commodity_price_unmatched_events": len(rows),
            }
        )
    return DbtAnalyticsBatch(events, risks, summaries)


class BatchProcessingTests(unittest.TestCase):
    def test_single_and_multiple_batches_aggregate_event_grain_correctly(self):
        first = event_row(1, temperature=Decimal("10"))
        second = event_row(
            2,
            timestamp="2026-11-10T09:00:00+02:00",
            temperature=Decimal("20"),
            sensor_id="SENSOR-2",
        )
        result = process_dbt_batches(
            [batch_for([first]), batch_for([second])],
            commodity_price_rows=[],
        )

        self.assertEqual(len(result.processed_events), 2)
        self.assertEqual(result.shipment_summaries[0].total_events, 2)
        self.assertEqual(result.shipment_summaries[0].distinct_sensors, 2)
        self.assertEqual(result.shipment_summaries[0].unmatched_price_events, 2)
        self.assertEqual(result.sensor_statistics[0].temperature_mean_c, Decimal("10"))
        self.assertEqual(result.sensor_statistics[1].temperature_mean_c, Decimal("20"))

    def test_empty_input_and_empty_batch_produce_no_fabricated_rows(self):
        empty_result = process_dbt_batches([])
        empty_batch_result = process_dbt_batches([DbtAnalyticsBatch([], [], [])])

        self.assertEqual(empty_result.processed_events, ())
        self.assertEqual(empty_batch_result.shipment_summaries, ())
        self.assertEqual(empty_result.market_opportunity_readiness.status, "UNAVAILABLE")
        self.assertEqual(empty_result.arbitrage_readiness.status, "UNAVAILABLE")

    def test_partial_readings_remain_null_and_are_not_used_as_normal_data(self):
        event = event_row(3, temperature=None, humidity=None, vibration=None)
        risk = risk_row(
            event,
            temperature_status="MISSING",
            humidity_status="MISSING",
            vibration_status="MISSING",
            data_quality_status="MISSING_REQUIRED_READING",
            temperature_risk_points=Decimal("0"),
            humidity_risk_points=Decimal("0"),
            vibration_risk_points=Decimal("0"),
            risk_score=None,
            risk_classification="NOT_ASSESSABLE",
        )

        result = process_dbt_batches([batch_for([event], [risk])])

        self.assertIsNone(result.processed_events[0].event.temperature_c)
        self.assertEqual(result.processed_events[0].temperature_change_status, "NO_VALID_TEMPERATURE")
        self.assertEqual(result.sensor_statistics[0].temperature_count, 0)
        self.assertIsNone(result.sensor_statistics[0].temperature_mean_c)
        self.assertEqual(result.shipment_summaries[0].not_assessable_events, 1)

    def test_malformed_row_reports_batch_and_row_context(self):
        event = event_row(4)
        del event["event_timestamp"]

        with self.assertRaisesRegex(
            AnalyticsInputError, r"batch 0 event row 0: stg_sensor_events.event_timestamp"
        ):
            process_dbt_batches([DbtAnalyticsBatch([event], [], [])])

    def test_adapter_rejects_nonfinite_sensor_data_and_reconciliation_errors(self):
        event = event_row(5, temperature=Decimal("NaN"))
        with self.assertRaisesRegex(AnalyticsInputError, "finite numeric"):
            process_dbt_batches([batch_for([event])])

        good = event_row(6)
        inconsistent = batch_for([good])
        bad_summary = dict(inconsistent.summary_rows[0])
        bad_summary["total_events"] = 2
        bad_summary["commodity_price_matched_events"] = 1
        bad_summary["commodity_price_unmatched_events"] = 1
        with self.assertRaisesRegex(AnalyticsInputError, "does not reconcile"):
            process_dbt_batches(
                [DbtAnalyticsBatch(inconsistent.event_rows, inconsistent.risk_rows, [bad_summary])]
            )

    def test_exact_replayed_batches_are_idempotent(self):
        event = event_row(7)
        batch = batch_for([event])
        result = process_dbt_batches([batch, batch])

        self.assertEqual(len(result.processed_events), 1)
        self.assertEqual(result.shipment_summaries[0].total_events, 1)
        self.assertEqual(result.shipment_summaries[0].matched_price_events, 0)
        self.assertEqual(result.shipment_summaries[0].unmatched_price_events, 1)

    def test_source_price_counts_preserve_disjoint_batches_and_invalidate_partial_overlap(self):
        first_event = event_row(70)
        first_batch = batch_for([first_event])
        first_summary = dict(first_batch.summary_rows[0])
        first_summary["commodity_price_matched_events"] = 1
        first_summary["commodity_price_unmatched_events"] = 0
        first_batch = DbtAnalyticsBatch(
            first_batch.event_rows, first_batch.risk_rows, [first_summary]
        )
        replayed = process_dbt_batches([first_batch, first_batch])
        self.assertEqual(replayed.shipment_summaries[0].matched_price_events, 1)
        self.assertEqual(replayed.shipment_summaries[0].unmatched_price_events, 0)

        second_event = event_row(71)
        second_batch = batch_for([first_event, second_event])
        partial_overlap = process_dbt_batches([first_batch, second_batch])
        self.assertIsNone(partial_overlap.shipment_summaries[0].matched_price_events)
        self.assertIsNone(partial_overlap.shipment_summaries[0].unmatched_price_events)

    def test_conflicting_replayed_summary_counts_fail_explicitly(self):
        event = event_row(72)
        first = batch_for([event])
        first_summary = dict(first.summary_rows[0])
        first_summary["commodity_price_matched_events"] = 1
        first_summary["commodity_price_unmatched_events"] = 0
        first = DbtAnalyticsBatch(first.event_rows, first.risk_rows, [first_summary])
        second_summary = dict(first_summary)
        second_summary["commodity_price_matched_events"] = 0
        second_summary["commodity_price_unmatched_events"] = 1
        second = DbtAnalyticsBatch(first.event_rows, first.risk_rows, [second_summary])

        with self.assertRaisesRegex(
            AnalyticsInputError, "replayed shipment summary has conflicting"
        ):
            process_dbt_batches([first, second])

    def test_conflicting_event_id_or_source_coordinate_is_rejected(self):
        first = event_row(8)
        reused_id = dict(event_row(9))
        reused_id["event_id"] = first["event_id"]
        with self.assertRaisesRegex(AnalyticsInputError, "conflicting duplicate"):
            process_dbt_batches([batch_for([first]), batch_for([reused_id])])

        first = event_row(10)
        reused_coordinate = dict(event_row(11))
        reused_coordinate["kafka_topic"] = first["kafka_topic"]
        reused_coordinate["kafka_partition"] = first["kafka_partition"]
        reused_coordinate["kafka_offset"] = first["kafka_offset"]
        reused_coordinate["kafka_source_key"] = first["kafka_source_key"]
        with self.assertRaisesRegex(AnalyticsInputError, "conflicting duplicate"):
            process_dbt_batches(
                [batch_for([first]), batch_for([reused_coordinate])]
            )

    def test_out_of_order_timestamps_and_timezone_normalization(self):
        later = event_row(12, timestamp="2026-11-10T11:00:00+02:00", temperature=Decimal("20"))
        earlier = event_row(13, timestamp="2026-11-10T06:00:00Z", temperature=Decimal("10"))
        result = process_dbt_batches([batch_for([later]), batch_for([earlier])])

        self.assertEqual(
            [row.event.event_timestamp for row in result.processed_events],
            [
                datetime(2026, 11, 10, 6, tzinfo=timezone.utc),
                datetime(2026, 11, 10, 9, tzinfo=timezone.utc),
            ],
        )
        self.assertEqual(result.processed_events[1].previous_temperature_c, Decimal("10"))
        self.assertEqual(result.processed_events[1].temperature_change_c, Decimal("10"))
        self.assertEqual(result.processed_events[1].temperature_change_status, "LARGE_CHANGE")

    def test_invalid_temperature_is_excluded_from_previous_observation(self):
        first = event_row(14, timestamp="2026-11-10T06:00:00Z", temperature=Decimal("10"))
        invalid = event_row(15, timestamp="2026-11-10T06:30:00Z", temperature=None)
        first_risk = risk_row(
            invalid,
            temperature_status="INVALID_NUMERIC",
            data_quality_status="INVALID_READING",
            risk_score=None,
            risk_classification="NOT_ASSESSABLE",
        )
        second = event_row(16, timestamp="2026-11-10T07:00:00Z", temperature=Decimal("9"))

        result = process_dbt_batches(
            [
                batch_for([first]),
                batch_for([invalid], [first_risk]),
                batch_for([second]),
            ]
        )

        self.assertEqual(result.processed_events[0].temperature_change_status, "FIRST_OBSERVATION")
        self.assertEqual(result.processed_events[1].temperature_change_status, "NO_VALID_TEMPERATURE")
        self.assertIsNone(result.processed_events[1].previous_temperature_c)
        self.assertEqual(result.processed_events[2].previous_temperature_c, Decimal("10"))
        self.assertEqual(result.processed_events[2].temperature_change_c, Decimal("-1"))

    def test_existing_provisional_risk_rows_aggregate_without_recalculation(self):
        events = [event_row(17), event_row(18, sensor_id="SENSOR-2")]
        risks = [
            risk_row(
                events[0],
                temperature_status="ABNORMAL",
                temperature_risk_points=Decimal("40"),
                risk_score=Decimal("40"),
                risk_classification="MEDIUM",
            ),
            risk_row(
                events[1],
                temperature_status="ABNORMAL",
                humidity_status="ABNORMAL",
                vibration_status="ABNORMAL",
                temperature_risk_points=Decimal("40"),
                humidity_risk_points=Decimal("30"),
                vibration_risk_points=Decimal("30"),
                risk_score=Decimal("100"),
                risk_classification="HIGH",
            ),
        ]

        result = process_dbt_batches([batch_for(events, risks)])

        self.assertEqual(
            [row.risk.risk_score for row in result.processed_events],
            [Decimal("40"), Decimal("100")],
        )
        self.assertEqual(result.shipment_summaries[0].medium_risk_events, 1)
        self.assertEqual(result.shipment_summaries[0].high_risk_events, 1)
        self.assertEqual(result.shipment_summaries[0].abnormal_temperature_events, 2)


class CommodityPriceTests(unittest.TestCase):
    def test_matches_latest_effective_quote_without_looking_into_future(self):
        event = event_row(20)
        batch = batch_for([event])
        prices = [
            {
                "commodity": "Mango",
                "price_usd_per_unit": Decimal("1.85"),
                "currency": "USD",
                "effective_date": "2026-01-01",
                "price_unit": None,
            },
            {
                "commodity_key": "mango",
                "price_usd_per_unit": Decimal("2.50"),
                "currency": "EUR",
                "effective_date": "2026-11-11",
                "price_unit": "kg",
            },
        ]

        match = process_dbt_batches(
            [batch], commodity_price_rows=prices
        ).processed_events[0].price_match

        self.assertEqual(match.status, "MATCHED")
        self.assertEqual(match.price, Decimal("1.85"))
        self.assertEqual(match.currency, "USD")
        self.assertIsNone(match.unit)
        self.assertEqual(match.effective_date.isoformat(), "2026-01-01")

    def test_missing_price_and_missing_commodity_are_explicit(self):
        event = event_row(21, commodity_key=None)
        batch = batch_for([event])
        no_price_input = process_dbt_batches([batch]).processed_events[0].price_match
        empty_price_input = process_dbt_batches(
            [batch], commodity_price_rows=[]
        ).processed_events[0].price_match

        self.assertEqual(no_price_input.status, "NOT_PROVIDED")
        self.assertEqual(empty_price_input.status, "UNMATCHED")
        self.assertEqual(empty_price_input.reason, "MISSING_COMMODITY_KEY")

    def test_unmatched_future_price_and_ambiguous_prices_are_not_silently_matched(self):
        batch = batch_for([event_row(22)])
        future = {
            "commodity_key": "mango",
            "price_usd_per_unit": Decimal("1"),
            "currency": "USD",
            "effective_date": "2027-01-01",
        }
        result = process_dbt_batches([batch], commodity_price_rows=[future])
        self.assertEqual(
            result.processed_events[0].price_match.reason,
            "NO_PRICE_EFFECTIVE_ON_OR_BEFORE_EVENT",
        )

        first = dict(future, effective_date="2026-01-01")
        second = dict(first, price_usd_per_unit=Decimal("2"))
        ambiguous = process_dbt_batches(
            [batch], commodity_price_rows=[first, second]
        ).processed_events[0].price_match
        self.assertEqual(ambiguous.status, "AMBIGUOUS")
        self.assertIsNone(ambiguous.price)

    def test_invalid_price_values_currency_and_effective_date_are_explicit_errors(self):
        batch = batch_for([event_row(23)])
        for overrides, message in (
            ({"price_usd_per_unit": Decimal("0")}, "greater than 0"),
            ({"currency": "usd"}, "three-letter uppercase"),
            ({"effective_date": "not-a-date"}, "ISO date"),
        ):
            with self.subTest(overrides=overrides):
                price = {
                    "commodity_key": "mango",
                    "price_usd_per_unit": Decimal("1"),
                    "currency": "USD",
                    "effective_date": "2026-01-01",
                }
                price.update(overrides)
                with self.assertRaisesRegex(AnalyticsInputError, message):
                    process_dbt_batches([batch], commodity_price_rows=[price])


class ArbitrageAndReportTests(unittest.TestCase):
    def test_arbitrage_readiness_requires_each_business_input(self):
        missing = assess_arbitrage_inputs(ArbitrageInputs())
        self.assertEqual(missing.status, "UNAVAILABLE")
        self.assertIn("cargo_quantity", missing.missing_inputs)
        self.assertIn("rerouting_cost", missing.missing_inputs)
        self.assertIn("expected_loss_amount", missing.missing_inputs)

    def test_incompatible_units_and_currencies_do_not_get_converted(self):
        common = dict(
            cargo_quantity=Decimal("100"),
            cargo_unit="kg",
            market_price=Decimal("2"),
            market_currency="USD",
            price_unit="lb",
            route_distance_km=Decimal("100"),
            route_eta_hours=Decimal("4"),
            transport_cost=Decimal("10"),
            rerouting_cost=Decimal("5"),
            cost_currency="USD",
            expected_loss_amount=Decimal("0"),
            loss_currency="USD",
        )
        unit_result = assess_arbitrage_inputs(ArbitrageInputs(**common))
        self.assertEqual(unit_result.status, "INCOMPATIBLE_UNIT")

        compatible_units = dict(common, price_unit="kg")
        compatible_units["cost_currency"] = "EUR"
        currency_result = assess_arbitrage_inputs(
            ArbitrageInputs(**compatible_units)
        )
        self.assertEqual(currency_result.status, "INCOMPATIBLE_CURRENCY")

    def test_zero_and_negative_arbitrage_values_are_not_recommendations(self):
        common = dict(
            cargo_quantity=Decimal("0"),
            cargo_unit="kg",
            market_price=Decimal("2"),
            market_currency="USD",
            price_unit="kg",
            route_distance_km=Decimal("100"),
            route_eta_hours=Decimal("4"),
            transport_cost=Decimal("-1"),
            rerouting_cost=Decimal("0"),
            cost_currency="USD",
            expected_loss_amount=Decimal("0"),
            loss_currency="USD",
        )
        result = assess_arbitrage_inputs(ArbitrageInputs(**common))

        self.assertEqual(result.status, "INVALID_INPUT")
        self.assertIn("cargo_quantity", result.missing_inputs)
        self.assertIn("transport_cost", result.missing_inputs)

    def test_complete_arbitrage_inputs_remain_unverified_without_a_formula(self):
        result = assess_arbitrage_inputs(
            ArbitrageInputs(
                cargo_quantity=Decimal("100"),
                cargo_unit="kg",
                market_price=Decimal("2"),
                market_currency="USD",
                price_unit="kg",
                route_distance_km=Decimal("100"),
                route_eta_hours=Decimal("4"),
                transport_cost=Decimal("10"),
                rerouting_cost=Decimal("5"),
                cost_currency="USD",
                expected_loss_amount=Decimal("0"),
                loss_currency="USD",
            )
        )

        self.assertEqual(result.status, "INPUTS_COMPLETE_UNVERIFIED")
        self.assertFalse(hasattr(result, "net_benefit"))
        self.assertFalse(hasattr(result, "recommendation"))

    def test_reports_have_stable_schemas_nulls_and_empty_opportunity_outputs(self):
        event = event_row(30, temperature=None, humidity=None, vibration=None)
        risk = risk_row(
            event,
            temperature_status="MISSING",
            humidity_status="MISSING",
            vibration_status="MISSING",
            data_quality_status="MISSING_REQUIRED_READING",
            risk_score=None,
            risk_classification="NOT_ASSESSABLE",
        )
        result = process_dbt_batches([batch_for([event], [risk])])
        with tempfile.TemporaryDirectory() as directory:
            paths = write_csv_reports(result, directory)
            with paths["processed_sensor_data"].open(
                encoding="utf-8", newline=""
            ) as source:
                processed = list(csv.DictReader(source))
            with paths["market_opportunities"].open(
                encoding="utf-8", newline=""
            ) as source:
                opportunities = list(csv.DictReader(source))
            with paths["arbitrage_opportunities"].open(
                encoding="utf-8", newline=""
            ) as source:
                arbitrage = list(csv.DictReader(source))
            with paths["pipeline_status"].open(
                encoding="utf-8", newline=""
            ) as source:
                status_rows = list(csv.DictReader(source))

        self.assertEqual(processed[0]["temperature_c"], "")
        self.assertEqual(processed[0]["temperature_change_status"], "NO_VALID_TEMPERATURE")
        self.assertEqual(opportunities, [])
        self.assertEqual(arbitrage, [])
        self.assertEqual(
            [row["analysis"] for row in status_rows],
            ["market_opportunities", "arbitrage_opportunities"],
        )
        self.assertEqual(
            tuple(paths),
            (
                "processed_sensor_data",
                "condition_risk",
                "sensor_statistics",
                "shipment_risk_summary",
                "commodity_price_matching",
                "market_opportunities",
                "arbitrage_opportunities",
                "pipeline_status",
            ),
        )

    def test_output_is_deterministic_for_reordered_and_replayed_batches(self):
        first = event_row(31, timestamp="2026-11-10T06:00:00Z")
        second = event_row(32, timestamp="2026-11-10T07:00:00Z")
        first_batch = batch_for([first])
        second_batch = batch_for([second])
        forward = process_dbt_batches([first_batch, second_batch, first_batch])
        reverse = process_dbt_batches([second_batch, first_batch])

        self.assertEqual(forward, reverse)
        with tempfile.TemporaryDirectory() as first_dir, tempfile.TemporaryDirectory() as second_dir:
            first_paths = write_csv_reports(forward, first_dir)
            second_paths = write_csv_reports(reverse, second_dir)
            for name in first_paths:
                self.assertEqual(
                    Path(first_paths[name]).read_bytes(),
                    Path(second_paths[name]).read_bytes(),
                )

    def test_adapter_snapshot_compatibility_and_out_of_contract_batches(self):
        event = event_row(33)
        source = batch_for([event])
        snapshot = adapt_dbt_rows(
            source.event_rows, source.risk_rows, source.summary_rows
        )
        self.assertEqual(len(process_batches([snapshot]).processed_events), 1)
        with self.assertRaisesRegex(AnalyticsInputError, "DbtAnalyticsSnapshot"):
            process_batches([object()])


if __name__ == "__main__":
    unittest.main()
