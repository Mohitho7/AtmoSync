"""Offline contract tests for the dbt analytics adapter."""

from __future__ import annotations

import unittest
from datetime import datetime, timezone
from decimal import Decimal

from atmo_sync.analytics_adapter import (
    DbtAdapterError,
    adapt_dbt_rows,
    map_container_risk,
    map_sensor_event,
    map_shipment_summary,
)


EVENT_ID = "ba30c6a9-5377-4e8d-a06b-092e91915a90"
SOURCE_KEY = "sensor-events-validated:2:17"


def event_row(**overrides):
    row = {
        "event_id": EVENT_ID,
        "shipment_id": "SHIP-42",
        "container_id": "CONT-84",
        "sensor_id": "SENSOR-84-A",
        "event_timestamp": "2026-11-10T08:00:00+02:00",
        "commodity": "mango",
        "commodity_key": "mango",
        "latitude": Decimal("19.076"),
        "longitude": Decimal("72.8777"),
        "temperature_c": Decimal("12.4"),
        "humidity_pct": Decimal("86.5"),
        "vibration_g": Decimal("0.08"),
        "kafka_topic": "sensor-events-validated",
        "kafka_partition": Decimal("2"),
        "kafka_offset": Decimal("17"),
        "kafka_source_key": SOURCE_KEY,
        "ingested_at": datetime(2026, 11, 10, 6, 1, tzinfo=timezone.utc),
        "payload_sha256": "a" * 64,
    }
    row.update(overrides)
    return row


def risk_row(**overrides):
    row = {
        "event_id": EVENT_ID,
        "shipment_id": "SHIP-42",
        "container_id": "CONT-84",
        "sensor_id": "SENSOR-84-A",
        "event_timestamp": datetime(2026, 11, 10, 6, tzinfo=timezone.utc),
        "temperature_c": Decimal("12.4"),
        "humidity_pct": Decimal("86.5"),
        "vibration_g": Decimal("0.08"),
        "temperature_status": "NORMAL",
        "humidity_status": "NORMAL",
        "vibration_status": "NORMAL",
        "data_quality_status": "COMPLETE",
        "temperature_risk_points": Decimal("0"),
        "humidity_risk_points": Decimal("0"),
        "vibration_risk_points": Decimal("0"),
        "risk_score": Decimal("0"),
        "risk_classification": "LOW",
        "kafka_topic": "sensor-events-validated",
        "kafka_partition": 2,
        "kafka_offset": 17,
        "kafka_source_key": SOURCE_KEY,
    }
    row.update(overrides)
    return row


def summary_row(**overrides):
    row = {
        "shipment_id": "SHIP-42",
        "container_id": "CONT-84",
        "total_events": Decimal("1"),
        "distinct_shipments": Decimal("1"),
        "distinct_containers": Decimal("1"),
        "distinct_sensors": Decimal("1"),
        "abnormal_temperature_events": Decimal("0"),
        "abnormal_humidity_events": Decimal("0"),
        "abnormal_vibration_events": Decimal("0"),
        "high_risk_events": Decimal("0"),
        "medium_risk_events": Decimal("0"),
        "low_risk_events": Decimal("1"),
        "data_quality_issue_events": Decimal("0"),
        "commodity_price_matched_events": Decimal("0"),
        "commodity_price_unmatched_events": Decimal("1"),
    }
    row.update(overrides)
    return row


class SensorEventAdapterTests(unittest.TestCase):
    def test_maps_uppercase_columns_and_preserves_event_lineage(self):
        source = {key.upper(): value for key, value in event_row().items()}

        result = map_sensor_event(source)

        self.assertEqual(result.grain, "event")
        self.assertEqual(result.event_id, EVENT_ID)
        self.assertEqual(result.event_timestamp.isoformat(), "2026-11-10T06:00:00+00:00")
        self.assertEqual(result.temperature_c, Decimal("12.4"))
        self.assertEqual(result.kafka_source_key, SOURCE_KEY)
        self.assertEqual(result.kafka_partition, 2)
        self.assertEqual(result.kafka_offset, 17)

    def test_normalizes_timestamp_to_utc_and_accepts_datetime(self):
        result = map_sensor_event(
            event_row(
                event_timestamp=datetime.fromisoformat(
                    "2026-11-10T08:00:00+02:00"
                )
            )
        )

        self.assertEqual(
            result.event_timestamp,
            datetime(2026, 11, 10, 6, tzinfo=timezone.utc),
        )

    def test_preserves_nullable_sensor_fields(self):
        result = map_sensor_event(
            event_row(
                commodity=None,
                commodity_key=None,
                latitude=None,
                longitude=None,
                temperature_c=None,
                humidity_pct=None,
                vibration_g=None,
            )
        )

        self.assertIsNone(result.commodity)
        self.assertIsNone(result.commodity_key)
        self.assertIsNone(result.latitude)
        self.assertIsNone(result.temperature_c)
        self.assertIsNone(result.humidity_pct)
        self.assertIsNone(result.vibration_g)

    def test_requires_timezone_aware_timestamp(self):
        with self.assertRaisesRegex(DbtAdapterError, "must include a timezone"):
            map_sensor_event(event_row(event_timestamp="2026-11-10T06:00:00"))
        with self.assertRaisesRegex(DbtAdapterError, "valid ISO-8601"):
            map_sensor_event(event_row(event_timestamp="not-a-timestamp"))

    def test_rejects_malformed_uuid_and_source_key_mismatch(self):
        with self.assertRaisesRegex(DbtAdapterError, "must be a UUID"):
            map_sensor_event(event_row(event_id="not-a-uuid"))
        with self.assertRaisesRegex(DbtAdapterError, "does not match"):
            map_sensor_event(event_row(kafka_source_key="another-topic:2:17"))
        with self.assertRaisesRegex(DbtAdapterError, "must be at least 0"):
            map_sensor_event(event_row(kafka_offset=-1))

    def test_rejects_nonfinite_and_non_numeric_sensor_values(self):
        for value in ("not-a-number", Decimal("NaN"), float("inf"), True):
            with self.subTest(value=value):
                with self.assertRaisesRegex(DbtAdapterError, "finite numeric"):
                    map_sensor_event(event_row(temperature_c=value))

    def test_rejects_out_of_range_coordinates(self):
        with self.assertRaisesRegex(DbtAdapterError, "latitude must be between"):
            map_sensor_event(event_row(latitude=Decimal("91")))

    def test_rejects_missing_required_columns_and_ambiguous_case(self):
        missing = event_row()
        del missing["event_timestamp"]
        with self.assertRaisesRegex(DbtAdapterError, "event_timestamp column is required"):
            map_sensor_event(missing)
        with self.assertRaisesRegex(DbtAdapterError, "duplicate case-insensitive"):
            map_sensor_event({**event_row(), "EVENT_ID": EVENT_ID})


class ContainerRiskAdapterTests(unittest.TestCase):
    def test_maps_provisional_risk_fields_without_spoilage_prediction_fields(self):
        result = map_container_risk(risk_row(risk_score=Decimal("70"), risk_classification="HIGH",
                                             temperature_risk_points=Decimal("40"),
                                             humidity_risk_points=Decimal("30")))

        self.assertEqual(result.grain, "event")
        self.assertEqual(result.risk_score, Decimal("70"))
        self.assertEqual(result.risk_classification, "HIGH")
        self.assertEqual(result.kafka_source_key, SOURCE_KEY)
        self.assertFalse(hasattr(result, "estimated_hours_to_spoilage"))
        self.assertFalse(hasattr(result, "confidence_score"))

    def test_preserves_not_assessable_null_risk_score(self):
        result = map_container_risk(
            risk_row(
                temperature_c=None,
                humidity_pct=None,
                vibration_g=None,
                temperature_status="MISSING",
                humidity_status="MISSING",
                vibration_status="MISSING",
                data_quality_status="MISSING_REQUIRED_READING",
                risk_score=None,
                risk_classification="NOT_ASSESSABLE",
            )
        )

        self.assertIsNone(result.risk_score)
        self.assertEqual(result.risk_classification, "NOT_ASSESSABLE")

    def test_rejects_unknown_status_and_inconsistent_score(self):
        with self.assertRaisesRegex(DbtAdapterError, "unsupported value"):
            map_container_risk(risk_row(risk_classification="SPOILAGE"))
        with self.assertRaisesRegex(DbtAdapterError, "sum of risk point"):
            map_container_risk(risk_row(risk_score=Decimal("10")))
        with self.assertRaisesRegex(DbtAdapterError, "must be null exactly"):
            map_container_risk(risk_row(risk_score=None))

    def test_rejects_nonassessable_risk_with_complete_data(self):
        with self.assertRaisesRegex(DbtAdapterError, "inconsistent"):
            map_container_risk(
                risk_row(risk_score=None, risk_classification="NOT_ASSESSABLE")
            )


class ShipmentSummaryAdapterTests(unittest.TestCase):
    def test_maps_summary_counts_at_shipment_container_grain(self):
        result = map_shipment_summary(summary_row())

        self.assertEqual(result.grain, "shipment_container")
        self.assertEqual(result.total_events, 1)
        self.assertEqual(result.low_risk_events, 1)
        self.assertFalse(hasattr(result, "kafka_source_key"))

    def test_preserves_null_count_if_values(self):
        result = map_shipment_summary(
            summary_row(
                high_risk_events=None,
                abnormal_temperature_events=None,
            )
        )

        self.assertIsNone(result.high_risk_events)
        self.assertIsNone(result.abnormal_temperature_events)

    def test_accepts_zero_commodity_price_match_counts(self):
        for matched, unmatched in ((0, 1), (1, 0)):
            with self.subTest(matched=matched, unmatched=unmatched):
                result = map_shipment_summary(
                    summary_row(
                        commodity_price_matched_events=matched,
                        commodity_price_unmatched_events=unmatched,
                    )
                )

                self.assertEqual(result.commodity_price_matched_events, matched)
                self.assertEqual(result.commodity_price_unmatched_events, unmatched)

    def test_rejects_null_or_negative_commodity_price_match_counts(self):
        for field in (
            "commodity_price_matched_events",
            "commodity_price_unmatched_events",
        ):
            with self.subTest(field=field, value=None):
                with self.assertRaisesRegex(DbtAdapterError, "must not be null"):
                    map_shipment_summary(summary_row(**{field: None}))
            with self.subTest(field=field, value=-1):
                with self.assertRaisesRegex(DbtAdapterError, "must be at least 0"):
                    map_shipment_summary(summary_row(**{field: -1}))

    def test_rejects_positive_event_count_without_sensors(self):
        with self.assertRaisesRegex(DbtAdapterError, "distinct_sensors must be at least 1"):
            map_shipment_summary(summary_row(distinct_sensors=0))

    def test_rejects_invalid_count_types_and_nonreconciling_counts(self):
        with self.assertRaisesRegex(DbtAdapterError, "must be an integer"):
            map_shipment_summary(summary_row(total_events=Decimal("1.5")))
        with self.assertRaisesRegex(DbtAdapterError, "price-match counts"):
            map_shipment_summary(summary_row(commodity_price_unmatched_events=0))
        with self.assertRaisesRegex(DbtAdapterError, "exactly one shipment/container"):
            map_shipment_summary(summary_row(distinct_containers=2))


class SnapshotAdapterTests(unittest.TestCase):
    def test_reconciles_event_risk_and_summary_without_changing_grain(self):
        result = adapt_dbt_rows([event_row()], [risk_row()], [summary_row()])

        self.assertEqual(len(result.event_rows), 1)
        self.assertEqual(len(result.risk_rows), 1)
        self.assertEqual(len(result.shipment_summaries), 1)
        self.assertEqual(result.event_rows[0].kafka_source_key, SOURCE_KEY)
        self.assertEqual(result.shipment_summaries[0].grain, "shipment_container")

    def test_reconciles_invalid_measurement_with_explicit_quality_status(self):
        event = event_row(humidity_pct=Decimal("105"))
        risk = risk_row(
            humidity_pct=Decimal("105"),
            humidity_status="INVALID",
            data_quality_status="INVALID_READING",
            risk_score=None,
            risk_classification="NOT_ASSESSABLE",
        )
        summary = summary_row(
            low_risk_events=0,
            data_quality_issue_events=1,
        )

        result = adapt_dbt_rows([event], [risk], [summary])

        self.assertEqual(result.event_rows[0].humidity_pct, Decimal("105"))
        self.assertEqual(result.risk_rows[0].humidity_status, "INVALID")

    def test_accepts_null_readings_with_explicit_invalid_statuses(self):
        event = event_row(
            temperature_c=None,
            humidity_pct=None,
            vibration_g=None,
        )
        risk = risk_row(
            temperature_c=None,
            humidity_pct=None,
            vibration_g=None,
            temperature_status="INVALID_NUMERIC",
            humidity_status="INVALID",
            vibration_status="INVALID",
            data_quality_status="INVALID_READING",
            risk_score=None,
            risk_classification="NOT_ASSESSABLE",
        )
        summary = summary_row(
            low_risk_events=0,
            data_quality_issue_events=1,
        )

        result = adapt_dbt_rows([event], [risk], [summary])

        self.assertIsNone(result.event_rows[0].temperature_c)
        self.assertIsNone(result.event_rows[0].humidity_pct)
        self.assertIsNone(result.event_rows[0].vibration_g)
        self.assertEqual(result.risk_rows[0].data_quality_status, "INVALID_READING")

    def test_rejects_unmarked_invalid_measurement(self):
        with self.assertRaisesRegex(DbtAdapterError, "not marked INVALID"):
            adapt_dbt_rows(
                [event_row(humidity_pct=Decimal("105"))],
                [risk_row(humidity_pct=Decimal("105"))],
                [summary_row()],
            )

    def test_requires_null_and_invalid_readings_to_match_quality_statuses(self):
        with self.assertRaisesRegex(DbtAdapterError, "null temperature"):
            adapt_dbt_rows(
                [event_row(temperature_c=None)],
                [risk_row(temperature_c=None)],
                [summary_row()],
            )

        with self.assertRaisesRegex(DbtAdapterError, "not marked INVALID"):
            adapt_dbt_rows(
                [event_row(vibration_g=Decimal("-0.1"))],
                [risk_row(vibration_g=Decimal("-0.1"))],
                [summary_row()],
            )

    def test_rejects_duplicate_event_source_key_and_mismatched_readings(self):
        with self.assertRaisesRegex(DbtAdapterError, "duplicate key"):
            adapt_dbt_rows(
                [event_row(), event_row()],
                [risk_row(), risk_row()],
                [summary_row(total_events=2, commodity_price_unmatched_events=2)],
            )
        with self.assertRaisesRegex(DbtAdapterError, "readings mismatch"):
            adapt_dbt_rows(
                [event_row()],
                [risk_row(temperature_c=Decimal("13"))],
                [summary_row()],
            )

    def test_rejects_mismatched_event_and_risk_lineage_or_identity(self):
        with self.assertRaisesRegex(DbtAdapterError, "source keys do not reconcile"):
            adapt_dbt_rows([event_row()], [], [summary_row()])
        with self.assertRaisesRegex(DbtAdapterError, "identity mismatch"):
            adapt_dbt_rows(
                [event_row()],
                [risk_row(container_id="CONT-OTHER")],
                [summary_row()],
            )

    def test_rejects_summary_count_mismatch_and_duplicate_summary_grain(self):
        with self.assertRaisesRegex(DbtAdapterError, "total_events does not reconcile"):
            adapt_dbt_rows(
                [event_row()],
                [risk_row()],
                [summary_row(total_events=2, commodity_price_unmatched_events=2)],
            )
        with self.assertRaisesRegex(DbtAdapterError, "duplicate key"):
            adapt_dbt_rows(
                [event_row()],
                [risk_row()],
                [summary_row(), summary_row()],
            )

    def test_rejects_risk_count_mismatch(self):
        with self.assertRaisesRegex(DbtAdapterError, "low_risk_events"):
            adapt_dbt_rows(
                [event_row()],
                [risk_row()],
                [summary_row(low_risk_events=0)],
            )


if __name__ == "__main__":
    unittest.main()
