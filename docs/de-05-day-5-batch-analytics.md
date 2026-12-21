# DE-05 Day 5 — Batch Analytics Processing

## Purpose and source lineage

`src/atmo_sync/analytics_pipeline.py` provides a deterministic, offline
processing layer over rows validated by the A1 dbt adapter in
`src/atmo_sync/analytics_adapter.py`. The layer does not connect to Kafka,
Snowflake, or Superset. It accepts one or more dbt result batches, preserves
event and shipment/container grains, and writes stable CSV reports.

Existing dbt models remain the source of event condition statuses and
provisional risk scores. The pipeline uses those adapted values; it does not
reimplement or alter the risk model. Its limited additional calculations are
valid-reading descriptive statistics and the existing documented temperature
change calculation. Commodity prices can be supplied as reference inputs, but
the results are not interpreted as revenue or market opportunities.

All reused formulas and dbt contracts are from the A2 base commit, whose
parent is `b92c9cd0241c309b5a61afd5228578abf6a8b0d8`. No analytics source from
another branch was copied.

## Input contract and execution

The public entry point is `process_dbt_batches`. Each batch is a
`DbtAnalyticsBatch` containing the three row collections expected by A1:

| Collection | Required row shape | Grain |
|---|---|---|
| `event_rows` | `STG_SENSOR_EVENTS`: `event_id`, `shipment_id`, `container_id`, `sensor_id`, `event_timestamp`, `commodity`, `commodity_key`, `latitude`, `longitude`, `temperature_c`, `humidity_pct`, `vibration_g`, `kafka_topic`, `kafka_partition`, `kafka_offset`, `kafka_source_key`, `ingested_at`, `payload_sha256` | One event per Kafka source coordinate |
| `risk_rows` | `MART_CONTAINER_RISK`: `event_id`, `shipment_id`, `container_id`, `sensor_id`, `event_timestamp`, `temperature_c`, `humidity_pct`, `vibration_g`, `temperature_status`, `humidity_status`, `vibration_status`, `data_quality_status`, `temperature_risk_points`, `humidity_risk_points`, `vibration_risk_points`, `risk_score`, `risk_classification`, Kafka topic/partition/offset/source key | One provisional risk result per event |
| `summary_rows` | `MART_SHIPMENT_RISK_SUMMARY`: `shipment_id`, `container_id`, `total_events`, `distinct_shipments`, `distinct_containers`, `distinct_sensors`, abnormal temperature/humidity/vibration counts, high/medium/low risk counts, data-quality issue count, matched/unmatched price counts | One row per shipment/container in the batch |

Use the adapter-defined column names, numeric types, and status values; the
A1 adapter accepts case-insensitive dbt column names. A batch may have no rows.
Incomplete readings are represented as nullable values plus their explicit
status; malformed rows, invalid timestamps/numbers, missing columns, and
cross-model reconciliation errors fail with batch and (where applicable) row
context. A1 summaries are validated per input batch, then the pipeline
recomputes risk summaries from deduplicated event/risk pairs rather than
adding potentially replayed aggregate counts.

```python
from atmo_sync.analytics_pipeline import (
    DbtAnalyticsBatch,
    process_dbt_batches,
    write_csv_reports,
)

result = process_dbt_batches(
    [
        DbtAnalyticsBatch(
            event_rows=event_rows,
            risk_rows=risk_rows,
            summary_rows=shipment_summary_rows,
        )
    ],
    commodity_price_rows=price_rows,  # optional
)
write_csv_reports(result, "reports/a2")
```

Run the focused tests from the repository root in PowerShell:

```powershell
$env:PYTHONPATH = "src"
python -m pytest -q tests/test_analytics_pipeline.py tests/test_analytics_adapter.py
```

## Replay, validation, and determinism

- Exact duplicate `(event_id, risk row, Kafka source key)` pairs from replayed
  batches are idempotently retained once.
- Reuse of an event ID or Kafka source coordinate with different row content
  is an explicit error. The A1 adapter also rejects duplicate IDs/coordinates
  within a single input batch.
- Outputs sort event rows by shipment, container, sensor, UTC timestamp, topic,
  partition, and offset. Identical inputs therefore produce identical result
  values and CSV bytes regardless of batch order or exact replays.
- Timestamps are normalized to UTC by A1 before processing. Temperature
  comparisons use only `NORMAL`/`ABNORMAL` readings. A missing or invalid
  reading has no previous-temperature or delta value and does not replace the
  preceding valid reading.
- Null sensor values remain null. Descriptive statistics exclude null and
  invalid readings; a valid numeric zero remains an observation. Empty groups
  are not fabricated.

## Calculations and assumptions

### Sensor statistics and temperature changes

Statistics are grouped by `(shipment_id, container_id, sensor_id)`. Count,
minimum, maximum, and arithmetic mean are calculated independently for each
sensor dimension from A1-valid statuses (`NORMAL` or `ABNORMAL`). Invalid and
missing measurements are excluded, not replaced with zero.

The event temperature change is:

```text
current valid temperature - previous valid temperature
```

The previous observation is selected within shipment/container/sensor order
by `(event_timestamp, kafka_topic, kafka_partition, kafka_offset)`. The default
large-change threshold is 5 C, matching the existing dbt variable; a change is
`LARGE_CHANGE` only when its absolute value is strictly greater than that
threshold. This is observation-to-observation change, not a cold-chain breach.

### Condition risk and shipment summaries

Event risk scores, contribution points, and classifications are passed
through unchanged from `MART_CONTAINER_RISK`; these remain provisional
monitoring rules. The existing dbt defaults assign 40 temperature points, 30
humidity points, and 30 vibration points for their respective abnormal
statuses, then classify scores at 30 (`MEDIUM`) and 60 (`HIGH`). Existing
demo thresholds are -20 to 40 C, 20 to 90 percent humidity, and vibration
above 5 g. Incomplete/invalid readings remain `NOT_ASSESSABLE` with a null
score. These settings are configurable dbt demo rules, not validated
spoilage, food-safety, confidence, or shelf-life predictions.

The generated shipment/container summary counts event totals, distinct
sensors, abnormal readings, assessable risk classes, non-assessable events,
and data-quality issues from deduplicated event/risk rows. If no separate price
rows are supplied, source price-match counts are retained for disjoint batches
and exact replays are counted once. A partially overlapping batch makes those
aggregate price counts null because the source summary cannot assign a match
to the duplicated event. When a price collection is supplied, matched and
unmatched counts are recalculated per unique event and reconcile to its count.

### Commodity price matching

Optional price rows use `commodity_key` (or `commodity`), `price_usd_per_unit`,
`currency`, `effective_date` (or `price_effective_date`), and optional
`price_unit` (or `unit`). Matching uses exact normalized commodity keys and
the latest quote effective on or before the UTC event date. A missing key,
missing price, future-only quote, or multiple different quotes on the selected
effective date is reported explicitly. Currency, effective date, and unit
information are preserved; no unit/currency conversion or quantity exposure
is calculated.

The existing seed is synthetic and its per-unit measurement unit is not
defined. A match is reference data only, not a comparable market opportunity.

### Market and arbitrage readiness

The repository has no market-specific destination quotes, cargo quantities,
compatible price units, route distance/ETA, transport/rerouting costs, or
defensible loss estimate. Accordingly, `market_opportunities.csv` and
`arbitrage_opportunities.csv` contain headers only; `pipeline_status.csv`
lists unavailable inputs. No business opportunity rows or rerouting
recommendations are fabricated.

`assess_arbitrage_inputs` is a validation/readiness helper, not a calculation.
It reports missing, invalid, incompatible-unit, or incompatible-currency
inputs. Even complete inputs return `INPUTS_COMPLETE_UNVERIFIED`, because no
validated business calculation or rerouting-feasibility model exists. Gross
revenue, expected losses, transport costs, rerouting costs, and net benefit
are not calculated.

## CSV outputs

`write_csv_reports(result, output_dir)` writes these fixed-schema files using
lowercase snake-case column names, UTF-8, and a header even for empty reports:

| File | Grain | Contents |
|---|---|---|
| `processed_sensor_data.csv` | Event | Original readings, identity and source lineage, temperature previous/delta/status |
| `condition_risk.csv` | Event | A1/dbt provisional risk fields and Kafka lineage |
| `sensor_statistics.csv` | Shipment/container/sensor | Valid-reading counts, min/max/mean; null statistics when no valid reading |
| `shipment_risk_summary.csv` | Shipment/container | Deduplicated risk and quality counts; optional price-match counts |
| `commodity_price_matching.csv` | Event | Match status/reason and preserved quote fields |
| `market_opportunities.csv` | Market opportunity | Empty unless a validated market comparison is implemented |
| `arbitrage_opportunities.csv` | Arbitrage opportunity | Empty; no verified benefit or recommendation is available |
| `pipeline_status.csv` | Analysis status | Explicit market/arbitrage unavailability and required inputs |

The event reports have stable columns matching the A1 identity/readings/source
fields; `processed_sensor_data.csv` adds `previous_temperature_c`,
`temperature_change_c`, and `temperature_change_status`, while
`condition_risk.csv` contains the A1 statuses, contributions, score, and
classification. `sensor_statistics.csv` columns are
`shipment_id`, `container_id`, `sensor_id`, `event_count`,
`temperature_count`, `temperature_min_c`, `temperature_max_c`,
`temperature_mean_c`, `humidity_count`, `humidity_min_pct`,
`humidity_max_pct`, `humidity_mean_pct`, `vibration_count`,
`vibration_min_g`, `vibration_max_g`, and `vibration_mean_g`.
`shipment_risk_summary.csv` uses `shipment_id`, `container_id`, `total_events`,
`distinct_sensors`, `abnormal_temperature_events`,
`abnormal_humidity_events`, `abnormal_vibration_events`, `high_risk_events`,
`medium_risk_events`, `low_risk_events`, `not_assessable_events`,
`data_quality_issue_events`, `matched_price_events`, and
`unmatched_price_events`.
`commodity_price_matching.csv` uses `event_id`, `kafka_source_key`, `status`,
`reason`, `price`, `currency`, `effective_date`, and `unit`. The market and
arbitrage files have fixed schemas (respectively:
`shipment_id`, `container_id`, `commodity_key`, `market_id`, `market_price`,
`currency`, `unit`, `quantity`, `route_distance_km`, `route_eta_hours`; and
`shipment_id`, `container_id`, `destination_market_id`, `gross_revenue`,
`expected_losses`, `transport_costs`, `rerouting_costs`, `net_benefit`,
`currency`, `recommendation`, `status`) but contain headers only.
`pipeline_status.csv` uses `analysis`, `status`, and `missing_inputs`.

CSV nulls serialize as empty fields; zero serializes as `0`. Status and
classification columns distinguish missing/invalid readings and unavailable
matches from valid zeros. Kafka source coordinates and payload lineage remain
on event-level reports; shipment/container summaries do not receive invented
event lineage.

Logical types are stable: identifiers/statuses/hashes are text, counts and
Kafka coordinates are integers, measurements/scores/prices are decimal text,
effective dates are ISO `YYYY-MM-DD`, and event timestamps are UTC ISO-8601.
Nullable values serialize as empty strings; they are not cast to zero.

## Verification limits

Automated tests cover A1 compatibility, multiple/empty/partial batches,
malformed rows, ID/source-coordinate conflicts, exact replay, out-of-order and
timezone-aware timestamps, null/invalid readings, hand-checked statistics and
temperature changes, price matching/unmatched/ambiguity cases, missing and
incompatible arbitrage inputs, deterministic CSV output, and empty
opportunity reports.

Tests exercise local Python transformations only. They do not establish live
Kafka, Snowflake, dbt materialization, Superset, cargo safety, spoilage
prediction, route feasibility, or commercial arbitrage validity.
