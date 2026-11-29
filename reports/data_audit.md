# Data audit

All three supplied CSVs were read in full. Each currently contains exactly one record, so observed values are sample values rather than a representative operational baseline. The market report labels its source `synthetic_example_not_live_market_data`.

## `processed_sensor_data.csv` — 1 row, 10 columns

| Column | Inferred type | Sample / meaning |
|---|---|---|
| event_id | UUID/text | `ba30c6a9-5377-4e8d-a06b-092e91915a90` |
| timestamp | datetime with UTC offset | `2026-11-10 06:00:00+00:00` |
| shipment_id | text key | `SHIP-2026-0042` |
| container_id | text key | `CONT-8042` |
| commodity | text | `mango` |
| temperature_c | decimal | 12.4 °C |
| humidity_pct | decimal | 86.5% |
| vibration_g | decimal | 0.08 g |
| latitude | decimal | 19.076 |
| longitude | decimal | 72.8777 |

All fields are populated in the sole row. A time-series chart can show only one observation; no trend or abnormality can be established without more samples and documented thresholds.

## `spoilage_risk_report.csv` — 1 row, 8 columns

| Column | Inferred type | Sample / meaning |
|---|---|---|
| shipment_id | text key | `SHIP-2026-0042` |
| container_id | text key | `CONT-8042` |
| commodity | text | `mango` |
| estimated_hours_to_spoilage | integer | 8 hours |
| predicted_spoilage_pct | decimal | 3.2% |
| risk_stage | text/category | `EARLY_WARNING` |
| confidence_score | decimal | 0.64 (64%) |
| model_version | text | `example-model-0` |

All fields are populated. The stage labels and a threshold defining “high” risk were not supplied; `EARLY_WARNING` cannot safely be reclassified as high risk.

## `market_opportunity_report.csv` — 1 row, 15 columns

| Column | Inferred type | Sample / meaning |
|---|---|---|
| shipment_id | text key | `SHIP-2026-0042` |
| market_name | text | `Example Regional Market A` |
| commodity | text | `mango` |
| quoted_price | decimal | 10,000.00 |
| currency | text | USD |
| saleable_percentage | decimal | 96.8% |
| gross_expected_revenue | decimal | USD 9,680.00 |
| transport_cost | decimal | USD 120.00 |
| expected_net_revenue | decimal | USD 9,560.00 |
| predicted_spoilage_pct | decimal | 3.2% |
| maximum_allowed_spoilage_pct | decimal | 5.0% |
| reroute_eligible | boolean | true |
| recommendation_action | text/category | `REROUTE` |
| calculation_matches | boolean | true |
| data_source | text | `synthetic_example_not_live_market_data` |

All fields are populated. Only one market quote is available, preventing a market-to-market comparison.

## Key overlap and model considerations

`shipment_id` occurs in all three tables; `container_id` occurs in sensor and risk tables; `commodity` occurs in all three. These are candidate keys/attributes, not proof of unique key cardinality. A shipment may have many sensor events and several market quotes in a full export. Avoid joining fact-like tables directly on repeating shipment IDs, which could multiply rows and inflate sums. A distinct shipment/container/commodity dimension is preferable if the full data supports it. The current PBIX diagram lists all three tables but its saved layout shows no relationship edges; verify model relationships in Power BI before using cross-table slicers.

The sensor timestamp is valid date-time data. A date table is technically possible, but with one timestamp it adds little analytical value. A date slicer would select only one date in this sample.
