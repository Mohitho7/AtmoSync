# DAX measure documentation (proposed; not installed in the PBIX)

The current PBIX contains visual-level column aggregations. Because the Power BI model could not be opened for editing or measure inspection, these are documented as safe starting definitions, not claims that measures already exist. Validate table and column names against the model before adding them.

```DAX
Total Shipments =
DISTINCTCOUNT ( 'processed_sensor_data'[shipment_id] )

Total Containers =
DISTINCTCOUNT ( 'processed_sensor_data'[container_id] )

Average Temperature (°C) =
AVERAGE ( 'processed_sensor_data'[temperature_c] )

Average Humidity (%) =
AVERAGE ( 'processed_sensor_data'[humidity_pct] )

Average Vibration (g) =
AVERAGE ( 'processed_sensor_data'[vibration_g] )

Average Confidence Score =
AVERAGE ( 'spoilage_risk_report'[confidence_score] )

Average Predicted Spoilage (%) =
AVERAGE ( 'spoilage_risk_report'[predicted_spoilage_pct] )

Expected Gross Revenue (USD) =
CALCULATE (
    SUM ( 'market_opportunity_report'[gross_expected_revenue] ),
    'market_opportunity_report'[currency] = "USD"
)

Expected Net Revenue (USD) =
CALCULATE (
    SUM ( 'market_opportunity_report'[expected_net_revenue] ),
    'market_opportunity_report'[currency] = "USD"
)

Rerouting Opportunity Count =
CALCULATE (
    DISTINCTCOUNT ( 'market_opportunity_report'[shipment_id] ),
    'market_opportunity_report'[reroute_eligible] = TRUE ()
)
```

For this data, `Total Containers` returns 1, `Total Shipments` returns 1, average temperature 12.4, average humidity 86.5, average confidence 0.64, average predicted spoilage 3.2, gross revenue USD 9,680, net revenue USD 9,560, and rerouting opportunity count 1, assuming the tables are loaded exactly as supplied.

## Measures intentionally unavailable

- **High Risk Containers:** requires a project-defined set of risk stages or threshold. Do not infer this from `EARLY_WARNING`.
- **Abnormal Sensor Readings:** requires accepted temperature, humidity, and vibration limits (or anomaly flags). None are supplied.
- **Spoilage Rate:** no actual spoiled/sold quantities or outcome status exists. `predicted_spoilage_pct` is a model prediction; report it as average predicted spoilage, not observed spoilage rate.
- **Potential Rerouting Opportunities:** the eligible shipment count is calculable, but expected uplift versus the current destination is not; there is no baseline destination quote or comparison field.

A distinct-count measure over risk rows counts shipments/containers represented in that table, not necessarily every monitored unit. If the model has a proper container dimension, use it for the canonical container KPI. Relationship propagation and slicer behavior must be verified in Power BI.


## Display formatting

The sample stores `confidence_score` as 0.64, so standard percentage formatting displays 64%. Humidity, predicted spoilage and saleable share are stored as percentage points (86.5, 3.2 and 96.8), not fractions; use a literal-percent custom format such as `0.0\%`, or divide by 100 in display-only measures before applying the standard percent format. Format temperature with °C, vibration with g, and revenue as USD currency.
