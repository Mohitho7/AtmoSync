# AtmoSync dashboard completion plan

## Scope

Use only the three supplied CSV files as complete synthetic example datasets. Each has one row. Preserve `dashboard.pbix` and its existing visuals; save any revised report as a separate final PBIX. Do not generate records or imply these values are live.

## Existing report inventory

The existing PBIX has one 1920 × 1080 page and nine visual definitions: title textbox; three cards (expected net revenue, predicted spoilage, expected gross revenue); a risk-stage donut; shipment confidence column chart; gross revenue by market column chart; commodity slicer; risk-stage slicer. Preserve these visuals and their content. In the first review the `dashboard` window was minimized, so live model, interactions and rendered page have not yet been verified.

## Six-page implementation map

1. **Executive Overview** — preserve current visuals. Add sample-size/context note, total shipments/containers, average temperature/humidity, and eligible reroute count only after checking whether adding visuals duplicates existing measures.
2. **Container Monitoring** — show container ID, shipment ID and the single sensor event in a table; show temperature, humidity and vibration as observed-value cards. A time chart may show the single event with an explicit “1 reading; no trend” label.
3. **Environmental Analysis** — show observed temperature, humidity and vibration. Do not flag readings abnormal: limits are not supplied. Show a single event plot only as a point, not a trend claim.
4. **Spoilage Risk Analysis** — preserve the risk donut and predicted-spoilage card; show estimated hours, confidence and model version. A one-row commodity breakdown is a sample detail, not an analysis distribution. Do not call `EARLY_WARNING` “high risk” without a stage definition.
5. **Market Comparison** — preserve gross revenue by market; show a table with quote, saleable percent, gross, transport, net and source. Explicitly indicate only one market quote is supplied, so no market ranking/comparison can be concluded.
6. **Arbitrage Opportunities** — show the one eligible `REROUTE` recommendation, spoilage limit and revenue arithmetic. Do not claim uplift or identify the best destination; there is no baseline/current market quote.

## Interactions/model approach

Keep the existing commodity and risk-stage slicers. Add shipment ID slicer only where it helps and verify its filter path; a date slicer would contain only one date. Inspect model relationships before adding any. With full exports, a shipment can have many sensor events and market quotes, so avoid direct fact-to-fact joins that multiply measures. Prefer distinct dimensions when keys and cardinality support them. Use labels such as “sample record” and “synthetic example” on pages so one-row measures cannot be mistaken for population statistics.

## Supported metrics

Counts (1 shipment, 1 observed container, 1 eligible reroute), sensor reading values (12.4 °C, 86.5%, 0.08 g), predicted spoilage (3.2%), confidence (64%), gross revenue (USD 9,680), net revenue (USD 9,560), and quote (USD 10,000) can be shown as sample values. Each is based on one row.

## Not meaningfully available

High-risk container count (no high-risk stage mapping), abnormal sensor readings (no limits/anomaly labels), actual spoilage rate (no outcomes/actual quantities), time trends or distributions (one observation), market ranking (one quote), confidence analysis/model performance (one prediction, no outcome), rerouting uplift / best destination (no current-destination baseline or multiple alternatives). Document these as unavailable rather than displaying fabricated values.

## Execution status

The CSV audit, supported DAX reference, validation checks and this plan are prepared. Continue with live Power BI editing only after the existing `dashboard` report window is restored and maximized. Preserve the source PBIX, complete and validate supported items, save a new final PBIX, render screenshots and update the validation report.
