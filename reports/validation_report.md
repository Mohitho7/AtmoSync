# Validation report

## Checks completed against the supplied files

- Read all CSV headers and records; counts are 1 row each: sensor 1 × 10 columns, risk 1 × 8, market 1 × 15.
- Compared shared shipment IDs: all three records refer to `SHIP-2026-0042`.
- Compared shared container ID: sensor and risk rows both refer to `CONT-8042`.
- Compared shared commodity: all three rows say `mango`.
- Verified market revenue arithmetic: USD 10,000.00 × 96.8% = USD 9,680.00 gross; USD 9,680.00 − USD 120.00 transport = USD 9,560.00 net. `calculation_matches` is `True`.
- Confirmed `reroute_eligible=True`, recommendation `REROUTE`, and source marker `synthetic_example_not_live_market_data`.
- Confirmed predicted spoilage 3.2% is below the row's maximum allowed spoilage 5.0%; this is consistent with the supplied recommendation fields but does not establish an independent rerouting benefit.
- Inspected the PBIX archive: one page, nine visual definitions, three model table names in the diagram. One commodity slicer, one risk-stage slicer, one predicted-spoilage card, one net-revenue card, one gross-revenue card, one risk-stage donut, one shipment confidence column chart, one gross-revenue-by-market column chart, and one title textbox.

## Checks not completed

- Power BI refresh, DAX measure evaluation, relationship cardinality/cross-filter behavior, slicer interactions, drill-through, tooltip behavior, and rendered visual layout. Power BI Desktop was running with its window minimized and unavailable through the UI controls in this session.
- Screenshot export and revised PBIX save.
- Validation against a project guide; none was supplied.

## Interpretation limits

Every observed KPI is based on one synthetic example. The sample cannot establish distributions, trends, seasonality, market ranking, or model performance. No high-risk definition, sensor limits, actual spoilage outcomes, or current-destination baseline was provided. Do not present sample values as live market data or operational performance.
