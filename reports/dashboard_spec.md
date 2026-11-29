# Dashboard specification for the supplied sample

The figures available to the report come from one row per CSV. This specification preserves the existing executive visuals and proposes a layout for every requested dashboard section without creating records or overstating what one record supports.

| Page | Existing content to preserve | Supported additions | Include as unavailable / caveat |
|---|---|---|---|
| Executive Overview | Title, expected net revenue, predicted spoilage, expected gross revenue, risk distribution, shipment confidence, gross revenue by market, commodity/risk slicers | Shipment/container count; sample context label; average sensor reading cards; reroute eligible count | Single shipment/market; synthetic sample only |
| Container Monitoring | None found | Container/shipment detail table; observed temp/humidity/vibration cards; one-event timestamp | No trend with one point |
| Environmental Analysis | None found | Three observed sensor measurements and event timestamp; one-point event chart if useful | No abnormality without limits; no trend |
| Spoilage Risk Analysis | Risk-stage donut and predicted spoilage card | Estimated hours to spoilage; confidence; model version; sample detail | High-risk count and model quality not established |
| Market Comparison | Gross revenue by market | Quote and revenue detail; gross/net/transport comparison for the single row | No comparative market ranking with one market |
| Arbitrage Opportunities | None found | One eligible `REROUTE` detail; spoilage limit; arithmetic showing USD 9,680 gross less USD 120 cost = USD 9,560 net | No baseline quote or alternatives, so uplift/best destination unavailable |

Keep slicers tied to verified model relationships. Do not connect repeating fact tables directly in a way that multiplies revenue or readings. A shipment slicer may be useful across all pages if the model provides a sound shared shipment key. A date slicer is technically supported by the sensor timestamp, but only one UTC date is present.

## Visual and formatting guidance

Use the current dark navy/cyan theme if confirmed in Power BI. Format revenue as USD; predicted spoilage and saleable share as percentages; confidence as 64% (or 0.64 only if the original score scale must be preserved); temperature in °C; humidity in %; vibration in g. Titles should state “sample” where values could be read as population KPIs. Avoid visual encodings suggesting a distribution when there is only one category/value.
