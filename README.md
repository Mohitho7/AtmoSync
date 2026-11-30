# AtmoSync - Micro-Climate Arbitrage Analytics

## 1. Project Overview

AtmoSync is an agricultural shipment monitoring and analytics project. It combines simulated IoT sensor readings with shipment, environmental, market, and route context to help identify potential spoilage risks and support better-informed logistics decisions.

The project includes two major workstreams:

- **Data Engineering:** Sensor simulation, event validation, Kafka processing, Snowflake ingestion, dbt transformations, and SQL analytics.
- **Data Analytics:** Data cleaning, exploratory data analysis, Pandas and NumPy analytics, spoilage-risk and market-opportunity reports, and Power BI visualization.

Analytics and predictions are decision-support outputs. They are not proof of physically confirmed spoilage or a substitute for food-safety requirements.

## 2. Problem Statement

Temperature, humidity, and vibration conditions can change while agricultural commodities are in transit. Without connected shipment and environmental information, operators may have limited visibility into potential quality risks and possible responses.

AtmoSync aims to organize these signals into a workflow that supports environmental monitoring, risk awareness, and shipment analysis.

## 3. Project Objectives

- Simulate environmental readings from agricultural shipping containers.
- Validate sensor events and their data contracts.
- Process sensor events through a Kafka-based pipeline.
- Store and transform sensor data for analytical use.
- Identify potential environmental and shipment risks.
- Calculate sample spoilage-risk and market-opportunity metrics.
- Present analytical outputs through a Power BI dashboard.
- Document the limitations of synthetic data and current integrations.

## 4. Architecture and Data Flow

### Data Engineering workflow

Python IoT Simulator
-> Event validation
-> Apache Kafka
-> Independent consumers
-> Snowflake raw sensor events
-> dbt staging and analytics models
-> SQL analytics and risk marts

### Data Analytics workflow

Sample JSON data
-> Python
-> Pandas and NumPy
-> Data cleaning and EDA
-> Spoilage-risk and market-opportunity calculations
-> CSV reports
-> Power BI dashboard

**Integration note:** These workflows are implemented as separate project workstreams. The available evidence does not establish a fully automated end-to-end connection from the Kafka/Snowflake pipeline into the Pandas analytics outputs and Power BI reports.

## 5. Technology Stack

| Technology | Project use |
|---|---|
| Python | Sensor simulation, processing, validation, and analytics |
| Pandas | Data cleaning, transformation, and EDA |
| NumPy | Numerical calculations and validation |
| Apache Kafka | Sensor event streaming |
| Snowflake | Analytical data warehouse |
| dbt Core | Data transformation and modelling |
| SQL | Analytical queries and risk models |
| Power BI | Six-page analytics dashboard |
| Docker Compose | Local Kafka infrastructure |
| Git and GitHub | Version control and collaboration |

Apache Superset is a possible future visualization option; it is not claimed as a completed dashboard implementation.

## 6. Team Contributions

### Prem - Data Analytics and Visualization

- Pandas and NumPy analytics pipeline.
- Exploratory Data Analysis.
- Data cleaning and validation.
- Spoilage-risk report generation.
- Market-opportunity and arbitrage calculations.
- CSV analytics outputs.
- Six-page Power BI dashboard.
- Analytics and dashboard documentation.

### Mohit - Data Engineering

- Python environment and data contracts.
- IoT sensor simulator.
- Kafka infrastructure and producer integration.
- Event validation and deduplication.
- Retry handling and Dead Letter Queue processing.
- Independent downstream consumers.
- Snowflake ingestion and integration.
- dbt staging and analytics models.
- SQL analytics and risk marts.
- Data Engineering tests and documentation.

## 7. Power BI Dashboard

The project includes a Power BI report with six pages:

1. Executive Overview
2. Container Monitoring
3. Environmental Analysis
4. Spoilage Risk Analysis
5. Market Comparison
6. Arbitrage Opportunities

The report file is maintained under `reports/AtmoSync_Dashboard_Final.pbix`, with dashboard screenshots and supporting documentation in the reports directory.

Dashboard values must be interpreted in the context of the supplied sample data. A small synthetic dataset cannot establish reliable trends, market-wide comparisons, or model performance.

## 8. Development Progress

| Workstream | Implementation status |
|---|---|
| Python environment and project setup | Implemented |
| Data contracts and validation | Implemented |
| IoT sensor simulator | Implemented |
| Kafka infrastructure | Implemented; runtime evidence documented |
| Kafka producer and event processing | Implemented; tests documented |
| Retry and Dead Letter Queue | Implemented; validation evidence documented |
| Independent consumer groups | Implemented; validation evidence documented |
| Snowflake foundation and ingestion | Implemented; connection evidence documented |
| dbt staging and analytics models | Implemented; build evidence documented |
| SQL analytics and risk marts | Implemented; limitations documented |
| Pandas and NumPy analytics | Implemented |
| CSV report generation | Implemented |
| Six-page Power BI dashboard | Created |
| Automated connection between both workstreams | Further integration and verification required |
| Superset dashboards | Future work |
| Production certification | Not completed |

See the `docs/` directory for detailed Data Engineering implementation and audit reports.

## 9. Data and Analytical Limitations

- The supplied analytics examples are synthetic.
- The generated analytics CSV reports contain one sample row each.
- Sample calculations demonstrate the implemented logic, not live market performance.
- The sample prediction is not evidence of a scientifically validated machine-learning model.
- Market offers and route information are not established as live external feeds.
- Small local Kafka performance measurements are not production-scale benchmarks.
- A single-broker Kafka setup does not establish high availability.
- Production security, durable consumer side effects, and broader failure testing require further work.
- Power BI trends and statistical conclusions must not be inferred from one-row datasets.

## 10. Getting Started

### Prerequisites

- Git
- Python 3.11 recommended
- PowerShell, Command Prompt, or a Unix-like terminal
- Docker Desktop for local Kafka infrastructure, when running the Data Engineering services

### Clone the repository

```powershell
git clone https://github.com/Mohitho7/AtmoSync.git
cd AtmoSync
```

### Create a virtual environment

Windows PowerShell:

```powershell
py -3.11 -m venv .venv
.venv\Scripts\Activate.ps1
```

If PowerShell blocks activation:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
.venv\Scripts\Activate.ps1
```

macOS/Linux:

```shell
python3.11 -m venv .venv
source .venv/bin/activate
```

### Install base dependencies

```shell
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

### Install optional development and Data Engineering dependencies

If the corresponding optional groups are configured in `pyproject.toml`:

```shell
python -m pip install -e ".[dev,snowflake,dbt]"
```

External services such as Kafka and Snowflake require their own configuration and credentials. Do not commit secrets or real credentials to the repository.

Refer to `.env.example` and the relevant documentation before configuring external services.

## 11. Testing and Validation

Run the available Python tests using the test framework configured for the project.

If pytest is installed:

```shell
python -m pytest -v
```

For unittest-compatible tests:

```shell
python -m unittest discover -s tests -v
```

Additional validation may include:

```shell
python -m compileall -q src tests
python -m pip check
git diff --check
```

Kafka, Docker, Snowflake, and dbt integration tests require their respective services and configuration. A test must only be reported as passed when it has actually been executed successfully.

Historical test counts in older reports may refer to different code revisions. Refer to the latest validation report for the exact environment, commands, and results.

## 12. Important Documentation

Relevant documentation is maintained in `docs/` and `reports/`.

### Data Engineering documentation

- `docs/de-03-sensor-simulator.md`
- `docs/de-04-kafka-infrastructure.md`
- `docs/de-04-reliability-investigation.md`
- `docs/de-04b-kafka-producer.md`
- `docs/de-04c-transactional-validation-deduplication.md`
- `docs/de-04d-retry-and-dlq.md`
- `docs/de-04e-independent-consumers.md`
- `docs/de-04f-testing-and-performance.md`
- `docs/de-04g-final-audit.md`
- `docs/de-05-snowflake-foundation.md`
- `docs/de-05-day-2-kafka-snowflake-ingestion.md`
- `docs/de-05-day-3-dbt-snowflake.md`
- `docs/de-05-day-4-sql-analytics-risk-models.md`

### Analytics and Power BI documentation

See the `reports/` directory for:

- Analytics validation and data audit.
- Dashboard specification and DAX measures.
- Processed sensor data.
- Spoilage-risk report.
- Market-opportunity report.
- Dashboard screenshots.
- Project completion and submission notes.

## 13. Future Improvements

- Connect the Data Engineering outputs to the Pandas analytics workflow through a documented and tested data contract.
- Automate analytics report generation from validated pipeline outputs.
- Expand testing with larger and more representative datasets.
- Improve Kafka fault tolerance and production security.
- Add durable consumer-side effects and operational monitoring.
- Validate risk models using suitable real-world labelled data.
- Integrate reliable market and route data sources.
- Consider Superset or additional dashboard deployment options.

## 14. Repository

GitHub: https://github.com/Mohitho7/AtmoSync

---

AtmoSync is an academic project combining Data Engineering, Data Analytics, and business-oriented visualization. Implementation status and limitations should always be interpreted using the corresponding code, tests, and documentation evidence.
