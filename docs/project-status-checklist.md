# AtmoSync Project Status and Requirements Checklist

**Status checked:** 2026-12-09
**Scope:** Both workstreams and the mid-project/final reviews in the four-week
requirements image.

## Status key

- `[x]` Requirement reviewed; its actual delivery status, evidence, and any
  blocker are recorded beside it.

The checkbox means the requirement has been checked against the repository and
available tests; it does **not** mean every requirement is complete. Delivery
status is stated explicitly in the adjacent evidence column as **Implemented**,
**Partial**, or **Not implemented / blocked**.

An implemented component is not automatically considered production-ready.
“Previously recorded” evidence refers to repository reports from an earlier
validation run; checks in the environment-status section were rerun on the
date above.

## Executive status

The repository has a working Python simulator, Kafka pipeline, Snowflake
ingestion implementation, dbt staging and analytics models, and a configured
local Superset stack with optional Slack/SMTP risk notifications. The Python
test suite and local dbt/Compose syntax checks pass.

**The four-week project is not fully complete.** The largest requirements
still outstanding are the real Superset-to-Snowflake deployment and user-role
setup, saved dashboards, spoilage-versus-distance arbitrage analysis and
reroute recommendations, scheduled ELT, Snowflake clustering/materialized
view evaluation, and live high-volume end-to-end verification.

## Week-by-week requirements

### Week 1 — Ingestion architecture and BI foundations

| Reviewed | Requirement | Delivery status, evidence, or blocker |
|---|---|---|
| [x] | Build a Python IoT simulator that generates container telemetry. | **Partial** — deterministic synthetic simulator and sensor contract exist in `src/atmo_sync/simulator.py` and `src/atmo_sync/contracts.py`; unit tests cover generation and validation. Disturbance: this is simulated data, not a physical IoT feed. |
| [x] | Set up Kafka topics and stream data into Snowflake raw tables. | **Partial** — Kafka infrastructure, topic initialization, Snowflake RAW DDL, ingestion consumer, and idempotent writes are implemented. Unit tests and Kafka tests using a Snowflake test double exist. Disturbance: a live Kafka-to-Snowflake warehouse run is not verified; see [Day 2 ingestion notes](de-05-day-2-kafka-snowflake-ingestion.md). |
| [x] | Deploy Apache Superset. | **Partial** — Superset/PostgreSQL/Redis services and bootstrap configuration are in `docker-compose.yml` and `docker/superset/`; Compose syntax passes. Disturbance: Docker daemon was unavailable, so services were not started or health-checked. |
| [x] | Connect Superset to the Snowflake warehouse. | **Not implemented / blocked** — instructions are documented in [Week 4 setup](de-06-week-4-superset-alerting.md). Disturbance: no running Superset instance or verified Snowflake connection was available. |
| [x] | Configure Superset user access roles. | **Not implemented** — no project role provisioning or verified Superset role configuration is present. |

### Week 2 — ELT and initial dashboards

| Reviewed | Requirement | Delivery status, evidence, or blocker |
|---|---|---|
| [x] | Configure dbt Core/Snowflake staging models. | **Implemented** — project has RAW sources, JSON extraction and `STG_SENSOR_EVENTS`; current `dbt parse` passes. A previous documented selected live Snowflake build passed. |
| [x] | Clean raw IoT payloads in SQL. | **Implemented** — staging extracts and casts payload fields, preserving event identity and Kafka source coordinates. dbt singular/schema tests cover staging invariants. |
| [x] | Join sensor data with mock commodity pricing. | **Implemented** — fact model and commodity-price mart use the existing mock seed and preserve unmatched events. Disturbance: price unit/exposure remain NULL because supporting inputs are missing. |
| [x] | Build historical container-route dashboards. | **Not implemented** — no saved Superset datasets, charts, or dashboards exist. Disturbance: route mart only reports location readiness; route paths and route-risk inputs are absent. |
| [x] | Build temperature-fluctuation dashboards. | **Not implemented** — temperature mart is available, but no configured or saved dashboard/chart has been verified. |

### Mid-project review

| Reviewed | Requirement | Delivery status, evidence, or blocker |
|---|---|---|
| [x] | Prove Kafka handles high-frequency events without lag. | **Partial** — reliability tests and small-workload measurements are documented for a single local broker. Disturbance: sustained high-volume throughput, multi-broker behavior, and production lag limits are not demonstrated. |
| [x] | Validate dbt staging models compile successfully. | **Implemented and validated** — current `dbt parse` passes. Historical Day 3/Day 4 live build evidence is documented; no Snowflake-mutating build was rerun for this status check. |
| [x] | Ensure Superset renders raw Snowflake tables. | **Not implemented / blocked** — requires running Superset, Snowflake credentials/permissions, configured database, and verified dataset/chart; none was available to test here. |

### Week 3 — Advanced analytics and arbitrage UI

| Reviewed | Requirement | Delivery status, evidence, or blocker |
|---|---|---|
| [x] | Calculate a spoilage-arbitrage metric using time-to-spoilage versus distance-to-market. | **Not implemented** — no linked prediction, market-distance, route, or price-unit dataset exists to calculate this metric. The rule-based condition score is not a spoilage prediction or arbitrage metric. |
| [x] | Build an arbitrage dashboard for at-risk containers and recommended reroute destinations. | **Partial** — event-level condition/risk marts and shipment/container summary exist. Disturbance: no arbitrage dashboard, destination recommendations, or supported reroute score exists; route scores are deliberately NULL without route inputs. |

### Week 4 — Automation, performance, and alerts

| Reviewed | Requirement | Delivery status, evidence, or blocker |
|---|---|---|
| [x] | Orchestrate/schedule dbt runs. | **Not implemented** — no dbt scheduler, orchestrator, deployment workflow, or scheduled job is configured. |
| [x] | Optimize Snowflake with clustering and materialized views. | **Not implemented** — no workload profiling, clustering key, or materialized view exists. Current dbt analytics relations are tables; performance optimization is not evidenced. |
| [x] | Send Slack/email alerts for arbitrage opportunities. | **Partial** — Kafka consumer and optional Slack/SMTP transports are implemented and unit-tested for local dispatch/risk evaluation. Disturbance: alerts cover provisional sensor-threshold risk, not arbitrage; no external delivery was tested, and delivery is not transactional with Kafka offsets. |

### Final project review

| Reviewed | Requirement | Delivery status, evidence, or blocker |
|---|---|---|
| [x] | Deliver a fully automated streaming ELT pipeline handling high-velocity IoT data. | **Partial** — Kafka-to-Snowflake ingestion and dbt transformations are implemented. Disturbance: dbt is not automatically orchestrated from the stream; full live warehouse flow and sustained high-velocity capacity are not verified. |
| [x] | Deliver a real-time executive dashboard for financial decisions. | **Not implemented** — no running/saved dashboard or real-time refresh is verified. Disturbance: synthetic pricing lacks shipment quantity and price units, so financial exposure and actionable arbitrage values cannot currently be calculated. |

## Current project status by layer

| Layer | Status |
|---|---|
| Python environment, event contracts, deterministic simulator | Implemented; current tests pass |
| Kafka topics, producer, transactional validation, retry/DLQ, consumers | Implemented; unit coverage passes; live integration tests are opt-in and were skipped in this environment |
| Snowflake RAW schema/client/consumer | Implemented; no live Kafka-to-Snowflake test in this environment |
| dbt staging, fact, risk/health/temperature/route/pricing/summary marts | Implemented; current parse passes; previous live selected build evidence is recorded in Day 4 documentation |
| Superset local stack | Configuration present; Compose validates; service startup blocked because Docker daemon is unavailable |
| Snowflake connection and Superset permissions | Not configured/verified |
| Saved dashboards, arbitrage metric, reroute recommendations | Not implemented |
| dbt scheduling and Snowflake tuning | Not implemented |
| Slack/SMTP risk notifications | Implemented; local unit coverage only; not arbitrage-based and external delivery unverified |
| Production readiness | Not certified; single-broker/small-workload and missing live operational evidence |

## Validation run on 2026-12-09

| Check | Result | What it proves / does not prove |
|---|---|---|
| `python -m pytest -q` | **132 passed, 11 skipped, 49 subtests passed** | Current unit suite passes. Skipped tests are opt-in integration checks, not successful live infrastructure tests. |
| `python -m pytest -q tests\integration` | **11 skipped** | Kafka integration tests were not run because their opt-in/live-broker prerequisites were unavailable. |
| `python -m compileall -q src tests` | Passed | Python files compile. |
| `python -m pip check` | Passed | Installed Python dependencies are consistent. |
| `dbt parse --project-dir dbt\atmosync --profiles-dir dbt\atmosync` | Passed | Project/model configuration parses; does not execute Snowflake SQL. |
| `docker compose config --quiet` | Passed | Compose configuration renders; does not start or health-check containers. |
| `docker compose ps --all` / Superset startup | Blocked: Docker API pipe unavailable | Superset, Postgres, Redis, and Kafka runtime health remain unverified in this environment. |
| `git diff --check` | Passed | No whitespace errors in current tracked diffs. |

The prior Day 4 report records a successful selected Snowflake dbt build and
small live relations at the time of that run. Those results are historical
evidence, not a fresh live Snowflake validation on 2026-12-09. No Snowflake
build was run for this checklist because it materializes warehouse relations.

## Suggested acceptance sequence for outstanding items

1. Start Docker and verify Kafka, Superset, PostgreSQL, and Redis health.
2. Connect Superset to Snowflake with a least-privilege reporting role; verify
   access control for admin, analyst, and viewer users.
3. Create and save dashboard datasets/charts, then verify route/temperature
   histories and refresh behavior against actual warehouse rows.
4. Define trusted prediction, route distance/time, market price, cargo quantity,
   currency/unit, and destination inputs before implementing arbitrage scoring.
5. Add a scheduler (for example, a managed workflow/orchestrator) with retries,
   alerting, and dbt run/test status visibility.
6. Profile representative Snowflake workloads before adding clustering or
   materialized views; record query plans, scan metrics, and cost comparison.
7. Test webhook and SMTP delivery using controlled test endpoints, then test
   transport failure/replay behavior; use a durable outbox if delivery must
   survive process or network failures.
8. Run live Kafka-to-Snowflake and sustained throughput/lag tests with explicit
   measurable event-rate, latency, backlog, and recovery acceptance criteria.
