# DE-06 — Week 4 Superset and Operational Alerting

## Scope

Week 4 exposes the reusable dbt analytics marts to Apache Superset and adds
best-effort alert delivery for validated sensor events. It uses the same
provisional thresholds documented for the dbt risk models. These outputs
support operations monitoring and do not certify cargo safety.

## Included components

- Apache Superset, PostgreSQL metadata database, and Redis cache in Docker
  Compose.
- `snowflake-sqlalchemy` installation inside the Superset containers.
- A Kafka alert consumer with an independent consumer group.
- Optional Slack incoming webhook delivery.
- Optional SMTP email delivery.
- Unit coverage for risk evaluation and Slack delivery.

## Start the local stack

Configure `.env` with a random `SUPERSET_SECRET_KEY` of at least 32 characters,
a metadata database password of at least 24 characters, and a unique admin
username and password (at least 16 characters). Do not use the placeholders
from `.env.example`, commit `.env`, or reuse production credentials.

```powershell
Copy-Item .env.example .env
docker compose up -d superset
docker compose ps
```

Superset binds only to `127.0.0.1:8088`. Sign in at
`http://127.0.0.1:8088` with the locally configured
`SUPERSET_ADMIN_USERNAME` and `SUPERSET_ADMIN_PASSWORD`.

Startup fails if required secrets are absent, too short, or still contain
example placeholders. PostgreSQL metadata credentials are read from `.env`;
the bootstrap script stops on migration, user-creation, or initialization
errors instead of ignoring them. HTTP and non-secure cookies are limited to
this loopback-only local deployment.

## Connect Superset to Snowflake

Only connect with a non-production Snowflake identity and the isolated Task 3
dbt schema. In Superset, open **Settings -> Database Connections -> + Database**
and add a Snowflake SQLAlchemy URI using URL-encoded credentials:

```text
snowflake://<test-user>:<url-encoded-test-password>@<test-account>/ATMOSYNC/<isolated-task3-schema>_ANALYTICS?warehouse=<test-warehouse>&role=<test-role>
```

Never use a production identity or paste a credential-bearing URI into tracked
files or logs. Test the connection and inspect the schema, then create datasets
for:

- `<isolated-task3-schema>_ANALYTICS.MART_SHIPMENT_RISK_SUMMARY`
- `<isolated-task3-schema>_ANALYTICS.MART_CONTAINER_RISK`
- `<isolated-task3-schema>_ANALYTICS.MART_SENSOR_HEALTH`
- `<isolated-task3-schema>_ANALYTICS.MART_TEMPERATURE_FLUCTUATIONS`
- `<isolated-task3-schema>_ANALYTICS.MART_ROUTE_RISK`
- `<isolated-task3-schema>_ANALYTICS.MART_COMMODITY_PRICE_IMPACT`

Recommended charts:

1. Shipment/container risk counts by class.
2. Event health status distribution.
3. Temperature and humidity time series.
4. Route location-readiness status.
5. Commodity price match/unmatched counts.
6. Data-quality issue counts.

Use `MART_SHIPMENT_RISK_SUMMARY` for shipment/container-level totals and an
event-grain mart for reading/trend charts. Do not join the summary to
event-grain relations unless grain multiplication is explicitly prevented.

## Start risk alerting

Set alert variables in `.env`, then run:

```powershell
atmosync-alert-consumer
```

The consumer uses `sensor-events-validated`, manual Kafka offset commits, and
the independent `atmosync-alert-consumer` group. It evaluates the provisional
dbt monitoring bands and suppresses `LOW` events. `MEDIUM` and `HIGH` events
are delivered to configured Slack/SMTP transports. Missing or invalid readings
are `NOT_ASSESSABLE` and are also not sent as a safe/low result.

Slack delivery expects an incoming-webhook URL:

```text
ATMOSYNC_ALERT_SLACK_WEBHOOK=https://hooks.slack.com/services/...
```

SMTP delivery requires host, sender, and at least one comma-separated recipient:

```text
ATMOSYNC_ALERT_SMTP_HOST=smtp.example.com
ATMOSYNC_ALERT_SMTP_PORT=587
ATMOSYNC_ALERT_SMTP_USERNAME=
ATMOSYNC_ALERT_SMTP_PASSWORD=
ATMOSYNC_ALERT_SMTP_FROM=atmosync@example.com
ATMOSYNC_ALERT_SMTP_TO=operations@example.com,quality@example.com
ATMOSYNC_ALERT_SMTP_USE_TLS=true
```

`ATMOSYNC_ALERT_SMTP_TO` is the documented recipient setting.
`ATMOSYNC_ALERT_EMAIL_TO` remains supported as a backwards-compatible alias
when the documented setting is unset. If neither Slack nor a complete SMTP
transport is configured, or a configured delivery fails, the consumer raises
an error and does not commit that Kafka offset. The CLI exits nonzero; after a
restart or reassignment Kafka can redeliver the event. Alerts are at-least-once
and duplicate delivery is possible if a transport accepted a message but the
process failed before its offset commit. Alert transport failures are not
routed to the processor's DLQ; recovery depends on restarting/reassigning the
consumer and fixing the transport.

## Operational boundaries

- Superset is reporting the dbt warehouse view, not Kafka state directly.
- Dashboard refresh cadence depends on when dbt marts are rebuilt.
- There is no route plan or route-risk source in the current data contract.
- Commodity prices are synthetic mock values.
- Alerts are rule-based monitoring notifications, not approved spoilage,
  sale-eligibility, or reroute decisions.
- Webhook/email delivery is not transactional with Kafka offset commits.
- A transport outage can block alert processing; a durable outbox or dedicated
  alert retry/DLQ design is needed for independent recovery.
