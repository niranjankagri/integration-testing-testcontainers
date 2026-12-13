# Integration testing with Testcontainers: GraphQL, PostgreSQL and Kafka

[![CI](https://github.com/niranjankagri/integration-testing-testcontainers/actions/workflows/ci.yml/badge.svg)](https://github.com/niranjankagri/integration-testing-testcontainers/actions/workflows/ci.yml)

How I test an event-driven service against its **real** dependencies: every test run starts PostgreSQL and Kafka in
Docker with **Testcontainers**, and the tests talk to the service the way its clients do, over **GraphQL** and
**Kafka**. Java 21, Spring Boot 4.1, JUnit 5, Awaitility.

The service is the system under test and deliberately small (a few hundred lines): an order service with a GraphQL
API, a PostgreSQL table, an `OrderPlaced` event it publishes and a `PaymentCompleted` event it consumes. The point of
the repository is the tests.

**Why the app is in this repository:** the tests run against their own copy, started fresh for every run, with its
own database and broker. No shared test environment means no outages, no test data shared between runs, and no change
somewhere else that breaks these tests; one clone and `mvnw verify` run everything.

## What is tested

| Test class | What it proves | How |
|---|---|---|
| `DatabaseMigrationTest` (7) | Flyway migrations run on the real PostgreSQL 18; the database itself rejects bad data, including contradictory parked outbox rows; outbox claims recover and retention preserves pending rows | `flyway_schema_history`, check constraints, unique event ids |
| `OrderGraphQlApiTest` (6) | queries, the mutation, validation errors, schema rejections, data isolation | `HttpGraphQlTester` over real HTTP |
| `OrderPlacedEventTest` (3) | the order and outbox row commit together; the relay publishes `OrderPlaced` keyed by order id | real PostgreSQL transaction and a probe consumer on Kafka |
| `PaymentEventsTest` (7) | payment results update orders; duplicates are applied once; dead-lettered events can be replayed after missing orders appear | events sent with `KafkaTemplate`, Awaitility instead of sleeps |
| `PaymentOrderingTest` (11) | payment events in the wrong order: an old one changes nothing, one that contradicts the order or may be a double charge is recorded for a person, and two handlers cannot overwrite each other | raw JSON events; a replayed dead letter; an open transaction that holds the order row |
| `MissingPaymentEventsTest` (4) | overdue payments; a payment event Kafka calls done but nobody processed is found and replayed; no false alarms; the check itself loses nothing | a real consumer-group offset reset |
| `EventContractTest` (8) | the running service keeps to the event schemas: what it publishes, unknown fields, a new payment result, wrongly typed payments | raw JSON on real Kafka |
| `DeadLetterTest` (7) | the dead-letter topic itself: nothing is lost while it cannot be written, empty and very large events, retention | a topic made to refuse records |
| `DeadLetterReplayTest` (8) | the replay tool: what it lists, sends and refuses; a replay done twice pays once | real dead letters |
| `EventSchemasTest` (24) | old and new schema versions work together; which payment events are read and which refused | unit test, no containers |
| `SchemaCompatibilityTest` (17) | the compatibility check itself finds each kind of breaking change | unit test, no containers |
| `PaymentReconciliationTest` (1) | a failing check does not look like a check that found nothing | unit test, no containers |
| `PaymentDecisionTest` (20) | every combination of order state and payment event | parameterized unit test, no containers |
| `KafkaConfigTest` (4) | which failures are retried and which go straight to the dead-letter topic; the failure counters start at 0 | unit test, no containers |
| `ObservabilityEndpointTest` (3) | health and Prometheus endpoints work; configuration details are not exposed | real HTTP requests to the random application port |
| `ConsumerLagTest` (1) | the consumer-lag gauge counts uncommitted payment events while the listener is stopped, and returns to zero after the backlog is processed | the listener container paused and resumed; three payments sent while paused |
| `OutboxCrashRecoveryTest` (1) | a relay that dies after Kafka acknowledged an event, before the database mark: a restarted instance sends the event again with the same id once the claim lease expires, and marks it published | two service instances one after the other on their own PostgreSQL and Kafka; the crash is an `Error` thrown from `markPublished` |
| `OutboxFailureTest` (3) | an event Kafka refuses for good is parked and no longer holds back other orders; it still holds back its own order's later events until an operator requeues it; orders placed while Kafka is down are kept and their events go out in order afterwards | its own PostgreSQL and Kafka; a 2.5 MB outbox row; Kafka paused with `docker pause` |
| `OrderOutboxRelayTest` (3) | which send failures park an event and which are retried | unit test, no containers |
| `DatabaseResilienceTest` (1) | database calls see injected latency, fail during a network cut, and recover after the proxy is restored | PostgreSQL through Testcontainers Toxiproxy |

**139 tests** cover database migrations, the GraphQL API, Kafka event processing, schemas, ordering, reconciliation, dead letters and replay, crash recovery and failure handling of the outbox, database network resilience, and the operational endpoints.

The service also exposes **health and Prometheus metrics** through Spring Boot Actuator, with only the health and
scrape endpoints available over HTTP.

Every test except the unit tests starts with its case ID (`tc306_aRedeliveredEventIsAppliedOnlyOnce`); the 59 cases are written out for a manual run against the running service, with GraphQL queries, Kafka messages and SQL, in [docs/manual-test-cases.md](docs/manual-test-cases.md): API TC-201 to TC-206, events TC-301 to TC-340, database TC-401 to TC-407, operations and performance TC-501 to TC-505, network resilience TC-601.

## Local Prometheus, Grafana, and Tempo

The checked-in observability stack scrapes the running service every 15 seconds, stores traces in Tempo, and
provisions a Grafana dashboard for payment and outbox outcomes, delivery and recovery failures, dead-letter activity,
published outbox cleanup, parked outbox events, payment consumer lag, open payment conflicts, missing payment events, and HTTP request rate. Spring Boot records HTTP spans and propagates trace context through observed Kafka producer and
consumer operations. Prometheus, Grafana, and Tempo ports bind to localhost only. The container images are pinned in
`compose.observability.yml`.

Start the stack from the repository root, then start the service. Set the sampling probability to `1.0` for a local
demo so every request is searchable; the service default is `0.1`:

```
docker compose -f compose.observability.yml up -d
set TRACE_SAMPLING_PROBABILITY=1.0
mvnw.cmd spring-boot:test-run
```

Open [Grafana](http://localhost:3000) and sign in with the local default credentials `admin` / `admin`; Grafana
prompts you to set a new password. The **Order Service / Order Service Overview** dashboard is provisioned
automatically. To inspect traces, open **Explore**, select **Tempo**, and search for the `orderservice` service.
Prometheus is available at [localhost:9090](http://localhost:9090); check **Status / Targets** and confirm
`order-service` is `UP` if the dashboard has no data.

Prometheus also evaluates the rules in `observability/prometheus/rules/order-service.yml`. Check
[Alerts](http://localhost:9090/alerts) for service availability, dead-lettered payments, recovery publish failures,
open payment conflicts, overdue and lost payments, an outbox event waiting longer than one minute, a parked outbox event, and a payment consumer more than 100 events behind for five minutes;
[Rules](http://localhost:9090/rules) shows their evaluation state. The rules have unit tests in
`observability/prometheus/tests`, which CI runs with `promtool` (each alert fires when it should and stays quiet
otherwise). Alert notifications are not configured in this local stack. Stop the stack with:

```
docker compose -f compose.observability.yml down
```

The Prometheus and Grafana data volumes survive `down`; remove them with `docker compose -f compose.observability.yml
down -v` when you want to reset local data. This stack is for local development and does
not add the observability ports to the application itself. Override `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` if Tempo
is hosted somewhere other than `http://localhost:4318/v1/traces`.
Only traces go out over OTLP: metrics reach Prometheus by scraping, so the OTLP metrics push that the OpenTelemetry
starter enables by default is switched off (`management.otlp.metrics.export.enabled=false`). The tests switch off
trace export too, because no collector runs in CI.

## Why real containers instead of mocks or an in-memory database

- **H2 is not PostgreSQL.** Syntax, types, constraints and `ON CONFLICT` differ; a migration that passes on H2 can
  fail in production. Here the tests run on PostgreSQL 18, the version the service targets, pinned.
- **An embedded or mocked broker hides the hard parts:** partitions, keys, ordering, redelivery, offsets, dead-letter
  topics. Those are where event-driven services break.
- **A shared test environment is the classic source of flaky tests:** data left by other runs, outages, version drift.
  A container per run starts empty, at a pinned version.

## Injecting database network failures

`DatabaseResilienceTest` sends SQL through a Toxiproxy TCP proxy to the same PostgreSQL container used by the
integration suite. It first proves a healthy query, adds 300 ms of downstream latency, disables the proxy and expects a
bounded JDBC timeout, then restores the path and proves a fresh query succeeds. The proxy is isolated to this test; the
application's normal database connection and other tests are unaffected.

## Testing asynchronous behaviour without sleeps

Events are processed in the background, so a test cannot assert right after sending. Each check **polls until the
expected state appears** (Awaitility) and fails after a timeout, so it is as fast as the system allows and never
depends on a guessed sleep.

Proving that something does **not** happen needs a bound too. The tests send a later event that must be processed
after the one under test (same key, same partition) and wait for that: once it is done, the earlier one has been
handled. See `tc306_aRedeliveredEventIsAppliedOnlyOnce`.

## Event handling the tests pin down

| Situation | Expected behaviour | Test |
|---|---|---|
| The same event delivered twice (Kafka delivers at least once) | applied once, by event id, even if the copy differs | `tc306_aRedeliveredEventIsAppliedOnlyOnce` |
| Broken JSON | straight to `payments.completed.DLT`, no retries; later events for the same order still processed | `tc307_brokenJsonGoesToTheDeadLetterTopicAndDoesNotBlockLaterEvents` |
| Required field missing | straight to the dead-letter topic | `tc308_anEventWithoutRequiredFieldsGoesToTheDeadLetterTopic` |
| Unknown order (maybe not committed yet) | retried, then dead-lettered; nothing marked as processed, so a replay can still work | `tc309_anEventForAnUnknownOrderIsRetriedThenDeadLettered` |
| A successful payment for a cancelled order | the order stays cancelled; the conflict is recorded and raises an alert, because the customer was charged | `tc313_aSuccessfulPaymentForACancelledOrderIsFlagged` |
| An older failure arrives after a newer event (a replayed dead letter) | recognised by its `version` and left out | `tc314_anOlderFailureArrivingAfterASuccessIsStale`, `tc315_aReplayedDeadLetterCannotUndoANewerPayment` |
| A second successful payment for a paid order | flagged as a possible double charge, unless it has the same version, so it is the same payment reported again | `tc335_aSecondSuccessfulPaymentIsFlagged`, `tc336_theSamePaymentReportedAgainIsIgnored` |
| An older success arrives after a newer failure | flagged: however late the event, the customer was charged | `tc337_anOlderSuccessForACancelledOrderIsFlagged` |
| Contradicting events without a version | flagged, because which one is newer is unknown | `tc316_contradictingEventsWithoutAVersionAreFlagged` |
| A payment result the service does not know yet | dead-lettered, no guess; not recorded, so it can be replayed after an upgrade | `tc325_aNewPaymentResultIsDeadLetteredAndNotRecorded` |
| A wrongly typed payment | refused, although the JSON library would convert it | `tc326_aWronglyTypedPaymentPaysNothing` |
| A payment event skipped by an offset reset | found by comparing Kafka with the database, although the lag is zero; a replay repairs it | `tc320_anEventSkippedByAnOffsetResetIsFoundAndCanBeReplayed` |
| The dead-letter topic cannot be written | the event and those behind it wait, and an alert fires; nothing is lost | `tc331_anEventIsNotLostWhileTheDeadLetterTopicRefusesIt` |
| A very large invalid event | dead-lettered; its partition moves on | `tc334_aLargeInvalidEventDoesNotBlockItsPartition` |
| Order placed | order and `OrderPlaced` outbox row commit together; the relay publishes it keyed by order id | `tc301_placingAnOrderPublishesOrderPlacedKeyedByTheOrderId`, `tc302_rollingBackAnOrderAlsoRollsBackItsOutboxEvent` |
| An outbox event Kafka will never accept (too large, invalid topic) | parked with its error and an alert; other orders' events go on; its own order's later events wait until it is fixed and requeued | `tc338_anEventKafkaCanNeverAcceptIsParkedAndDoesNotHoldBackOtherOrders`, `tc339_aParkedEventHoldsBackOnlyItsOwnOrderUntilAnOperatorRequeuesIt` |
| Kafka down while orders are placed | orders are accepted; their events wait, are retried (never parked) and go out in order once Kafka is back | `tc340_ordersPlacedWhileKafkaIsDownAreKeptAndTheirEventsGoOutInOrderAfterwards` |

## What the tests found

- **The dead-letter topic name changed under me.** Spring Kafka 4 names it `<topic>-dlt`; earlier versions used
  `<topic>.DLT`. With the default, failed events went to a topic nobody watched, and three tests timed out. The
  service now names the topic explicitly instead of relying on a framework default.
- **A gap in my own tests.** As a mutation check I removed the "do not retry broken JSON" rule: every container test
  still passed, because the event still ends up in the dead-letter topic, just a second later. `KafkaConfigTest` now
  checks the retry rules directly. A second mutation (removing the duplicate check) was caught by
  `tc306_aRedeliveredEventIsAppliedOnlyOnce`.
- **A lost payment.** When `FAILED` arrived first and `SUCCEEDED` second, the order was cancelled and the successful
  payment ignored with a log line: a customer charged for nothing, and nobody told. Payment events now carry a version,
  and a contradiction is recorded and raises an alert ([docs/payment-conflicts.md](docs/payment-conflicts.md)).
- **A double charge nobody saw.** A second successful payment for a paid order was ignored with a log line. Now only a
  payment with the same version is; any other is recorded and raises an alert (`tc335`).
- **One message that stopped all others.** An invalid event of 400 KB blocked its partition for good. The error message
  quoted the event and was copied into the dead letter's headers; the dead letter became too large for its topic, so the
  service tried again forever, and every later payment waited (`tc334`).
- **One outbox event that stopped every order's events.** The relay released a failed event and stopped, and the
  next poll took the same oldest event again. An event Kafka can never accept (2.5 MB, over `max.request.size`) was
  retried twice a second, forever, and no later order's event left the outbox (`tc338`). Such an event is now parked
  with its error and raises an alert ([docs/outbox-failures.md](docs/outbox-failures.md)).
- **Two alerts that missed the first failure.** `increase()` compares samples, so it cannot see a failure counted before
  Prometheus first reads a new instance. The alert tests had always started the counter at 0, which hid it.
- **A number that paid an order.** `"result": 0` was read as `SUCCEEDED`, because the JSON library turns a number into
  the enum value at that position; `"orderId": 12.7` paid order 12. Incoming payments are now checked against a JSON
  Schema first ([docs/event-schemas.md](docs/event-schemas.md)).
- **A check that could cause the loss it looks for.** The reconciliation reads with the service's consumer group. With
  Kafka's default auto-commit, it moved the group's offset and the service skipped a waiting payment. My first test for
  that passed anyway; a mutation check showed it, and `tc322` now catches it.
- **A race on the order row.** Two events for one order on different partitions could both read `PLACED`, and the later
  write won. `tc317_aConcurrentDecisionIsNotOverwritten` holds the row in an open transaction to prove the lock.
- **GraphQL null propagation.** `placeOrder` returns `Order!`; when it fails, the whole `data` becomes null, not just
  the field. The test asserts exactly that.

## GraphQL testing notes

- GraphQL answers HTTP 200 even when a request fails, so every test checks the `errors` array, never only the
  status.
- Invalid input returns a `BAD_REQUEST` error that names each broken rule; nothing is stored (checked in the
  database).
- Missing required arguments and unknown fields are rejected by the schema before any code runs.

## Health and Prometheus metrics

The service exposes `/actuator/health` for a basic availability check and `/actuator/prometheus` for scraping. The
Prometheus registry exports standard JVM and HTTP server measurements, plus the bounded
`orders.payment.events` counter with outcomes `paid`, `cancelled`, `duplicate`, `ignored`, `stale`, `conflict`,
`delivery_failed`, `dead_lettered` and `recovery_failed`. The gauge `orders.payment.conflicts.open` counts the conflicts
nobody has resolved yet, `orders.payment.overdue` the orders waiting too long for a payment, and
`orders.payment.events.missing` the lost payment events ([docs/missing-payment-events.md](docs/missing-payment-events.md)). Outbox metrics report pending event count, oldest pending event age, successful
publishes, failed relay attempts, parked events ([docs/outbox-failures.md](docs/outbox-failures.md)), and rows removed by retention. They never tag a metric with a customer, order id or
event id, so traffic cannot create unbounded time series. Integration tests also prove a dead-lettered payment can be
replayed after its order becomes available; [docs/dead-letter-replay.md](docs/dead-letter-replay.md) is the procedure
to inspect and replay dead-lettered events with a tool in the service's jar.

`orders.payment.consumer.lag` is the payment consumer group's lag: log-end offsets of `payments.completed` minus the
group's committed offsets, read from the broker at each scrape. Kafka's own client metric
(`kafka_consumer_fetch_manager_records_lag_max`) is also exported, but it is measured while the consumer fetches, so a
stuck or paused listener stops reporting it; the broker-side gauge keeps rising.

Only `health` and `prometheus` are exposed over HTTP; endpoints such as `/actuator/env` remain unavailable. The
integration tests check both scrape format and the endpoint allowlist. With the service running locally:

```
curl http://localhost:8080/actuator/health
curl http://localhost:8080/actuator/prometheus
```

## Running it (Windows cmd)

Needs Java 21 or later and Docker Desktop.

```
cd /d D:\Data\Work\portfolio-projects\integration-testing-testcontainers
mvnw.cmd verify                       all 139 tests (pulls postgres:18-alpine, apache/kafka-native:4.1.1 and Toxiproxy)
mvnw.cmd test -Dtest=PaymentEventsTest
mvnw.cmd verify -Pperformance         only the consumer throughput and rebalancing tests (a few minutes)
mvnw.cmd spring-boot:test-run         the service with the same containers; GraphiQL at http://localhost:8080/graphiql
```

## Project structure

```
src/main/java/com/niranjankagri/orders/
  order/      Order, OrderRepository, OrderService, OrderGraphQlController, PlaceOrderInput, GraphQlErrors
  events/     Topics, OrderPlaced, PaymentCompleted, OutboxEventStore, OrderOutboxRelay, PaymentListener,
              PaymentDecision, PaymentConflicts, OverduePayments, PaymentReconciliation,
              PaymentEventReader, KafkaConfig, ConsumerLagMetrics, DeadLetterTool
src/main/resources/
  graphql/schema.graphqls    schemas/ (JSON Schema per event and version)    db/migration/V1__create_orders.sql    application.properties
observability/
  prometheus/prometheus.yml   prometheus/rules/   prometheus/tests/ (alert rule tests)   tempo/tempo.yml
  grafana/provisioning/       grafana/dashboards/
compose.observability.yml
src/test/java/com/niranjankagri/orders/
  TestcontainersConfiguration   pinned PostgreSQL and Kafka containers (@ServiceConnection)
  IntegrationTest               one annotation, one cached context, containers started once
  KafkaProbe                    reads a topic from "now" on, outside any consumer group
  *Test                         the tests listed above
  TestOrderServiceApplication   runs the service locally with the containers
```

## Consumer performance

`PaymentConsumerPerformanceTest` (JUnit tag `performance`, left out of the normal build) sends 6,000 payments for
existing orders twice, on its own PostgreSQL and Kafka:

- **One instance** works through the backlog; the build fails below 50 events per second.
- **An instance joins and leaves** while 6,000 more payments arrive as a steady stream (300 per second): two
  consumer-group rebalances in the middle of the stream, checked to happen before the last event is sent. Every event
  must be applied exactly once (all orders `PAID`, one `processed_events` row each), and progress may stop for at most
  30 seconds. A steady stream, because against a ready backlog a fast CI runner finished before the second instance
  had started.

The thresholds are floors that catch a large regression, not benchmarks. First results:

| Phase | Windows laptop, Docker Desktop | GitHub runner (ubuntu-latest) |
|---|---:|---:|
| one instance, 6,000-event backlog | 193 events/s, longest pause 0.2 s | 826 events/s, longest pause 0.1 s |
| instance joins and leaves, stream of 300/s | all 6,000 applied once, longest pause 0.3 s | all 6,000 applied once, longest pause 0.3 s |

Docker Desktop runs the containers in a VM, so every database round trip costs more on the laptop.

One listener thread handles all three partitions and each event is its own database transaction, which sets the pace.
`spring.kafka.listener.concurrency=3` (one thread per partition) was measured on 30 Oct 2026 and left out: 873 instead
of 855 events/s on the same runner, because the database work, not the listener thread, is the limit; and with three
threads one instance owns all three partitions, so a second instance gets none (the rebalance test failed). Capacity
grows by adding instances, up to one per partition.

CI runs these tests weekly and by hand and puts the report in the job summary (run of 30 Oct 2026 on `main`):

![Payment consumer performance: one instance 855 events/s, instance joins and leaves 294 events/s at a 300/s stream, longest pause 0.3 s, each event recorded once](docs/images/performance-report.png)

## CI

[`.github/workflows/ci.yml`](.github/workflows/ci.yml): `mvnw verify` on GitHub's Ubuntu runner, which has Docker,
so the containers start exactly as locally. A table of test classes, counts and times goes into the job summary. The JUnit XML is kept as the
**junit-integration** artifact, which [Automation Coverage & Quality Intelligence](https://github.com/niranjankagri/automation-coverage-quality-intelligence) collects.
A second job checks the Prometheus configuration and runs the alert rule tests with `promtool` from the same image the
local stack uses.

CI also runs every Friday at 23:15 UTC without a code change, so a broken dependency or a change outside the repository shows up within a week. Dependabot proposes dependency and GitHub Actions updates once a month (minor and patch updates grouped, major versions as separate pull requests).

`main` is protected by a ruleset: every change goes through a pull request, and this CI job must pass before it is merged.

## Limits

- `OrderPlaced` uses an at-least-once transactional outbox. A crash after Kafka accepts a message but before the
  database marks it published can cause a duplicate; the stable event id lets consumers deduplicate it. PostgreSQL
  claim leases let multiple relay instances work concurrently, and only the oldest unpublished event per order can
  be claimed so retries do not let later events overtake it. A crashed worker's claim becomes available after 30 seconds
  (`ORDERS_OUTBOX_CLAIM_LEASE_SECONDS`); `OutboxCrashRecoveryTest` proves the takeover and the duplicate with a real
  restart.
- An outbox event Kafka refuses for good is parked, not dropped: its order's later events wait until a person fixes
  and requeues it (by SQL or `OutboxEventStore.requeueParked`; there is no admin endpoint). Which errors count as
  "for good" is a fixed list in `OrderOutboxRelay`; anything else is retried indefinitely and shows up as
  `OrderOutboxStalled`.
- Published outbox rows are removed in batches after 30 days by default. Set `ORDERS_OUTBOX_RETENTION_DAYS` to match
  the service's audit policy; archive events elsewhere if they must be retained longer. Pending rows are never removed.
- One service. The event schemas are checked here, but nothing proves that the payment service keeps to them. My
  [pact-contract-testing](https://github.com/niranjankagri/pact-contract-testing) repository shows consumer-driven
  contracts for an HTTP API, not for events.

See [docs/framework-design.md](docs/framework-design.md) and [docs/interview-questions.md](docs/interview-questions.md).

## License

[MIT](LICENSE)
