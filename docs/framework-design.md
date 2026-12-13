# Framework design

Why the project is built the way it is. The README says what it does and how to run it.

## 1. Goals

1. Show how to test an event-driven service at the integration level: against its real database and message broker,
   through the interfaces its clients use (GraphQL over HTTP, Kafka topics).
2. Make the tests reliable: no shared environment, no sleeps, no order dependence, the same result locally and in CI.
3. Cover the cases where event-driven services really break: duplicates, broken messages, events that arrive too
   early, ordering, and what happens after a failure.

## 2. The parts

| Part | Role | Tools |
|---|---|---|
| `order/` | the order model, the GraphQL API, input validation and error mapping | Spring for GraphQL, Bean Validation, Spring Data JDBC |
| `events/` | `OrderPlaced` out through a transactional outbox, `PaymentCompleted` in with deduplication and a dead-letter topic | Spring Kafka, Jackson 3 |
| `db/migration` | the orders, processed-event and outbox schemas, including check constraints | Flyway, PostgreSQL 18 |
| `TestcontainersConfiguration` | PostgreSQL and Kafka in Docker, wired with `@ServiceConnection` | Testcontainers 2 |
| tests | API, events, migrations, retry rules, network fault injection | JUnit 5, `HttpGraphQlTester`, AssertJ, Awaitility, Toxiproxy |

## 3. The service is small on purpose

It has exactly the features that make testing interesting: a schema with validation, a database with constraints,
one event out through a transactional outbox and one event in (with idempotency, retries and a dead-letter topic).
Everything else (authentication, more entities, a real payment service) would add code without adding test ideas.

## 4. Test environment

- **One context, containers once.** Every test class uses the same `@IntegrationTest` annotation, so Spring caches one
  application context and Testcontainers starts each container once per run. The first test class pays about 13
  seconds; the rest reuse it.
- **`@ServiceConnection`** passes container addresses to Spring Boot: no URLs or ports in any configuration file.
- **Pinned images** (`postgres:18-alpine`, `apache/kafka-native:4.1.1`): `latest` would let a new release change
  results without a change here. The native Kafka image starts in about a second.
- **Data isolation without cleanup:** each test creates its own customer (`customer-<uuid>`) and its own orders, so
  tests never see each other's data, in any order, and could run in parallel. No truncate between tests.
- **`TestOrderServiceApplication`** runs the service with the same containers for manual exploration (GraphiQL).

## 5. Network fault injection

`DatabaseResilienceTest` adds a Toxiproxy container for one isolated test. It routes a JDBC client to the real
PostgreSQL container, adds 300 ms of response latency, cuts the proxied path to trigger the driver's two-second socket
timeout, restores the route, and verifies a fresh query succeeds. The test exercises network failure and recovery
without changing the application connection or interrupting other integration tests.

## 6. Asynchronous assertions

- **Awaitility** polls until a condition holds and fails after a timeout (15 to 20 seconds, generous because it is
  only reached on failure). A passing check returns as soon as the state appears.
- **`KafkaProbe`** reads a topic like a downstream consumer would: assigned to every partition, positioned at the end
  when opened (so it sees only records produced by the test), and outside any consumer group (it never takes
  messages from the service).
- **Proving absence** needs a bound: send a later message that is processed after the one under test (same key, same
  partition), wait for it, then assert the earlier one had no effect. Across partitions (`tc303_anInvalidOrderPublishesNothing`)
  this is a strong indication rather than a strict guarantee, and the test says so.

## 7. Event handling decisions

- **Transactional outbox:** `OrderPlaced` is inserted in the same PostgreSQL transaction as its order. The relay
  publishes only committed rows and marks them after Kafka acknowledges. A crash after broker acknowledgement but
  before that mark can produce a duplicate; the persisted event id is stable for consumer deduplication.
  `OutboxCrashRecoveryTest` runs exactly that crash: one service instance sends the event and dies before the mark,
  a second instance started afterwards takes the event over when the claim lease expires, sends it again with the
  same id and marks it published. It uses its own containers, so the shared test context's relay cannot interfere.
- **Outbox failures:** a send that fails because Kafka is down is retried at the next poll and the event keeps its
  place. A send Kafka refuses for good (too large, invalid topic) parks the event with its error, so it no longer holds
  back other orders; its own order's later events still wait. Parking only a fixed list of record errors matters as
  much as parking at all: parking every failure would move the whole queue aside during an outage.
  `OutboxFailureTest` covers both with its own containers ([outbox-failures.md](outbox-failures.md)).
- **Keys:** events are keyed by order id, so all events of one order land in one partition and keep their order.
- **Idempotency:** the event id goes into `processed_events` in the same transaction as the order change. A duplicate
  is skipped; if processing fails, the mark rolls back with it, so a retry or a later replay still works.
- **Retries:** an unknown order is retried twice (500 ms apart), because the event may have overtaken the order's
  commit. Broken JSON and incomplete events are not retried: retrying cannot fix them.
- **Missing events:** an order waiting over 15 minutes is overdue, and every hour reconciliation compares the events Kafka
  calls finished with `processed_events` and the dead-letter topic. Lag cannot show a skipped event; the comparison can.
- **The check must not cause the loss:** it reads with auto-commit off, because it uses the service's consumer group.
- **Schemas:** each event has a versioned JSON Schema, and the service checks incoming events against it, because the
  JSON library alone turns the number 0 into `SUCCEEDED`. See [event-schemas.md](event-schemas.md).
- **Dead-letter topic:** after the retries the record goes to `payments.completed.DLT` with headers naming the
  exception and its cause, and the partition moves on: one poison message cannot block the others.
- **A dead letter is larger than its event:** Spring Kafka adds headers about the failure. So the topic and the producer
  allow 2 MiB, and error messages quote at most 500 characters. Before, one invalid event of 400 KB blocked its partition.
- **Replay tool:** part of the jar, so it checks events with the service's own schema, and not an HTTP endpoint, which
  would need a login. See [dead-letter-replay.md](dead-letter-replay.md).
- **Explicit names:** the dead-letter topic is named in code. The default changed between Spring Kafka versions
  (`.DLT` before 4.0, `-dlt` since), which the tests caught.
- **State rules:** a payment result only changes a `PLACED` order. For a decided order, a result that agrees is ignored,
  an older failure (by `version`) is stale, and one that contradicts the order or may be a second charge is recorded for a
  person and raises an alert. A success is never stale, because the money was taken:
  ignoring a successful payment for a cancelled order would hide that the customer was charged.
- **Version, not arrival order:** Kafka orders one partition only, and a replayed dead letter arrives late. Events
  without a version are still accepted, so the payment service can add it later.
- **Row lock:** the listener reads the order with `SELECT ... FOR UPDATE`, so two handlers cannot both decide on the
  same old status.

## 8. GraphQL testing

- `HttpGraphQlTester` sends real HTTP requests to the running app (random port), so routing, JSON and error mapping
  are part of the test.
- Errors are checked by classification and message: invalid input is `BAD_REQUEST` with the broken rules listed, and
  the database is checked afterwards to prove nothing was stored.
- Schema-level rejections (missing required argument, unknown field) are tested too: they happen before any code
  runs and protect every resolver.
- A failing non-null field nulls its parent (`data: null`); the test asserts this GraphQL rule explicitly.

## 9. Proving the tests

Mutation checks, run by hand:

| Mutation | Result |
|---|---|
| Remove the duplicate check in `PaymentListener` | caught by `tc306_aRedeliveredEventIsAppliedOnlyOnce` |
| Retry broken JSON and invalid events (remove `addNotRetryableExceptions`) | **not caught** by the container tests (the event still reaches the dead-letter topic, a second later); `KafkaConfigTest` was added and now catches it |
| Read the order without the row lock | caught by `tc317_aConcurrentDecisionIsNotOverwritten` |
| Treat stale events as conflicts | caught by `tc314`, `tc315` and `PaymentDecisionTest` |
| Change the double-payment rule in four ways | three caught by `PaymentDecisionTest`; the fourth showed a missing case, now added |
| Do not enforce the payment schema | caught by `tc326` and `EventSchemasTest` |
| Make a new payment field required, drop a payment result, or stop sending an order field | each caught by `EventSchemasTest` |
| Leave auto-commit on in the reconciliation | **not caught** at first: the test's partition had no committed offset, so the check never read it; `tc322` now creates that case and catches it |
| Quote the whole event in the error message, or leave the dead-letter topic or the producer at Kafka's size limit | each caught by `tc334`; the producer limit only after the test event was made as large as Kafka allows |
| Leave the dead-letter retention at the default, or do not apply it to an existing topic | caught by `tc333` |
| Replay without the key, or replay an event that would fail again | caught by `tc328` and `tc329` |
| Start the failure counters without a value | caught by `KafkaConfigTest` |
| Ignore the dead-letter topic in the reconciliation | caught by `tc321` |
| Treat waiting events as finished | caught by `tc322` |
| Count a failed reconciliation as a success | caught by `PaymentReconciliationTest` |
| Count a conflict but do not record it | caught by `tc313`, `tc316` and `tc317` |

## 10. CI

GitHub's Ubuntu runner has Docker, so `mvnw verify` runs unchanged. A small shell step turns the Surefire XML into a
table in the job summary; the reports are uploaded when a test fails.

## 11. What a real setup adds

- Consumer-driven contract tests for events (Pact messages), or a schema registry once several teams share many events.
- Published rows are removed in bounded batches after 30 days by default; set `ORDERS_OUTBOX_RETENTION_DAYS` to match
  the audit policy. The claim lease supports multiple relay instances in this sample.
- A 30-second claim lease recovers work from a crashed relay; stable event ids still let consumers handle a duplicate
  if Kafka acknowledges a publish but the database mark does not commit.
- Consumer-group lag and dead-letter alerts are in this sample (`ConsumerLagMetrics`, the Prometheus rules, and
  [dead-letter-replay.md](dead-letter-replay.md)); a real setup routes the alerts to on-call through Alertmanager.
- Consumer throughput and rebalancing are covered by `PaymentConsumerPerformanceTest` with deliberately low floors; a
  real setup measures against production-like volumes and hardware, and tunes listener concurrency and batch size.
