# Manual test cases

The integration test cases this project automates on the order service, written as a tester would
run them by hand against a running service with its real PostgreSQL and Kafka. Every case has an ID;
the JUnit method that covers it starts with the same ID (`tc306_aRedeliveredEventIsAppliedOnlyOnce`),
so a failure in the report leads straight to the case below, and one case runs with
`mvnw test -Dtest=PaymentEventsTest#tc306*`.

| ID range | Area | Automated in |
|---|---|---|
| TC-201 to TC-206 | GraphQL API | `OrderGraphQlApiTest` |
| TC-301 to TC-340 | Events: OrderPlaced (outbox), payment events, crash recovery, consumer lag, payment ordering, missing events, schemas, dead letters and replay, outbox failures | `OrderPlacedEventTest`, `PaymentEventsTest`, `OutboxCrashRecoveryTest`, `OutboxFailureTest`, `ConsumerLagTest`, `PaymentOrderingTest`, `MissingPaymentEventsTest`, `EventContractTest`, `DeadLetterReplayTest`, `DeadLetterTest` |
| TC-401 to TC-407 | Database: migrations, constraints, outbox store | `DatabaseMigrationTest` |
| TC-501 to TC-505 | Operations: health, metrics, consumer performance | `ObservabilityEndpointTest`, `PaymentConsumerPerformanceTest` (tag `performance`) |
| TC-601 | Database network resilience: latency, connection loss and recovery | `DatabaseResilienceTest` |

Not listed: the unit tests `KafkaConfigTest` (which failures are retried), `OrderOutboxRelayTest` (which send failures park an outbox event), `PaymentDecisionTest` (payment rules),
`PaymentReconciliationTest` (a failing reconciliation), `EventSchemasTest` and `SchemaCompatibilityTest` (event schemas).

## Setup

- Docker running. Start the service with its containers: `mvnw.cmd spring-boot:test-run` (PostgreSQL 18
  and Kafka via Testcontainers; the log shows their ports). GraphQL at `/graphql` (GraphiQL in the
  browser), Actuator at `/actuator/health` and `/actuator/prometheus`.
- Kafka tools: `kafka-console-producer` / `kafka-console-consumer` in the Kafka container
  (`docker exec`), topics `orders.placed`, `payments.completed`, `payments.completed.DLT`.
  Payment event: `{"eventId":"<uuid>","orderId":<id>,"result":"SUCCEEDED"}` (or `FAILED`), key = order id.
  Optional `"version":<n>`: 1, 2, 3, ... per order.
- SQL: `psql` in the PostgreSQL container; tables `orders`, `outbox_events`, `processed_events`, `payment_conflicts`.
- Place an order: `mutation { placeOrder(input: {customer: "c-1", sku: "SKU-COFFEE", quantity: 2}) { id status } }`.

## Summary

| ID | Title | Type | Priority |
|---|---|---|---|
| TC-201 | A placed order is stored and read back with status PLACED | API | High |
| TC-202 | `orders(customer)` lists only that customer's orders, newest first | API / Security | High |
| TC-203 | An unknown order id gives `null`, not an error | API | Medium |
| TC-204 | Invalid input: one BAD_REQUEST naming every broken field, nothing stored | API / Negative | High |
| TC-205 | A missing required field is rejected by the schema | API / Negative | Medium |
| TC-206 | An unknown field is rejected by the schema | API / Negative | Low |
| TC-301 | Placing an order publishes OrderPlaced keyed by the order id | Events | High |
| TC-302 | A rolled-back order leaves no outbox event | Events / Consistency | High |
| TC-303 | An invalid order publishes nothing | Events / Negative | Medium |
| TC-304 | A successful payment marks the order PAID | Events | High |
| TC-305 | A failed payment cancels the order | Events | High |
| TC-306 | A redelivered event is applied only once | Events / Idempotency | High |
| TC-307 | Broken JSON goes to the dead-letter topic and does not block later events | Events / Negative | High |
| TC-308 | An event without required fields goes to the dead-letter topic | Events / Negative | Medium |
| TC-309 | An event for an unknown order is retried, then dead-lettered | Events / Negative | Medium |
| TC-310 | A dead-lettered payment can be replayed once its order exists | Events / Operations | Medium |
| TC-311 | After a relay crash, a restarted instance republishes the event | Events / Resilience | High |
| TC-312 | The consumer-lag gauge counts waiting payments and returns to 0 | Events / Monitoring | Medium |
| TC-313 | A successful payment for a cancelled order is flagged | Events / Ordering | High |
| TC-314 | An older failure arriving after a success is stale | Events / Ordering | High |
| TC-315 | A replayed dead letter cannot undo a newer payment | Events / Ordering | High |
| TC-316 | Contradicting events without a version are flagged | Events / Compatibility | Medium |
| TC-317 | A concurrent decision is not overwritten | Events / Concurrency | High |
| TC-318 | An invalid version goes to the dead-letter topic | Events / Negative | Medium |
| TC-319 | An order waiting too long for its payment is overdue | Events / Monitoring | High |
| TC-320 | An event skipped by an offset reset is found and can be replayed | Events / Reconciliation | High |
| TC-321 | Duplicates and dead letters are not reported as missing | Events / Reconciliation | Medium |
| TC-322 | A waiting event is not missing, and the check does not skip it | Events / Reconciliation | High |
| TC-323 | A published OrderPlaced matches its schema | Events / Contract | High |
| TC-324 | Unknown fields in a payment event are ignored | Events / Compatibility | High |
| TC-325 | A new payment result is dead-lettered and not recorded | Events / Compatibility | High |
| TC-326 | A wrongly typed payment pays nothing | Events / Negative | High |
| TC-327 | The list shows where and why an event failed | Events / Operations | High |
| TC-328 | A replayed payment pays its order once | Events / Operations | High |
| TC-329 | A replay is refused if an event would fail again | Events / Operations | High |
| TC-330 | A wrong position is refused | Events / Negative | Medium |
| TC-331 | An event is not lost while the dead-letter topic refuses it | Events / Resilience | High |
| TC-332 | An empty message is dead-lettered without a retry | Events / Negative | Medium |
| TC-333 | Dead letters are kept for 30 days | Events / Operations | Medium |
| TC-334 | A large invalid event does not block its partition | Events / Resilience | High |
| TC-335 | A second successful payment is flagged | Events / Ordering | High |
| TC-336 | The same payment reported again is ignored | Events / Ordering | Medium |
| TC-337 | An older success for a cancelled order is flagged | Events / Ordering | High |
| TC-338 | An outbox event Kafka can never accept is parked and does not hold back other orders | Events / Outbox | High |
| TC-339 | A parked event holds back only its own order until it is requeued | Events / Outbox | High |
| TC-340 | Orders placed while Kafka is down are kept and their events go out in order afterwards | Events / Outbox / Resilience | High |
| TC-401 | All database migrations are applied | Database | High |
| TC-402 | The database refuses a quantity outside 1-10 | Database | Medium |
| TC-403 | The database refuses an unknown status | Database | Medium |
| TC-404 | A processed event id can be stored only once | Database / Idempotency | High |
| TC-405 | Outbox claims are exclusive, recoverable and ordered per order | Database / Concurrency | High |
| TC-406 | Outbox retention deletes only old published rows | Database | Medium |
| TC-407 | The database refuses contradictory parked outbox rows | Database | Medium |
| TC-501 | Health endpoint reports the application status | Operations | High |
| TC-502 | Prometheus endpoint exports metrics | Operations | Medium |
| TC-503 | The environment endpoint is not exposed | Operations / Security | High |
| TC-504 | One instance processes a payment backlog above the floor | Performance | Medium |
| TC-505 | Rebalances during processing lose nothing and apply nothing twice | Performance / Resilience | High |

---

## GraphQL API (`OrderGraphQlApiTest`)

Use a new customer name per case, so other data cannot interfere.

### TC-201 A placed order is stored and read back with status PLACED

| # | Step | Expected result |
|---|---|---|
| 1 | `placeOrder(input: {customer: "<new>", sku: "SKU-COFFEE", quantity: 2}) { id }` | No errors; an id |
| 2 | `order(id: <id>) { id customer sku quantity status }` | The same customer, `SKU-COFFEE`, `2`, `PLACED` |

### TC-202 `orders(customer)` lists only that customer's orders, newest first

| # | Step | Expected result |
|---|---|---|
| 1 | Place SKU-A, then SKU-B for customer X; place SKU-C for another customer | Three ids |
| 2 | `orders(customer: "X") { id }` | Exactly [SKU-B's id, SKU-A's id] |

### TC-203 An unknown order id gives `null`, not an error

| # | Step | Expected result |
|---|---|---|
| 1 | `{ order(id: "999999999") { id } }` | No errors; `order: null` |

### TC-204 Invalid input: one BAD_REQUEST naming every broken field, nothing stored

| # | Step | Expected result |
|---|---|---|
| 1 | `placeOrder` with customer `" "`, sku `SKU-A`, quantity `11` | One error, type BAD_REQUEST, message "customer: must not be blank; quantity: must be less than or equal to 10"; `data` is null |
| 2 | `SELECT count(*) FROM orders WHERE sku='SKU-A' AND quantity=11` | `0` |

### TC-205 A missing required field is rejected by the schema

| # | Step | Expected result |
|---|---|---|
| 1 | `mutation { placeOrder(input: {customer: "x", sku: "y"}) { id } }` (no quantity) | A validation error naming `quantity`; nothing stored |

### TC-206 An unknown field is rejected by the schema

| # | Step | Expected result |
|---|---|---|
| 1 | `{ order(id: "1") { id price } }` | A validation error naming `price` |

## Events (`OrderPlacedEventTest`, `PaymentEventsTest`, `OutboxCrashRecoveryTest`, `OutboxFailureTest`, `ConsumerLagTest`, `PaymentOrderingTest`, `MissingPaymentEventsTest`, `EventContractTest`, `DeadLetterReplayTest`, `DeadLetterTest`)

### TC-301 Placing an order publishes OrderPlaced keyed by the order id

| # | Step | Expected result |
|---|---|---|
| 1 | Consume `orders.placed`; place an order (SKU-TEA, quantity 3) | A record whose key is the order id; JSON with `orderId`, `customer`, `sku` `SKU-TEA`, `quantity` `3`, a UUID `eventId` |
| 2 | `SELECT published_at FROM outbox_events WHERE event_id = '<eventId>'` | Set (within 10 s) |

### TC-302 A rolled-back order leaves no outbox event

Needs code or a debugger: place an order inside a transaction that then fails (the test forces the
rollback).

| # | Step | Expected result |
|---|---|---|
| 1 | Place an order in a transaction, then roll it back | No row in `orders` and no row in `outbox_events` for that order id |

### TC-303 An invalid order publishes nothing

| # | Step | Expected result |
|---|---|---|
| 1 | Consume `orders.placed`; place an invalid order (as TC-204), then a valid one | Only the valid order's event appears |

### TC-304 A successful payment marks the order PAID

| # | Step | Expected result |
|---|---|---|
| 1 | Place an order; send `{"eventId":"<new uuid>","orderId":<id>,"result":"SUCCEEDED"}` to `payments.completed` | The order becomes `PAID`; metric `orders.payment.events{outcome="paid"}` + 1 |

### TC-305 A failed payment cancels the order

| # | Step | Expected result |
|---|---|---|
| 1 | Same with `"result":"FAILED"` | The order becomes `CANCELLED` |

### TC-306 A redelivered event is applied only once

| # | Step | Expected result |
|---|---|---|
| 1 | Orders A and B; send event E (FAILED) for A | A `CANCELLED` |
| 2 | Send a copy with the **same** eventId E but for B, SUCCEEDED; then a new event (FAILED) for B | B ends `CANCELLED` (only the new event applied); the duplicate metric + 1; `processed_events` has E once |

### TC-307 Broken JSON goes to the dead-letter topic and does not block later events

| # | Step | Expected result |
|---|---|---|
| 1 | Consume `payments.completed.DLT`; send `{"eventId": "not json at all` for an order | It appears on the DLT at once; header `kafka_dlt-exception-cause-fqcn` names a Jackson exception |
| 2 | Send a valid SUCCEEDED event for the same order | The order becomes `PAID` (the partition is not blocked) |

### TC-308 An event without required fields goes to the dead-letter topic

| # | Step | Expected result |
|---|---|---|
| 1 | Send `{"eventId":"<uuid>","result":"SUCCEEDED"}` (no orderId) | On the DLT; header `kafka_dlt-exception-message` mentions `orderId` |

### TC-309 An event for an unknown order is retried, then dead-lettered

| # | Step | Expected result |
|---|---|---|
| 1 | Send a SUCCEEDED event for order `987654321` (does not exist) | Retried (delivery-failed metric rises), then on the DLT with "No order 987654321"; dead-lettered metric + 1 |
| 2 | `SELECT count(*) FROM processed_events WHERE event_id = '<uuid>'` | `0` (each attempt rolled back) |

### TC-310 A dead-lettered payment can be replayed once its order exists

| # | Step | Expected result |
|---|---|---|
| 1 | Send a SUCCEEDED event for an order that does not exist yet | Dead-lettered ("No order ...") |
| 2 | Insert that order (status PLACED); copy the DLT record back to `payments.completed` (see `docs/dead-letter-replay.md`) | The order becomes `PAID`; the event id is in `processed_events` once |

### TC-311 After a relay crash, a restarted instance republishes the event

Needs two service instances and a way to kill the first right after Kafka acknowledged (the test
injects the crash).

| # | Step | Expected result |
|---|---|---|
| 1 | Instance 1 publishes an order's event, then dies before marking it published | The outbox row stays claimed, `published_at` empty |
| 2 | Start instance 2; wait past the claim lease (30 s by default) | Instance 2 publishes the event again with the **same** eventId; the row is marked published |

### TC-312 The consumer-lag gauge counts waiting payments and returns to 0

| # | Step | Expected result |
|---|---|---|
| 1 | Stop the payment listener (or the consumer); send 3 payment events | `orders_payment_consumer_lag` on `/actuator/prometheus` shows `3` |
| 2 | Start it again | The orders are updated; the gauge returns to `0` |

### TC-313 A successful payment for a cancelled order is flagged

| # | Step | Expected result |
|---|---|---|
| 1 | Place an order; send FAILED with version 1 | The order becomes `CANCELLED` |
| 2 | Send SUCCEEDED with version 2 and a new event id | The order stays `CANCELLED`; one row in `payment_conflicts` with `resolved_at` empty; conflict metric + 1 |

### TC-314 An older failure arriving after a success is stale

| # | Step | Expected result |
|---|---|---|
| 1 | Place an order; send SUCCEEDED with version 2 | The order becomes `PAID` |
| 2 | Send FAILED with version 1 | The order stays `PAID`; stale metric + 1; no row in `payment_conflicts` |

### TC-315 A replayed dead letter cannot undo a newer payment

| # | Step | Expected result |
|---|---|---|
| 1 | Send FAILED, version 1, for an order that does not exist yet | Dead-lettered ("No order ...") |
| 2 | Insert that order (status PLACED); send SUCCEEDED, version 2 | The order becomes `PAID` |
| 3 | Copy the DLT record back to `payments.completed` | The order stays `PAID`; stale metric + 1; no row in `payment_conflicts` |

### TC-316 Contradicting events without a version are flagged

| # | Step | Expected result |
|---|---|---|
| 1 | Place an order; send SUCCEEDED without a version | The order becomes `PAID` |
| 2 | Send FAILED without a version | The order stays `PAID`; one row in `payment_conflicts` |

### TC-317 A concurrent decision is not overwritten

| # | Step | Expected result |
|---|---|---|
| 1 | Place an order; in `psql`: `BEGIN; UPDATE orders SET status = 'CANCELLED' WHERE id = <id>;` (no commit) | Row locked |
| 2 | Send SUCCEEDED with version 2 | The listener waits for the row |
| 3 | `COMMIT;` | The order stays `CANCELLED`; one row in `payment_conflicts` |

### TC-318 An invalid version goes to the dead-letter topic

| # | Step | Expected result |
|---|---|---|
| 1 | Place an order; send SUCCEEDED with version 0 | On the DLT at once, "version must be 1 or more"; the order stays `PLACED` |

### TC-319 An order waiting too long for its payment is overdue

| # | Step | Expected result |
|---|---|---|
| 1 | Place two orders; set their `created_at` to 14 and 16 minutes ago | `orders_payment_overdue` rises by 1 (only the older one) |
| 2 | Send SUCCEEDED for the older order | It becomes `PAID`; the gauge falls back |

### TC-320 An event skipped by an offset reset is found and can be replayed

Set `ORDERS_PAYMENT_RECONCILIATION_INTERVAL_MS=10000` to see the result quickly.

| # | Step | Expected result |
|---|---|---|
| 1 | Place an order; stop the service; send SUCCEEDED; move the group past it (`kafka-consumer-groups.sh --reset-offsets --to-latest --execute`) | The offset moves |
| 2 | Start the service | The order stays `PLACED`; the lag is `0`; `orders_payment_events_missing` becomes `1` and the log names the position |
| 3 | Replay the record (`docs/missing-payment-events.md`) | The order becomes `PAID`; the gauge returns to `0` |

### TC-321 Duplicates and dead letters are not reported as missing

| # | Step | Expected result |
|---|---|---|
| 1 | Send the same payment twice, broken JSON, and a payment for an unknown order | Handled as in TC-306, TC-307 and TC-309 |
| 2 | Wait for the next reconciliation | `orders_payment_events_missing` is `0` |

### TC-322 A waiting event is not missing, and the check does not skip it

| # | Step | Expected result |
|---|---|---|
| 1 | Stop the payment listener; send SUCCEEDED for a new order; let the reconciliation run | `orders_payment_events_missing` is `0`; the lag is `1` |
| 2 | Start the listener | The order becomes `PAID` |

### TC-323 A published OrderPlaced matches its schema

| # | Step | Expected result |
|---|---|---|
| 1 | Place an order; read its event from `orders.placed` | It matches `schemas/order-placed/v1.json` (any JSON Schema validator); no field is missing from the schema |

### TC-324 Unknown fields in a payment event are ignored

| # | Step | Expected result |
|---|---|---|
| 1 | Place an order; send SUCCEEDED with extra fields, such as `"currency": "EUR"` | The order becomes `PAID` |

### TC-325 A new payment result is dead-lettered and not recorded

| # | Step | Expected result |
|---|---|---|
| 1 | Place an order; send the result `REFUNDED` | On the DLT, the reason names `/result`; the order stays `PLACED`; the event id is not in `processed_events` |
| 2 | Send SUCCEEDED with a new event id | The order becomes `PAID` |

### TC-326 A wrongly typed payment pays nothing

| # | Step | Expected result |
|---|---|---|
| 1 | Place an order; send, one at a time: `"result": 0`, `"result": "0"`, `"orderId": <id>.7`, `"orderId": "<id>"`, and `"result": "FAILED", "result": "SUCCEEDED"` | Each goes to the DLT; the order stays `PLACED` |

### TC-327 The list shows where and why an event failed

| # | Step | Expected result |
|---|---|---|
| 1 | Send SUCCEEDED for an order that does not exist; run `dead-letters client.properties list` | The event with its position, `No order <id>` and the original JSON |

### TC-328 A replayed payment pays its order once

| # | Step | Expected result |
|---|---|---|
| 1 | Insert the order of TC-327 (status PLACED); run `dead-letters client.properties replay <position>` | Exit code 0; the order becomes `PAID` |
| 2 | Run the same replay again | The order stays `PAID`; the `duplicate` metric rises by 1 |

### TC-329 A replay is refused if an event would fail again

| # | Step | Expected result |
|---|---|---|
| 1 | Dead-letter a valid event and one with the result `REFUNDED`; replay both in one call | Exit code 1, "Nothing was replayed"; no new record on `payments.completed` |

### TC-330 A wrong position is refused

| # | Step | Expected result |
|---|---|---|
| 1 | Replay `0:999999999`, then `99:0` | Exit code 1 each time |
| 2 | Replay `0`, `a:b`, then `0:-1` | The usage and exit code 2 each time |

### TC-331 An event is not lost while the dead-letter topic refuses it

| # | Step | Expected result |
|---|---|---|
| 1 | Set `max.message.bytes=1` on `payments.completed.DLT`; send broken JSON, then SUCCEEDED, for one order | `recovery_failed` rises; the lag is 2; the order stays `PLACED` |
| 2 | Set it back to `2097152` | The broken event is on the DLT; the order becomes `PAID` |

### TC-332 An empty message is dead-lettered without a retry

| # | Step | Expected result |
|---|---|---|
| 1 | Send a message without a value, an empty one, and one of spaces | Each is on the DLT; `delivery_failed` rises by 1 each time |

### TC-333 Dead letters are kept for 30 days

| # | Step | Expected result |
|---|---|---|
| 1 | Delete `retention.ms` from `payments.completed.DLT`; restart the service | `retention.ms` is `2592000000` |

### TC-334 A large invalid event does not block its partition

| # | Step | Expected result |
|---|---|---|
| 1 | Send an invalid event of 400 KB, then one of 1,048,000 bytes; after each, SUCCEEDED for a new order with the same key as the large event | The orders become `PAID` |

### TC-335 A second successful payment is flagged

| # | Step | Expected result |
|---|---|---|
| 1 | Place an order; send SUCCEEDED with version 1, then SUCCEEDED with version 2 and a new event id | The order stays `PAID`; one row in `payment_conflicts` |
| 2 | Repeat with new orders: version 2 then 1, and both without a version | One row each |

### TC-336 The same payment reported again is ignored

| # | Step | Expected result |
|---|---|---|
| 1 | Place an order; send SUCCEEDED with version 1 twice, with different event ids | Ignored metric + 1; no row in `payment_conflicts` |

### TC-337 An older success for a cancelled order is flagged

| # | Step | Expected result |
|---|---|---|
| 1 | Place an order; send FAILED with version 2, then SUCCEEDED with version 1 | The order stays `CANCELLED`; one row in `payment_conflicts` |

### TC-338 An outbox event Kafka can never accept is parked and does not hold back other orders

| # | Step | Expected result |
|---|---|---|
| 1 | Insert an outbox row with a 2.5 MB payload (over the producer's 2 MiB `max.request.size`):<br>`INSERT INTO outbox_events (event_id, aggregate_id, topic, payload) VALUES (gen_random_uuid(), 999999, 'orders.placed', repeat('x', 2500000));` | Within a second the row has `parked_at` and a `last_error` with `RecordTooLargeException`; it is not claimed |
| 2 | Place an order | Its `OrderPlaced` reaches `orders.placed` |
| 3 | Read `/actuator/prometheus` | `orders_outbox_parked 1`, `orders_outbox_parked_events_total 1`, `orders_outbox_pending 0`, `orders_outbox_publish_failures_total` unchanged; alert `OrderOutboxEventParked` fires |

### TC-339 A parked event holds back only its own order until it is requeued

| # | Step | Expected result |
|---|---|---|
| 1 | Insert a 2.5 MB outbox row for aggregate 888888, then a small one (`{"step":2}`) for the same aggregate | The first is parked; the second stays pending, not parked |
| 2 | Place another order | Its event is published; the second row of 888888 is still unpublished |
| 3 | Set the first row's payload to `{"step":1}`, then requeue it (`UPDATE outbox_events SET parked_at = NULL, last_error = NULL WHERE event_id = '<id>' AND parked_at IS NOT NULL`) | Both rows of 888888 are published, `{"step":1}` before `{"step":2}`; running the requeue again changes 0 rows |

### TC-340 Orders placed while Kafka is down are kept and their events go out in order afterwards

| # | Step | Expected result |
|---|---|---|
| 1 | Place an order | Its event is published (the producer now knows the topic) |
| 2 | `docker pause` the Kafka container; place three orders | All three are accepted; `orders_outbox_pending 3`; `orders_outbox_publish_failures_total` rises; `orders_outbox_parked 0` |
| 3 | `docker unpause` Kafka | Within a minute `orders_outbox_pending 0`; the three events are on `orders.placed`; their `published_at` follow the order they were placed in |

## Database (`DatabaseMigrationTest`)

### TC-401 All database migrations are applied

| # | Step | Expected result |
|---|---|---|
| 1 | `SELECT version, success FROM flyway_schema_history ORDER BY installed_rank` | Versions 1 to 7, all successful |

### TC-402 The database refuses a quantity outside 1-10

| # | Step | Expected result |
|---|---|---|
| 1 | `INSERT INTO orders (customer, sku, quantity, status, created_at) VALUES ('x','y',0,'PLACED',now())` | Check-constraint violation |
| 2 | Same with quantity `11` | Check-constraint violation |

### TC-403 The database refuses an unknown status

| # | Step | Expected result |
|---|---|---|
| 1 | Insert an order with status `SHIPPED` | Check-constraint violation |

### TC-404 A processed event id can be stored only once

| # | Step | Expected result |
|---|---|---|
| 1 | `INSERT INTO processed_events (event_id) VALUES ('6f1c2c1e-0000-4000-8000-000000000001') ON CONFLICT DO NOTHING` twice | First: 1 row; second: 0 rows |

### TC-405 Outbox claims are exclusive, recoverable and ordered per order

| # | Step | Expected result |
|---|---|---|
| 1 | Two pending events for one order and one for another; two relays claim at the same time | No event is claimed by both; the two events of one order are claimed in their order |
| 2 | Let a claim's lease expire | Another relay can claim it; the old owner can no longer mark it published |

### TC-406 Outbox retention deletes only old published rows

| # | Step | Expected result |
|---|---|---|
| 1 | Outbox rows: published 31 days ago, published 10 days ago, pending since 60 days ago; run the cleanup (retention 30 days) | Only the old published row is deleted; the recent one and the old **pending** one stay |

### TC-407 The database refuses contradictory parked outbox rows

| # | Step | Expected result |
|---|---|---|
| 1 | Insert outbox rows that are parked and published, parked and claimed, parked without `last_error`, and with `last_error` but not parked | Each insert fails with a check-constraint violation (`outbox_events_parked_unpublished`, `outbox_events_parked_unclaimed`, `outbox_events_error_only_when_parked`) |

## Operations and performance (`ObservabilityEndpointTest`, `PaymentConsumerPerformanceTest`)

### TC-501 Health endpoint reports the application status

| # | Step | Expected result |
|---|---|---|
| 1 | `GET /actuator/health` | `200`, `{"status":"UP"}` |

### TC-502 Prometheus endpoint exports metrics

| # | Step | Expected result |
|---|---|---|
| 1 | `GET /actuator/prometheus` | `200`, `text/plain` exposition format: `jvm_memory_used_bytes`, and the service's own `orders_outbox_pending`, `orders_outbox_oldest_pending_seconds`, `orders_outbox_published_total`, `orders_outbox_publish_failures_total`, `orders_outbox_cleaned_total`, `orders_payment_consumer_lag` |

### TC-503 The environment endpoint is not exposed

| # | Step | Expected result |
|---|---|---|
| 1 | `GET /actuator/env` | `404` (configuration and bean inventory are not available over HTTP) |

### TC-504 One instance processes a payment backlog above the floor

Run: `mvnw verify -Pperformance`.

| # | Step | Expected result |
|---|---|---|
| 1 | Create 6,000 orders; send one SUCCEEDED payment for each; time until all are PAID | More than 50 events per second (measured: ~190/s on a laptop, ~830/s on a CI runner) |

### TC-505 Rebalances during processing lose nothing and apply nothing twice

| # | Step | Expected result |
|---|---|---|
| 1 | Send 6,000 payments at 300 per second; start a second instance during the stream and stop it after two thirds | Every order PAID exactly once (6,000 processed events, no duplicates); no pause in progress longer than 30 s |


## Database network resilience (`DatabaseResilienceTest`)

### TC-601 Database calls recover after latency and a network cut

Run: `mvnw test -Dtest=DatabaseResilienceTest#tc601*` (requires Docker; starts PostgreSQL and Toxiproxy).

| # | Step | Expected result |
|---|---|---|
| 1 | Query PostgreSQL through the proxy | `SELECT 1` returns `1` |
| 2 | Add 300 ms downstream latency and query again | Query still succeeds and takes at least 250 ms |
| 3 | Disable the proxy and query over the existing connection | JDBC raises `SQLException` within the configured socket timeout |
| 4 | Re-enable the proxy and open a fresh connection | `SELECT 1` succeeds again |
