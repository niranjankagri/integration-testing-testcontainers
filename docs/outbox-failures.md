# When the outbox cannot publish

`OrderPlaced` leaves the service through a transactional outbox: the event is written to `outbox_events` in the same
transaction as the order, and `OrderOutboxRelay` sends it to Kafka afterwards. This page covers the two ways that send
can fail, what the service does in each case, and what an operator does.

| Failure | Examples | What the relay does | Alert |
|---|---|---|---|
| **Kafka cannot take anything right now** | broker down or paused, network cut, timeout, leader change, missing write permission | Keeps the event pending and tries again at the next poll (the relay polls every 500 ms; a send waits up to 10 s). Orders are still accepted. Nothing is lost, and the events go out in order once Kafka is back | `OrderOutboxStalled` after the oldest pending event has waited over a minute |
| **Kafka will never accept this event** | larger than `max.request.size` (2 MiB) or the topic's limit, invalid topic name, a record the broker rejects | **Parks** the event: sets `parked_at` and `last_error`, takes it out of the queue, and carries on with the next event | `OrderOutboxEventParked` at once (critical) |

Only the second kind is parked: `RecordTooLargeException`, `RecordBatchTooLargeException`, `InvalidTopicException` and
`InvalidRecordException`, anywhere in the error's cause chain (`OrderOutboxRelay.refusedForGood`). Everything else is
retried, because it affects every event and passes once Kafka is fixed. Parking it would only move the whole queue
aside.

## Why parking exists

Before 13 Dec 2026 the relay released a failed event and stopped, and the next poll claimed the same oldest event
again. One event Kafka refused for good therefore held back **every** order's event, forever, while the relay retried
it twice a second. `OutboxFailureTest.tc338` reproduces it with a 2.5 MB event: without parking, the next order's event
never reaches Kafka.

## What a parked event still does

- It **holds back later events of the same order** (same `aggregate_id`), so consumers never see an order's events out
  of order. Other orders are not affected (`tc339`).
- It does **not** count as pending: `orders_outbox_pending` and `orders_outbox_oldest_pending_seconds` leave it out, so
  `OrderOutboxStalled` keeps meaning "Kafka is not taking events". `orders_outbox_parked` counts parked events and
  `orders_outbox_parked_events_total` counts how often the relay parked one.
- It is never deleted: retention removes only published rows.

## What to do

1. Find the parked events and why Kafka refused them:

   ```sql
   SELECT event_id, aggregate_id, topic, parked_at, last_error, length(payload) AS bytes
   FROM outbox_events
   WHERE parked_at IS NOT NULL
   ORDER BY parked_at;
   ```

   The service log has the full stack trace (`Outbox event <id> of order <id> was parked`).

2. Fix the cause. Most often this needs a code change, because the payload came from the service:

   | `last_error` | Fix |
   |---|---|
   | `RecordTooLargeException` | make the event smaller (it should not carry large data), or raise both `max.request.size` and the topic's `max.message.bytes` if the size is intended |
   | `InvalidTopicException` | correct the topic name in the code or the row |
   | `InvalidRecordException` | read the message: the broker rejected the record itself, for example a compacted topic without a key |

   An `UPDATE` of the row's `payload` or `topic` is possible, but keep the `event_id`: consumers deduplicate by it.

3. Put the event back in the queue. In the service, `OutboxEventStore.requeueParked(eventId)` does it; by hand:

   ```sql
   UPDATE outbox_events
   SET parked_at = NULL, last_error = NULL
   WHERE event_id = '<event id>' AND parked_at IS NOT NULL;
   ```

   The relay sends it at the next poll, then the order's later events. If the cause is not fixed, it is parked again
   and the alert fires again.

4. Check: `orders_outbox_parked` is back to 0 and the row has a `published_at`.

The database refuses contradictory rows, whoever writes them: a parked event cannot also be published or claimed, and
only a parked event has a `last_error` (migration `V7`, `DatabaseMigrationTest.tc407`).

## Tests

| Test | Proves |
|---|---|
| `OutboxFailureTest.tc338` | an event Kafka refuses for good is parked at once (no retry loop), and the next order's event still goes out; the gauges and counter |
| `OutboxFailureTest.tc339` | a parked event holds back only its own order's later events; after the fix and a requeue both go out, in order, and a second requeue changes nothing |
| `OutboxFailureTest.tc340` | with Kafka paused, orders are still accepted, their events wait and are retried (never parked), and they are all published, in order, after Kafka resumes |
| `OrderOutboxRelayTest` | which errors park an event and which are retried |
| `DatabaseMigrationTest.tc407` | the database refuses contradictory parked rows |
| `observability/prometheus/tests` | `OrderOutboxEventParked` fires at once, once for several instances, and clears after the requeue |

Mutation checks on 13 Dec 2026: claiming parked events again, parking every failure, and counting parked events as
pending each made at least one of these tests fail.
