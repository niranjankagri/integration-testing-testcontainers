# Missing payment events

A missing event causes no error: nothing is logged and nothing is dead-lettered. The order just waits. Two checks look
for it, because an event can be missing in two ways.

| Check | Finds | Alert |
|---|---|---|
| **Overdue payments:** orders still `PLACED` after 15 minutes | an event that was never sent, is delayed, dead-lettered or lost | `PaymentOverdue` |
| **Reconciliation:** every hour, Kafka compared with the database | an event that was sent, and that Kafka counts as done, but that was never processed | `PaymentEventsMissing` |

The consumer lag finds neither. When an offset reset skips an event, Kafka counts it as done and the lag is zero.
Reconciliation also finds what the overdue check cannot: a lost event for an order that is already decided, such as a
successful payment for a cancelled order.

## How reconciliation works

For every event in `payments.completed` below the consumer group's committed offset, the event id must be in
`processed_events`, or the record must be in the dead-letter topic. An event in neither is lost. Events that still wait are
left out: they are late, not lost.

The check only reads. It uses the service's consumer group to read the committed offsets, so it must never commit its
own: that would make the service skip the events in between (`tc322` proves it does not).

`PaymentReconciliationStalled` fires if the check has not succeeded for two hours, because a check that fails must not
look like a check that found nothing.

## When an alert fires

**`PaymentEventsMissing`:** the log line "payment events were finished without being processed" names the partition, offset
and event id of the first 20. Replay each from its position, with its key:

```sh
kafka-console-consumer.sh --bootstrap-server <broker:port> --topic payments.completed \
    --partition <partition> --offset <offset> --max-messages 1 \
    --property print.key=true --property key.separator='|' \
  | kafka-console-producer.sh --bootstrap-server <broker:port> --topic payments.completed \
    --property parse.key=true --property key.separator='|'
```

Replaying is safe: a duplicate is skipped and an old event cannot undo a newer one. The next run clears the alert. Then
find out who moved the offsets.

**`PaymentOverdue`:** list the orders, then ask the payment service for their results:

```sql
SELECT id, customer, created_at FROM orders
WHERE status = 'PLACED' AND created_at < now() - INTERVAL '15 minutes' ORDER BY created_at;
```

Look for the order in the dead-letter topic too ([dead-letter-replay.md](dead-letter-replay.md)). If the payment service has
no result, it never sent one.

## Settings

| Property | Environment variable | Default |
|---|---|---|
| `orders.payment.overdue-after` | `ORDERS_PAYMENT_OVERDUE_AFTER` | `15m` |
| `orders.payment.reconciliation.interval-ms` | `ORDERS_PAYMENT_RECONCILIATION_INTERVAL_MS` | one hour |

## Limits

- Reconciliation sees only what Kafka still keeps (7 days by default). A lost event is no longer found, and its alert
  clears, once Kafka has deleted it.
- Each run reads the whole retained topic, in every instance. That suits this volume; a busy topic needs a time window.
- Version numbers are not checked for gaps: if version 2 arrives and version 1 never does, only reconciliation can notice, and
  only if version 1 was sent.

Tests: `MissingPaymentEventsTest` (real PostgreSQL and Kafka) and `PaymentReconciliationTest` (a failing check).
