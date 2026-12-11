# Payment conflicts

A payment result can contradict what the order already says: the order was cancelled and then a successful payment
arrives (the customer was charged), or the order is paid and then a failure arrives. The service does not guess. It
leaves the order as it is, records the event in `payment_conflicts`, and the `PaymentConflictOpen` alert stays on until
a person resolves it.

## Why events arrive in the wrong order

Kafka keeps the order inside one partition, and payment events are keyed by order id, so normally the events of one
order stay in order. Two things break that:

- an event is dead-lettered and replayed later, after a newer one was applied;
- a producer uses another key, so the events land in different partitions.

That is why `PaymentCompleted` has a `version`: 1, 2, 3, ... per order, set by the payment service.

## What the service does

| Order | Event | Decision | Counted as |
|---|---|---|---|
| `PLACED` | any | applied | `paid`, `cancelled` |
| decided | same result | nothing to do | `ignored` |
| decided | lower version than the one that decided the order | out of date, nothing to do | `stale` |
| decided | other result, and not a lower version | **recorded as a conflict** | `conflict` |

If the order or the event has no version, which result is newer is unknown, so a contradiction is always a conflict.

Two handlers cannot decide about the same order at once: the listener locks the order row before it reads the status.

## Resolve a conflict

1. List the open conflicts:

   ```sql
   SELECT * FROM payment_conflicts WHERE resolved_at IS NULL ORDER BY detected_at;
   ```

2. Check the payment in the payment service. A successful payment for a cancelled order usually means a refund; a failure
   for a paid order means the order should not ship.
3. Act on it, then close the conflict:

   ```sql
   UPDATE payment_conflicts SET resolved_at = now() WHERE event_id = '<uuid>';
   ```

The alert clears once nothing is open. Resolving a conflict does not change the order.

## Limits

- Only the order's status is protected. Refunding the customer is not automated.
- The first result for a `PLACED` order is applied even if its version is above 1: gaps in the versions are
  not checked. See [missing-payment-events.md](missing-payment-events.md) for what is.
- A second successful payment for a paid order, under a new event id, counts as `ignored`: it may be a double charge.

Tests: `PaymentOrderingTest` (real PostgreSQL and Kafka) and `PaymentDecisionTest` (the rules).
