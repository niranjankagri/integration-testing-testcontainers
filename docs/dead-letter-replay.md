# Replaying dead-lettered payment events

A payment event that cannot be processed ends up in `payments.completed.DLT`: broken JSON and events with missing
fields at once, an event for an unknown order after two retries (see `KafkaConfig`). This page is the procedure to
look at those events and, when the cause is fixed, send them through again.

The tool is part of the service's jar and only needs Kafka; it does not start the service. Use the version that is
running, because it checks events against that version's schema. Put the broker and, if your cluster needs them, the
security settings into a properties file:

```properties
bootstrap.servers=<broker:port>
```

Dead letters are kept for 30 days.

## 1. Notice it

- The `PaymentDeadLettered` alert fires (Prometheus, local stack: http://localhost:9090/alerts), and the Grafana panel
  "Dead-lettered events (last hour)" shows it. The counter behind both is
  `orders_payment_events_total{outcome="dead_lettered"}`.
- `PaymentRecoveryFailed` is more urgent: the dead-letter topic refuses the event. Nothing is lost, but the service tries
  again every half second and **every later payment in that partition waits**. Repair the topic (does it exist, is it
  full, may the service write to it?); the service then continues by itself.

## 2. Look at the dead-lettered events

```sh
java -jar target/orderservice-1.0.0.jar dead-letters client.properties list
```

Each event starts with its position, `partition:offset`, which step 4 needs. The key is the order id:

```text
1:0  2026-12-11T08:15:10.559Z  key 9876543210
    reason: No order 9876543210
    event:  {"eventId":"0b9a2f1e-...","orderId":9876543210,"result":"SUCCEEDED"}
1 dead-lettered events
```

## 3. Decide per event

| Failure | Replay? |
|---|---|
| `No order <id>`: the order did not exist yet | yes, once the order exists (check with the `order(id)` query) |
| A bug in the listener, now fixed and deployed | yes |
| A value this version does not know, such as a new payment result | yes, once a version that knows it is deployed |
| Broken JSON, a wrong type or missing fields | **no**: it fails the same way again. Fix it at the producer, which sends a corrected event with a new event id |

## 4. Replay

```sh
java -jar target/orderservice-1.0.0.jar dead-letters client.properties replay 1:0 1:4
```

- The events are sent to the input topic with their **key**, so each lands in the same partition as its order's other
  events. Older ones are sent first.
- **All or none:** if one of them does not match the event schema, it would fail again, so nothing is sent.
- Each copy has a `replayed-from` header that names the dead letter.
- The exit code is 0 if all events were sent. If Kafka fails halfway, the output says which were; just run it again.
- The event stays in the dead-letter topic, because a topic cannot delete single records. So `list` shows it again.

## 5. Check the result

- The order has the expected status (`PAID` or `CANCELLED`) and the event id is in `processed_events`.
- No new record with that event id appeared in the dead-letter topic.

Replaying is safe to repeat: the listener records each event id in `processed_events` in the same transaction as the
order change, so a second replay of the same event is skipped and counted as `duplicate`. A replayed event never changes
an order that is no longer `PLACED`: it is counted as `ignored` or `stale`, or recorded for a person if it contradicts
the order ([payment-conflicts.md](payment-conflicts.md)).

## How this is tested

- `DeadLetterReplayTest` runs the tool against real dead letters: the list, a replay (twice, paid once), a refused
  replay and wrong positions.
- `DeadLetterTest` checks the topic itself: the retention, empty and very large events, and a topic that refuses to be
  written to.
- `PaymentEventsTest.tc310_aDeadLetteredPaymentCanBeReplayedWhenItsOrderAppears` replays without the tool.

## Limits

- An event that Kafka received compressed can be larger than 2 MiB once unpacked. Its dead letter would not fit, and
  `PaymentRecoveryFailed` fires.
- The tool checks an event, not its order: a payment for an order that still does not exist is sent and fails again.
