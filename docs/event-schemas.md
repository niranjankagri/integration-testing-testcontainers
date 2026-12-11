# Event schemas

Each event has a JSON Schema in [src/main/resources/schemas](../src/main/resources/schemas), one folder per event and one
file per version.

| Event | Topic | This service | Versions |
|---|---|---|---|
| `PaymentCompleted` | `payments.completed` | reads it | `v1`; `v2` adds the optional `version` |
| `OrderPlaced` | `orders.placed` | writes it | `v1` |

## What is checked

| Check | Where |
|---|---|
| Every incoming payment matches the newest schema; if not, it goes to the dead-letter topic without a retry | the service (`PaymentEventReader`) |
| A published `OrderPlaced` matches its schema and has no field the schema does not name | `EventContractTest` |
| Old and new versions work together | `EventSchemasTest` |
| A published version is never edited or deleted | a CI step on pull requests |

## Why the service checks the schema itself

The JSON library converts instead of refusing. Before this check, these messages paid an order:

| Message | Read as |
|---|---|
| `"result": 0` | `SUCCEEDED`, the first value of the enum |
| `"orderId": 12.7` | order 12 |
| `"orderId": "12"` | order 12 |
| `"result": "FAILED", "result": "SUCCEEDED"` | `SUCCEEDED`, the last one |

## What counts as compatible

It depends on who has to understand whom. Not every team deploys on the same day, so one side is always older.

| Event | Must hold | So a new version may | but must not |
|---|---|---|---|
| read here (`PaymentCompleted`) | the new schema reads every old event | add an optional field, accept more values | require a new field, accept fewer values |
| written here (`OrderPlaced`) | every old schema reads the new event | add a field, send fewer values | stop sending a required field, send new values |

## Change an event

1. Add the next file (`v3.json`). CI refuses a change to a published one.
2. For `PaymentCompleted`, point `PaymentEventReader.SCHEMA` to it.
3. Run the tests. If `EventSchemasTest` reports a problem, the change breaks another team: publish it as a new event instead.

## A value the service does not know yet

If the payment service starts to send `REFUNDED`, the service does not guess: the event is dead-lettered, the
`PaymentDeadLettered` alert fires, and the order keeps its status. The event id is not recorded, so the event can be
[replayed](dead-letter-replay.md) once a version that understands it is deployed.

## Limits

- The compatibility check understands the keywords these schemas use. Any other one fails the test, so nothing slips
  through unchecked.
- The payment service is not part of this repository, so nothing here proves that it keeps to the schema; only that this
  service refuses what does not match.
- No schema registry: for two events, files in git and a test do the same job with nothing to operate.
