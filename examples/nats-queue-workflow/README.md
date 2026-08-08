# Transactional queue workflow

This example makes Durable Object SQLite authoritative for jobs. Job creation
and its outbox event commit in one transaction; an alarm relays pending events
to NATS with `eventId` as celld's stable `idempotencyKey`.

The consumer claims an inbox lease and job attempt together, then fences the
final job/inbox commit with a random attempt token. NATS remains at-least-once,
while repeated events cannot repeat the Durable Object state transition.

Run the automated crash-window test from the repository root:

```sh
./examples/nats-queue-workflow/run-test.sh
```

For an external side effect, pass `eventId` to that API as its idempotency key.
The inbox cannot make a downstream API without idempotency exactly-once.
