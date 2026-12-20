# Reliable Webhook Delivery Engine

A small service that delivers webhook events **reliably**: events are saved
before delivery, failures retry with exponential backoff, duplicates are
blocked by idempotency keys, and hopeless events land in a dead-letter state
for inspection instead of disappearing. Python, FastAPI, SQLite. No cloud
account needed.

Built because webhook/integration reliability is the day job in enterprise
IVR backends — this is that problem, isolated and testable.

## Run

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/uvicorn main:app --reload        # http://127.0.0.1:8000/docs
.venv/bin/pytest -q
```

```bash
curl -X POST localhost:8000/events -H 'Content-Type: application/json' \
  -d '{"url":"https://example.com/hook","payload":{"a":1},"idempotency_key":"k1"}'
curl -X POST localhost:8000/process
curl localhost:8000/events?status=dead
```

## Architecture

- `engine.py` — all logic, no web framework: `submit()`, `process_due()`,
  `backoff_seconds()`, `sign_payload()`. HTTP sender is injected, so tests
  use a fake sender and a fake clock (`now=`) — no network, no sleeping.
- `main.py` — thin FastAPI layer: `POST /events` (202), `GET /events/{id}`,
  `GET /events?status=`, `POST /process` (one worker pass).
- SQLite `events` table: id, url, payload, unique idempotency_key, status
  (`pending|delivered|dead`), attempts, next_attempt_at, last_error.

## Design decisions

- **Save first, deliver second.** A crash after accepting an event must not
  lose it. The database row is the queue.
- **At-least-once + idempotency.** Retries can double-deliver if the receiver
  processed a request but the response was lost, so events carry an
  idempotency key and `X-Webhook-Id`; receivers dedupe on it.
- **Exponential backoff, capped** (1s, 2s, 4s, 8s… max 60s): don't hammer a
  struggling receiver. Next attempt time is stored, so restarts resume.
- **Dead letter after 5 attempts**, keeping `last_error` — visible failure
  beats silent loss or infinite retry.
- **HMAC-SHA256 signing** (`X-Webhook-Signature`) so receivers can verify the
  sender, the same pattern Stripe/GitHub use.
- SQLite over Postgres/Redis on purpose: zero setup, and the schema/queries
  transfer directly. Known limits: single worker, no row locking yet.

## Interview talking points

- Why exactly-once delivery is impossible over HTTP, and what you do instead.
- Where the queue really is (the `next_attempt_at` query), and how this
  becomes Postgres `FOR UPDATE SKIP LOCKED` or SQS at scale.
- Backoff + jitter (jitter is the next addition — avoids retry storms).
- Testing time and network without sleeping or mocking frameworks: inject both.
- What you'd add: jitter, per-endpoint rate limits, replay of dead letters,
  metrics/alerts on dead-letter count.
