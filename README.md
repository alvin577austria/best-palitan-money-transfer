# Best Palitan — Money Transfer Backend (Part 1: Python APIs)

This is the backend for the money-transfer app: three Python (FastAPI) services
talking through Kafka, backed by PostgreSQL, all runnable locally with Docker
Compose. This is the piece the Angular frontend calls to initiate and track a
transfer. Kafka, Postgres, Docker and Cloudflare deployment for the frontend
come in later parts.

## Architecture

```
                 POST /api/v1/transfers
Angular  ────────────────────────────────────▶  transfer-service (FastAPI)
frontend                                          │        │
   ▲            GET /api/v1/transfers/{id}        │        │ 1. saves Transfer (PENDING)
   │◀───────────────────────────────────────────  │        │ 2. publishes "transfer.requested"
   │                                               │        ▼
   │                                               │   ┌─────────┐
   │                                               │   │  Kafka  │
   │                                               │   └─────────┘
   │                                               │        │
   │                                               │        ▼
   │                                               │  payment-service (FastAPI, consumer)
   │                                               │        │ 1. consumes "transfer.requested"
   │                                               │        │ 2. simulates payment processing
   │                                               │        │ 3. saves Payment (SUCCESS/FAILED)
   │                                               │        │ 4. publishes "payment.result"
   │                                               │        ▼
   │                                               │   ┌─────────┐
   │                                               │   │  Kafka  │
   │                                               │   └─────────┘
   │                                               │      │      │
   │                                       (consumer group A)  (consumer group B)
   │                                               │      │      │
   │                                               ▼      ▼      ▼
   │                                     transfer-service   notification-service
   │                                     (consumer, updates    (consumer, "sends" +
   └─────────────────────────────────────  Transfer status)    records Notification)
```

Each service owns its own table(s) in Postgres and only talks to the others
through Kafka events — never by calling each other's HTTP APIs directly. The
only synchronous HTTP surface the frontend needs is `transfer-service`
(`notification-service` also exposes a small read endpoint that's handy for
demos/debugging).

| Service               | Role                                                                 | Port |
|------------------------|----------------------------------------------------------------------|------|
| `transfer-service`      | Public API: create/read transfers. Publishes `transfer.requested`. Consumes `payment.result` to update status. | 8001 |
| `payment-service`       | Consumes `transfer.requested`, simulates processing a payment, publishes `payment.result`. | 8002 |
| `notification-service`  | Consumes `payment.result`, simulates sending an email/SMS, records it. | 8003 |

Kafka topics:
- `transfer.requested` — produced by transfer-service, consumed by payment-service
- `payment.started` — produced by payment-service when it picks a transfer up, consumed by transfer-service to move the transfer `PENDING` → `PROCESSING`
- `payment.result` — produced by payment-service, consumed by **both** transfer-service and notification-service (separate consumer groups, so each gets every message)

## Running locally

Requirements: Docker + Docker Compose v2 (`docker compose version`).

```bash
cp .env.example .env
docker compose up --build
```

This starts:
- `postgres` (5432)
- `kafka` — single-node KRaft mode, no Zookeeper needed (9092)
- `kafka-ui` — browse topics/messages at http://localhost:8090
- `adminer` — browse the Postgres database at http://localhost:8080 (system: PostgreSQL, server: `postgres`, user/pass from `.env`, database: `palitan`)
- `transfer-service` at http://localhost:8001 (docs: http://localhost:8001/docs)
- `payment-service` at http://localhost:8002 (docs: http://localhost:8002/docs)
- `notification-service` at http://localhost:8003 (docs: http://localhost:8003/docs)

First boot takes a bit longer while Kafka's controller quorum comes up and
the Python images build; `docker compose up` will show services waiting on
`postgres`/`kafka` health checks before starting.

To tear everything down (and wipe the DB/Kafka volumes):

```bash
docker compose down -v
```

## Calling it from the frontend

The Angular app only needs to talk to `transfer-service`:

```
POST http://localhost:8001/api/v1/transfers
Content-Type: application/json

{
  "sender_account": "acct-alvin-001",
  "receiver_account": "acct-maria-002",
  "amount": 125.50,
  "currency": "USD",
  "note": "rent"
}
```

Response (`201 Created`) — a `TransferResponse` with `status: "PENDING"`:

```json
{
  "id": "b6f6c1de-...",
  "sender_account": "acct-alvin-001",
  "receiver_account": "acct-maria-002",
  "amount": "125.50",
  "currency": "USD",
  "note": "rent",
  "status": "PENDING",
  "failure_reason": null,
  "created_at": "2026-09-25T12:00:00Z",
  "updated_at": "2026-09-25T12:00:00Z"
}
```

Poll (or later, subscribe over websockets/SSE — not included yet) for status:

```
GET http://localhost:8001/api/v1/transfers/{id}
```

`status` moves `PENDING` → `PROCESSING` → `COMPLETED` or `FAILED` (with
`failure_reason` set) within a second or two once payment-service picks it up.

CORS is wide open (`ALLOWED_ORIGINS=*`) by default for local dev so the
Angular dev server (typically `http://localhost:4200`) can call it directly;
tighten `ALLOWED_ORIGINS` in `.env` for anything beyond local development.

## Try it end-to-end without a frontend

```bash
./scripts/smoke_test.sh
```

This creates a transfer, polls it to completion, and prints the notification
that would have been sent — useful for confirming the whole Kafka pipeline
works before wiring up Angular.

Interactive API docs (Swagger UI) are available for each service at `/docs`,
e.g. http://localhost:8001/docs.

## Reliability: transactional outbox and idempotent consumers

Saving a row and publishing a Kafka event are two separate writes, so doing
them back-to-back can leave a saved transfer with no event if the process dies
in between. Instead, both producing services use a **transactional outbox**:

- transfer-service saves the `transfers` row **and** a `transfer.requested`
  row in `outbox_events` in one database transaction.
- payment-service saves the `payments` row **and** a `payment.result` row in
  `outbox_events` in one transaction.
- A background `OutboxRelay` (`shared/outbox.py`) in each service polls its
  unpublished rows (`FOR UPDATE SKIP LOCKED`, so replicas never double-publish
  at the same time), sends them to Kafka in order, and stamps `published_at`.

Delivery is therefore **at-least-once** (a crash after Kafka accepts a message
but before the stamp re-sends it), so consumers are idempotent:
`payments.transfer_id` and `notifications.transfer_id` are unique and a
redelivered event is skipped, and the transfer-status updates are safe to repeat.

`payment.started` is deliberately *not* sent through the outbox: it is only a
status hint, and `PENDING` → `PROCESSING` is guarded so it can never overwrite
a `COMPLETED`/`FAILED` transfer if the two topics arrive out of order.

**Upgrading an existing local database:** this adds the `outbox_events` table
and unique constraints on `payments`/`notifications`. `create_all()` does not
alter existing tables, so run `docker compose down -v` once to recreate the
volumes (this wipes local data).

## Project layout

```
shared/                  # code shared by all three services (not a standalone service)
  config.py              # env-driven settings (pydantic-settings)
  db.py                  # SQLAlchemy engine/session, init_db()
  models.py              # Transfer, Payment, Notification ORM models
  schemas.py             # Pydantic request/response models
  events.py              # Kafka event payload builders
  kafka_utils.py         # async producer/consumer helpers (aiokafka)
  outbox.py              # transactional outbox: add_outbox_event() + OutboxRelay

transfer-service/app/    # public API + payment-result consumer
payment-service/app/     # transfer-requested consumer + payment simulation
notification-service/app/# payment-result consumer + notification simulation

docker-compose.yml
.env.example
scripts/smoke_test.sh
```

## Notes / what's simulated vs. real

- **Payment processing is simulated** (`payment-service/app/processor.py`):
  amounts over `PAYMENT_MAX_AMOUNT` are declined, and a small percentage
  (`PAYMENT_RANDOM_FAILURE_RATE`) fail randomly to exercise the failure path.
  Swap in a real PSP/bank integration there.
- **Notifications are simulated** (`notification-service/app/notifier.py`):
  logged and stored in Postgres rather than actually emailed/texted. Swap in
  SES/Twilio/FCM there; the Kafka wiring doesn't need to change.
- **No auth yet** — there's no user/account model or authentication on the
  API. `sender_account`/`receiver_account` are free-text identifiers for now.
  Add auth (e.g. JWT validated at `transfer-service`) before this is
  internet-facing.
- Every service calls `Base.metadata.create_all()` on startup instead of
  using migrations, which is fine for local development. Introduce Alembic
  migrations before this goes anywhere near production.

## What's next

This covers the Python API layer only. Later parts: the Angular frontend,
containerizing/hardening for production, and deployment (Cloudflare for the
frontend; the backend here will need a container host, e.g. a VPS, Fly.io,
Cloud Run, etc., since Cloudflare Workers can't run these Python/Kafka
services as-is).
