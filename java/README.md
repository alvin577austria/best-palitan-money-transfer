# Best Palitan — Money Transfer Backend (Java version)

This is a Java (Spring Boot 3 / Java 21) rewrite of the same three services
from the Python version: **transfer-service**, **payment-service**, and
**notification-service**, wired together through the same Kafka topics and
backed by the same PostgreSQL schema shape. It is a drop-in alternative, not
an addition — run either the Python stack or this one, not both at once
(they default to the same ports: 5432, 9092, 8001-8003, 8080, 8090).

If you've already read the Python README, the architecture, endpoints, event
flow and JSON contract are all identical — only the implementation language
changed. The Angular frontend can talk to either backend without knowing the
difference.

## Architecture

Same as the Python version:

```
Angular ──POST /api/v1/transfers──▶ transfer-service ──publishes──▶ Kafka "transfer.requested"
   ▲                                                                        │
   │                                                                        ▼
   │◀──GET /api/v1/transfers/{id}── transfer-service ◀──consumes──  Kafka "payment.result"
   │                                       ▲                                ▲
   │                                       │                         publishes│
   │                                (consumer group:            payment-service
   │                             transfer-service-status-updater)      │
   │                                                                consumes
   │                                                          Kafka "transfer.requested"
   │
   └── notification-service also consumes "payment.result" (its own consumer
       group), simulates sending an email/SMS, and records it.
```

| Service                | Role                                                                 | Port |
|--------------------------|----------------------------------------------------------------------|------|
| `transfer-service`      | Public API: create/read transfers. Publishes `transfer.requested`. Consumes `payment.result`. | 8001 |
| `payment-service`       | Consumes `transfer.requested`, simulates a payment, publishes `payment.result`. | 8002 |
| `notification-service`  | Consumes `payment.result`, simulates a notification, records it. | 8003 |

## What's identical to the Python version, and what's not

**Identical:**
- REST contract: same paths, same JSON field names (`sender_account`,
  `receiver_account`, `created_at`, ...) via Jackson's snake_case naming
  strategy — the Angular app's HTTP calls don't need to change at all.
- Kafka event payloads: `transfer.requested` and `payment.result` carry the
  exact same field names and shapes (amounts are encoded as plain decimal
  strings), so either language's payment-service could consume the other's
  events unmodified if you pointed them at the same Kafka cluster.
- Business rules: same status machine (`PENDING` → `PROCESSING` → `COMPLETED`/
  `FAILED`), same simulated payment failure modes (over-limit amount, random
  decline rate), same simulated notification content.
- `/health` on every service; `GET /api/v1/notifications` for debugging.

**Not identical:**
- Framework: Spring Boot (Spring MVC, Spring Data JPA, Spring Kafka) instead
  of FastAPI/SQLAlchemy/aiokafka.
- Interactive API docs are at `/docs` (springdoc-openapi/Swagger UI) instead
  of FastAPI's auto-generated `/docs` — same path, different generator.
- Validation error bodies are `{"detail": "field: message"}` (one message)
  rather than pydantic's full per-field error array; status codes match
  (`422` for validation, `400` for a bad request, `404` for not found).
- Each service is a fully independent Maven project (no shared library
  module) — there's no equivalent of the Python version's `shared/` package,
  since duplicating three small POJOs/enums per service was simpler than
  standing up a shared JAR across independently-built Docker images.

## Running locally

Requirements: Docker + Docker Compose v2.

```bash
cp .env.example .env
docker compose up --build
```

First boot is slower than the Python version's — each service's Docker build
downloads Maven dependencies and compiles a jar (multi-stage build), and the
JVM itself takes a couple of seconds to start. Subsequent builds are faster
thanks to Docker layer caching on `pom.xml`.

This starts:
- `postgres` (5432), `kafka` (9092, single-node KRaft mode)
- `kafka-ui` at http://localhost:8090, `adminer` at http://localhost:8080
- `transfer-service` at http://localhost:8001 (docs: http://localhost:8001/docs)
- `payment-service` at http://localhost:8002 (docs: http://localhost:8002/docs)
- `notification-service` at http://localhost:8003 (docs: http://localhost:8003/docs)

Tear down (and wipe volumes):

```bash
docker compose down -v
```

### Running a single service outside Docker (e.g. from your IDE)

Each service is a normal Maven project:

```bash
cd transfer-service
mvn spring-boot:run
```

The default `application.yml` points at `localhost:5432` and `localhost:9092`,
so start just the infra containers first: `docker compose up postgres kafka`.

## Calling it from the frontend

Exactly like the Python version — only `transfer-service` needs to be called
directly:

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

Poll `GET http://localhost:8001/api/v1/transfers/{id}` for status.

## Try it end-to-end without a frontend

```bash
./scripts/smoke_test.sh
```

Same script as the Python version — it only talks to the HTTP API, so it
works unmodified against either backend.

## Reliability: transactional outbox and idempotent consumers

Same design as the Python version. transfer-service saves the transfer **and**
a `transfer.requested` row in `outbox_events` in one transaction;
payment-service saves the payment **and** a `payment.result` row in one
transaction. A `@Scheduled` `OutboxRelay` in each service publishes pending rows
to Kafka in id order (`FOR UPDATE SKIP LOCKED`) and stamps `published_at`.
`OutboxWriter` uses `Propagation.MANDATORY`, so it refuses to run outside a
transaction.

Delivery is at-least-once, so consumers are idempotent: `payments.transfer_id`
and `notifications.transfer_id` are unique and duplicates are skipped.

`payment.started` (payment-service -> transfer-service, moves `PENDING` ->
`PROCESSING`) is a best-effort status hint and is not sent through the outbox;
the transition is guarded so it never overwrites `COMPLETED`/`FAILED`.

**Upgrading an existing local database:** run `docker compose down -v` once so
the new `outbox_events` table and unique constraints are created cleanly
(this wipes local data).

## Project layout

```
transfer-service/    Maven project: public API + payment-result consumer
  src/main/java/com/bestpalitan/transferservice/
    model/            Transfer, TransferStatus (JPA entity)
    repository/        JpaRepository + a manual offset/limit query repository
    dto/                request/response records
    service/            TransferService (business logic)
    messaging/           transfer.requested -> outbox; consumers for payment.result / payment.started
    outbox/              OutboxEvent, OutboxWriter, OutboxRelay
    web/                 TransferController, HealthController
    exception/           404/400/422 handling
  src/main/resources/application.yml
  Dockerfile            multi-stage: maven build -> eclipse-temurin JRE

payment-service/      Maven project: transfer-requested consumer + payment simulation
notification-service/ Maven project: payment-result consumer + notification simulation

docker-compose.yml
.env.example
scripts/smoke_test.sh
```

## Notes / what's simulated vs. real

Same caveats as the Python version: payment processing and notification
sending are both simulated (see `PaymentProcessor` and `Notifier`), there's
no authentication on the API yet, and each service calls
`spring.jpa.hibernate.ddl-auto: update` instead of using migrations — fine
for local development, but swap in Flyway or Liquibase before this goes near
production.

## What's next

This covers the Python-equivalent Java API layer only. The Angular frontend,
containerizing/hardening for production, and Cloudflare deployment (for the
frontend — this backend needs a container host, not Cloudflare Workers)
come in later parts.
