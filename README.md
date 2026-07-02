# PayFlow Events

Event-driven payment processing POC built to demonstrate Kafka-based service
decoupling: a Payments API publishes domain events, and independent
consumers (fraud check, notifications, ledger) react asynchronously —
with idempotent consumption and a dead-letter path for technical failures.

This project exists specifically to close a recurring gap in my
interviews: hands-on Kafka experience (event streaming, consumer groups,
partitioning, idempotency, DLQs) beyond BullMQ/Redis-based queues, which
is what my production experience (Marlex) actually uses.

## Why this design

A payment moves through the system as a sequence of events rather than a
chain of synchronous service calls:

```
Client
  │  createPayment mutation
  ▼
Payments API (NestJS + GraphQL)
  │  writes Payment(status=PENDING) to Postgres
  │  publishes payments.created
  ▼
Kafka: payments.created
  ▼
Fraud-Check Service (consumer)
  │  runs a rule-based score
  │  publishes payments.processed  OR  payments.failed
  ▼
        ┌─────────────────────┬─────────────────────┐
        ▼                     ▼                     ▼
 Notification Svc       Ledger Svc            Dashboard (bridge)
 consumes BOTH           consumes ONLY         subscribes to ALL
 processed + failed      payments.processed    topics directly via
 (user needs to know     (only commits          a WebSocket bridge,
 either outcome)         successful txns)        for a live feed
```

**Fraud-Check makes the outcome decision** by consuming `payments.created`
directly — it does not react to an already-decided failure. This matters:
it's the single source of truth for processed-vs-failed, and it's why
Ledger only ever sees committed truth (it never subscribes to `.failed`).

**Dead-letter topic (`payments.dlq`) is a separate concept from
`payments.failed`.** `payments.failed` is a legitimate business outcome —
Fraud-Check looked at the payment and rejected it. The DLQ is for
*technical* failures — a consumer crashed, a DB write failed, JSON was
malformed — while processing an otherwise valid event. Conflating these
two is a common mistake; keeping them separate is one of the deliberate
talking points of this POC.

## Tech stack

| Layer | Choice | Why |
|---|---|---|
| Event bus | Kafka (KRaft mode, no Zookeeper) | The gap this project targets |
| Services | NestJS | Matches my Marlex production stack |
| API | GraphQL (code-first, Apollo) | Matches my production experience |
| Ledger DB | PostgreSQL + Prisma | Matches SAGAS POC and Marlex |
| Kafka client | KafkaJS | De facto standard for Node |
| Dashboard | React + Vite, WebSocket/SSE bridge off a Kafka consumer | Live event feed |
| Infra | Docker Compose | One-command local spin-up |
| Topic inspection | Kafka UI (provectuslabs) at `localhost:8088` | Visual debugging during demos |

## Project structure

```
payflow-events/
├── docker-compose.yml          # Kafka (KRaft), Postgres, Kafka UI
├── package.json                 # npm workspaces root + orchestration scripts
├── turbo.json                   # Turborepo task pipeline (dev, build)
├── scripts/                     # setup, wait-for-infra, stop-dev helpers
├── packages/
│   └── shared/                  # @payflow/shared — topic names + event contracts
│       └── src/
│           ├── topics.ts        # TOPICS, CONSUMER_GROUPS constants
│           ├── events.ts        # EventEnvelope<T> + payload types per event
│           └── index.ts
├── services/
│   ├── payments-api/            # ✅ NestJS + GraphQL + Prisma + Kafka producer
│   ├── fraud-check-svc/         # ✅ NestJS Kafka consumer + fraud rules + DLQ
│   ├── notification-svc/        # ✅ NestJS multi-topic consumer + notification history
│   └── ledger-svc/              # ✅ NestJS consumer + ledger entries + balance API
└── dashboard/                   # ✅ React + Vite live event dashboard
```

## Current status

**Built:**
- `packages/shared` — `TOPICS`, `CONSUMER_GROUPS`, and typed event contracts
  (`PaymentCreatedEvent`, `PaymentProcessedEvent`, `PaymentFailedEvent`,
  `DeadLetterEvent`) that every service imports instead of hardcoding topic
  strings or payload shapes.
- `services/payments-api` — GraphQL `createPayment` mutation. Writes the
  payment as `PENDING` to Postgres first, then publishes `payments.created`
  keyed by `paymentId` (guarantees ordered delivery per payment, since
  Kafka only orders within a partition and same-key messages always land
  on the same partition). Also exposes `payment(id)` and `payments`
  queries.
- `services/fraud-check-svc` — consumes `payments.created`, runs a
  rule-based fraud score, publishes `payments.processed` or
  `payments.failed`, with idempotency on `eventId` and DLQ handling.
- `services/notification-svc` — consumes `payments.processed` and
  `payments.failed` in one consumer group, simulates email delivery
  (console log + persisted `Notification` rows in its own Postgres
  schema), exposes `GET /notifications`.
- `services/ledger-svc` — consumes **only** `payments.processed`, writes
  `LedgerEntry` rows to its own Postgres schema, exposes
  `GET /ledger/:merchantId/balance` and `GET /ledger/:merchantId/entries`.
- `dashboard/` — React + Vite UI with GraphQL payment creation, live
  WebSocket feed (bridge in `payments-api` at `/events`), ledger balance,
  and notification history.

All core services are built. See specs below for implementation details.

## Key design decisions worth knowing cold for interviews

1. **Keying by `paymentId`, not `eventId`.** Kafka guarantees order only
   within a partition. Keying by `paymentId` means every event about the
   same payment is ordered relative to each other, even though the topic
   overall has multiple partitions and multiple consumers.
2. **Idempotent consumers.** Every consumer must dedupe on `eventId`
   before acting, because Kafka's at-least-once delivery means the same
   message can arrive twice (e.g. after a consumer restart before an
   offset commit). See the Fraud-Check spec below for the pattern.
3. **The dual-write problem.** `payments-api` writes to Postgres, *then*
   publishes to Kafka — two separate systems, no shared transaction. If
   the process crashes between them, the payment is stuck `PENDING` with
   no event ever published. The production-correct fix is the **outbox
   pattern** (write the event to an `outbox` table in the same DB
   transaction, then a separate relay process publishes it to Kafka and
   marks it sent). This POC keeps the simpler two-step version
   deliberately, so the outbox pattern is a good "what would you improve"
   answer in an interview rather than something silently glossed over.
4. **Consumer groups vs partitions.** Running two instances of the same
   consumer (e.g. two Notification pods) in the same consumer group
   splits partitions between them — built-in load balancing, no extra
   code. Worth demoing: `docker compose up --scale notification-svc=2`.

## Build spec for the remaining pieces

Everything below follows the same conventions as `payments-api`: NestJS,
KafkaJS via a small wrapper service, types imported from `@payflow/shared`,
`.env.example` per service, idempotency where the service writes state.

### `services/fraud-check-svc`

- Consumes `payments.created` (consumer group: `CONSUMER_GROUPS.FRAUD_CHECK`).
- Simple rule-based score (no ML needed for a POC) — e.g. flag if
  `amount > 5000`, or `payerEmail` domain is in a blocklist, or randomly
  fail ~10% of payments under $50 just to make the demo show both paths.
- Publishes `payments.processed` (score below threshold) or
  `payments.failed` (score above threshold), both keyed by `paymentId`,
  both including the `fraudScore` in the payload per the shared types.
- **Idempotency**: keep an in-memory `Set<eventId>` (or a small
  `processed_events` Postgres table for durability across restarts) —
  before acting on a message, check if `eventId` was already handled.
- **Dead-letter handling**: wrap the consumer's message handler in
  try/catch. On error, publish a `DeadLetterEvent` to `TOPICS.DEAD_LETTER`
  with the original payload, the error message, and increment
  `retryCount`. Don't crash the consumer loop.

### `services/notification-svc`

- Consumes both `payments.processed` and `payments.failed` (consumer
  group: `CONSUMER_GROUPS.NOTIFICATION`) — subscribe to both topics in
  the same consumer.
- Simulates notification delivery — just `console.log` a formatted
  message ("Email sent to {payerEmail}: payment {paymentId} succeeded",
  etc.) plus store a `Notification` row in its own small Postgres table
  (or SQLite for zero extra infra, if you want to show that tradeoff too)
  so the dashboard/API can list notification history.
- Same idempotency + DLQ pattern as Fraud-Check.

### `services/ledger-svc`

- Consumes **only** `payments.processed` (consumer group:
  `CONSUMER_GROUPS.LEDGER`) — this is the enforcement point of "ledger
  never sees unconfirmed money."
- Own Prisma schema, own `LedgerEntry` table (paymentId, amount, currency,
  merchantId, recordedAt) — deliberately a separate schema from
  `payments-api`'s `Payment` table, to demonstrate that each service owns
  its own data (no shared DB access across services).
- Same idempotency + DLQ pattern.
- Expose a tiny GraphQL or REST query (`GET /ledger/:merchantId/balance`)
  summing entries — gives the dashboard something real to show.

### `dashboard/`

- React + Vite, plain fetch/GraphQL client against `payments-api` for the
  initial list, then a WebSocket (or SSE) connection to a small bridge
  service — or fold the bridge directly into `payments-api` as a Nest
  Gateway that also runs one more Kafka consumer subscribed to all four
  topics (`payments.*` wildcard-ish — KafkaJS needs explicit topic names,
  so subscribe to all four individually) and re-emits each message over
  the socket.
- UI: a live-updating list/table of events as they arrive, color-coded by
  event type, newest at top. No auth needed for a POC.

## Getting started

```bash
# One-time install
npm install

# Start everything: Docker infra + DB setup + all NestJS services
npm run up

# Stop all app processes and Docker infra
npm run down
```

### Monorepo commands

| Command | What it does |
|---|---|
| `npm run up` | Starts Kafka/Postgres/Kafka UI, waits for health, runs setup, starts all services |
| `npm run down` | Stops all dev servers, then tears down Docker infra |
| `npm run dev` | Runs all services only (assumes infra is already up) |
| `npm run stop` | Stops dev servers on ports 3000–3003 and 5173 without touching Docker |
| `npm run setup` | Copies `.env.example` → `.env` where missing, runs Prisma generate + db push |
| `npm run build` | Builds all services via Turborepo |
| `npm run infra:up` / `infra:down` | Docker Compose only |

Run a single service when debugging:

```bash
npm run dev --workspace=services/payments-api
npm run dev --workspace=services/fraud-check-svc
npm run dev --workspace=services/notification-svc
npm run dev --workspace=services/ledger-svc
```

Endpoints once running:

- GraphQL playground: http://localhost:3000/graphql
- **Dashboard:** http://localhost:5173
- Event WebSocket: ws://localhost:3000/events
- Fraud-Check health port: http://localhost:3001
- Notification history: http://localhost:3002/notifications
- Ledger balance: http://localhost:3003/ledger/merchant-1/balance
- Kafka UI: http://localhost:8088

Sample mutation to try once `payments-api` is running:

```graphql
mutation {
  createPayment(input: {
    amount: 120.50
    currency: "USD"
    payerEmail: "buyer@example.com"
    merchantId: "merchant-1"
  }) {
    id
    status
    createdAt
  }
}
```

## Demo flow

1. Run `npm run up`
2. Open http://localhost:5173
3. Create a payment — watch events appear in the live feed
4. Check ledger balance and notifications update automatically
5. Inspect raw Kafka messages in Kafka UI at http://localhost:8088

---

*This README follows the same documentation style as my [SAGAS
Onboarding POC](../sagas-onboarding-poc) — architecture rationale up
front, explicit tradeoffs named rather than hidden, and a clear map of
what's built vs what's left.*
