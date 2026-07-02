## Project: PayFlow Events — Event-Driven Payment Processing POC
The story it tells in interviews: "I built a small event-driven system to model how payment transactions flow through multiple services asynchronously using Kafka, and I can talk through partitioning, consumer groups, idempotency, and retry/DLQ handling — not just the concept."


## Architecture
A payment gets created → emits events → multiple independent consumers react to it, decoupled.
```sequence 
┌─────────────┐      Kafka Topics       ┌──────────────────┐
│  Payments    │──▶ payments.created ──▶│ Notification Svc  │ (simulates email/SMS)
│  API (NestJS)│──▶ payments.processed─▶│ Ledger Svc        │ (writes to Postgres)
│  GraphQL     │──▶ payments.failed ───▶│ Fraud-Check Svc   │ (simple rule engine)
└─────────────┘                         └──────────────────┘
       │                                         │
       └──────────── React Dashboard (WebSocket, live event feed) ────────┘

```
## Stack (mostly things you already know + Kafka as the new piece)

* Kafka (via Docker, KRaft mode — no Zookeeper needed, simpler setup) — topics, consumer groups, partitions


* NestJS for the Payments API + each consumer service (you already know this from Marlex)

* Prisma + PostgreSQL for the ledger (persisted state)

* GraphQL for the query API (mutation to create payment, queries to check status)

* React dashboard showing live events streaming in (via WebSocket/SSE bridge off a Kafka consumer)

* Docker Compose to run the whole thing with one command

## Scope for "few days"

* Day 1: Docker Compose (Kafka + Postgres), Payments API producing events, Prisma schema
* Day 2: Ledger + Notification + Fraud consumers, idempotency + DLQ
* Day 3: React dashboard + polish + README (matching your SAGAS README quality/style)