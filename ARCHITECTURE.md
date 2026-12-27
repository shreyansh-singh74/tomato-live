# Tomato Live — Architecture

## System Overview

Tomato Live runs as a single deployable FastAPI service backed by **PostgreSQL 16** (authoritative transactional state + outbox queue) and **Redis 7** (high-frequency geospatial index, online presence, Pub/Sub fan-out, and rate limiting).

```mermaid
flowchart LR
    C[Customer / Eval Client] -->|HTTPS + JWT| API[FastAPI API]
    R[Rider App] -->|GPS Ping every 5s| API
    K[Restaurant] -->|Status: READY| API
    P[Payment Provider] -->|HMAC Webhook| API

    API -->|ACID + Outbox| PG[(PostgreSQL 16)]
    API -->|GEOADD / ZADD / Lua RL| RD[(Redis 7)]
    API -.->|Tool calls| AI[Gemini API]

    subgraph Workers["In-Process Async Workers (FastAPI lifespan)"]
        DW[DispatchWorker\nFOR UPDATE SKIP LOCKED]
        TR[TimeoutReaper\n30s offer / 60s offline]
        HUB[OrderEventHub\n1 PSUBSCRIBE conn]
    end

    RD -->|dispatch:wake| DW
    DW -->|GEOSEARCH + online check| RD
    DW -->|Claim jobs / create offers| PG
    TR -->|Expire stale offers| PG
    TR -->|Sweep silent riders| RD
    RD -->|order:*:events| HUB
    HUB -->|SSE queues| C
```

## Dispatch & Concurrency Flow

```mermaid
sequenceDiagram
    participant Rest as Restaurant
    participant API as FastAPI
    participant PG as Postgres
    participant RD as Redis
    participant DW as DispatchWorker
    participant R1 as Rider 1 (Nearest)
    participant R2 as Rider 2 (Next)

    Rest->>API: POST /api/orders/:id/status {READY}
    API->>PG: Lock order, set READY, insert dispatch_jobs (same TX)
    API->>RD: PUBLISH dispatch:wake
    DW->>PG: UPDATE ... SELECT ... FOR UPDATE SKIP LOCKED
    DW->>RD: GEOSEARCH riders:geo + ZSCORE riders:last_seen (<=60s)
    DW->>PG: Filter active_orders + pending_offers < capacity
    DW->>PG: INSERT dispatch_offers (status=PENDING, expires_at=now+30s)
    alt Rider 1 accepts within 30s
        R1->>API: POST /api/riders/:r1/offers/:offer/accept
        API->>PG: Lock Order -> Rider -> Offer; set rider_id & active_orders+1
        API->>RD: SADD rider:r1:active_orders, PUBLISH assigned
    else Rider 1 misses 30s window
        R1->>API: Late accept after 30s
        API->>PG: Mark EXPIRED, re-enqueue dispatch_job
        API-->>R1: 409 OFFER_EXPIRED
        DW->>PG: Offer order to Rider 2 (excluding Rider 1)
        R2->>API: Accept offer
        API->>PG: Atomic assignment to Rider 2
    end
```

## Data Model & Hard Invariants

| Table | Key Columns | Integrity Constraints & Indexes |
|---|---|---|
| `users` | `id`, `email`, `password_hash`, `role` | `UNIQUE(email)`, `CHECK(role IN ...)` |
| `restaurants` | `id`, `owner_user_id`, `lat`, `lng` | FK `users(id)` indexed |
| `riders` | `id`, `user_id`, `capacity`, `active_orders` | `UNIQUE(user_id)`, `CHECK(capacity >= 1)`, `CHECK(active_orders >= 0 AND active_orders <= capacity)` |
| `orders` | `id`, `customer_id`, `restaurant_id`, `rider_id`, `idempotency_key`, `status`, `payment_status`, `total`, `delay_reason` | `UNIQUE(customer_id, idempotency_key)`, partial index `(rider_id, status) WHERE status IN ('READY','PICKED_UP')` |
| `order_status_events` | `id`, `order_id`, `from_status`, `to_status`, `actor_role` | Append-only audit log powering AI support timeline tool |
| `payment_events` | `id`, `event_id`, `order_id`, `event_type`, `amount` | `UNIQUE(event_id)` prevents duplicate webhook processing |
| `dispatch_jobs` | `id`, `order_id`, `status`, `attempts`, `run_at` | Partial unique index `UNIQUE(order_id) WHERE status IN ('PENDING','PROCESSING')`; partial index `(run_at) WHERE status = 'PENDING'` |
| `dispatch_offers` | `id`, `order_id`, `rider_id`, `status`, `distance_km`, `expires_at` | Partial unique index `UNIQUE(order_id) WHERE status = 'ACCEPTED'` (impossible to double-assign); partial index `(expires_at) WHERE status = 'PENDING'` (O(expired) reaper) |

### Redis Keyspace

| Key | Type | Purpose |
|---|---|---|
| `riders:geo` | Geo (`ZSET`) | Live rider coordinates for nearest-neighbor `GEOSEARCH` |
| `riders:last_seen` | Sorted Set | Unix timestamp score for 60-second silence / offline detection |
| `rider:{id}:meta` | Hash | Latest `lat`, `lng`, `heading`, `speed_kmph`, `online` flag |
| `rider:{id}:active_orders` | Set | Active orders assigned to rider (zero-DB location fan-out) |
| `order:{id}:meta` | Hash (24h TTL) | Status and pickup/dropoff coords for ETA calculation on ping |
| `order:{id}:events` | Pub/Sub channel | Live SSE events (`status`, `offer_created`, `assigned`, `location`) |
| `dispatch:wake` | Pub/Sub channel | Instant worker wakeup when a job is enqueued |
| `rl:{scope}:{bucket}:{win}` | String (TTL) | Atomic Lua sliding-window rate-limit counter |

## Walkthrough FAQ & Key Trade-Offs

### 1. How do you prevent double assignment?
Defense in depth at three layers:
1. **Atomic fixed-order row locks** inside `accept_dispatch_offer`: always locks `Order -> Rider -> DispatchOffer` (eliminating deadlocks), verifies `order.rider_id IS NULL` and `order.status == 'READY'`, then sets `order.rider_id` and supersedes all competing `PENDING` offers in the same transaction.
2. **Database partial unique index**: `UNIQUE(order_id) WHERE status = 'ACCEPTED'` guarantees Postgres physically rejects any second accepted offer even under buggy concurrent callers.
3. **Capacity check + CHECK constraint**: `rider.active_orders < rider.capacity` checked under row lock AND enforced by `CHECK (active_orders >= 0 AND active_orders <= capacity)`.

### 2. What happens when a rider accepts after the 30-second timeout?
Even if the 1-second `TimeoutReaper` hasn't swept the row yet, `accept_dispatch_offer` checks `offer.expires_at <= now` while holding the row locks. It immediately marks the offer `EXPIRED`, re-enqueues a `PENDING` dispatch job (if the order is still unassigned), commits, wakes the dispatch worker, and returns **`409 Conflict` (`OFFER_EXPIRED`)**. When the dispatch worker retries, it excludes riders with `EXPIRED`/`REJECTED` offers for that order so it immediately moves to the next nearest rider.

### 3. How do rider location writes scale?
Location pings (`POST /api/riders/:id/location`) **never touch PostgreSQL** and **never hit the DB for auth** (the JWT carries `rider_id`). Every 5-second ping executes a single Redis pipeline (`GEOADD`, `ZADD`, `HSET`, `SMEMBERS`) — one network round-trip, O(log N) — and publishes live coordinates + recomputed Haversine ETA only if the rider has active orders. Similarly, `OrderEventHub` multiplexes all SSE subscribers over a **single Redis `PSUBSCRIBE` connection**, avoiding per-client Redis socket exhaustion.

### 4. Why Postgres transactional outbox instead of Redis Lists/Streams for dispatch?
A Postgres `dispatch_jobs` row commits in the **exact same transaction** as setting an order to `READY`. If Redis restarts or blips at that moment, zero dispatch jobs are lost — the worker's 500ms fallback poll still claims the row via `FOR UPDATE SKIP LOCKED`. Redis Pub/Sub (`dispatch:wake`) is strictly a low-latency wakeup optimization.

### 5. Why `POST /api/support/ask` never invents a status
The Gemini integration disables automatic hidden calls and runs an explicit tool loop (`get_order_status`, `get_order_timeline`, `get_rider_eta`, `classify_delay_reason`). Every tool enforces RBAC, returns raw DB/Redis facts, and is included verbatim in `tool_calls`. Delay reasons are persisted on `orders.delay_reason` for `GET /api/ops/delays`. If `GEMINI_API_KEY` is missing or errors out, the endpoint executes the exact same tools deterministically (`used_llm: false`).

### 6. Trade-offs & What We'd Do Next
- **Current scope**: Single-node FastAPI process hosts API + `DispatchWorker` + `TimeoutReaper` for clean single-service Railway deployment. Because dispatch claims use `FOR UPDATE SKIP LOCKED`, the workers can be scaled horizontally across multiple replicas or split into a dedicated worker service with zero code changes.
- **Next steps**: Multi-order route batching (TSP detour check for 2 orders), zone-based surge pricing multiplier, and OpenTelemetry tracing across API → worker → SSE fan-out.
