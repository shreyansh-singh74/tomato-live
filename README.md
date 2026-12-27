# Tomato Live

Order dispatch and live tracking backend built for high-frequency rider pings, race-safe concurrent dispatch, realtime SSE tracking, signed payment webhooks, and tool-grounded AI support.

- **Stack**: Python 3.12+, FastAPI, PostgreSQL 16 (SQLAlchemy async + `asyncpg`), Redis 7 (`GEO`, `ZSET`, `Pub/Sub`, Lua), Gemini API (`google-genai`), Docker, Railway.
- **Interactive OpenAPI docs**: `/docs` (ReDoc at `/redoc`, raw schema at `/openapi.json`).

## Feature Status

| Requirement | Status | Implementation |
|---|---|---|
| M1 Auth, roles, validation, consistent errors | Done | JWT (`customer`, `restaurant`, `rider`, `admin`), scrypt password hashing, single error envelope `{"error": {"code", "message", "details"}}` |
| M2 Order state machine & idempotency | Done | `PLACED -> ACCEPTED -> READY -> PICKED_UP -> DELIVERED` (+ cancellation rules), `UNIQUE(customer_id, idempotency_key)` |
| M3 Rider locations & 60s offline detection | Done | Single-pipeline Redis `GEOADD` + `ZADD` + `HSET`; silent >60s excluded from dispatch and swept offline |
| M4 Async dispatch & race safety | Done | Transactional Postgres outbox (`FOR UPDATE SKIP LOCKED`), Redis `GEOSEARCH`, 30s offer timeout reaper, deadlock-free lock order + partial unique index + `CHECK` constraint |
| M5 Live tracking & ETA | Done | SSE at `GET /api/orders/:id/track` via single-connection Redis Pub/Sub multiplexer with dynamic Haversine ETA |
| M6 Signed, idempotent payment webhook | Done | Constant-time HMAC-SHA256 verification on `<t>.<raw body>`, replay window check, unique `payment_events.event_id`, auto-accepts `PLACED -> ACCEPTED` |
| M7 Tool-grounded AI support | Done | `POST /api/support/ask` using `google-genai` manual tool-calling loop (`get_order_status`, `get_order_timeline`, `get_rider_eta`, `classify_delay_reason`) + deterministic tool-only fallback when key is unset; `GET /api/ops/delays` |
| G1 Dispatch race integration tests | Done | `tests/test_dispatch_races.py` (parallel accepts, capacity cap, late accept after timeout) |
| G2 Load simulator (200 orders, 100 riders) | Done | `scripts/simulate.py` |
| Bonus: Rate limiting | Done | Single-RTT Redis Lua sliding-window counter middleware with `X-RateLimit-*` headers |

## Required API Contract

| Method & Path | Auth | Purpose |
|---|---|---|
| `POST /api/orders` | customer / admin | Create order (`Idempotency-Key` header required); returns `{id, status, total, ...}` |
| `GET /api/orders/:id` | authorized actor | Retrieve order details and live ETA |
| `POST /api/orders/:id/status` | restaurant / rider / customer / admin | Validate & execute legal state transitions |
| `GET /api/orders/:id/track` | Bearer header or `?token=` | Server-Sent Events stream (`snapshot`, `status`, `offer_created`, `assigned`, `location`) |
| `POST /api/riders/:id/location` | rider / admin | High-frequency GPS ping (zero Postgres writes on hot path) |
| `GET /api/riders/:id/offers` | rider / admin | Returns `{"offers": [{"offer_id", "order_id", ...}]}` |
| `POST /api/riders/:id/offers/:offerId/accept` | rider / admin | Atomically accept offer within 30s |
| `POST /api/payments/webhook` | `X-Signature` HMAC | Verify `t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>` and auto-accept |
| `POST /api/support/ask` | authenticated | Grounded Q&A + delay classification via tool calls |
| `GET /api/ops/delays` | admin | Aggregated delay classification report for ops |
| `POST /api/eval/actors` | `ENABLE_EVAL_HOOKS=true` | Provision riders, restaurants, and customers with tokens |
| `POST /api/auth/register` / `POST /api/auth/login` / `GET /api/auth/me` | public / Bearer | Standard auth endpoints |
| `GET /health` | public | Database and Redis readiness check |

## Local Setup

1. Copy environment variables:
   ```bash
   cp .env.example .env
   ```
2. Start PostgreSQL 16 and Redis 7 (plus optional API container):
   ```bash
   docker compose up -d postgres redis
   ```
3. Install dependencies and run the API:
   ```bash
   uv sync
   uv run uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload
   ```
4. Open Swagger docs at `http://localhost:8000/docs`.

### Environment Variables

See [`.env.example`](.env.example). Key deployment settings:

- `DATABASE_URL` — PostgreSQL URL (`postgres://` and `postgresql://` are normalized to `postgresql+asyncpg://` automatically).
- `REDIS_URL` — Redis URL.
- `JWT_SECRET` — Strong random string in production.
- `ENABLE_EVAL_HOOKS=true` — Enables `POST /api/eval/actors`.
- `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test` — Matches the Round 2 evaluator signing secret.
- `GEMINI_API_KEY` — Optional for Gemini LLM synthesis; when unset, `POST /api/support/ask` still executes the real DB/Redis tools deterministically.

### Test Logins

Use `POST /api/auth/register` to create users for any role (`customer`, `restaurant`, `rider`, `admin`), or provision actors in bulk when `ENABLE_EVAL_HOOKS=true`:

```bash
curl -X POST http://localhost:8000/api/eval/actors \
  -H "Content-Type: application/json" \
  -d '{"riders": 5, "restaurants": 2, "customers": 2, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2}'
```

## Running Tests & Simulator

```bash
# Fast unit tests (no Docker needed)
uv run pytest tests/test_unit_core.py

# Full integration & race tests (requires Postgres + Redis)
uv run pytest tests/test_dispatch_races.py

# Load simulator: 200 orders and 100 moving riders
uv run python scripts/simulate.py --base-url http://localhost:8000 --orders 200 --riders 100
```

## Deploying to Railway

1. Create a Railway project and attach **PostgreSQL** and **Redis** services.
2. Connect this GitHub repository (uses `Dockerfile` + `railway.json` with `/health` healthcheck).
3. Set env vars on the API service:
   - `DATABASE_URL=${{Postgres.DATABASE_URL}}`
   - `REDIS_URL=${{Redis.REDIS_URL}}`
   - `JWT_SECRET=<strong-random-secret>`
   - `ENABLE_EVAL_HOOKS=true`
   - `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test`
   - `GEMINI_API_KEY=<your-key>` (optional)

## AI Usage Log

- **Tools used**: Antigravity (Gemini) for architecture grilling, scaffolding, implementing modules, test authoring, and documentation drafting.
- **Human design & verification**: Confirmed stack (FastAPI + Postgres + Redis + SSE + Gemini), payment auto-accept semantics, zero-DB hot path for GPS pings, transactional outbox dispatch with partial unique indexes, and rate-limit tuning; reviewed code and walkthrough trade-offs line-by-line.
