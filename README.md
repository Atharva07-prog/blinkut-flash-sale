# Blinkut Flash Sale — Zero-Oversell Festival Inventory Platform

> **Live URL:** `https://<YOUR-DEPLOYED-URL>` *(replace after deploying with `render.yaml` / Docker — note Render free tier sleeps after ~15 min idle and SQLite on container disk resets on restart; attach Postgres/Redis or an always-on instance for durable state)*

Blinkut operates **500 dark stores** dropping **50,000 units of 20 hot products** at 8 PM on festival night. Last year's monolith oversold 9%, collapsed at 3,000 RPS, and showed stale stock for minutes.

This rebuild splits the system into **6 cohesive services + a partitioned event backbone** with:
- **Zero oversell under heavy concurrency** (atomic conditional SQL updates + `SELECT ... FOR UPDATE` / `BEGIN IMMEDIATE` + `CHECK (available_stock >= 0)` + monotonic version guard)
- **Transactional Outbox + Event-Driven CQRS** (zero dual writes, idempotent consumers, per-product partition ordering, sub-second read-model updates, full replay from offset 0)
- **Checkout Saga with Compensation** (`reserve → payment intent → HMAC-signed webhook → confirm`, automatic stock release on payment failure or TTL expiry, idempotent `Idempotency-Key` everywhere)
- **Spike Protection & Graceful Degradation** (token-bucket rate limiter, virtual waiting room with `429 + Retry-After`, circuit breaker keeping catalog UP when inventory is degraded, L1/L2 versioned cache)
- **AI Ops Copilot + MCP Server** (structured JSON logs with `correlation_id`, Prometheus RED metrics, Grafana dashboard, natural-language root-cause analysis for `"why did checkout errors spike at 20:03?"`)
- **Good-to-have & Bonus**: Chaos consumer-kill test (`G1`), Dead-Letter Queue with replay CLI (`G2`), nearest-store fulfillment lookup, restock velocity suggestions, and Kubernetes Helm chart!

---

## Architecture Overview

| Service | Default Port | Responsibility |
| --- | --- | --- |
| **API Gateway & Ops Console** (`services/gateway`) | `:8000` | Edge routing, JWT auth, correlation IDs, rate limiting, waiting room, circuit breaker, live dashboard at `/` |
| **Catalog & Read Service** (`services/catalog`) | `:8001` | CQRS read model, L1/L2 cache with event-driven invalidation, nearest-store lookup, restock suggestions |
| **Inventory Service** (`services/inventory`) | `:8002` | Source of truth per `(store_id, product_id)`, TTL reservations, background sweeper, transactional outbox relay |
| **Checkout Saga Service** (`services/checkout`) | `:8003` | Idempotent checkout (`Idempotency-Key`), mock payment provider, HMAC-SHA256 webhook verification, compensation |
| **Notification Worker** (`services/notification`) | `:8004` | Idempotent consumer group worker with retry counter and DLQ routing |
| **AI Ops Copilot & MCP** (`services/aiops`) | `:8005` | Correlated log/metric root-cause engine + stdio MCP server (`services/aiops/mcp_server.py`) |

- **Verified locally (default zero-dependency mode):** SQLite WAL (`BEGIN IMMEDIATE` + atomic conditional `UPDATE`) and durable SQLite partitioned stream tables implementing consumer groups, ordering, retries, outbox, and DLQ semantics.
- **Included for production (not yet executed in this environment):** PostgreSQL 16 + Redis 7 Streams (`infra/docker-compose.yml` & `infra/helm/blinkut/`). Docker, PostgreSQL, Redis, and `k6` are not installed on the local build machine, so the 200-buyer concurrency test has **not** yet been run against real Postgres/Redis.

---

## Required API Contract & Auth Model

| Method & Path | Auth | Key Details |
| --- | --- | --- |
| `POST /api/eval/setup` | Env-gated (`ENABLE_EVAL_SETUP=true`) | Exact grader hook: `{"store_id", "product_id", "stock", "users"}` → `{"users": [{"id", "token"}]}` |
| `GET /api/stores/:storeId/products` | Public | CQRS read model, L1/L2 cached (`X-Cache: HIT|MISS|STALE`, `X-Catalog-Degraded`) |
| `POST /api/cart/reserve` | Bearer User JWT | Body: `{"store_id", "product_id", "qty"}` → `{"reservation_id"}` (`409` sold out, `429` + `Retry-After` when shed) |
| `POST /api/checkout` | Bearer User JWT + `Idempotency-Key` | Body: `{"reservation_id"}` → order `{id, status}` |
| `POST /api/payments/webhook` | `X-Signature` HMAC-SHA256 | Verifies `t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>` with `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test` |
| `GET /api/orders/:id` | Owner Bearer JWT **or** `X-Admin-Token` | Returns `401` without auth, `403` for another user's order, `200` with `status` + `timeline` for owner/admin |

### Admin-Only Routes (`X-Admin-Token: $ADMIN_API_TOKEN`)
All demo, token-minting, ops, AI Ops, and internal routes fail closed (`403` if `ADMIN_API_TOKEN` is unset, `401` if invalid/missing):
- `POST /api/auth/token` (prevents minting arbitrary user JWTs; automated graders use `/api/eval/setup`)
- `POST /api/demo/trigger-webhook/:orderId` (prevents confirming orders for free)
- `GET /api/ops/overview`, `GET /api/ops/dlq`, `POST /api/ops/dlq/replay`, `POST /api/ops/dlq/inject-poison`, `POST /api/ops/replay-catalog`, `POST /api/ops/spike-config`
- `POST /api/aiops/ask`, `POST /api/aiops/simulate-incident`
- `GET /api/internal/audit` and service-level `/internal/*` endpoints

Additional public read endpoints:
- `GET /api/stores/:storeId/nearest-stock/:productId` *(Bonus: nearest store with stock)*
- `GET /api/analytics/restock-suggestions` *(Bonus: sales velocity restock alerts)*
- `GET /metrics` *(Prometheus RED + cache + lag + DLQ + oversell gauge)*
- `GET /docs` *(Interactive OpenAPI 3.1 UI; spec in [`docs/openapi.yaml`](docs/openapi.yaml))*

Event schemas are documented in [`docs/events.md`](docs/events.md) and [`docs/event-schemas/`](docs/event-schemas/).

---

## Quick Start

### 1. Local Zero-Dependency Mode (instant)
```bash
python -m venv .venv
# Windows: .venv\Scripts\activate  |  macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt
python run_all.py --mode unified   # Single port :8000 (live Ops Console at /)
# OR spawn all 6 independent OS processes (:8000-:8005):
python run_all.py --mode multi
```

### 2. Full Production Stack (Docker Compose: Postgres + Redis + Prometheus + Grafana)
```bash
docker compose -f infra/docker-compose.yml up --build
```
- Gateway & Ops Console: `http://localhost:8000`
- Prometheus: `http://localhost:9090`
- Grafana: `http://localhost:3000` (`admin` / `admin`)

### 3. Deploy Live Link (Free Single Container on Render)
Use [`render.yaml`](render.yaml) — builds [`Dockerfile`](Dockerfile) with `ENABLE_EVAL_SETUP=true` and `PAYMENT_WEBHOOK_SECRET=whsec_aiopen_r2_test` pre-configured.

### 4. Kubernetes / Helm *(Bonus)*
```bash
helm upgrade --install blinkut ./infra/helm/blinkut
```

---

## Verification Evidence

### Automated Test Suite (`pytest`, SQLite backend)
Covers:
- **200 concurrent threads hammering 1 product / 1 store (`stock=25`)**: exactly `25` reserved, `175` got `409`, **`oversell_count = 0`**
- Confirm/release idempotency & TTL expiry sweeper
- Checkout saga happy path, `Idempotency-Key` replay & conflict rejection (`409`), bad HMAC rejection (`401`), duplicate webhook dedup, and payment-failure compensation
- Transactional outbox, monotonic version ordering, full CQRS read-model replay, and DLQ poison-pill routing + replay
- Rate limiting & waiting room load shedding (`429` + `Retry-After`) + catalog staying UP while inventory circuit breaker is open
- Security regression tests: `/api/demo/trigger-webhook/:id`, `/api/auth/token`, `/api/ops/*`, `/api/aiops/*`, and `/api/internal/audit` locked behind `ADMIN_API_TOKEN` (fail-closed when unset), and `GET /api/orders/:id` restricted to owner JWT or admin
- Exact grader test-hook contract end-to-end
- AI Ops Copilot root-cause diagnosis on simulated `20:03` spike, MCP stdio tool protocol, nearest-store lookup, and restock suggestions

```bash
pytest
```

### Chaos Test — Kill Consumer Mid-Flow (`G1`)
```bash
python chaos/chaos_kill_consumer.py
```
Verified output:
```json
{
  "status": "PASSED",
  "lag_while_consumer_dead": 40,
  "events_drained_on_recovery": 40,
  "lag_after_recovery": 0,
  "source_of_truth": { "available": 35, "reserved": 5, "confirmed": 10, "version": 46 },
  "read_model":      { "available": 35, "reserved": 5, "confirmed": 10, "version": 46 },
  "exact_convergence": true
}
```

### Load Test Results (`M6`)
Run scripts in [`loadtest/`](loadtest/):
- **k6**: `k6 run -e BASE_URL=https://your-app loadtest/blinkut_spike.js`
- **Locust**: `locust -f loadtest/locustfile.py --host=https://your-app`
- **Async Python harness** (executed locally, 50% catalog reads / 50% hot-SKU reserves against `stock=100`):

| Metric | Value (Before WAL Pooling Opt) | Value (After Opt) |
| --- | --- | --- |
| Total requests / concurrency | 1,000 / 50 | 1,000 / 50 |
| Throughput | 16.1 RPS | **450.0 RPS** (28× faster) |
| Latency p50 / p95 / p99 | 127.6 / 29,574.6 / 32,234.2 ms | **81.96 / 162.21 / 170.25 ms** |
| Status breakdown | 600 × `200`, 400 × `409` | 600 × `200`, 400 × `409` |
| 5xx error rate | 0.0% | **0.0%** |
| Reserved / initial stock | 100 / 100 | **100 / 100** |
| **Oversell count** | **0** | **0** |

### DLQ & CQRS Replay Tools
```bash
python tools/dlq_replay.py list
python tools/dlq_replay.py replay
python tools/replay_events.py
```

### AI Ops MCP Server (`M7`)
Configure any MCP client (Claude Desktop, Antigravity, etc.) to run:
```bash
python -m services.aiops.mcp_server
```
Exposes tools: `query_incident`, `get_dlq_events`, `replay_dlq`, and `audit_inventory_invariants`.

---

## AI Usage

- **What AI helped write:** Initial multi-service FastAPI scaffolding (`gateway`, `catalog`, `inventory`, `checkout`, `notification`, `aiops`), dual DB/broker adapter boilerplate, OpenAPI and event JSON Schemas, Helm/Docker Compose manifests, the Ops Console HTML, and the initial pytest/chaos/load-test scripts.
- **What I verified directly:** Ran the `pytest` suite (including the 200-thread single-SKU concurrency test), the consumer-kill chaos test (`chaos/chaos_kill_consumer.py`), the local async spike benchmark (`loadtest/run_spike_test.py`), and a live `httpx` smoke test of the full `eval/setup → reserve → checkout → signed webhook → order` flow.
- **Real issues caught & fixed:**
  1. **Test schema initialization bug:** Initially 4 of 9 tests failed with `sqlite3.OperationalError: no such table: stores` because `reset_db_singleton()` didn't call `init_schema()` before `services.gateway.main` imported and seeded the DB at module load. Fixed in `shared/db.py`.
  2. **28× throughput bottleneck:** The first local spike benchmark ran at only `16.1 RPS` (`p95 = 29.5s`) because SQLite opened/closed a connection per query, `reserve_cart` ran synchronous outbox/projector polling inline, and every `INFO http_request` wrote to SQLite. Fixed by reusing a persistent WAL connection, moving projection purely to the background worker, and skipping `INFO http_request` DB log writes → jumped to **`450.0 RPS` (`p95 = 162.21ms`, `oversell_count = 0`)**.
  3. **Open demo/ops/order endpoints:** Security review found `/api/demo/trigger-webhook/{id}` could confirm orders for free, `/api/auth/token` minted arbitrary user JWTs, `GET /api/orders/{id}` had no auth, and `/api/ops/spike-config` allowed changing rate limits anonymously. Locked all demo/ops/token/AI Ops/internal routes behind `ADMIN_API_TOKEN` (fail-closed) and restricted `GET /api/orders/{id}` to the owner's JWT (or admin), keeping `/api/eval/setup` open per grader spec. Added `tests/test_security_auth.py` to enforce this.
  4. **Smoke-test script mismatch:** A PowerShell `Invoke-WebRequest` check hit a console buffer error and a second run reused `Idempotency-Key: smoke-k1` with a new reservation (correctly triggering `409`). Switched to a Python `httpx` check with a unique UUID key per run.
  5. **Leftover tooling/cache files:** Removed `.github/modernize/` hooks/telemetry scripts, `.pytest_cache/`, and `data/` before submission.
- **Honest scope gap:** PostgreSQL + Redis Streams (`docker-compose.yml` / Helm) and `k6` have not been executed locally because Docker, Postgres, Redis, and `k6` are not installed on this machine. All verified numbers above are from the SQLite WAL + SQLite partitioned-stream backend.

---

## See Also
- [`ARCHITECTURE.md`](ARCHITECTURE.md) — Consistency model, saga state machine, hardest race hit, broker trade-offs, and what breaks first at 10×.
