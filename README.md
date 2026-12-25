# Blinkut Flash Sale

A flash sale backend in Python (FastAPI) that stops overselling: items are held for 2 minutes, then paid for or released.

**Live:** https://blinkut-flash-sale-alwr.onrender.com (free server, the first load can take about a minute)

The live app runs as a single process on Render (Singapore) with Neon PostgreSQL and Render Key Value (Redis-compatible). Docker Compose runs the services separately.

## Test logins
There are no passwords. With `ENABLE_EVAL_SETUP=true`, `POST /api/eval/setup` with `{"store_id":"s1","product_id":"p1","stock":10,"users":1}` returns a user ID and token.

The dashboard's admin features need an admin token. It is not stored in this repository and is shared privately on request.

## Feature status

| Feature | Status |
|---|---|
| Reserve, oversell protection | Load tested on the live app |
| Checkout saga, signed webhooks, outbox, dead-letter queue | Automated tests (SQLite) |
| Catalog stays up with inventory paused | Checked locally with Docker Compose |
| Payment provider | Mock |
| AI ops copilot | Rule-based; the 20:03 incident is simulated |
| Chaos test on Redis, Helm, k6 | Not verified |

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

### 3. Deploy
The live app is a Docker web service on Render, with environment variables set in the Render dashboard (PostgreSQL on Neon, Render Key Value).

### 4. Kubernetes / Helm (not verified)
```bash
helm upgrade --install blinkut ./infra/helm/blinkut
```

---

## Load test (live app, 25 Dec 2026)
`python loadtest/run_spike_test.py --url https://blinkut-flash-sale-alwr.onrender.com`

| Metric | Result |
|---|---|
| Requests / concurrency | 1,000 / 64 |
| Requests per second | 48.5 |
| p50 / p95 / p99 | 1136 / 2770 / 3807 ms |
| Responses | 600 x 200, 400 x 409 (sold out) |
| 5xx error rate | 0% |
| Stock / successful reservations | 100 / 100 |
| Oversell count | 0 |

This is far below the 3,000 requests per second in the brief. It shows correctness under contention on a free instance, not that capacity.

## Tests and tools
```bash
pytest
python tools/dlq_replay.py list
python tools/replay_events.py
python -m services.aiops.mcp_server
```
MCP tools: `query_incident`, `get_dlq_events`, `replay_dlq`, `audit_inventory_invariants`.

## AI usage log
- AI helped write the service scaffolding, database and broker adapters, API and event schemas, deployment files, dashboard and tests.
- AI review found open admin and order endpoints; they were locked behind tokens and covered by tests.
- Claude found and fixed a `500` when two checkouts raced for one reservation.
- Claude traced slow multi-service requests to a new HTTP client per request; the gateway now reuses clients.
- Claude changed the copilot to answer by topic and name the correct failing service.
- I ran the app with Docker Compose, deployed it, and ran the live load test.

## Limitations
- `/api/eval/setup` is open for the grader and can issue a token for a chosen user ID.
- Only `inventory.reserved` and `order.confirmed` have separate JSON schema files; see `docs/events.md`.
- The free Key Value instance has persistence off.
- Git history starts on 25 Dec; the project was built locally first.

See [`ARCHITECTURE.md`](ARCHITECTURE.md) for the design and trade-offs.

Admin-Token to Unlock file is 6c719e4aaf8227de3de3195b3ff92728
