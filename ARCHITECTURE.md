# Blinkut Flash Sale — Architecture & Design Deep Dive

## 1. System Topology

```mermaid
flowchart LR
    Client["Mobile / Web Client & Grader"] -->|HTTPS + JWT| GW["API Gateway (:8000)<br/>Rate Limiter · Waiting Room · Circuit Breaker"]
    GW -->|"GET /products (cached)"| CAT["Catalog & Read Service (:8001)<br/>CQRS Read Model + L1/L2 Cache"]
    GW -->|"POST /cart/reserve"| INV["Inventory Service (:8002)<br/>Source of Truth + TTL + Outbox"]
    GW -->|"POST /checkout, /webhook"| CHK["Checkout Saga Service (:8003)<br/>Idempotency + Mock Payment + HMAC"]
    CHK -->|"confirm / release"| INV
    INV -->|Outbox Relay| BRK["Partitioned Event Stream<br/>Redis Streams / SQLite Streams (p0..p7)"]
    CHK -->|Outbox Relay| BRK
    BRK -->|Consumer Group| CAT
    BRK -->|Consumer Group| NOTIF["Notification Worker (:8004)<br/>Retries + DLQ"]
    BRK -->|Poison Events| DLQ["Dead-Letter Queue<br/>Replay Tool"]
    GW --> OBS["Prometheus RED + Structured Logs"]
    OBS --> AI["AI Ops Copilot & MCP Server (:8005)"]
```

## Data model

| Table | Holds |
|---|---|
| `stores`, `products` | Catalog |
| `inventory` | Stock per store and product (available, reserved, confirmed, total, version) |
| `reservations` | Held items with an expiry |
| `orders`, `order_timeline` | One order per reservation, and its status history |
| `idempotency_keys`, `webhook_receipts` | Block duplicate requests |
| `outbox_events`, `processed_events`, `dlq_events` | Event delivery and dead letters |
| `catalog_read_model` | Fast read copy of stock |

## 2. Consistency Model

Blinkut intentionally uses **hybrid consistency** — strong where money/stock is lost, eventual where reads must survive massive spikes:

| Domain | Consistency | Mechanism |
| --- | --- | --- |
| Inventory (`available_stock`, `reserved_stock`, `confirmed_stock`) | **Strong (Linearizable per SKU-store)** | Single-row transaction: `SELECT ... FOR UPDATE` (PostgreSQL) / `BEGIN IMMEDIATE` (SQLite) + atomic `UPDATE ... WHERE available_stock >= qty` + `CHECK (available_stock >= 0)` |
| Outbox event creation | **Atomic with state mutation** | Written in the exact same DB transaction as inventory/order updates (zero dual writes) |
| Catalog Read Model | **Eventual (sub-second lag)** | Projected asynchronously from partitioned event stream; monotonic `version` guard drops stale updates |
| Checkout Idempotency | **Strong per `(user_id, Idempotency-Key)`** | Unique PK inside DB write transaction + request SHA-256 hash mismatch returns `409` |
| Webhook Deduplication | **At-most-once side effects** | `webhook_receipts` PK on `event_id` + terminal-state guard prevents double confirm or double refund |

## 3. Checkout Saga State Machine

```mermaid
stateDiagram-v2
    [*] --> RESERVED: POST /api/cart/reserve (TTL 120s)
    RESERVED --> PENDING_PAYMENT: POST /api/checkout (Idempotency-Key)
    RESERVED --> EXPIRED: TTL Sweeper releases stock
    PENDING_PAYMENT --> CONFIRMED: Signed payment.succeeded webhook → inventory.confirm
    PENDING_PAYMENT --> FAILED: Signed payment.failed webhook → inventory.release (compensation)
    PENDING_PAYMENT --> FAILED: Late webhook after expiry → refund-required flag
    CONFIRMED --> [*]
    FAILED --> [*]
    EXPIRED --> [*]
```

## 4. Transactional Outbox & Per-Product Ordering

1. Inventory mutates `(store_id, product_id)` and increments `version` monotonically.
2. Inside the **same transaction**, it appends the event envelope to `outbox_events` with `status = 'PENDING'`.
3. The background **Outbox Relay** polls `PENDING` rows ordered by `seq ASC`, publishes to partition `sha256(product_id)[:4] % STREAM_PARTITIONS`, and marks them `PUBLISHED`.
4. All mutations for a given `product_id` therefore land on the **same stream partition in commit order**.
5. Consumers store `(consumer_group, event_id)` in `processed_events` atomically with their projection/side effect, making redelivery safe.
6. Any message failing `CONSUMER_MAX_RETRIES` (default 3) is routed to `dlq_events` / `blinkut:dlq` and acked so it never head-of-line blocks healthy events.

## 5. Spike Protection & Graceful Degradation

When 3,000+ RPS hit at 8:00 PM:
1. **Token-Bucket Rate Limiter**: caps burst traffic at the edge; excess gets `429 Too Many Requests` with `Retry-After`.
2. **Flash Waiting Room**: caps concurrent in-flight reserve requests against the inventory database, smoothing spikes into steady throughput.
3. **Circuit Breaker**: if inventory experiences repeated failures/timeouts, the breaker opens (`OPEN`), shedding reserve writes immediately while **Catalog continues serving cached read-model responses** with `X-Catalog-Degraded: true`.
4. **Versioned L1/L2 Cache**: serves hot `GET /api/stores/:storeId/products` straight from memory/Redis; invalidated immediately when the catalog consumer applies an inventory event for that store.

## 6. Walkthrough Q&A Notes

### Why Redis Streams over Kafka / RabbitMQ / SQS?
- **Operational simplicity**: Single lightweight binary with optional `AOF` durability (off on the free live instance), consumer groups (`XREADGROUP`), explicit acks (`XACK`), pending entry tracking (`XPENDING`), and claim recovery (`XAUTOCLAIM`) — and it doubles as our L2 catalog cache.
- **Trade-off**: Kafka/Redpanda shines for multi-TB long-term retention, higher fan-out consumer counts, and tiered storage. Because we isolate broker operations behind `shared/broker.py`, swapping to Kafka/Redpanda requires only a new adapter class without touching any service logic.

### Hardest Race Condition Hit
1. **SQLite/DB write contention + duplicate concurrent checkout**: Under high concurrency, two requests with the same `Idempotency-Key` could both pass the initial read check and race to create two orders. We fixed it by re-checking `idempotency_keys` **inside the serialized write transaction** and placing a `UNIQUE` constraint on `orders.reservation_id`.
2. **Two checkouts, one reservation:** with different keys, both could see no order and both insert. The `UNIQUE` constraint rejected one with a `500`; it now returns the existing order.
3. **Late payment webhook vs TTL expiry**: If a reservation expires at `t=120s` and the payment webhook arrives at `t=121s`, confirming would oversell a released unit. Our saga catches the invalid reservation state and records `COMPENSATION_REFUND_NEEDED` rather than ever overselling.

### What Breaks First at 10× Scale (30,000 RPS)?
1. **Single hot row lock** (`store-001:prod-diwali-lights`): Row-level locking serializes all concurrent reservations on the exact same SKU/store.
   - *Fix*: **Inventory sharding / bucketed counters** (split 1,000 units into 10 shards of 100 units; route reserves across shards via consistent hash/random probe, merge on read).
2. **Outbox polling table growth & lock contention**: Polling `WHERE status = 'PENDING'` on one table becomes noisy at 30k writes/sec.
   - *Fix*: Partition `outbox_events`, use `SKIP LOCKED` multi-relay workers, or adopt **Debezium CDC** reading Postgres WAL directly.
3. **In-memory gateway rate limiter / waiting room state**: Per-pod token buckets drift across replicas.
   - *Fix*: Move rate limiting and waiting-room admission queues to atomic Redis Lua scripts (or Envoy/API gateway cluster-wide quota service).
4. **Catalog L1 cache invalidation storm**: Invalidating a whole store key on every single reserve causes low hit rates during a flash drop.
   - *Fix*: Serve slightly stale counts (1–2s micro-TTL) on catalog reads while enforcing exact stock strictly on `POST /api/cart/reserve`.
