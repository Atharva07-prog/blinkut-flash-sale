# Blinkut Event Backbone & Schemas

All domain events use a versioned JSON envelope published **atomically via the transactional outbox** (`outbox_events` table) and relayed to partitioned streams (`blinkut:events:p{partition}`) keyed by `hash(product_id) % STREAM_PARTITIONS`.

## Common Envelope (`schema_version: "1.0"`)

```json
{
  "event_id": "evt_<uuidhex>",
  "event_type": "inventory.reserved",
  "schema_version": "1.0",
  "occurred_at": "2026-12-21T20:00:00.123456+00:00",
  "aggregate_type": "reservation",
  "aggregate_id": "res_...",
  "partition_key": "store-001:prod-diwali-lights",
  "store_id": "store-001",
  "product_id": "prod-diwali-lights",
  "version": 42,
  "correlation_id": "cid-...",
  "payload": {}
}
```

## Ordering & Idempotency Guarantees
- **Ordering per product**: `partition_id = sha256(product_id)[:4] % STREAM_PARTITIONS`. Every event for a product lands on the same partition in commit order.
- **Monotonic version guard**: Catalog read model ignores any event where `event.version < current_read_model.version`.
- **Idempotent consumers**: Every consumer records `(consumer_group, event_id)` inside `processed_events` in the same DB transaction as its state update.
- **Replayability**: `tools/replay_events.py` wipes `catalog_read_model` and replays `stream_events` from offset 0.
- **Dead-letter queue (DLQ)**: Poison events failing `CONSUMER_MAX_RETRIES` (default 3) route to `dlq_events` / `blinkut:dlq` and can be replayed via `tools/dlq_replay.py`.

## Event Types

| Event Type | Producer | Consumers | Purpose |
| --- | --- | --- | --- |
| `inventory.stock_seeded` | Inventory | Catalog | Initializes/resets stock snapshot for `(store_id, product_id)` |
| `inventory.reserved` | Inventory | Catalog | Decrements available stock, increments reserved stock |
| `inventory.confirmed` | Inventory | Catalog | Moves reserved -> confirmed stock & records sales velocity |
| `inventory.released` | Inventory | Catalog, Notification | Returns reserved stock to available (compensation or TTL expiry) |
| `order.created` | Checkout | Audit/Analytics | Records saga start in `PENDING_PAYMENT` |
| `order.confirmed` | Checkout | Notification | Sends customer confirmation push/email |
| `order.failed` | Checkout | Notification | Sends failure/refund notice after compensation |
| `payment.succeeded` | Checkout | Analytics | Records verified webhook payment success |
| `payment.failed` | Checkout | Notification, Analytics | Records declined payment triggering compensation |

JSON Schema files for each event are in [`docs/event-schemas/`](./event-schemas/).
