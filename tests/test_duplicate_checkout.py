def test_stale_read_duplicate_checkout_returns_existing_order(tmp_path, monkeypatch):
    """Covers the race: two requests both see no order, then both insert."""
    from fastapi.testclient import TestClient

    from shared.config import Settings
    from shared.db import Database, reset_db_singleton

    path = str(tmp_path / "dup.db")
    monkeypatch.setenv("SQLITE_PATH", path)
    monkeypatch.setenv("ENABLE_EVAL_SETUP", "true")
    reset_db_singleton(Database(Settings(db_backend="sqlite", sqlite_path=path)))

    from services.gateway.main import create_gateway_app

    app = create_gateway_app(mode="unified", start_workers=False)
    with TestClient(app) as client:
        users = client.post("/api/eval/setup", json={"store_id": "dup-s", "product_id": "dup-p", "stock": 3, "users": 1}).json()["users"]
        headers = {"Authorization": f"Bearer {users[0]['token']}"}
        res = client.post("/api/cart/reserve", json={"store_id": "dup-s", "product_id": "dup-p", "qty": 1}, headers=headers).json()["reservation_id"]
        saga = app.state.saga
        first = client.post("/api/checkout", json={"reservation_id": res}, headers={**headers, "Idempotency-Key": "dup-1"}).json()

        real = saga.db.fetchone
        skipped = []

        def stale(sql, params=()):
            if "FROM orders WHERE reservation_id" in sql and not skipped:
                skipped.append(1)
                return None
            return real(sql, params)

        saga.db.fetchone = stale
        try:
            second = client.post("/api/checkout", json={"reservation_id": res}, headers={**headers, "Idempotency-Key": "dup-2"})
        finally:
            saga.db.fetchone = real
        assert second.status_code == 200
        assert second.json()["id"] == first["id"]
