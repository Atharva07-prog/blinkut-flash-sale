from __future__ import annotations

import os
import random
from locust import HttpUser, between, task


class FlashSaleUser(HttpUser):
    wait_time = between(0.01, 0.05)

    def on_start(self):
        self.store_id = os.getenv("STORE_ID", "loadtest-store")
        self.product_id = os.getenv("PRODUCT_ID", "loadtest-prod")
        uid = f"locust-{random.randint(1, 5000)}"
        admin_token = os.getenv("ADMIN_API_TOKEN", "")
        if admin_token:
            r = self.client.post("/api/auth/token", json={"user_id": uid}, headers={"X-Admin-Token": admin_token})
            self.token = r.json().get("token", "") if r.status_code == 200 else ""
        else:
            r = self.client.post(
                "/api/eval/setup",
                json={"store_id": self.store_id, "product_id": self.product_id, "stock": int(os.getenv("STOCK", "100")), "users": 1},
            )
            users = r.json().get("users", []) if r.status_code == 200 else []
            self.token = users[0]["token"] if users else ""
        self.headers = {"Authorization": f"Bearer {self.token}"}

    @task(3)
    def browse_catalog(self):
        self.client.get(f"/api/stores/{self.store_id}/products", name="GET /api/stores/:id/products")

    @task(2)
    def reserve_flash_item(self):
        with self.client.post(
            "/api/cart/reserve",
            json={"store_id": self.store_id, "product_id": self.product_id, "qty": 1},
            headers=self.headers,
            catch_response=True,
            name="POST /api/cart/reserve",
        ) as resp:
            if resp.status_code in (200, 409, 429):
                resp.success()
            else:
                resp.failure(f"Unexpected status {resp.status_code}")
