import http from "k6/http";
import { check, sleep } from "k6";
import { Counter } from "k6/metrics";

const BASE_URL = __ENV.BASE_URL || "http://127.0.0.1:8000";
const STORE_ID = __ENV.STORE_ID || "loadtest-store";
const PRODUCT_ID = __ENV.PRODUCT_ID || "loadtest-prod";
const INITIAL_STOCK = parseInt(__ENV.STOCK || "100", 10);
const USERS = parseInt(__ENV.USERS || "500", 10);

const reservedOk = new Counter("blinkut_reserved_ok");
const soldOut409 = new Counter("blinkut_sold_out_409");
const loadShed429 = new Counter("blinkut_load_shed_429");

export const options = {
  scenarios: {
    flash_spike: {
      executor: "ramping-arrival-rate",
      startRate: 100,
      timeUnit: "1s",
      preAllocatedVUs: 100,
      maxVUs: 500,
      stages: [
        { target: 500, duration: "10s" },
        { target: 1500, duration: "20s" },
        { target: 3000, duration: "15s" },
        { target: 0, duration: "5s" },
      ],
    },
  },
  thresholds: {
    http_req_duration: ["p(95)<400"],
    http_req_failed: ["rate<0.05"], // 409 & 429 are expected business outcomes checked below
  },
};

export function setup() {
  const res = http.post(
    `${BASE_URL}/api/eval/setup`,
    JSON.stringify({
      store_id: STORE_ID,
      product_id: PRODUCT_ID,
      stock: INITIAL_STOCK,
      users: USERS,
    }),
    { headers: { "Content-Type": "application/json" } }
  );
  check(res, { "setup status 200": (r) => r.status === 200 });
  return { users: res.json("users") };
}

export default function (data) {
  const user = data.users[__VU % data.users.length];
  const headers = {
    "Content-Type": "application/json",
    Authorization: `Bearer ${user.token}`,
  };

  // Mix of catalog reads (hot cached CQRS path) and reserve attempts
  if (__ITER % 3 === 0) {
    const cat = http.get(`${BASE_URL}/api/stores/${STORE_ID}/products`);
    check(cat, { "catalog 200 or 429": (r) => r.status === 200 || r.status === 429 });
    return;
  }

  const res = http.post(
    `${BASE_URL}/api/cart/reserve`,
    JSON.stringify({ store_id: STORE_ID, product_id: PRODUCT_ID, qty: 1 }),
    { headers, responseCallback: http.expectedStatuses(200, 409, 429) }
  );

  if (res.status === 200) reservedOk.add(1);
  else if (res.status === 409) soldOut409.add(1);
  else if (res.status === 429) {
    loadShed429.add(1);
    check(res, { "429 has Retry-After": (r) => !!r.headers["Retry-After"] });
  }
  sleep(0.05);
}

export function teardown() {
  const adminToken = __ENV.ADMIN_API_TOKEN || "";
  if (!adminToken) {
    console.log("Set ADMIN_API_TOKEN env var to run /api/internal/audit check in teardown.");
    return;
  }
  const audit = http.get(`${BASE_URL}/api/internal/audit`, {
    headers: { "X-Admin-Token": adminToken },
  });
  check(audit, { "oversell count is 0": (r) => r.json("oversell_count") === 0 });
  console.log("AUDIT RESULT:", audit.body);
}
