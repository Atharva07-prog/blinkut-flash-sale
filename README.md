## Live deployment
https://blinkut-flash-sale-alwr.onrender.com

Runs as a single process on Render (free plan, Singapore) with Neon PostgreSQL and Redis-compatible Render Key Value. Docker Compose runs the services separately.

## Load test (live deployment, 25 Dec 2026)
`python loadtest/run_spike_test.py --url https://blinkut-flash-sale-alwr.onrender.com`

| Metric | Result |
|---|---|
| Requests / concurrency | 1,000 / 64 |
| Requests per second | 48.5 |
| p50 / p95 / p99 | 1136 / 2770 / 3807 ms |
| Responses | 600 × 200, 400 × 409 (sold out) |
| 5xx error rate | 0% |
| Stock / successful reservations | 100 / 100 |
| Oversell count | 0 |

This is far below the 3,000 requests per second in the brief. The test shows correctness under contention on a free instance, not that capacity.