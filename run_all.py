"""Launcher for Blinkut Flash Sale.

Usage:
    python run_all.py                 # Unified single-port mode on :8000 (best for free cloud deploy)
    python run_all.py --mode multi    # Spawns 6 independent microservice OS processes (:8000-:8005)
"""
from __future__ import annotations

import argparse
import os
import signal
import subprocess
import sys
import time


def run_unified(port: int) -> None:
    os.environ["GATEWAY_MODE"] = "unified"
    import uvicorn

    uvicorn.run("services.gateway.main:app", host="0.0.0.0", port=port, log_level="info")


def run_multi() -> None:
    specs = [
        ("inventory", "services.inventory.main:app", 8002, {}),
        ("catalog", "services.catalog.main:app", 8001, {}),
        ("checkout", "services.checkout.main:app", 8003, {}),
        ("notification", "services.notification.main:app", 8004, {}),
        ("aiops", "services.aiops.main:app", 8005, {}),
        ("gateway", "services.gateway.main:app", int(os.getenv("PORT", "8000")), {"GATEWAY_MODE": "proxy"}),
    ]
    procs: list[tuple[str, subprocess.Popen]] = []
    try:
        for name, target, port, extra_env in specs:
            env = os.environ.copy()
            env.update(extra_env)
            print(f"[blinkut] Starting {name} on port {port}...")
            p = subprocess.Popen(
                [sys.executable, "-m", "uvicorn", target, "--host", "0.0.0.0", "--port", str(port)],
                env=env,
            )
            procs.append((name, p))
            time.sleep(0.35)
        print("[blinkut] All 6 services running. Open http://127.0.0.1:8000")
        while True:
            time.sleep(1.0)
    except KeyboardInterrupt:
        print("\n[blinkut] Shutting down services...")
        for name, p in procs:
            try:
                p.send_signal(signal.SIGTERM)
            except Exception:
                pass
        for _, p in procs:
            try:
                p.wait(timeout=5)
            except Exception:
                p.kill()


if __name__ == "__main__":
    try:
        from dotenv import load_dotenv

        load_dotenv()
    except ImportError:
        pass
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", choices=["unified", "multi"], default=os.getenv("RUN_MODE", "unified"))
    parser.add_argument("--port", type=int, default=int(os.getenv("PORT", "8000")))
    args = parser.parse_args()
    admin_status = "configured" if os.getenv("ADMIN_API_TOKEN", "").strip() else "NOT SET (admin/demo routes locked with 403)"
    print(f"[blinkut] mode={args.mode} port={args.port} ADMIN_API_TOKEN={admin_status}")
    if args.mode == "multi":
        run_multi()
    else:
        run_unified(args.port)
