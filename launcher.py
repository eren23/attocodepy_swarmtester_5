#!/usr/bin/env python3
"""
Launcher — starts all 8 services (2 coordinators + 6 shards) on localhost.

    python launcher.py          # start everything, Ctrl-C to stop
    python launcher.py --wait   # also wait for every service to be healthy
"""

from __future__ import annotations

import argparse
import atexit
import os
import signal
import subprocess
import sys
import time

import httpx

from src.config import NODES
from src.chaos_state import PROXY_PORT

# ---------------------------------------------------------------------------
# Resolve which uvicorn module to run for each role
# ---------------------------------------------------------------------------
_APP_MODULE = {
    "coordinator": "src.coordinator:app",
    "shard": "src.shard:app",
}

CHAOS_PROXY_MODULE = "src.chaos_proxy:app"


def _launch_node(node_id: str) -> subprocess.Popen:
    cfg = NODES[node_id]
    module = _APP_MODULE[cfg["role"]]
    env = {**os.environ, "NODE_ID": node_id}
    cmd = [
        sys.executable, "-m", "uvicorn", module,
        "--host", cfg["host"],
        "--port", str(cfg["port"]),
        "--log-level", "warning",
    ]
    proc = subprocess.Popen(cmd, env=env)
    return proc


def _launch_chaos_proxy() -> subprocess.Popen:
    cmd = [
        sys.executable, "-m", "uvicorn", CHAOS_PROXY_MODULE,
        "--host", "127.0.0.1",
        "--port", str(PROXY_PORT),
        "--log-level", "warning",
    ]
    return subprocess.Popen(cmd)


def _health_check_url(url: str, retries: int = 20, delay: float = 0.3) -> bool:
    for _ in range(retries):
        try:
            r = httpx.get(url, timeout=1.0)
            if r.status_code == 200:
                return True
        except Exception:
            pass
        time.sleep(delay)
    return False


def _health_check(node_id: str, retries: int = 20, delay: float = 0.3) -> bool:
    cfg = NODES[node_id]
    url = f"http://{cfg['host']}:{cfg['port']}/health"
    return _health_check_url(url, retries, delay)


def main() -> None:
    parser = argparse.ArgumentParser(description="Launch the KV-store cluster")
    parser.add_argument("--wait", action="store_true", help="Wait for all services to be healthy")
    args = parser.parse_args()

    procs: dict[str, subprocess.Popen] = {}

    def _cleanup():
        for nid, p in procs.items():
            if p.poll() is None:
                p.terminate()
        for nid, p in procs.items():
            p.wait(timeout=5)

    atexit.register(_cleanup)
    signal.signal(signal.SIGINT, lambda *_: sys.exit(0))
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))

    shard_ids = [nid for nid, c in NODES.items() if c["role"] == "shard"]
    coord_ids = [nid for nid, c in NODES.items() if c["role"] == "coordinator"]

    # Start chaos proxy first (coordinators route through it)
    print("Starting chaos proxy …")
    procs["chaos-proxy"] = _launch_chaos_proxy()
    print(f"  {'chaos-proxy':16s}  →  http://127.0.0.1:{PROXY_PORT}")

    print("Starting shards …")
    for nid in shard_ids:
        cfg = NODES[nid]
        procs[nid] = _launch_node(nid)
        print(f"  {nid:16s}  →  http://{cfg['host']}:{cfg['port']}")

    print("Starting coordinators …")
    for nid in coord_ids:
        cfg = NODES[nid]
        procs[nid] = _launch_node(nid)
        print(f"  {nid:16s}  →  http://{cfg['host']}:{cfg['port']}")

    if args.wait:
        print("Waiting for health checks …")
        all_ok = True

        proxy_ok = _health_check_url(f"http://127.0.0.1:{PROXY_PORT}/health")
        status = "OK" if proxy_ok else "FAIL"
        print(f"  {'chaos-proxy':16s}  {status}")
        if not proxy_ok:
            all_ok = False

        for nid in list(shard_ids) + list(coord_ids):
            ok = _health_check(nid)
            status = "OK" if ok else "FAIL"
            print(f"  {nid:16s}  {status}")
            if not ok:
                all_ok = False
        if not all_ok:
            print("Some services failed to start — check logs above.")
            sys.exit(1)
        print("All services healthy.")
    else:
        # Brief pause so uvicorn has time to bind
        time.sleep(1.5)
        print("All services launched (use --wait to verify health).")

    print("Press Ctrl-C to stop all services.")
    # Block until a child exits or we receive a signal
    try:
        while True:
            for nid, p in list(procs.items()):
                ret = p.poll()
                if ret is not None:
                    print(f"  {nid} exited with code {ret}")
                    del procs[nid]
            if not procs:
                break
            time.sleep(1)
    except (KeyboardInterrupt, SystemExit):
        pass


if __name__ == "__main__":
    main()
