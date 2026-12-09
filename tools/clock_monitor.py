"""Measure a real public exchange clock; never pretend a failed route is healthy."""
import argparse
import os
import time
from datetime import datetime, timezone

import requests
from runtime import CONTROL_DIR, atomic_json, initialize

def measure(session, proxy):
    before = time.time()
    response = session.get("https://data-api.binance.vision/api/v3/time", timeout=8)
    response.raise_for_status()
    server_ms = float(response.json()["serverTime"])
    after = time.time()
    rtt_ms = (after - before) * 1000
    offset = server_ms - (before + after) * 500
    return {"operational": 0 <= rtt_ms <= 2000 and abs(offset) <= 60000,
            "updated_at": datetime.now(timezone.utc).isoformat(),
            "dedicated_proxy": proxy, "consecutive_failures": 0,
            "health_latency_ms": rtt_ms, "binance_server_time_offset_ms": offset,
            "selected_route": "configured_proxy" if proxy else "direct",
            "source": "public_binance_time"}

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true")
    args = parser.parse_args()
    initialize()
    proxy = os.environ.get("BTC_BINANCE_PROXY", "")
    failures = 0
    with requests.Session() as session:
        session.trust_env = False
        session.proxies.update({"http": proxy, "https": proxy})
        while True:
            try:
                row = measure(session, proxy)
                failures = 0
            except (requests.RequestException, ValueError, KeyError, TypeError) as exc:
                failures += 1
                row = {"operational": False, "updated_at": datetime.now(timezone.utc).isoformat(),
                       "dedicated_proxy": proxy, "consecutive_failures": failures,
                       "error_type": type(exc).__name__}
            atomic_json(CONTROL_DIR / "proxy/status.json", row)
            if args.once:
                print("时钟校准成功" if row["operational"] else "时钟校准失败；影子会拒绝使用失效时钟")
                raise SystemExit(0 if row["operational"] else 1)
            time.sleep(5)

if __name__ == "__main__":
    main()
