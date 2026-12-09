"""Download closed public 1m candles; these are not historical executable quotes."""
import argparse
import os
import time
from datetime import datetime, timezone

import requests
from runtime import DATA_DIR, append_row, initialize

def timestamp(value):
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("UTC offset required, e.g. 2026-12-01T00:00:00Z")
    return int(parsed.timestamp() * 1000)

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--start", required=True)
    parser.add_argument("--end", required=True, help="exclusive UTC bound")
    args = parser.parse_args()
    start, end = timestamp(args.start), timestamp(args.end)
    if start >= end or start % 60000 or end % 60000:
        parser.error("start/end must be minute-aligned, with start < end")
    if end > int(time.time() // 60) * 60000:
        parser.error("end must exclude the currently open candle")
    initialize()
    path = DATA_DIR / "public" / f"backfill-{start}-{end}.jsonl"
    if path.exists():
        parser.error("this range already has an output file; use a new range or inspect it first")
    count = 0
    with requests.Session() as session:
        session.trust_env = False
        proxy = os.environ.get("BTC_BINANCE_PROXY", "")
        session.proxies.update({"http": proxy, "https": proxy})
        while start < end:
            response = session.get("https://data-api.binance.vision/api/v3/klines",
                                   params={"symbol": "BTCUSDT", "interval": "1m", "startTime": start,
                                           "endTime": end - 1, "limit": 1000}, timeout=15)
            response.raise_for_status()
            rows = response.json()
            if not isinstance(rows, list) or not rows:
                raise RuntimeError("missing public candle range; output remains partial")
            for row in rows:
                if int(row[0]) != start:
                    raise RuntimeError("candle gap detected; output remains partial")
                append_row(path, {"schema": "btc_public_v1", "source": "binance_spot_rest_backfill",
                                  "synthetic": False, "symbol": "BTCUSDT", "kind": "kline_1m",
                                  "received_at_ms": int(time.time() * 1000), "event_time_ms": None,
                                  "open_time_ms": int(row[0]), "close_time_ms": int(row[6]), "closed": True,
                                  "open": row[1], "high": row[2], "low": row[3], "close": row[4], "volume": row[5]})
                start += 60000
                count += 1
            time.sleep(.2)
    print(f"已保存 {count} 根历史现货 K 线: {path}")

if __name__ == "__main__":
    main()
