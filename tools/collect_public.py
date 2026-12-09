"""Collect public BTC spot events. No credentials, wallet or trading imports."""
from __future__ import annotations
import argparse
import asyncio
import json
import os
import time
from datetime import datetime, timezone

import websockets
from runtime import DATA_DIR, append_row, initialize

WS = "wss://data-stream.binance.vision:443/stream?streams=btcusdt@depth20@100ms/btcusdt@aggTrade/btcusdt@kline_1m"

def normalize(message, received_ms):
    data, stream = message.get("data", {}), message.get("stream", "")
    base = {"schema": "btc_public_v1", "source": "binance_spot_ws", "symbol": "BTCUSDT",
            "received_at_ms": received_ms, "event_time_ms": data.get("E"), "synthetic": False}
    if stream == "btcusdt@aggTrade":
        return dict(base, kind="trade", trade_id=int(data["a"]), price=str(data["p"]),
                    quantity=str(data["q"]), trade_time_ms=int(data["T"]), buyer_is_maker=bool(data["m"]))
    if stream == "btcusdt@depth20@100ms":
        return dict(base, kind="depth20", last_update_id=int(data["lastUpdateId"]),
                    bids=data["bids"][:20], asks=data["asks"][:20])
    if stream == "btcusdt@kline_1m":
        k = data["k"]
        return dict(base, kind="kline_1m", open_time_ms=int(k["t"]), close_time_ms=int(k["T"]),
                    open=str(k["o"]), high=str(k["h"]), low=str(k["l"]), close=str(k["c"]),
                    volume=str(k["v"]), closed=bool(k["x"]))
    return None

async def collect(seconds, max_events):
    count, reconnects = 0, 0
    deadline = time.monotonic() + seconds if seconds else None
    while deadline is None or time.monotonic() < deadline:
        try:
            remaining = max(.01, deadline - time.monotonic()) if deadline else None
            async with asyncio.timeout(remaining):
                async with websockets.connect(WS, proxy=os.environ.get("BTC_BINANCE_PROXY") or None,
                                              open_timeout=10, ping_interval=20, ping_timeout=20) as socket:
                    async for raw in socket:
                        row = normalize(json.loads(raw), int(time.time() * 1000))
                        if row is None:
                            continue
                        day = datetime.now(timezone.utc).strftime("%Y-%m-%d")
                        append_row(DATA_DIR / "public" / f"spot-{day}.jsonl", row)
                        count += 1
                        if max_events and count >= max_events:
                            return count
        except TimeoutError:
            if deadline and time.monotonic() >= deadline:
                break
            reconnects += 1
            print("建立行情连接超时，等待重连；请检查网络路由。", flush=True)
        except (OSError, websockets.WebSocketException, ValueError, KeyError) as exc:
            reconnects += 1
            print(f"行情连接中断，等待重连: {type(exc).__name__}", flush=True)
        wait = min(30, 2 ** min(reconnects, 5))
        if deadline:
            wait = min(wait, max(0, deadline - time.monotonic()))
        await asyncio.sleep(wait)
    return count

def demo():
    path = DATA_DIR / "public/demo.jsonl"
    # Fixed synthetic examples; never included in real performance statistics.
    for i in range(10):
        append_row(path, {"schema": "btc_public_v1", "source": "synthetic_demo", "synthetic": True,
                          "symbol": "BTCUSDT", "kind": "trade", "received_at_ms": 1700000000000 + i * 1000,
                          "event_time_ms": 1700000000000 + i * 1000, "trade_time_ms": 1700000000000 + i * 1000,
                          "trade_id": i, "price": str(30000 + i), "quantity": "0.01", "buyer_is_maker": False})
    print(f"已写入10条合成示例: {path}")

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--seconds", type=float, default=60, help="0 means continuous")
    parser.add_argument("--max-events", type=int, default=0)
    parser.add_argument("--demo", action="store_true")
    args = parser.parse_args()
    if args.seconds < 0 or args.max_events < 0:
        parser.error("limits must be non-negative")
    initialize()
    if args.demo:
        demo()
        return
    count = asyncio.run(collect(args.seconds, args.max_events))
    print(f"本次新增公开行情: {count} 条")
    if not count:
        raise SystemExit(1)

if __name__ == "__main__":
    main()
