"""Read-only Predict orderbook stream. Never submits, signs, or retries orders."""

from __future__ import annotations

import asyncio
import json
import math
import threading
import time
from typing import Any

from websockets.asyncio.client import connect

from btc_exchange_clock import exchange_clock_status
from predict_execution import PROXY_URL


WS_URL = "wss://ws.predict.fun/ws"
MAX_RECEIVE_AGE_MS = 750
MAX_SERVER_AGE_MS = 1000
MAX_FUTURE_MS = 300


def valid_book(data: Any, market_id: int) -> bool:
    if not isinstance(data, dict) or data.get("marketId") != market_id:
        return False
    if not isinstance(data.get("updateTimestampMs"), int):
        return False
    for side in ("asks", "bids"):
        levels = data.get(side)
        if not isinstance(levels, list):
            return False
        for level in levels:
            if not isinstance(level, list) or len(level) != 2:
                return False
            try:
                price, quantity = map(float, level)
            except (TypeError, ValueError, OverflowError):
                return False
            if not (math.isfinite(price) and 0 < price < 1
                    and math.isfinite(quantity) and quantity > 0):
                return False
    return True


class PredictOrderbookWS:
    def __init__(self, api_key: str, *, proxy_url: str = PROXY_URL):
        self._api_key = api_key
        self._proxy_url = proxy_url
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._market_id: int | None = None
        self._book: dict[str, Any] | None = None
        self._received_at = 0.0
        self._thread = threading.Thread(target=self._run, name="predict-orderbook-ws", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def close(self) -> None:
        self._stop.set()
        if self._thread.is_alive():
            self._thread.join(timeout=2.0)

    def set_market(self, market_id: int | None) -> None:
        with self._lock:
            if market_id != self._market_id:
                self._market_id = market_id
                self._book = None
                self._received_at = 0.0

    def snapshot(self, market_id: int) -> tuple[dict[str, Any] | None, float | None, str]:
        with self._lock:
            if market_id != self._market_id:
                return None, None, "market_mismatch"
            book = self._book
            received_at = self._received_at
        if book is None:
            return None, None, "not_ready"
        receive_age_ms = (time.monotonic() - received_at) * 1000
        if receive_age_ms < 0 or receive_age_ms > MAX_RECEIVE_AGE_MS:
            return None, round(receive_age_ms, 1), "stale_receive"
        clock = exchange_clock_status()
        if clock.get("synced") is not True:
            return None, round(receive_age_ms, 1), "clock_unsynced"
        server_age_ms = (time.time() * 1000 + float(clock["offset_ms"])
                         - book["updateTimestampMs"])
        if not -MAX_FUTURE_MS <= server_age_ms <= MAX_SERVER_AGE_MS:
            return None, round(receive_age_ms, 1), "stale_server"
        return {"success": True, "data": book}, round(receive_age_ms, 1), "ok"

    def _accept(self, message: dict[str, Any], subscribed_market: int) -> None:
        if message.get("type") != "M" or message.get("topic") != f"predictOrderbook/{subscribed_market}":
            return
        data = message.get("data")
        if not valid_book(data, subscribed_market):
            return
        with self._lock:
            if self._market_id == subscribed_market:
                if self._book is None or data["updateTimestampMs"] >= self._book["updateTimestampMs"]:
                    self._book = data
                    self._received_at = time.monotonic()

    def _run(self) -> None:
        asyncio.run(self._serve())

    async def _serve(self) -> None:
        retry_seconds = 1.0
        while not self._stop.is_set():
            with self._lock:
                market_id = self._market_id
            if market_id is None:
                await asyncio.sleep(0.25)
                continue
            try:
                async with connect(
                    WS_URL,
                    additional_headers={"x-api-key": self._api_key},
                    proxy=self._proxy_url,
                    open_timeout=5,
                    close_timeout=1,
                    ping_interval=None,
                ) as socket:
                    await socket.send(json.dumps({
                        "method": "subscribe", "requestId": 1,
                        "params": [f"predictOrderbook/{market_id}"],
                    }))
                    retry_seconds = 1.0
                    while not self._stop.is_set():
                        with self._lock:
                            if self._market_id != market_id:
                                break
                        try:
                            frame = await asyncio.wait_for(socket.recv(), timeout=0.5)
                        except asyncio.TimeoutError:
                            continue
                        message = json.loads(frame)
                        if not isinstance(message, dict):
                            continue
                        if message.get("type") == "M" and message.get("topic") == "heartbeat":
                            await socket.send(json.dumps({"method": "heartbeat", "data": message.get("data")}))
                        elif message.get("type") == "R" and message.get("success") is False:
                            break
                        else:
                            self._accept(message, market_id)
            except Exception:
                # Never log network exception text: it may contain handshake details.
                pass
            with self._lock:
                if self._market_id == market_id:
                    self._book = None
                    self._received_at = 0.0
            if self._market_id == market_id:
                await asyncio.sleep(retry_seconds)
                retry_seconds = min(retry_seconds * 2, 8.0)
