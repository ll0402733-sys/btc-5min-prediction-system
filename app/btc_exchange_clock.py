#!/usr/bin/env python3
"""Binance-synchronized phase clock shared by the BTC 5-minute system."""

from __future__ import annotations

import json
import time
from datetime import datetime
from pathlib import Path
from typing import Any

from btc_paths import CONTROL_DIR


STATUS_FILE = CONTROL_DIR / "proxy" / "status.json"
MAX_STATUS_AGE_SECONDS = 20.0
MAX_RTT_MS = 2_000.0
MAX_ABS_OFFSET_MS = 60_000.0


def _parse_epoch(value: Any) -> float | None:
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
    except (TypeError, ValueError):
        return None


def exchange_clock_status(
    now: float | None = None,
    *,
    status_file: Path | None = None,
) -> dict[str, Any]:
    """Return a validated public Binance server-time calibration snapshot."""
    local_now = time.time() if now is None else float(now)
    path = STATUS_FILE if status_file is None else Path(status_file)
    payload: dict[str, Any] | None = None
    error = "status_unreadable"
    for _ in range(3):
        try:
            candidate = json.loads(path.read_text(encoding="utf-8-sig"))
            if isinstance(candidate, dict):
                payload = candidate
                break
            error = "status_not_object"
        except FileNotFoundError:
            error = "status_missing"
        except (OSError, json.JSONDecodeError):
            error = "status_unreadable"
        time.sleep(0.01)
    if payload is None:
        return {
            "synced": False,
            "reason": error,
            "source": "dedicated_proxy_binance_server_time",
        }

    updated_epoch = _parse_epoch(payload.get("updated_at"))
    age_seconds = local_now - updated_epoch if updated_epoch is not None else None
    try:
        offset_ms = float(payload.get("binance_server_time_offset_ms"))
        rtt_ms = float(payload.get("health_latency_ms"))
    except (TypeError, ValueError):
        offset_ms = None
        rtt_ms = None

    checks = (
        (payload.get("operational") is True, "proxy_not_operational"),
        (
            age_seconds is not None
            and -5.0 <= age_seconds <= MAX_STATUS_AGE_SECONDS,
            "status_stale",
        ),
        (
            offset_ms is not None and abs(offset_ms) <= MAX_ABS_OFFSET_MS,
            "offset_invalid",
        ),
        (rtt_ms is not None and 0 <= rtt_ms <= MAX_RTT_MS, "rtt_invalid"),
    )
    reason = next((label for valid, label in checks if not valid), "ok")
    return {
        "synced": reason == "ok",
        "reason": reason,
        "source": "dedicated_proxy_binance_server_time",
        "offset_ms": offset_ms,
        "rtt_ms": rtt_ms,
        "midpoint_uncertainty_ms": (
            round(rtt_ms / 2, 3) if rtt_ms is not None else None
        ),
        "status_age_seconds": (
            round(age_seconds, 3) if age_seconds is not None else None
        ),
        "updated_at": payload.get("updated_at"),
    }


def exchange_time(
    now: float | None = None,
    *,
    require_sync: bool = False,
) -> float | None:
    """Return Binance-adjusted epoch time, or None when strict sync is absent."""
    local_now = time.time() if now is None else float(now)
    status = exchange_clock_status(local_now)
    if status.get("synced") is not True:
        return None if require_sync else local_now
    return local_now + float(status["offset_ms"]) / 1000.0
