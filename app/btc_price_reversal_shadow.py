#!/usr/bin/env python3
"""Comprehensive R30 0-20U BTC price-reversal shadow; it never submits a trade.

The process consumes the existing local Binance Spot hand-off.  R60 is a
read-only trajectory anchor.  At R30 it reads one genuine Predict executable
2U orderbook quote for the trailing outcome only when the absolute opening
distance is at most 20U, then joins the result to the matching official
Predict RESOLVED settlement, while Binance remains the trajectory reference.
It never loads a private key or signs an order.
"""

from __future__ import annotations

import argparse
import csv
import gc
import hashlib
import json
import math
import msvcrt
import os
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterable

from websockets.sync.client import connect as websocket_connect

from btc_live_execution import BinanceOfficialResultClient, LiveSafetyError
from btc_paths import CONTROL_LOGS_DIR, DATA_DIR, REPORTS_DIR
from predict_execution import PredictReadOnlyClient


VERSION = "price_reversal_d00_20_predict_shadow_v6_official_result"
EXECUTION_MODEL = "predict_read_only_orderbook_d00_20_no_submission_v2"
TRAJECTORY_SCHEMA = "r30_distance_trajectory_crossing_v1"
REAL_DATA_AUDIT_SCHEMA = "reversal_real_data_hard_gate_v1"
D00_20_RESEARCH_SCHEMA = "reversal_d00_20_predict_forward_v1"
D00_20_ANALYSIS_PHASE = "d00_20_forward_validation"
R30_REFINED_FORWARD_SCHEMA = "r30_down_no_cross_d10_20_regime_forward_v1"
PROFITABILITY_RESEARCH_SCHEMA = "reversal_profitability_research_v1"
PROFITABILITY_ANALYSIS_PHASE = "profitability_forward_validation"
FORWARD_ANALYSIS_PHASE = "forward_validation"
DISCOVERY_ANALYSIS_PHASE = "historical_discovery"
FEED_STATE = CONTROL_LOGS_DIR / "btc_spot_prediction_feed.json"
OUTPUT_LOG = CONTROL_LOGS_DIR / "price_reversal_predict_shadow.jsonl"
TRAJECTORY_LOG = CONTROL_LOGS_DIR / "price_reversal_predict_trajectory_observations.jsonl"
OUTPUT_STATE = CONTROL_LOGS_DIR / "price_reversal_predict_shadow_state.json"
OUTPUT_REPORT = REPORTS_DIR / "price_reversal_predict_shadow_report.txt"
PROFITABILITY_EXPERIMENT_LOG = (
    CONTROL_LOGS_DIR / "price_reversal_profitability_experiments.jsonl"
)
LOCK_FILE = CONTROL_LOGS_DIR / "price_reversal_shadow.lock"
OFFICIAL_LEDGER = DATA_DIR / "rule_research_trades.jsonl"
SNAPSHOT_CSV = DATA_DIR / "btc_5min_snapshots.csv"
PROXY_STATUS = CONTROL_LOGS_DIR.parent / "proxy" / "status.json"
REQUIRED_BINANCE_PROXY = os.environ.get("BTC_BINANCE_PROXY", "")
RAW_TRAJECTORY_SCHEMA = "price_reversal_raw_trajectory_v1"
RAW_TRAJECTORY_DIR = DATA_DIR / "price_reversal_raw_trajectory"
RAW_TRAJECTORY_STATE = CONTROL_LOGS_DIR / "price_reversal_raw_trajectory_state.json"
STAKE_USDT = Decimal("2.0")
QUOTE_SLIPPAGE_BPS = 200
POLL_SECONDS = 0.20
QUOTE_TIMING_SCHEMA = "r30_prefetch_timing_v1"
QUOTE_PREFETCH_WINDOW_SECONDS = (45.0, 50.0)
MAINTENANCE_GUARD_SECONDS = 65.0
PREDICT_SETTLEMENT_BATCH_SIZE = 64
HISTORY_MAINTENANCE = {
    "schema": "r30_history_io_v1", "read_open_failures": 0, "tasks": {},
}
OBSERVATION_SUMMARY_FIELDS = frozenset({
    "observation_id", "market_id", "node", "status", "reason", "analysis_phase",
})
MAX_FEED_AGE_SECONDS = 1.50
TRIGGER_EARLY_SECONDS = 1.25
TRIGGER_LATE_SECONDS = 2.50
RAW_CAPTURE_WARMUP_SECONDS = 125.0
RAW_CAPTURE_CANONICAL_SECONDS = 120.0
RAW_CAPTURE_END_SECONDS = -2.0
RAW_EXPECTED_INTERVAL_MS = 200.0
RAW_EXPECTED_CANONICAL_SAMPLES = 601
RAW_FLUSH_SECONDS = 1.0
RAW_BUFFER_MAX = 5000
DIRECT_RAW_WS = "wss://stream.binance.com:443/ws/btcusdt@depth20@100ms"
DIRECT_RAW_MIN_INTERVAL_MS = 180
DIRECT_RAW_FALLBACK_AFTER_MS = 1500
PROFITABILITY_MIN_PRIOR_MARKETS = 30
PROFITABILITY_MIN_PRIOR_WINS = 10
PROFITABILITY_EDGE_BUFFER = 0.02
PROFITABILITY_MAX_QUOTE_LATENCY_MS = 2000.0
PROFITABILITY_MIN_R30_RETURN_SECONDS = 29.0
PROFITABILITY_MAX_DISPLAY_QUOTE_DIFFERENCE = 0.03
PROFITABILITY_MAX_RETURN_DISTANCE_CHANGE_USD = 2.0
PROFITABILITY_MIN_QUOTE_EXPIRY_MARGIN_SECONDS = 2.0
PROFITABILITY_EXPERIMENT_SCHEMA = "reversal_profitability_experiment_v1"
LEGACY_PROFITABILITY_EXPERIMENTS_ACTIVE = False


@dataclass(frozen=True)
class TriggerNode:
    name: str
    remaining_seconds: int


TRIGGER_NODES = (
    TriggerNode("R60", 60),
    TriggerNode("R30", 30),
)
DISTANCE_THRESHOLDS_USD = (20, 30, 50)
POST_ENTRY_OBSERVATION_NODES = (
    TriggerNode("R15", 15),
    TriggerNode("R10", 10),
    TriggerNode("R5", 5),
)
PROFITABILITY_EXPERIMENT_NODES = {
    "R30_MOMENTUM_CONTROL": TriggerNode("R30", 30),
    "R15_LATE_REVERSAL": TriggerNode("R15", 15),
}
DISTANCE_INTERVAL_NAMES = ("D00_20", "D20_25", "D25_30", "D30_50")
D00_20_DISTANCE_BAND_NAMES = ("D00_05", "D05_10", "D10_15", "D15_20")
D00_20_TRAJECTORY_DETAIL_NAMES = (
    "APPROACH_GE15",
    "APPROACH_5_15",
    "FLAT_LT5",
    "WIDEN_5_15",
    "WIDEN_GE15",
)
D00_20_COHORT_NAMES = (
    "D20_C0_ALL",
    "D20_C1_EXACT_NO_CROSS",
    "D20_C2_DOWN_EXACT_NO_CROSS",
    "D20_C3_DOWN_EXACT_NO_CROSS_FLAT",
    "D20_C4_DOWN_NO_CROSS_D10_20_CHOP_UNCERTAIN",
    "D20_C5_C4_QUOTE_010_029",
    "D20_CTRL_UP",
    "D20_CTRL_CROSS_1",
    "D20_CTRL_CROSS_2_PLUS",
    "D20_CTRL_WIDEN_GE5",
)
TRAJECTORY_BUCKET_NAMES = (
    "APPROACH_GE5",
    "FLAT_LT5",
    "WIDEN_5_15",
    "WIDEN_GE15",
)
REGIME_NAMES = {"CHOP", "UP_TREND", "DOWN_TREND", "UNCERTAIN"}
REGIME_TAIL_BYTES = 512 * 1024


def utc_iso(epoch_seconds: float | None = None) -> str:
    value = time.time() if epoch_seconds is None else epoch_seconds
    return datetime.fromtimestamp(value, timezone.utc).isoformat()


def read_json(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8-sig"))
        return value if isinstance(value, dict) else {}
    except (OSError, json.JSONDecodeError):
        return {}


def atomic_json(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    temporary.write_text(
        json.dumps(value, ensure_ascii=True, indent=2), encoding="utf-8"
    )
    last_error: PermissionError | None = None
    for delay in (0.0, 0.01, 0.05, 0.15):
        if delay:
            time.sleep(delay)
        try:
            os.replace(temporary, path)
            return
        except PermissionError as exc:
            last_error = exc
    if last_error is not None:
        raise last_error


def append_json(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(value, ensure_ascii=True, separators=(",", ":")) + "\n")


def open_history_file(path: Path):
    """Retry short Windows sharing conflicts; persistent failures stay visible."""
    for attempt, delay in enumerate((0.0, 0.01, 0.05)):
        if delay:
            time.sleep(delay)
        try:
            return path.open("r", encoding="utf-8-sig")
        except PermissionError:
            HISTORY_MAINTENANCE["read_open_failures"] += 1
            if attempt == 2:
                raise


def record_history_maintenance(task: str, error: Exception | None = None) -> None:
    health = HISTORY_MAINTENANCE["tasks"].setdefault(task, {"errors": 0})
    if error is None:
        health.update(status="OK", last_success_at=utc_iso())
        return
    if isinstance(error, MemoryError):
        gc.collect()
    health.update(
        status="RETRY_PENDING", errors=health["errors"] + 1,
        last_error_type=type(error).__name__, last_error_at=utc_iso(),
    )
    print(f"[REVERSAL HISTORY] {task}: {type(error).__name__}; retry next maintenance cycle")


def run_history_task(task: str, operation: Any, *args: Any, **kwargs: Any):
    try:
        value = operation(*args, **kwargs)
    except (OSError, MemoryError) as exc:
        record_history_maintenance(task, exc)
        return False, None
    record_history_maintenance(task)
    return True, value


def read_predict_evidence(path: Path) -> Iterable[dict[str, Any]]:
    """Stream the atomic evidence snapshot instead of retaining every quote."""
    if not path.exists():
        return
    with open_history_file(path) as handle:
        for line in handle:
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(row, dict):
                yield row


def acquire_lock():
    LOCK_FILE.parent.mkdir(parents=True, exist_ok=True)
    handle = LOCK_FILE.open("a+b")
    handle.seek(0, os.SEEK_END)
    if handle.tell() == 0:
        handle.write(b"\0")
        handle.flush()
    handle.seek(0)
    try:
        msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
    except OSError as exc:
        handle.close()
        raise RuntimeError("Another price-reversal shadow is active") from exc
    return handle


def as_float(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if number == number and abs(number) != float("inf") else None


def feed_clock_offset_ms(feed: dict[str, Any]) -> float:
    """Return the exact exchange-clock offset used to timestamp this feed."""
    clock = feed.get("exchange_clock") if isinstance(feed.get("exchange_clock"), dict) else {}
    offset_ms = as_float(clock.get("offset_ms"))
    if clock.get("synced") is not True or offset_ms is None or abs(offset_ms) > 60_000:
        return 0.0
    return offset_ms


def feed_clock_epoch_ms(feed: dict[str, Any], local_epoch_ms: float) -> float:
    """Put a local wall-clock timestamp on the feed's Binance clock basis."""
    return float(local_epoch_ms) + feed_clock_offset_ms(feed)


def feed_capture_age_ms(
    feed: dict[str, Any],
    *,
    local_epoch_ms: float | None = None,
) -> float | None:
    captured_ms = as_float(feed.get("captured_at_epoch_ms"))
    if captured_ms is None:
        return None
    observed_local_ms = (
        time.time() * 1000 if local_epoch_ms is None else float(local_epoch_ms)
    )
    return feed_clock_epoch_ms(feed, observed_local_ms) - captured_ms


def feed_is_fresh(feed: dict[str, Any], *, local_now: float | None = None) -> bool:
    """Validate the Logger hand-off without mixing local and exchange clocks."""
    market = feed.get("market") if isinstance(feed.get("market"), dict) else None
    age_ms = feed_capture_age_ms(
        feed,
        local_epoch_ms=(time.time() if local_now is None else float(local_now)) * 1000,
    )
    depth_age_ms = as_float(feed.get("depth_age_ms"))
    return bool(
        market
        and market.get("market_id")
        and market.get("title")
        and as_float(market.get("start_price")) is not None
        and as_float(market.get("end_at_epoch_ms")) is not None
        and as_float(feed.get("spot_mid")) is not None
        and feed.get("healthy") is True
        and age_ms is not None
        and 0 <= age_ms <= MAX_FEED_AGE_SECONDS * 1000
        and depth_age_ms is not None
        and 0 <= depth_age_ms <= MAX_FEED_AGE_SECONDS * 1000
    )


class RawTrajectoryWriter:
    """Best-effort batch writer isolated from the existing quote ledger."""

    def __init__(
        self,
        output_dir: Path = RAW_TRAJECTORY_DIR,
        *,
        buffer_max: int = RAW_BUFFER_MAX,
    ) -> None:
        self.output_dir = output_dir
        self.buffer_max = buffer_max
        self.buffer: list[dict[str, Any]] = []
        self.written_records = 0
        self.dropped_records = 0
        self.write_errors = 0
        self.last_error: str | None = None
        self.last_flush_at: str | None = None
        self.last_file: str | None = None

    @staticmethod
    def _date_name(record: dict[str, Any]) -> str:
        epoch_ms = as_float(record.get("market_start_epoch_ms"))
        if epoch_ms is None:
            epoch_ms = as_float(record.get("observed_at_epoch_ms"))
        if epoch_ms is None:
            return datetime.now(timezone.utc).strftime("%Y-%m-%d")
        return datetime.fromtimestamp(epoch_ms / 1000, timezone.utc).strftime("%Y-%m-%d")

    def submit(self, record: dict[str, Any]) -> bool:
        if len(self.buffer) >= self.buffer_max:
            self.dropped_records += 1
            return False
        self.buffer.append(record)
        return True

    def flush(self) -> bool:
        if not self.buffer:
            self.last_flush_at = utc_iso()
            return True
        groups: dict[str, list[dict[str, Any]]] = {}
        for record in self.buffer:
            groups.setdefault(self._date_name(record), []).append(record)
        failed: list[dict[str, Any]] = []
        self.output_dir.mkdir(parents=True, exist_ok=True)
        for date_name, records in groups.items():
            path = self.output_dir / f"{date_name}.jsonl"
            try:
                payload = "".join(
                    json.dumps(record, ensure_ascii=True, separators=(",", ":")) + "\n"
                    for record in records
                )
                with path.open("a", encoding="utf-8") as handle:
                    handle.write(payload)
                    handle.flush()
                self.written_records += len(records)
                self.last_file = str(path)
            except OSError as exc:
                failed.extend(records)
                self.write_errors += 1
                self.last_error = f"{type(exc).__name__}: {exc}"
        self.buffer = failed
        self.last_flush_at = utc_iso()
        return not failed

    def snapshot(self) -> dict[str, Any]:
        return {
            "buffered_records": len(self.buffer),
            "written_records": self.written_records,
            "dropped_records": self.dropped_records,
            "write_errors": self.write_errors,
            "last_error": self.last_error,
            "last_flush_at": self.last_flush_at,
            "last_file": self.last_file,
        }


class RawTrajectoryRecorder:
    """Persist every fresh feed sample without changing quote eligibility."""

    def __init__(
        self,
        writer: RawTrajectoryWriter | None = None,
        *,
        state_path: Path = RAW_TRAJECTORY_STATE,
    ) -> None:
        self.writer = writer or RawTrajectoryWriter()
        self.state_path = state_path
        saved = read_json(state_path)
        saved_writer = saved.get("writer") if isinstance(saved.get("writer"), dict) else {}
        self.writer.written_records = int(
            as_float(saved_writer.get("written_records")) or 0
        )
        self.writer.dropped_records = int(
            as_float(saved_writer.get("dropped_records")) or 0
        )
        self.writer.write_errors = int(as_float(saved_writer.get("write_errors")) or 0)
        self.writer.last_error = saved_writer.get("last_error")
        self.writer.last_flush_at = saved_writer.get("last_flush_at")
        self.writer.last_file = saved_writer.get("last_file")
        self.capture_started_at = str(saved.get("capture_started_at") or utc_iso())
        self.active = saved.get("active_market")
        if not isinstance(self.active, dict):
            self.active = None
        self.pending_markets = {
            str(key): value
            for key, value in (saved.get("pending_settlements") or {}).items()
            if isinstance(value, dict)
        }
        self.recent_summaries = [
            item for item in (saved.get("recent_market_summaries") or [])
            if isinstance(item, dict)
        ][-200:]
        self.finished_market_ids = {
            str(value) for value in (saved.get("finished_market_ids") or []) if value
        }
        self.total_captured_markets = int(
            as_float(saved.get("total_captured_markets")) or len(self.recent_summaries)
        )
        self.total_settled_markets = int(as_float(saved.get("total_settled_markets")) or 0)
        self.total_gap_events = int(as_float(saved.get("total_gap_events")) or 0)
        self.state_errors = 0
        self.runtime_errors = 0
        self.last_state_error: str | None = None
        self.last_runtime_error: str | None = None
        self._restart_gap_pending = bool(self.active)
        self.transport_status = (
            dict(saved.get("transport_status"))
            if isinstance(saved.get("transport_status"), dict)
            else {}
        )

    @staticmethod
    def _market_meta(market: dict[str, Any]) -> dict[str, Any]:
        return {
            "market_id": str(market.get("market_id", "")),
            "market_topic_id": str(market.get("market_topic_id", "")),
            "title": str(market.get("title", "")),
            "market_start_epoch_ms": int(as_float(market.get("start_at_epoch_ms")) or 0),
            "market_end_epoch_ms": int(as_float(market.get("end_at_epoch_ms")) or 0),
            "opening_reference_price": as_float(market.get("start_price")),
            "opening_reference_provider": market.get("price_feed_provider"),
        }

    def _base_event(
        self,
        event_type: str,
        meta: dict[str, Any],
        observed_ms: int,
        remaining: float | None,
    ) -> dict[str, Any]:
        public_meta = {
            key: meta.get(key)
            for key in (
                "market_id",
                "market_topic_id",
                "title",
                "market_start_epoch_ms",
                "market_end_epoch_ms",
                "opening_reference_price",
                "opening_reference_provider",
            )
        }
        return {
            "schema": RAW_TRAJECTORY_SCHEMA,
            "event_type": event_type,
            "record_id": f"{event_type}:{meta['market_id']}:{observed_ms}",
            "recorded_at": utc_iso(observed_ms / 1000),
            "observed_at_epoch_ms": observed_ms,
            **public_meta,
            "remaining_seconds": round(remaining, 3) if remaining is not None else None,
            "canonical_r120_to_r0": (
                remaining is not None and 0 <= remaining <= RAW_CAPTURE_CANONICAL_SECONDS
            ),
        }

    def _ensure_active(self, market: dict[str, Any], observed_ms: int) -> dict[str, Any]:
        meta = self._market_meta(market)
        if self.active and self.active.get("market_id") != meta["market_id"]:
            self.finalize_active("market_rollover", observed_ms)
        if not self.active:
            self.active = {
                **meta,
                "capture_started_at": utc_iso(observed_ms / 1000),
                "first_observed_epoch_ms": observed_ms,
                "last_observed_epoch_ms": None,
                "last_capture_epoch_ms": None,
                "sample_count": 0,
                "canonical_sample_count": 0,
                "intervals_ms": [],
                "gap_count": 0,
                "gap_open": False,
                "gap_started_epoch_ms": None,
            }
            self.pending_markets.setdefault(meta["market_id"], dict(meta))
            self._restart_gap_pending = False
        return meta

    def _open_gap(
        self,
        meta: dict[str, Any],
        observed_ms: int,
        remaining: float | None,
        reason: str,
        feed_capture_ms: float | None,
    ) -> None:
        if not self.active or self.active.get("gap_open"):
            return
        event = self._base_event("GAP_START", meta, observed_ms, remaining)
        event.update({
            "reason": reason,
            "last_feed_capture_epoch_ms": (
                int(feed_capture_ms) if feed_capture_ms is not None else None
            ),
        })
        if self.writer.submit(event):
            self.active["gap_open"] = True
            self.active["gap_started_epoch_ms"] = observed_ms
            self.active["gap_count"] = int(self.active.get("gap_count", 0)) + 1
            self.total_gap_events += 1

    def _close_gap(
        self,
        meta: dict[str, Any],
        observed_ms: int,
        remaining: float | None,
    ) -> None:
        if not self.active or not self.active.get("gap_open"):
            return
        started_ms = int(as_float(self.active.get("gap_started_epoch_ms")) or observed_ms)
        event = self._base_event("GAP_END", meta, observed_ms, remaining)
        event["gap_duration_ms"] = max(0, observed_ms - started_ms)
        if self.writer.submit(event):
            self.active["gap_open"] = False
            self.active["gap_started_epoch_ms"] = None

    def observe(
        self,
        feed: dict[str, Any],
        *,
        valid_feed: bool,
        now_epoch_ms: int | None = None,
    ) -> bool:
        now_ms = int(time.time() * 1000) if now_epoch_ms is None else int(now_epoch_ms)
        market = feed.get("market") if isinstance(feed.get("market"), dict) else None
        if not market or not market.get("market_id"):
            if self.active:
                end_ms = as_float(self.active.get("market_end_epoch_ms"))
                remaining = (end_ms - now_ms) / 1000 if end_ms is not None else None
                if remaining is not None and remaining < RAW_CAPTURE_END_SECONDS:
                    self.finalize_active("capture_window_complete", now_ms)
                elif remaining is not None and remaining <= RAW_CAPTURE_WARMUP_SECONDS:
                    self._open_gap(
                        self.active,
                        now_ms,
                        remaining,
                        "feed_market_missing",
                        as_float(feed.get("captured_at_epoch_ms")),
                    )
            return False
        end_ms = as_float(market.get("end_at_epoch_ms"))
        if end_ms is None:
            return False
        feed_capture_ms = as_float(feed.get("captured_at_epoch_ms"))
        event_clock_ms = int(feed_capture_ms) if valid_feed and feed_capture_ms is not None else now_ms
        remaining = (end_ms - event_clock_ms) / 1000
        if self.active and self.active.get("market_id") != str(market.get("market_id")):
            self.finalize_active("market_rollover", now_ms)
        if remaining > RAW_CAPTURE_WARMUP_SECONDS:
            return False
        if remaining < RAW_CAPTURE_END_SECONDS:
            if self.active and self.active.get("market_id") == str(market.get("market_id")):
                self.finalize_active("capture_window_complete", now_ms)
            return False
        meta = self._ensure_active(market, now_ms)
        if not valid_feed:
            self._open_gap(
                meta,
                now_ms,
                remaining,
                str(feed.get("health_reason") or "feed_unhealthy_or_stale"),
                feed_capture_ms,
            )
            return False
        captured_ms = int(feed_capture_ms)
        last_capture_ms = as_float(self.active.get("last_capture_epoch_ms"))
        if last_capture_ms is not None and captured_ms <= int(last_capture_ms):
            return False
        if self._restart_gap_pending and last_capture_ms is not None:
            if captured_ms - int(last_capture_ms) > RAW_EXPECTED_INTERVAL_MS * 3:
                self._open_gap(
                    meta,
                    int(last_capture_ms) + int(RAW_EXPECTED_INTERVAL_MS),
                    (end_ms - int(last_capture_ms) - RAW_EXPECTED_INTERVAL_MS) / 1000,
                    "process_restart_gap",
                    last_capture_ms,
                )
            self._restart_gap_pending = False
        # A newly published feed frame can carry a capture timestamp a few
        # milliseconds before the local GAP_START observation.  Close gaps on
        # the local observation clock so event ordering can never run backward.
        self._close_gap(meta, now_ms, remaining)
        spot_mid = float(feed["spot_mid"])
        opening = float(market["start_price"])
        signed = spot_mid - opening
        interval_ms = captured_ms - int(last_capture_ms) if last_capture_ms is not None else None
        event = self._base_event("TICK", meta, captured_ms, remaining)
        event.update({
            "capture_time": feed.get("captured_at"),
            "capture_epoch_ms": captured_ms,
            "local_observed_at": utc_iso(now_ms / 1000),
            "local_observed_at_epoch_ms": now_ms,
            "source": feed.get("source"),
            "raw_transport": feed.get("raw_transport") or "local_logger_handoff",
            "raw_transport_proxy": feed.get("raw_transport_proxy"),
            "local_handoff_capture_epoch_ms": feed.get(
                "local_handoff_capture_epoch_ms"
            ),
            "sequence": int(self.active.get("sample_count", 0)) + 1,
            "best_bid": as_float(feed.get("best_bid")),
            "best_ask": as_float(feed.get("best_ask")),
            "spot_mid": spot_mid,
            "spread_pct": as_float(feed.get("spread_pct")),
            "signed_distance_usd": round(signed, 8),
            "absolute_distance_usd": round(abs(signed), 8),
            "distance_interval": distance_interval(abs(signed)),
            "spot_side_of_open": "ABOVE" if signed > 0 else "BELOW" if signed < 0 else "AT_OPEN",
            "depth_received_at_epoch_ms": feed.get("depth_received_at_epoch_ms"),
            "trade_received_at_epoch_ms": feed.get("trade_received_at_epoch_ms"),
            "depth_age_ms": as_float(feed.get("depth_age_ms")),
            "trade_age_ms": as_float(feed.get("trade_age_ms")),
            "feed_healthy": True,
            "feed_health_reason": feed.get("health_reason"),
            "sample_interval_ms": interval_ms,
            "up_display_price": as_float(market.get("up_display_price")),
            "down_display_price": as_float(market.get("down_display_price")),
        })
        if not self.writer.submit(event):
            return False
        self.active["sample_count"] = int(self.active.get("sample_count", 0)) + 1
        if event["canonical_r120_to_r0"]:
            self.active["canonical_sample_count"] = int(
                self.active.get("canonical_sample_count", 0)
            ) + 1
            if interval_ms is not None and interval_ms > 0:
                intervals = list(self.active.get("intervals_ms") or [])
                intervals.append(interval_ms)
                self.active["intervals_ms"] = intervals[-1000:]
        self.active["last_capture_epoch_ms"] = captured_ms
        self.active["last_observed_epoch_ms"] = now_ms
        return True

    def finalize_active(self, reason: str, observed_ms: int | None = None) -> bool:
        if not self.active:
            return False
        observed_ms = int(time.time() * 1000) if observed_ms is None else int(observed_ms)
        market_id = str(self.active.get("market_id", ""))
        if market_id in self.finished_market_ids:
            self.active = None
            return False
        intervals = sorted(
            float(value) for value in (self.active.get("intervals_ms") or [])
            if as_float(value) is not None
        )
        p95 = None
        if intervals:
            p95 = intervals[min(len(intervals) - 1, int(0.95 * (len(intervals) - 1)))]
        canonical = int(self.active.get("canonical_sample_count", 0))
        summary_record = self._base_event(
            "MARKET_CAPTURE_SUMMARY", self.active, observed_ms, None
        )
        summary_record.update({
            "record_id": f"MARKET_CAPTURE_SUMMARY:{market_id}",
            "completion_reason": reason,
            "sample_count": int(self.active.get("sample_count", 0)),
            "canonical_sample_count": canonical,
            "expected_canonical_sample_count": RAW_EXPECTED_CANONICAL_SAMPLES,
            "canonical_coverage": round(
                min(1.0, canonical / RAW_EXPECTED_CANONICAL_SAMPLES), 6
            ),
            "mean_sample_interval_ms": (
                round(sum(intervals) / len(intervals), 3) if intervals else None
            ),
            "p95_sample_interval_ms": round(p95, 3) if p95 is not None else None,
            "max_sample_interval_ms": round(max(intervals), 3) if intervals else None,
            "gap_count": int(self.active.get("gap_count", 0)),
            "gap_open_at_completion": bool(self.active.get("gap_open")),
            "first_observed_epoch_ms": self.active.get("first_observed_epoch_ms"),
            "last_capture_epoch_ms": self.active.get("last_capture_epoch_ms"),
        })
        if not self.writer.submit(summary_record):
            return False
        self.recent_summaries.append({
            key: summary_record.get(key)
            for key in (
                "market_id", "title", "sample_count", "canonical_sample_count",
                "canonical_coverage", "mean_sample_interval_ms",
                "p95_sample_interval_ms", "max_sample_interval_ms", "gap_count",
                "completion_reason",
            )
        })
        self.recent_summaries = self.recent_summaries[-200:]
        self.finished_market_ids.add(market_id)
        self.finished_market_ids = set(sorted(self.finished_market_ids)[-5000:])
        self.total_captured_markets += 1
        self.active = None
        return True

    def settle_pending(
        self,
        client: Any,
        official: dict[str, dict[str, Any]],
        last_probe_by_market: dict[str, float],
        *,
        now: float | None = None,
        max_probes: int = 3,
    ) -> int:
        now = time.time() if now is None else now
        queued_ids = [
            market_id for market_id, meta in self.pending_markets.items()
            if meta.get("settlement_queued")
        ]
        if queued_ids and self.writer.flush():
            for market_id in queued_ids:
                self.pending_markets.pop(market_id, None)
                self.total_settled_markets += 1
        found = 0
        probes = 0
        for market_id, meta in list(self.pending_markets.items()):
            if meta.get("settlement_queued"):
                continue
            end_ms = as_float(meta.get("market_end_epoch_ms"))
            if end_ms is None or now < end_ms / 1000 + 2:
                continue
            result = official.get(str(meta.get("title", "")))
            if not result:
                if now - last_probe_by_market.get(market_id, 0) < 10:
                    continue
                if probes >= max_probes:
                    break
                last_probe_by_market[market_id] = now
                probes += 1
                try:
                    result = query_official_result(client, meta)
                except Exception as exc:
                    health = getattr(client, "probe_health", None)
                    if isinstance(health, dict) and not isinstance(exc, LiveSafetyError):
                        health["errors"] = int(health.get("errors", 0)) + 1
                        health["last_error"] = f"{type(exc).__name__}: {exc}"[:240]
                    result = None
                if result:
                    official[str(meta.get("title", ""))] = result
            if not result:
                continue
            event = self._base_event(
                "MARKET_SETTLEMENT", meta, int(now * 1000), None
            )
            event.update({
                "record_id": f"MARKET_SETTLEMENT:{market_id}",
                "result_direction": result.get("result_direction"),
                "btc_start": result.get("btc_start"),
                "btc_end": result.get("btc_end"),
                "settlement_source": result.get("settlement_source"),
                "observation_source": result.get("observation_source"),
            })
            if self.writer.submit(event):
                meta["settlement_queued"] = True
                found += 1
        queued_ids = [
            market_id for market_id, meta in self.pending_markets.items()
            if meta.get("settlement_queued")
        ]
        if queued_ids and self.writer.flush():
            for market_id in queued_ids:
                self.pending_markets.pop(market_id, None)
                self.total_settled_markets += 1
        return found

    def snapshot(self) -> dict[str, Any]:
        summaries = self.recent_summaries[-200:]
        coverages = [
            float(item["canonical_coverage"]) for item in summaries
            if as_float(item.get("canonical_coverage")) is not None
        ]
        return {
            "updated_at": utc_iso(),
            "status": "RUNNING",
            "read_only_shadow": True,
            "schema": RAW_TRAJECTORY_SCHEMA,
            "capture_started_at": self.capture_started_at,
            "warmup_start_remaining_seconds": RAW_CAPTURE_WARMUP_SECONDS,
            "canonical_window": "R120-R0",
            "expected_interval_ms": RAW_EXPECTED_INTERVAL_MS,
            "output_directory": str(self.writer.output_dir),
            "active_market": self.active,
            "pending_settlements": self.pending_markets,
            "recent_market_summaries": summaries,
            "finished_market_ids": sorted(self.finished_market_ids)[-5000:],
            "total_captured_markets": self.total_captured_markets,
            "total_settled_markets": self.total_settled_markets,
            "total_gap_events": self.total_gap_events,
            "recent_average_coverage": (
                round(sum(coverages) / len(coverages), 6) if coverages else None
            ),
            "state_errors_since_start": self.state_errors,
            "last_state_error": self.last_state_error,
            "runtime_errors_since_start": self.runtime_errors,
            "last_runtime_error": self.last_runtime_error,
            "transport_status": self.transport_status,
            "writer": self.writer.snapshot(),
        }

    def save(self) -> bool:
        try:
            atomic_json(self.state_path, self.snapshot())
            return True
        except OSError as exc:
            self.state_errors += 1
            self.last_state_error = f"{type(exc).__name__}: {exc}"
            return False


class RawTrajectorySampler:
    """Capture public depth through the configured route, with local hand-off fallback."""

    def __init__(self, recorder: RawTrajectoryRecorder) -> None:
        self.recorder = recorder
        self.lock = threading.RLock()
        self.stop_event = threading.Event()
        self.thread = threading.Thread(
            target=self._run,
            name="btc-reversal-raw-trajectory",
            daemon=True,
        )
        self.direct_thread = threading.Thread(
            target=self._direct_run,
            name="btc-reversal-direct-depth",
            daemon=True,
        )
        self.direct_last_tick_epoch_ms = 0
        self.direct_reconnects = 0
        self.direct_errors = 0

    @staticmethod
    def _valid_feed(feed: dict[str, Any], now: float) -> bool:
        return feed_is_fresh(feed, local_now=now)

    def start(self) -> None:
        self.thread.start()
        self.direct_thread.start()

    @staticmethod
    def direct_feed_from_message(
        message: str,
        local_feed: dict[str, Any],
        *,
        received_epoch_ms: int,
    ) -> dict[str, Any] | None:
        try:
            payload = json.loads(message)
        except (json.JSONDecodeError, TypeError):
            return None
        data = payload.get("data", payload) if isinstance(payload, dict) else {}
        bids = data.get("bids") or data.get("b") or []
        asks = data.get("asks") or data.get("a") or []
        try:
            best_bid = max(float(level[0]) for level in bids if len(level) >= 2)
            best_ask = min(float(level[0]) for level in asks if len(level) >= 2)
        except (TypeError, ValueError):
            return None
        if best_bid <= 0 or best_ask <= best_bid:
            return None
        market = (
            dict(local_feed.get("market"))
            if isinstance(local_feed.get("market"), dict)
            else None
        )
        if not market:
            return None
        trade_ms = as_float(local_feed.get("trade_received_at_epoch_ms"))
        captured_epoch_ms = int(round(feed_clock_epoch_ms(local_feed, received_epoch_ms)))
        return {
            **local_feed,
            "captured_at": utc_iso(captured_epoch_ms / 1000),
            "captured_at_epoch_ms": captured_epoch_ms,
            "source": "binance_spot_depth20_100ms_configured_route",
            "raw_transport": "direct_binance_depth20_100ms",
            "raw_transport_proxy": REQUIRED_BINANCE_PROXY,
            "local_handoff_capture_epoch_ms": local_feed.get(
                "captured_at_epoch_ms"
            ),
            "best_bid": best_bid,
            "best_ask": best_ask,
            "spot_mid": (best_bid + best_ask) / 2,
            "spread_pct": (best_ask - best_bid) / ((best_bid + best_ask) / 2) * 100,
            "depth_received_at_epoch_ms": received_epoch_ms,
            "depth_age_ms": 0.0,
            "trade_age_ms": (
                max(0.0, received_epoch_ms - trade_ms)
                if trade_ms is not None else None
            ),
            "market": market,
        }

    def _set_transport_status(self, **fields: Any) -> None:
        with self.lock:
            self.recorder.transport_status.update({
                "updated_at": utc_iso(),
                "required_proxy": REQUIRED_BINANCE_PROXY,
                "direct_websocket": DIRECT_RAW_WS,
                "direct_reconnects": self.direct_reconnects,
                "direct_errors": self.direct_errors,
                "direct_last_tick_epoch_ms": self.direct_last_tick_epoch_ms or None,
                **fields,
            })

    def _direct_run(self) -> None:
        while not self.stop_event.is_set():
            if os.environ.get("BTC_BINANCE_PROXY", "") != REQUIRED_BINANCE_PROXY:
                self._set_transport_status(
                    mode="local_handoff_fallback",
                    direct_connected=False,
                    direct_error="dedicated proxy environment mismatch",
                )
                self.stop_event.wait(1)
                continue
            proxy = proxy_status_summary()
            if not dedicated_proxy_ready(proxy):
                self._set_transport_status(
                    mode="local_handoff_fallback",
                    direct_connected=False,
                    direct_error="dedicated proxy status not ready",
                )
                self.stop_event.wait(1)
                continue
            try:
                with websocket_connect(
                    DIRECT_RAW_WS,
                    proxy=REQUIRED_BINANCE_PROXY or None,
                    open_timeout=10,
                    ping_interval=20,
                    ping_timeout=20,
                    close_timeout=3,
                    max_size=256 * 1024,
                ) as socket:
                    self.direct_reconnects += 1
                    self._set_transport_status(
                        mode="direct_binance_depth20_100ms",
                        direct_connected=True,
                        direct_error=None,
                        selected_route=proxy.get("selected_route"),
                    )
                    last_emit_ms = 0
                    last_proxy_check = time.time()
                    while not self.stop_event.is_set():
                        message = socket.recv(timeout=5)
                        received_ms = int(time.time() * 1000)
                        if received_ms - last_emit_ms < DIRECT_RAW_MIN_INTERVAL_MS:
                            continue
                        if time.time() - last_proxy_check >= 1:
                            proxy = proxy_status_summary()
                            last_proxy_check = time.time()
                        if not dedicated_proxy_ready(proxy):
                            raise RuntimeError("dedicated proxy became unhealthy")
                        local_feed = read_json(FEED_STATE)
                        if not self._valid_feed(local_feed, received_ms / 1000):
                            continue
                        direct_feed = self.direct_feed_from_message(
                            message,
                            local_feed,
                            received_epoch_ms=received_ms,
                        )
                        if direct_feed is None:
                            continue
                        with self.lock:
                            self.recorder.observe(
                                direct_feed,
                                valid_feed=True,
                                now_epoch_ms=received_ms,
                            )
                            self.direct_last_tick_epoch_ms = received_ms
                        last_emit_ms = received_ms
            except Exception as exc:
                self.direct_errors += 1
                self._set_transport_status(
                    mode="local_handoff_fallback",
                    direct_connected=False,
                    direct_error=f"{type(exc).__name__}: {exc}"[:240],
                )
                self.stop_event.wait(1)

    def _run(self) -> None:
        last_flush = last_state = 0.0
        while not self.stop_event.is_set():
            now = time.time()
            try:
                feed = read_json(FEED_STATE)
                with self.lock:
                    direct_fresh = (
                        int(now * 1000) - self.direct_last_tick_epoch_ms
                        <= DIRECT_RAW_FALLBACK_AFTER_MS
                    )
                    self.recorder.transport_status.update({
                        "updated_at": utc_iso(),
                        "mode": (
                            "direct_binance_depth20_100ms"
                            if direct_fresh else "local_handoff_fallback"
                        ),
                        "required_proxy": REQUIRED_BINANCE_PROXY,
                        "direct_websocket": DIRECT_RAW_WS,
                        "direct_connected": direct_fresh,
                        "direct_last_tick_epoch_ms": (
                            self.direct_last_tick_epoch_ms or None
                        ),
                        "direct_reconnects": self.direct_reconnects,
                        "direct_errors": self.direct_errors,
                    })
                    if not direct_fresh:
                        self.recorder.observe(
                            feed,
                            valid_feed=self._valid_feed(feed, now),
                            now_epoch_ms=int(now * 1000),
                        )
                    if now - last_flush >= RAW_FLUSH_SECONDS:
                        self.recorder.writer.flush()
                        last_flush = now
                    if now - last_state >= 2:
                        self.recorder.save()
                        last_state = now
            except Exception as exc:
                with self.lock:
                    self.recorder.runtime_errors += 1
                    self.recorder.last_runtime_error = f"{type(exc).__name__}: {exc}"
            self.stop_event.wait(POLL_SECONDS)

    def settle_pending(
        self,
        client: Any,
        official: dict[str, dict[str, Any]],
        last_probe_by_market: dict[str, float],
        *,
        now: float,
    ) -> int:
        with self.lock:
            return self.recorder.settle_pending(
                client, official, last_probe_by_market, now=now
            )

    def stop(self) -> None:
        self.stop_event.set()
        if self.thread.is_alive():
            self.thread.join(timeout=5)
        if self.direct_thread.is_alive():
            self.direct_thread.join(timeout=6)
        with self.lock:
            self.recorder.writer.flush()
            self.recorder.save()


def decimal_wei(value: Any) -> float | None:
    try:
        number = Decimal(str(value)) / (Decimal(10) ** 18)
    except (ArithmeticError, TypeError, ValueError):
        return None
    return float(number) if number.is_finite() else None


def movement_direction(change: Any) -> str | None:
    value = as_float(change)
    if value is None:
        return None
    if value > 0:
        return "UP"
    if value < 0:
        return "DOWN"
    return "FLAT"


def distance_movement_direction(change: Any) -> str | None:
    value = as_float(change)
    if value is None:
        return None
    if value > 0:
        return "WIDEN"
    if value < 0:
        return "APPROACH"
    return "FLAT"


def latest_regime_snapshot(
    title: str,
    capture_epoch_ms: int,
    path: Path = SNAPSHOT_CSV,
) -> dict[str, Any]:
    """Read the newest matching local snapshot without touching the producer."""
    result: dict[str, Any] = {
        "market_regime": "UNCERTAIN",
        "market_regime_source": "btc_5min_snapshots_unavailable",
        "market_regime_snapshot_at": None,
        "market_regime_age_ms": None,
        "market_regime_fresh": False,
    }
    if not title or not path.exists():
        return result
    try:
        with path.open("rb") as handle:
            header_line = handle.readline().decode("utf-8-sig").strip()
            header_end = handle.tell()
            size = path.stat().st_size
            start = max(header_end, size - REGIME_TAIL_BYTES)
            handle.seek(start)
            if start > header_end:
                handle.readline()
            tail_lines = handle.read().decode("utf-8", errors="replace").splitlines()
        fieldnames = next(csv.reader([header_line]))
        newest: tuple[float, dict[str, str]] | None = None
        for row in csv.DictReader(tail_lines, fieldnames=fieldnames):
            if row.get("window") != title:
                continue
            regime = str(row.get("regime", "")).upper()
            if regime not in REGIME_NAMES:
                continue
            timestamp = datetime.fromisoformat(
                str(row.get("ts", "")).replace("Z", "+00:00")
            ).timestamp() * 1000
            if timestamp > capture_epoch_ms + 5000:
                continue
            if newest is None or timestamp > newest[0]:
                newest = (timestamp, row)
        if newest is None:
            return result
        timestamp, row = newest
        age_ms = max(0.0, capture_epoch_ms - timestamp)
        return {
            "market_regime": str(row["regime"]).upper(),
            "market_regime_source": "btc_5min_snapshots_csv",
            "market_regime_snapshot_at": utc_iso(timestamp / 1000),
            "market_regime_age_ms": round(age_ms, 1),
            "market_regime_fresh": age_ms <= 45_000,
        }
    except (OSError, UnicodeError, csv.Error, TypeError, ValueError):
        return result


def proxy_status_summary(path: Path = PROXY_STATUS) -> dict[str, Any]:
    status = read_json(path)
    updated_at = str(status.get("updated_at", ""))
    try:
        age_seconds = max(
            0.0,
            time.time() - datetime.fromisoformat(updated_at.replace("Z", "+00:00")).timestamp(),
        )
    except ValueError:
        age_seconds = None
    return {
        "operational": status.get("operational") is True,
        "updated_at": updated_at or None,
        "age_seconds": round(age_seconds, 3) if age_seconds is not None else None,
        "fresh_within_20s": age_seconds is not None and age_seconds <= 20,
        "consecutive_failures": int(as_float(status.get("consecutive_failures")) or 0),
        "dedicated_proxy": status.get("dedicated_proxy"),
        "selected_route": status.get("selected_route"),
        "health_latency_ms": as_float(status.get("health_latency_ms")),
        "candidate_count": int(as_float(status.get("candidate_count")) or 0),
        "route_switches": int(as_float(status.get("route_switches")) or 0),
        "restarts": int(as_float(status.get("restarts")) or 0),
    }


def dedicated_proxy_ready(status: dict[str, Any] | None = None) -> bool:
    current = proxy_status_summary() if status is None else status
    return bool(
        current.get("operational") is True
        and current.get("fresh_within_20s") is True
        and int(as_float(current.get("consecutive_failures")) or 0) == 0
        and current.get("dedicated_proxy") == REQUIRED_BINANCE_PROXY
    )


def node_due(node: TriggerNode, remaining_seconds: float) -> bool:
    return (
        node.remaining_seconds - TRIGGER_LATE_SECONDS
        <= remaining_seconds
        <= node.remaining_seconds + TRIGGER_EARLY_SECONDS
    )


def attempt_key(market_id: Any, node_name: str) -> str:
    return f"{market_id}:{node_name}"


def signal_direction(start_price: float, spot_mid: float) -> str | None:
    if spot_mid > start_price:
        return "DOWN"
    if spot_mid < start_price:
        return "UP"
    return None


def cohort_memberships(node: TriggerNode, absolute_distance: float) -> list[str]:
    memberships: list[str] = []
    for threshold in DISTANCE_THRESHOLDS_USD:
        if absolute_distance <= threshold:
            memberships.extend((f"T{threshold}", f"{node.name}_T{threshold}"))
    return memberships


def distance_interval(absolute_distance: Any) -> str | None:
    """Return mutually-exclusive distance bands while preserving <=20 semantics."""
    value = as_float(absolute_distance)
    if value is None or value < 0:
        return None
    if value <= 20:
        return "D00_20"
    if value <= 25:
        return "D20_25"
    if value <= 30:
        return "D25_30"
    if value <= 50:
        return "D30_50"
    return "DGT50"


def d00_20_distance_band(absolute_distance: Any) -> str | None:
    """Return the pre-registered fine band for an R30 distance within 0-20U."""
    value = as_float(absolute_distance)
    if value is None or value < 0 or value > 20:
        return None
    if value <= 5:
        return "D00_05"
    if value <= 10:
        return "D05_10"
    if value <= 15:
        return "D10_15"
    return "D15_20"


def d00_20_trajectory_detail(distance_change_usd: Any) -> str | None:
    """Split approach moves without changing the legacy four-way trajectory."""
    change = as_float(distance_change_usd)
    if change is None:
        return None
    if change <= -15:
        return "APPROACH_GE15"
    if change <= -5:
        return "APPROACH_5_15"
    if change < 5:
        return "FLAT_LT5"
    if change < 15:
        return "WIDEN_5_15"
    return "WIDEN_GE15"


def d00_20_r60_origin_band(absolute_distance: Any) -> str | None:
    value = as_float(absolute_distance)
    if value is None or value < 0:
        return None
    if value <= 20:
        return "R60_D00_20"
    if value <= 30:
        return "R60_D20_30"
    if value <= 50:
        return "R60_D30_50"
    return "R60_DGT50"


def quote_price_interval(price: Any) -> str | None:
    value = as_float(price)
    if value is None or value <= 0:
        return None
    if value <= 0.02:
        return "Q00_02"
    if value <= 0.04:
        return "Q02_04"
    if value <= 0.06:
        return "Q04_06"
    if value <= 0.10:
        return "Q06_10"
    if value <= 0.15:
        return "Q10_15"
    return "QGT15"


def trajectory_bucket(distance_change_usd: Any) -> str | None:
    """Classify D30-D60; negative means the spot moved toward the opening price."""
    change = as_float(distance_change_usd)
    if change is None:
        return None
    if change <= -5:
        return "APPROACH_GE5"
    if change < 5:
        return "FLAT_LT5"
    if change < 15:
        return "WIDEN_5_15"
    return "WIDEN_GE15"


def crossing_count_bucket(count: Any, *, exact: bool) -> str:
    value = int(as_float(count) or 0)
    if value >= 2:
        return "CROSS_2_PLUS_SAMPLED" if exact else "CROSS_AT_LEAST_1"
    if value == 1:
        return "CROSS_1_SAMPLED" if exact else "CROSS_AT_LEAST_1"
    return "CROSS_0_SAMPLED" if exact else "CROSS_NOT_OBSERVED"


def start_trajectory(feed: dict[str, Any], *, complete: bool = True) -> dict[str, Any]:
    market = feed.get("market") or {}
    spot_mid = float(feed["spot_mid"])
    start_price = float(market["start_price"])
    signed = spot_mid - start_price
    captured_ms = int(feed["captured_at_epoch_ms"])
    return {
        "schema": TRAJECTORY_SCHEMA,
        "market_id": str(market.get("market_id", "")),
        "opening_reference_price": start_price,
        "started_at_epoch_ms": captured_ms,
        "last_capture_epoch_ms": captured_ms,
        "last_signed_distance_usd": signed,
        "last_nonzero_side": 1 if signed > 0 else -1 if signed < 0 else 0,
        "crossing_count": 0,
        "last_crossing_epoch_ms": None,
        "sample_count": 1,
        "recent_samples": [[captured_ms, spot_mid]],
        "min_spot_mid": spot_mid,
        "max_spot_mid": spot_mid,
        "min_absolute_distance_usd": abs(signed),
        "max_absolute_distance_usd": abs(signed),
        "complete_from_r60": complete,
        "incomplete_reason": None if complete else "reconstructed_after_restart",
    }


def update_trajectory(
    trajectory: dict[str, Any] | None,
    feed: dict[str, Any],
) -> dict[str, Any] | None:
    if not trajectory:
        return None
    market = feed.get("market") or {}
    if str(market.get("market_id", "")) != str(trajectory.get("market_id", "")):
        return trajectory
    captured_ms = int(feed["captured_at_epoch_ms"])
    if captured_ms <= int(trajectory.get("last_capture_epoch_ms", 0) or 0):
        return trajectory
    spot_mid = float(feed["spot_mid"])
    start_price = float(market["start_price"])
    signed = spot_mid - start_price
    side = 1 if signed > 0 else -1 if signed < 0 else 0
    previous_side = int(trajectory.get("last_nonzero_side", 0) or 0)
    if side and previous_side and side != previous_side:
        trajectory["crossing_count"] = int(trajectory.get("crossing_count", 0) or 0) + 1
        trajectory["last_crossing_epoch_ms"] = captured_ms
    if side:
        trajectory["last_nonzero_side"] = side
    recent_samples = [
        [int(float(sample[0])), float(sample[1])]
        for sample in (trajectory.get("recent_samples") or [])
        if isinstance(sample, (list, tuple))
        and len(sample) == 2
        and as_float(sample[0]) is not None
        and as_float(sample[1]) is not None
        and int(float(sample[0])) >= captured_ms - 70_000
    ]
    recent_samples.append([captured_ms, spot_mid])
    trajectory.update({
        "last_capture_epoch_ms": captured_ms,
        "last_signed_distance_usd": signed,
        "sample_count": int(trajectory.get("sample_count", 0) or 0) + 1,
        "recent_samples": recent_samples,
        "min_spot_mid": min(float(trajectory.get("min_spot_mid", spot_mid)), spot_mid),
        "max_spot_mid": max(float(trajectory.get("max_spot_mid", spot_mid)), spot_mid),
        "min_absolute_distance_usd": min(
            float(trajectory.get("min_absolute_distance_usd", abs(signed))), abs(signed)
        ),
        "max_absolute_distance_usd": max(
            float(trajectory.get("max_absolute_distance_usd", abs(signed))), abs(signed)
        ),
    })
    if trajectory.get("r30_entry_capture_epoch_ms") is not None:
        trajectory["r30_post_entry_sample_count"] = int(
            trajectory.get("r30_post_entry_sample_count", 0) or 0
        ) + 1
        trajectory["r30_to_current_min_spot_mid"] = min(
            float(trajectory.get("r30_to_current_min_spot_mid", spot_mid)), spot_mid
        )
        trajectory["r30_to_current_max_spot_mid"] = max(
            float(trajectory.get("r30_to_current_max_spot_mid", spot_mid)), spot_mid
        )
    return trajectory


def mark_r30_shadow_entry(
    trajectory: dict[str, Any] | None,
    feed: dict[str, Any],
    direction: Any,
) -> dict[str, Any] | None:
    """Mark a quoted R30 shadow entry so later nodes expose real path extremes."""
    if not trajectory or direction not in {"UP", "DOWN"}:
        return trajectory
    captured_ms = int(feed["captured_at_epoch_ms"])
    spot_mid = float(feed["spot_mid"])
    trajectory.update({
        "r30_entry_capture_epoch_ms": captured_ms,
        "r30_entry_spot_mid": spot_mid,
        "r30_entry_direction": direction,
        "r30_post_entry_sample_count": 1,
        "r30_to_current_min_spot_mid": spot_mid,
        "r30_to_current_max_spot_mid": spot_mid,
    })
    return trajectory


def post_entry_path_fields(
    trajectory: dict[str, Any] | None,
    *,
    captured_epoch_ms: int,
) -> dict[str, Any]:
    entry_ms = as_float((trajectory or {}).get("r30_entry_capture_epoch_ms"))
    entry_spot = as_float((trajectory or {}).get("r30_entry_spot_mid"))
    minimum = as_float((trajectory or {}).get("r30_to_current_min_spot_mid"))
    maximum = as_float((trajectory or {}).get("r30_to_current_max_spot_mid"))
    direction = (trajectory or {}).get("r30_entry_direction")
    favorable = adverse = None
    if (
        entry_spot is not None
        and minimum is not None
        and maximum is not None
        and direction in {"UP", "DOWN"}
    ):
        if direction == "UP":
            favorable = maximum - entry_spot
            adverse = entry_spot - minimum
        else:
            favorable = entry_spot - minimum
            adverse = maximum - entry_spot
    return {
        "r30_entry_capture_epoch_ms": int(entry_ms) if entry_ms is not None else None,
        "r30_entry_spot_mid": entry_spot,
        "r30_entry_direction": direction,
        "r30_post_entry_sample_count": int(
            as_float((trajectory or {}).get("r30_post_entry_sample_count")) or 0
        ),
        "r30_to_node_path_span_seconds": (
            round((captured_epoch_ms - entry_ms) / 1000, 3)
            if entry_ms is not None and captured_epoch_ms >= entry_ms else None
        ),
        "r30_to_node_min_spot_mid": minimum,
        "r30_to_node_max_spot_mid": maximum,
        "r30_to_node_max_favorable_move_usd": (
            round(favorable, 8) if favorable is not None else None
        ),
        "r30_to_node_max_adverse_move_usd": (
            round(adverse, 8) if adverse is not None else None
        ),
    }


def trajectory_from_r60_row(row: dict[str, Any]) -> dict[str, Any] | None:
    market_id = str(row.get("market_id", ""))
    start_price = as_float(row.get("opening_reference_price"))
    spot_mid = as_float(row.get("spot_mid"))
    captured_ms = as_float(row.get("capture_epoch_ms"))
    if not market_id or start_price is None or spot_mid is None or captured_ms is None:
        return None
    signed = spot_mid - start_price
    return {
        "schema": TRAJECTORY_SCHEMA,
        "market_id": market_id,
        "opening_reference_price": start_price,
        "started_at_epoch_ms": int(captured_ms),
        "last_capture_epoch_ms": int(captured_ms),
        "last_signed_distance_usd": signed,
        "last_nonzero_side": 1 if signed > 0 else -1 if signed < 0 else 0,
        "crossing_count": 0,
        "last_crossing_epoch_ms": None,
        "sample_count": 1,
        "recent_samples": [[int(captured_ms), spot_mid]],
        "min_spot_mid": spot_mid,
        "max_spot_mid": spot_mid,
        "min_absolute_distance_usd": abs(signed),
        "max_absolute_distance_usd": abs(signed),
        "complete_from_r60": False,
        "incomplete_reason": "reconstructed_after_restart",
    }


def recent_movement_fields(
    trajectory: dict[str, Any] | None,
    *,
    captured_epoch_ms: int,
    opening_reference_price: float,
    seconds: int,
) -> dict[str, Any]:
    prefix = f"recent_{seconds}s"
    samples = [
        (int(float(sample[0])), float(sample[1]))
        for sample in ((trajectory or {}).get("recent_samples") or [])
        if isinstance(sample, (list, tuple))
        and len(sample) == 2
        and as_float(sample[0]) is not None
        and as_float(sample[1]) is not None
        and int(float(sample[0])) <= captured_epoch_ms
    ]
    if not samples:
        return {
            f"{prefix}_sample_span_seconds": None,
            f"{prefix}_spot_change_usd": None,
            f"{prefix}_spot_velocity_usd_per_second": None,
            f"{prefix}_price_direction": None,
            f"{prefix}_distance_change_usd": None,
            f"{prefix}_distance_velocity_usd_per_second": None,
            f"{prefix}_distance_direction": None,
        }
    target_ms = captured_epoch_ms - seconds * 1000
    start_ms, start_spot = min(samples, key=lambda sample: abs(sample[0] - target_ms))
    end_ms, end_spot = max(samples, key=lambda sample: sample[0])
    span_seconds = (end_ms - start_ms) / 1000
    if span_seconds <= 0 or abs(start_ms - target_ms) > 2000:
        return {
            f"{prefix}_sample_span_seconds": None,
            f"{prefix}_spot_change_usd": None,
            f"{prefix}_spot_velocity_usd_per_second": None,
            f"{prefix}_price_direction": None,
            f"{prefix}_distance_change_usd": None,
            f"{prefix}_distance_velocity_usd_per_second": None,
            f"{prefix}_distance_direction": None,
        }
    spot_change = end_spot - start_spot
    distance_change = (
        abs(end_spot - opening_reference_price)
        - abs(start_spot - opening_reference_price)
    )
    return {
        f"{prefix}_sample_span_seconds": round(span_seconds, 3),
        f"{prefix}_spot_change_usd": round(spot_change, 8),
        f"{prefix}_spot_velocity_usd_per_second": round(
            spot_change / span_seconds, 8
        ),
        f"{prefix}_price_direction": movement_direction(spot_change),
        f"{prefix}_distance_change_usd": round(distance_change, 8),
        f"{prefix}_distance_velocity_usd_per_second": round(
            distance_change / span_seconds, 8
        ),
        f"{prefix}_distance_direction": distance_movement_direction(distance_change),
    }


def profitability_path_features(
    trajectory: dict[str, Any] | None,
    *,
    captured_epoch_ms: int,
    opening_reference_price: float,
    remaining_seconds: float,
) -> dict[str, Any]:
    """Derive only pre-entry path features from the sampled R60-R30 trajectory."""
    result: dict[str, Any] = {
        "profitability_research_schema": PROFITABILITY_RESEARCH_SCHEMA,
        "profitability_path_source": "local_logger_r60_r30_samples",
        "profitability_path_sample_count": 0,
        "profitability_path_span_seconds": None,
        "r60_r30_realized_volatility_usd_per_sqrt_second": None,
        "projected_remaining_volatility_usd": None,
        "distance_volatility_z": None,
        "r60_r30_path_efficiency_ratio": None,
        "r60_r30_near_open_5u_fraction": None,
        "r60_r30_near_open_10u_fraction": None,
        "r60_r30_near_open_20u_fraction": None,
        "local_market_regime": "UNCERTAIN",
        "local_market_regime_source": "r60_r30_path_unavailable",
        "local_market_regime_fresh": False,
    }
    samples = sorted(
        (
            (int(float(sample[0])), float(sample[1]))
            for sample in ((trajectory or {}).get("recent_samples") or [])
            if isinstance(sample, (list, tuple))
            and len(sample) == 2
            and as_float(sample[0]) is not None
            and as_float(sample[1]) is not None
            and int(float(sample[0])) <= captured_epoch_ms
            and int(float(sample[0])) >= captured_epoch_ms - 65_000
        ),
        key=lambda sample: sample[0],
    )
    if len(samples) < 2:
        return result
    deduplicated: list[tuple[int, float]] = []
    for sample in samples:
        if deduplicated and sample[0] == deduplicated[-1][0]:
            deduplicated[-1] = sample
        else:
            deduplicated.append(sample)
    samples = deduplicated
    elapsed_seconds = (samples[-1][0] - samples[0][0]) / 1000
    last_age_ms = captured_epoch_ms - samples[-1][0]
    if elapsed_seconds <= 0:
        return result
    increments: list[tuple[float, float]] = []
    for previous, current in zip(samples, samples[1:]):
        dt = (current[0] - previous[0]) / 1000
        if dt > 0:
            increments.append((current[1] - previous[1], dt))
    if not increments:
        return result
    total_variation = sum(abs(change) for change, _ in increments)
    net_change = samples[-1][1] - samples[0][1]
    variance_rate = sum(change * change for change, _ in increments) / sum(
        dt for _, dt in increments
    )
    sigma_per_sqrt_second = math.sqrt(max(0.0, variance_rate))
    projected_sigma = sigma_per_sqrt_second * math.sqrt(max(0.0, remaining_seconds))
    final_distance = abs(samples[-1][1] - opening_reference_price)
    efficiency = abs(net_change) / total_variation if total_variation > 0 else 0.0
    crossings = int(as_float((trajectory or {}).get("crossing_count")) or 0)
    fresh = bool(
        (trajectory or {}).get("complete_from_r60") is True
        and elapsed_seconds >= 25
        and 0 <= last_age_ms <= MAX_FEED_AGE_SECONDS * 1000
    )
    regime = "UNCERTAIN"
    if fresh:
        path_scale = sigma_per_sqrt_second * math.sqrt(elapsed_seconds)
        if crossings >= 2 or efficiency <= 0.35:
            regime = "CHOP"
        elif efficiency >= 0.65 and abs(net_change) >= max(1.0, path_scale * 0.75):
            regime = "UP_TREND" if net_change > 0 else "DOWN_TREND"
    result.update({
        "profitability_path_sample_count": len(samples),
        "profitability_path_span_seconds": round(elapsed_seconds, 3),
        "profitability_path_last_sample_age_ms": round(last_age_ms, 1),
        "r60_r30_realized_volatility_usd_per_sqrt_second": round(
            sigma_per_sqrt_second, 8
        ),
        "projected_remaining_volatility_usd": round(projected_sigma, 8),
        "distance_volatility_z": (
            round(final_distance / projected_sigma, 8)
            if projected_sigma > 0 else None
        ),
        "r60_r30_path_efficiency_ratio": round(efficiency, 8),
        "r60_r30_near_open_5u_fraction": round(
            sum(abs(spot - opening_reference_price) <= 5 for _, spot in samples)
            / len(samples),
            8,
        ),
        "r60_r30_near_open_10u_fraction": round(
            sum(abs(spot - opening_reference_price) <= 10 for _, spot in samples)
            / len(samples),
            8,
        ),
        "r60_r30_near_open_20u_fraction": round(
            sum(abs(spot - opening_reference_price) <= 20 for _, spot in samples)
            / len(samples),
            8,
        ),
        "local_market_regime": regime,
        "local_market_regime_source": "r60_r30_real_time_trajectory",
        "local_market_regime_fresh": fresh,
    })
    return result


def d00_20_band_path_features(
    trajectory: dict[str, Any] | None,
    *,
    captured_epoch_ms: int,
    opening_reference_price: float,
) -> dict[str, Any]:
    """Describe how the real sampled path entered, left, or stayed in 0-20U."""
    result: dict[str, Any] = {
        "d00_20_band_entry_count": None,
        "d00_20_band_exit_count": None,
        "d00_20_band_sample_fraction": None,
        "d00_20_band_dwell_seconds": None,
        "seconds_since_last_d00_20_entry_at_r30": None,
        "d00_20_band_transition_type": "UNAVAILABLE",
    }
    samples = sorted(
        (
            (int(float(sample[0])), float(sample[1]))
            for sample in ((trajectory or {}).get("recent_samples") or [])
            if isinstance(sample, (list, tuple))
            and len(sample) == 2
            and as_float(sample[0]) is not None
            and as_float(sample[1]) is not None
            and captured_epoch_ms - 65_000 <= int(float(sample[0])) <= captured_epoch_ms
        ),
        key=lambda sample: sample[0],
    )
    if not samples:
        return result
    deduplicated: list[tuple[int, float]] = []
    for sample in samples:
        if deduplicated and sample[0] == deduplicated[-1][0]:
            deduplicated[-1] = sample
        else:
            deduplicated.append(sample)
    samples = deduplicated
    inside = [abs(spot - opening_reference_price) <= 20 for _, spot in samples]
    entries = 0
    exits = 0
    last_entry_ms: int | None = samples[0][0] if inside[0] else None
    dwell_ms = 0
    for index in range(1, len(samples)):
        previous_inside = inside[index - 1]
        current_inside = inside[index]
        if not previous_inside and current_inside:
            entries += 1
            last_entry_ms = samples[index][0]
        elif previous_inside and not current_inside:
            exits += 1
        if previous_inside:
            dwell_ms += max(0, samples[index][0] - samples[index - 1][0])
    if inside[0] and exits == 0:
        transition_type = "STAYED_INSIDE"
    elif inside[0] and entries > 0:
        transition_type = "EXITED_AND_REENTERED"
    elif not inside[0] and entries > 0 and inside[-1]:
        transition_type = "ENTERED_FROM_OUTSIDE"
    elif not inside[0] and entries == 0:
        transition_type = "STAYED_OUTSIDE"
    else:
        transition_type = "ENDED_OUTSIDE"
    result.update({
        "d00_20_band_entry_count": entries,
        "d00_20_band_exit_count": exits,
        "d00_20_band_sample_fraction": round(sum(inside) / len(inside), 8),
        "d00_20_band_dwell_seconds": round(dwell_ms / 1000, 3),
        "seconds_since_last_d00_20_entry_at_r30": (
            round((captured_epoch_ms - last_entry_ms) / 1000, 3)
            if last_entry_ms is not None and inside[-1] else None
        ),
        "d00_20_band_transition_type": transition_type,
    })
    return result


def movement_vs_shadow_direction(
    price_direction: Any, shadow_direction: Any
) -> str | None:
    price = str(price_direction or "")
    shadow = str(shadow_direction or "")
    if price == "FLAT":
        return "FLAT"
    if price not in {"UP", "DOWN"} or shadow not in {"UP", "DOWN"}:
        return None
    return "ALIGNED" if price == shadow else "OPPOSED"


def trajectory_fields(
    node: TriggerNode,
    feed: dict[str, Any],
    r60_row: dict[str, Any] | None,
    trajectory: dict[str, Any] | None,
) -> dict[str, Any]:
    absolute_distance = abs(float(feed["spot_mid"]) - float(feed["market"]["start_price"]))
    result: dict[str, Any] = {
        "signal_distance_interval": distance_interval(absolute_distance),
        "d00_20_distance_band": d00_20_distance_band(absolute_distance),
        "trajectory_schema": TRAJECTORY_SCHEMA,
    }
    if node.name != "R30":
        return result
    r60_distance = as_float((r60_row or {}).get("absolute_distance_usd"))
    r60_signed = as_float((r60_row or {}).get("signed_distance_usd"))
    r30_signed = float(feed["spot_mid"]) - float(feed["market"]["start_price"])
    change = absolute_distance - r60_distance if r60_distance is not None else None
    sampled_complete = bool(trajectory and trajectory.get("complete_from_r60") is True)
    crossings = int((trajectory or {}).get("crossing_count", 0) or 0)
    if not sampled_complete and r60_signed is not None and r60_signed * r30_signed < 0:
        crossings = max(crossings, 1)
    last_cross_ms = as_float((trajectory or {}).get("last_crossing_epoch_ms"))
    captured_ms = int(feed["captured_at_epoch_ms"])
    r60_capture_ms = as_float((r60_row or {}).get("capture_epoch_ms"))
    elapsed_seconds = (
        (captured_ms - r60_capture_ms) / 1000
        if r60_capture_ms is not None and captured_ms > r60_capture_ms else None
    )
    result.update({
        "r60_absolute_distance_usd": r60_distance,
        "r60_signed_distance_usd": r60_signed,
        "d00_20_r60_origin_band": d00_20_r60_origin_band(r60_distance),
        "r60_to_r30_distance_change_usd": round(change, 8) if change is not None else None,
        "r60_to_r30_elapsed_seconds": (
            round(elapsed_seconds, 3) if elapsed_seconds is not None else None
        ),
        "r60_to_r30_distance_velocity_usd_per_second": (
            round(change / elapsed_seconds, 8)
            if change is not None and elapsed_seconds is not None else None
        ),
        "trajectory_bucket": trajectory_bucket(change),
        "d00_20_trajectory_detail": d00_20_trajectory_detail(change),
        "crossed_opening_between_r60_r30": crossings > 0,
        "crossing_count_observed": crossings,
        "crossing_count_bucket": crossing_count_bucket(crossings, exact=sampled_complete),
        "crossing_observation_exact": sampled_complete,
        "crossing_observation_quality": (
            "sampled_forward" if sampled_complete else "endpoint_inference"
        ),
        "trajectory_complete_from_r60": sampled_complete,
        "trajectory_incomplete_reason": (trajectory or {}).get("incomplete_reason"),
        "trajectory_sample_count": int((trajectory or {}).get("sample_count", 0) or 0),
        "seconds_since_last_crossing_at_r30": (
            round((captured_ms - last_cross_ms) / 1000, 3)
            if last_cross_ms is not None else None
        ),
        "r60_r30_min_spot_mid": (trajectory or {}).get("min_spot_mid"),
        "r60_r30_max_spot_mid": (trajectory or {}).get("max_spot_mid"),
        "r60_r30_min_absolute_distance_usd": (
            trajectory or {}
        ).get("min_absolute_distance_usd"),
        "r60_r30_max_absolute_distance_usd": (
            trajectory or {}
        ).get("max_absolute_distance_usd"),
        **recent_movement_fields(
            trajectory,
            captured_epoch_ms=captured_ms,
            opening_reference_price=float(feed["market"]["start_price"]),
            seconds=30,
        ),
        **recent_movement_fields(
            trajectory,
            captured_epoch_ms=captured_ms,
            opening_reference_price=float(feed["market"]["start_price"]),
            seconds=15,
        ),
        **recent_movement_fields(
            trajectory,
            captured_epoch_ms=captured_ms,
            opening_reference_price=float(feed["market"]["start_price"]),
            seconds=10,
        ),
        **recent_movement_fields(
            trajectory,
            captured_epoch_ms=captured_ms,
            opening_reference_price=float(feed["market"]["start_price"]),
            seconds=5,
        ),
        **profitability_path_features(
            trajectory,
            captured_epoch_ms=captured_ms,
            opening_reference_price=float(feed["market"]["start_price"]),
            remaining_seconds=(
                float(feed["market"]["end_at_epoch_ms"]) - captured_ms
            ) / 1000,
        ),
        **d00_20_band_path_features(
            trajectory,
            captured_epoch_ms=captured_ms,
            opening_reference_price=float(feed["market"]["start_price"]),
        ),
    })
    shadow_direction = signal_direction(
        float(feed["market"]["start_price"]), float(feed["spot_mid"])
    )
    for seconds in (30, 15, 10, 5):
        result[f"recent_{seconds}s_price_vs_shadow_direction"] = (
            movement_vs_shadow_direction(
                result.get(f"recent_{seconds}s_price_direction"), shadow_direction
            )
        )
    velocity_5 = as_float(result.get("recent_5s_distance_velocity_usd_per_second"))
    velocity_10 = as_float(result.get("recent_10s_distance_velocity_usd_per_second"))
    result["recent_5s_vs_10s_distance_velocity_change"] = (
        round(velocity_5 - velocity_10, 8)
        if velocity_5 is not None and velocity_10 is not None else None
    )
    result["returned_to_r60_side_after_crossing"] = bool(
        crossings >= 2
        and r60_signed is not None
        and r60_signed * r30_signed > 0
    )
    return result


def add_first_policy_memberships(
    market_id: str,
    memberships: list[str],
    first_by_threshold: dict[str, dict[str, str]],
    node_name: str,
) -> list[str]:
    result = list(memberships)
    for threshold in DISTANCE_THRESHOLDS_USD:
        key = str(threshold)
        if f"T{threshold}" not in memberships:
            continue
        first_by_threshold.setdefault(key, {})
        if market_id not in first_by_threshold[key]:
            first_by_threshold[key][market_id] = node_name
            result.append(f"R_FIRST_T{threshold}")
    return result


def latency_sensitive_window(
    feed: dict[str, Any], *, local_now: float | None = None,
) -> bool:
    """Keep blocking history/report work outside R60 through the final tick."""
    market = feed.get("market") or {}
    end_ms = as_float(market.get("end_at_epoch_ms"))
    if end_ms is None:
        return False
    local_ms = (time.time() if local_now is None else local_now) * 1000
    remaining = (end_ms - feed_clock_epoch_ms(feed, local_ms)) / 1000
    return RAW_CAPTURE_END_SECONDS <= remaining <= MAINTENANCE_GUARD_SECONDS


def prefetch_quote_metadata(
    client: Any, feed: dict[str, Any], previous: dict[str, Any],
) -> dict[str, Any]:
    """Warm only current-market metadata and its HTTP connection, never a book."""
    market = feed.get("market") or {}
    market_id = str(market.get("market_id") or "")
    end_ms = as_float(market.get("end_at_epoch_ms"))
    if not market_id or end_ms is None or not feed_is_fresh(feed):
        return previous
    if previous.get("market_id") == market_id:
        return previous
    remaining = (end_ms - feed_clock_epoch_ms(feed, time.time() * 1000)) / 1000
    low, high = QUOTE_PREFETCH_WINDOW_SECONDS
    if not low <= remaining <= high:
        return previous
    started = time.perf_counter()
    result = {"market_id": market_id, "started_at": utc_iso()}
    try:
        resolved = client.resolve_market({
            "ts": feed.get("captured_at"),
            "title": market.get("title"),
            "dir": "UP",
        })
        result.update(status="READY", predict_market_id=resolved.market_id)
    except Exception as exc:
        # One attempt per market; the real R30 request keeps its normal fallback.
        result.update(status="FAILED", error_type=type(exc).__name__)
    result["elapsed_ms"] = round((time.perf_counter() - started) * 1000, 1)
    result["completed_epoch_ms"] = int(time.time() * 1000)
    return result


def request_real_quote(
    client: Any,
    _wallet_address: str,
    *,
    market_id: str,
    title: str,
    direction: str,
    signal_time: str | None = None,
    market_end_epoch_ms: int | None = None,
    clock_offset_ms: float = 0.0,
) -> dict[str, Any]:
    started_epoch_ms = int(time.time() * 1000)
    started = time.perf_counter()
    timings = {
        "quote_timing_schema": QUOTE_TIMING_SCHEMA,
        "quote_market_resolve_ms": None,
        "quote_orderbook_calculation_ms": None,
    }
    try:
        market = client.resolve_market({
            "ts": signal_time or utc_iso(),
            "title": title,
            "dir": direction,
        })
        resolved = time.perf_counter()
        timings["quote_market_resolve_ms"] = round((resolved - started) * 1000, 1)
        prepared = client.quote_market_buy(
            market=market,
            direction=direction,
            stake_usdt=STAKE_USDT,
            slippage_bps=QUOTE_SLIPPAGE_BPS,
        )
        timings["quote_orderbook_calculation_ms"] = round(
            (time.perf_counter() - resolved) * 1000, 1
        )
        elapsed_ms = round((time.perf_counter() - started) * 1000, 1)
        display_price = float(prepared.best_book_price)
        quote_price = float(prepared.average_price)
        gross_shares = float(prepared.gross_shares)
        fee_share_qty = float(prepared.estimated_fee_shares)
        net_shares = float(prepared.estimated_net_shares)
        effective_price = float(prepared.planned_spend_usdt) / net_shares
        response_epoch_ms = int(time.time() * 1000)
        response_exchange_epoch_ms = int(round(response_epoch_ms + clock_offset_ms))
        expire_at = int(market_end_epoch_ms or response_exchange_epoch_ms)
        if expire_at <= response_exchange_epoch_ms:
            raise LiveSafetyError("Predict market has no remaining executable time")
        return {
            "status": "QUOTED",
            **timings,
            "quote_request_started_epoch_ms": started_epoch_ms,
            "quote_response_epoch_ms": response_epoch_ms,
            "quote_response_exchange_epoch_ms": response_exchange_epoch_ms,
            "quote_response_clock_offset_ms": round(clock_offset_ms, 3),
            "quote_request_started_at": utc_iso(started_epoch_ms / 1000),
            "quote_response_at": utc_iso(response_epoch_ms / 1000),
            "quote_request_ms": elapsed_ms,
            "quote_venue": "predict.fun",
            "quote_source": "predict_orderbook_read_only",
            "predict_market_id": prepared.market.market_id,
            "predict_category_slug": prepared.market.category_slug,
            "predict_orderbook_update_epoch_ms": prepared.orderbook_update_timestamp_ms,
            "predict_orderbook_age_ms": max(
                0, response_epoch_ms - prepared.orderbook_update_timestamp_ms
            ) if prepared.orderbook_update_timestamp_ms > 0 else None,
            "predict_fee_rate_bps": prepared.market.fee_rate_bps,
            "display_price": round(display_price, 8),
            "quote_price": round(quote_price, 8),
            "display_to_quote_absolute": round(abs(quote_price - display_price), 8),
            "display_to_quote_bps": round(
                (quote_price / display_price - 1) * 10000, 2
            ),
            "quote_expire_at_epoch_ms": expire_at,
            "quote_expiry_margin_seconds_at_response": round(
                (expire_at - response_exchange_epoch_ms) / 1000, 3
            ),
            "quote_slippage_bps_requested": QUOTE_SLIPPAGE_BPS,
            "quote_worst_book_price": round(float(prepared.worst_book_price), 8),
            "quote_signed_max_price": round(float(prepared.signed_max_price), 8),
            "quote_depth_levels": prepared.depth_levels,
            "planned_spend_usdt": round(float(prepared.planned_spend_usdt), 8),
            "gross_shares": round(gross_shares, 8),
            "net_shares": round(net_shares, 8),
            "fee_share_qty": round(fee_share_qty, 8),
            "fee_estimated_usdt_at_quote": round(fee_share_qty * quote_price, 8),
            "effective_price_including_fee": round(effective_price, 8),
            "quote_contract_valid": True,
            "shadow_live_equivalent_executable": True,
            "fee_source": "predict_feeRateBps_symmetric_buy_estimate",
            "fee_is_estimated": True,
            "private_key_loaded": False,
            "order_signed": False,
            "order_submission_capability": False,
        }
    except (LiveSafetyError, TypeError, ValueError, OverflowError) as exc:
        response_epoch_ms = int(time.time() * 1000)
        return {
            "status": "QUOTE_FAILED",
            **timings,
            "quote_request_started_epoch_ms": started_epoch_ms,
            "quote_response_epoch_ms": response_epoch_ms,
            "quote_request_started_at": utc_iso(started_epoch_ms / 1000),
            "quote_response_at": utc_iso(response_epoch_ms / 1000),
            "quote_request_ms": round((time.perf_counter() - started) * 1000, 1),
            "reason": str(exc)[:200],
            "shadow_live_equivalent_executable": False,
        }
    except Exception as exc:
        response_epoch_ms = int(time.time() * 1000)
        return {
            "status": "QUOTE_FAILED",
            **timings,
            "quote_request_started_epoch_ms": started_epoch_ms,
            "quote_response_epoch_ms": response_epoch_ms,
            "quote_request_started_at": utc_iso(started_epoch_ms / 1000),
            "quote_response_at": utc_iso(response_epoch_ms / 1000),
            "quote_request_ms": round((time.perf_counter() - started) * 1000, 1),
            "reason": f"{type(exc).__name__}: quote request failed",
            "shadow_live_equivalent_executable": False,
        }


def quote_return_snapshot(
    feed: dict[str, Any],
    *,
    market_id: str,
    opening_reference_price: float,
    market_end_epoch_ms: int,
    quote_response_epoch_ms: Any,
    signal_distance_interval: str | None,
    signal_signed_distance_usd: Any = None,
    snapshot_observed_epoch_ms: Any = None,
) -> dict[str, Any]:
    response_ms = as_float(quote_response_epoch_ms)
    captured_ms = as_float(feed.get("captured_at_epoch_ms"))
    observed_local_ms = as_float(snapshot_observed_epoch_ms)
    if observed_local_ms is None:
        observed_local_ms = time.time() * 1000
    response_clock_ms = (
        feed_clock_epoch_ms(feed, response_ms) if response_ms is not None else None
    )
    observed_clock_ms = feed_clock_epoch_ms(feed, observed_local_ms)
    response_age_ms = (
        response_clock_ms - captured_ms
        if response_clock_ms is not None and captured_ms is not None
        else None
    )
    snapshot_age_ms = (
        observed_clock_ms - captured_ms if captured_ms is not None else None
    )
    depth_age_ms = as_float(feed.get("depth_age_ms"))
    market = feed.get("market") if isinstance(feed.get("market"), dict) else {}
    valid = bool(
        response_ms is not None
        and captured_ms is not None
        and str(market.get("market_id", "")) == market_id
        and as_float(feed.get("spot_mid")) is not None
        and feed.get("healthy") is True
        and response_age_ms is not None
        and abs(response_age_ms) <= MAX_FEED_AGE_SECONDS * 1000
        and snapshot_age_ms is not None
        and 0 <= snapshot_age_ms <= MAX_FEED_AGE_SECONDS * 1000
        and depth_age_ms is not None
        and 0 <= depth_age_ms <= MAX_FEED_AGE_SECONDS * 1000
    )
    result: dict[str, Any] = {
        "quote_return_feed_valid": valid,
        "quote_return_feed_healthy": feed.get("healthy") is True,
        "quote_return_feed_health_reason": feed.get("health_reason"),
        "quote_return_snapshot_observed_epoch_ms": int(observed_local_ms),
        "quote_response_exchange_epoch_ms": (
            int(round(response_clock_ms)) if response_clock_ms is not None else None
        ),
        "quote_return_feed_snapshot_age_ms": (
            round(snapshot_age_ms, 1) if snapshot_age_ms is not None else None
        ),
        "quote_response_remaining_seconds_wall": (
            round((market_end_epoch_ms - response_clock_ms) / 1000, 3)
            if response_clock_ms is not None else None
        ),
    }
    if not valid:
        return result
    spot_mid = float(feed["spot_mid"])
    signed = spot_mid - opening_reference_price
    signal_signed = as_float(signal_signed_distance_usd)
    interval = distance_interval(abs(signed))
    result.update({
        "quote_return_feed_capture_epoch_ms": int(captured_ms),
        "quote_return_feed_age_ms": round(response_age_ms, 1),
        "quote_return_spot_mid": round(spot_mid, 8),
        "quote_return_signed_distance_usd": round(signed, 8),
        "quote_return_absolute_distance_usd": round(abs(signed), 8),
        "quote_return_distance_change_usd": (
            round(abs(signed) - abs(signal_signed), 8)
            if signal_signed is not None else None
        ),
        "quote_return_same_side_of_open": (
            signed * signal_signed > 0
            if signal_signed is not None and signal_signed != 0 and signed != 0
            else signed == signal_signed
            if signal_signed is not None
            else None
        ),
        "quote_return_distance_interval": interval,
        "quote_return_same_signal_distance_interval": interval == signal_distance_interval,
        "quote_return_remaining_seconds_feed": round(
            (market_end_epoch_ms - captured_ms) / 1000, 3
        ),
    })
    return result


def wilson_lower_bound(wins: int, total: int, z: float = 1.959963984540054) -> float | None:
    if total <= 0 or wins < 0 or wins > total:
        return None
    probability = wins / total
    z_squared = z * z
    denominator = 1 + z_squared / total
    centre = probability + z_squared / (2 * total)
    radius = z * math.sqrt(
        probability * (1 - probability) / total + z_squared / (4 * total * total)
    )
    return max(0.0, (centre - radius) / denominator)


def profitability_cohorts(row: dict[str, Any]) -> list[str]:
    """Pre-registered, overlapping research cohorts; never sum their PnL."""
    if row.get("node") != "R30":
        return []
    result = ["P_ALL_R30"]
    distance_name = row.get("signal_distance_interval")
    trajectory_name = row.get("trajectory_bucket")
    crossing_name = row.get("crossing_count_bucket")
    if distance_name == "D00_20":
        result.append("P_D00_20")
        if trajectory_name in {"FLAT_LT5", "WIDEN_5_15"}:
            result.append("P_D00_20_NON_APPROACH")
        if (
            row.get("local_market_regime") == "CHOP"
            and row.get("local_market_regime_fresh") is True
        ):
            result.append("P_D00_20_LOCAL_CHOP")
    if crossing_name == "CROSS_2_PLUS_SAMPLED":
        result.append("P_CROSS_2_PLUS")
    if (
        distance_name in {"D20_25", "D25_30"}
        and trajectory_name == "APPROACH_GE5"
    ):
        result.append("P_D20_30_APPROACH_REFERENCE")
    return result


def profitability_evidence_snapshot(
    row: dict[str, Any],
    history_rows: Iterable[dict[str, Any]],
) -> dict[str, Any]:
    """Attach a no-look-ahead EV gate using only previously settled real quotes."""
    cohorts = profitability_cohorts(row)
    capture_ms = as_float(row.get("capture_epoch_ms"))
    prior = [
        item
        for item in history_rows
        if item.get("node") == "R30"
        and item.get("status") == "SETTLED"
        and item.get("real_data_audit_schema") == REAL_DATA_AUDIT_SCHEMA
        and item.get("forward_candidate_executable") is True
        and item.get("settlement_source") == "binance_resolved"
        and as_float(item.get("capture_epoch_ms")) is not None
        and (capture_ms is None or float(item["capture_epoch_ms"]) < capture_ms)
    ]
    evidence: list[dict[str, Any]] = []
    for name in cohorts:
        matches = [item for item in prior if name in profitability_cohorts(item)]
        wins = sum(item.get("won") is True for item in matches)
        lower = wilson_lower_bound(wins, len(matches))
        evidence.append({
            "cohort": name,
            "prior_markets": len(matches),
            "prior_wins": wins,
            "prior_win_rate": round(wins / len(matches), 8) if matches else None,
            "wilson_lower_95": round(lower, 8) if lower is not None else None,
            "minimum_sample_ready": (
                len(matches) >= PROFITABILITY_MIN_PRIOR_MARKETS
                and wins >= PROFITABILITY_MIN_PRIOR_WINS
            ),
        })
    ready_evidence = [item for item in evidence if item["minimum_sample_ready"]]
    best = max(
        ready_evidence,
        key=lambda item: float(item.get("wilson_lower_95") or 0),
        default=None,
    )
    effective_price = as_float(row.get("effective_price_including_fee"))
    quote_latency = as_float(row.get("quote_request_ms"))
    return_remaining = as_float(row.get("quote_response_remaining_seconds_wall"))
    display_difference = as_float(row.get("display_to_quote_absolute"))
    return_distance_change = as_float(row.get("quote_return_distance_change_usd"))
    expiry_margin = as_float(row.get("quote_expiry_margin_seconds_at_response"))
    quality_checks = {
        "strict_real_data_gate": row.get("forward_candidate_executable") is True,
        "quote_latency_under_2s": (
            quote_latency is not None
            and quote_latency <= PROFITABILITY_MAX_QUOTE_LATENCY_MS
        ),
        "quote_return_at_least_29s": (
            return_remaining is not None
            and return_remaining >= PROFITABILITY_MIN_R30_RETURN_SECONDS
        ),
        "display_quote_difference_lte_0_03": (
            display_difference is not None
            and display_difference <= PROFITABILITY_MAX_DISPLAY_QUOTE_DIFFERENCE
        ),
        "quote_return_distance_change_lte_2u": (
            return_distance_change is not None
            and abs(return_distance_change)
            <= PROFITABILITY_MAX_RETURN_DISTANCE_CHANGE_USD
        ),
        "quote_return_same_side_of_open": (
            row.get("quote_return_same_side_of_open") is True
        ),
        "quote_expiry_margin_at_least_2s": (
            expiry_margin is not None
            and expiry_margin >= PROFITABILITY_MIN_QUOTE_EXPIRY_MARGIN_SECONDS
        ),
        "local_path_features_fresh": row.get("local_market_regime_fresh") is True,
    }
    lower = as_float((best or {}).get("wilson_lower_95"))
    conservative_edge = (
        lower - effective_price
        if lower is not None and effective_price is not None else None
    )
    evidence_ready = bool(
        best
        and conservative_edge is not None
        and conservative_edge >= PROFITABILITY_EDGE_BUFFER
    )
    candidate = bool(all(quality_checks.values()) and evidence_ready)
    failed = [name for name, passed in quality_checks.items() if not passed]
    if best is None:
        failed.append("prior_evidence_minimum_not_met")
    elif not evidence_ready:
        failed.append("conservative_edge_below_2pct")
    return {
        "profitability_research_schema": PROFITABILITY_RESEARCH_SCHEMA,
        "profitability_analysis_phase": PROFITABILITY_ANALYSIS_PHASE,
        "profitability_cohorts": cohorts,
        "profitability_prior_evidence": evidence,
        "profitability_best_cohort": (best or {}).get("cohort"),
        "profitability_prior_markets": (best or {}).get("prior_markets"),
        "profitability_prior_wins": (best or {}).get("prior_wins"),
        "profitability_prior_win_rate": (best or {}).get("prior_win_rate"),
        "profitability_wilson_lower_95": (best or {}).get("wilson_lower_95"),
        "profitability_break_even_probability": effective_price,
        "profitability_conservative_edge": (
            round(conservative_edge, 8) if conservative_edge is not None else None
        ),
        "profitability_min_prior_markets": PROFITABILITY_MIN_PRIOR_MARKETS,
        "profitability_min_prior_wins": PROFITABILITY_MIN_PRIOR_WINS,
        "profitability_required_edge": PROFITABILITY_EDGE_BUFFER,
        "profitability_execution_quality_checks": quality_checks,
        "profitability_execution_quality_passed": all(quality_checks.values()),
        "profitability_candidate_executable": candidate,
        "profitability_candidate_failed_reasons": failed,
        "profitability_shadow_only": True,
        "profitability_excluded_from_legacy_baseline_totals": True,
    }


def d00_20_cohort_memberships(row: dict[str, Any]) -> list[str]:
    """Pre-registered 0-20U cohorts; labels overlap and their PnL is never summed."""
    if row.get("node") != "R30" or row.get("d00_20_distance_band") is None:
        return []
    result = ["D20_C0_ALL"]
    direction = row.get("direction")
    crossing = row.get("crossing_count_bucket")
    exact = row.get("crossing_observation_exact") is True
    trajectory = row.get("trajectory_bucket")
    if direction == "UP":
        result.append("D20_CTRL_UP")
    if crossing == "CROSS_1_SAMPLED":
        result.append("D20_CTRL_CROSS_1")
    elif crossing == "CROSS_2_PLUS_SAMPLED":
        result.append("D20_CTRL_CROSS_2_PLUS")
    if trajectory in {"WIDEN_5_15", "WIDEN_GE15"}:
        result.append("D20_CTRL_WIDEN_GE5")
    if exact and crossing == "CROSS_0_SAMPLED":
        result.append("D20_C1_EXACT_NO_CROSS")
        if direction == "DOWN":
            result.append("D20_C2_DOWN_EXACT_NO_CROSS")
            if trajectory == "FLAT_LT5":
                result.append("D20_C3_DOWN_EXACT_NO_CROSS_FLAT")
            if (
                row.get("r30_refined_forward_schema")
                == R30_REFINED_FORWARD_SCHEMA
                and row.get("d00_20_distance_band") in {"D10_15", "D15_20"}
                and row.get("local_market_regime") in {"CHOP", "UNCERTAIN"}
            ):
                result.append("D20_C4_DOWN_NO_CROSS_D10_20_CHOP_UNCERTAIN")
                quote_price = as_float(row.get("quote_price"))
                if quote_price is not None and 0.10 <= quote_price <= 0.29:
                    result.append("D20_C5_C4_QUOTE_010_029")
    return result


def d00_20_execution_snapshot(row: dict[str, Any]) -> dict[str, Any]:
    """Attach execution-quality facts to one real 2U 0-20U quote."""
    quote_latency = as_float(row.get("quote_request_ms"))
    return_remaining = as_float(row.get("quote_response_remaining_seconds_wall"))
    display_difference = as_float(row.get("display_to_quote_absolute"))
    return_distance_change = as_float(row.get("quote_return_distance_change_usd"))
    expiry_margin = as_float(row.get("quote_expiry_margin_seconds_at_response"))
    checks = {
        "r30_d00_20_scope": (
            row.get("node") == "R30"
            and row.get("d00_20_distance_band") in D00_20_DISTANCE_BAND_NAMES
        ),
        "strict_real_2u_quote": row.get("forward_candidate_executable") is True,
        "quote_latency_under_2s": (
            quote_latency is not None
            and quote_latency <= PROFITABILITY_MAX_QUOTE_LATENCY_MS
        ),
        "quote_return_at_least_29s": (
            return_remaining is not None
            and return_remaining >= PROFITABILITY_MIN_R30_RETURN_SECONDS
        ),
        "display_quote_difference_lte_0_03": (
            display_difference is not None
            and display_difference <= PROFITABILITY_MAX_DISPLAY_QUOTE_DIFFERENCE
        ),
        "quote_return_distance_change_lte_2u": (
            return_distance_change is not None
            and abs(return_distance_change)
            <= PROFITABILITY_MAX_RETURN_DISTANCE_CHANGE_USD
        ),
        "quote_return_still_d00_20": (
            row.get("quote_return_distance_interval") == "D00_20"
        ),
        "quote_return_same_side_of_open": (
            row.get("quote_return_same_side_of_open") is True
        ),
        "quote_expiry_margin_at_least_2s": (
            expiry_margin is not None
            and expiry_margin >= PROFITABILITY_MIN_QUOTE_EXPIRY_MARGIN_SECONDS
        ),
        "exact_r60_r30_trajectory": (
            row.get("trajectory_complete_from_r60") is True
            and row.get("crossing_observation_exact") is True
        ),
    }
    return {
        "d00_20_quote_price_band": quote_price_interval(row.get("quote_price")),
        "d00_20_effective_price_band": quote_price_interval(
            row.get("effective_price_including_fee")
        ),
        "d00_20_execution_quality_checks": checks,
        "d00_20_execution_aligned": all(checks.values()),
        "d00_20_execution_failed_reasons": [
            name for name, passed in checks.items() if not passed
        ],
    }


def opposite_direction(direction: str | None) -> str | None:
    return {"UP": "DOWN", "DOWN": "UP"}.get(direction)


def profitability_experiment_arm(market_id: Any) -> str:
    """Stable 50/50 assignment; one extra research arm per market at most."""
    digest = hashlib.sha256(str(market_id).encode("utf-8")).digest()
    return (
        "R30_MOMENTUM_CONTROL"
        if int.from_bytes(digest[:4], "big") % 2 == 0
        else "R15_LATE_REVERSAL"
    )


def profitability_experiment_key(market_id: Any, arm: str) -> str:
    return f"{market_id}:PROFIT_EXPERIMENT:{arm}"


def evaluate_profitability_experiment(
    client: Any,
    wallet_address: str,
    feed: dict[str, Any],
    *,
    arm: str,
    proxy_status: dict[str, Any] | None = None,
) -> dict[str, Any]:
    if arm not in PROFITABILITY_EXPERIMENT_NODES:
        raise ValueError(f"Unknown profitability experiment arm: {arm}")
    market = feed["market"]
    market_id = str(market["market_id"])
    start_price = float(market["start_price"])
    spot_mid = float(feed["spot_mid"])
    signed = spot_mid - start_price
    absolute = abs(signed)
    trailing = signal_direction(start_price, spot_mid)
    direction = (
        opposite_direction(trailing)
        if arm == "R30_MOMENTUM_CONTROL" else trailing
    )
    captured_ms = int(feed["captured_at_epoch_ms"])
    end_ms = int(market["end_at_epoch_ms"])
    remaining = (end_ms - captured_ms) / 1000
    signal_proxy = proxy_status_summary() if proxy_status is None else proxy_status
    base = {
        "time": utc_iso(),
        "version": VERSION,
        "profitability_experiment_schema": PROFITABILITY_EXPERIMENT_SCHEMA,
        "profitability_analysis_phase": PROFITABILITY_ANALYSIS_PHASE,
        "experiment_id": profitability_experiment_key(market_id, arm),
        "market_id": market_id,
        "market_topic_id": str(market.get("market_topic_id", "")),
        "title": market.get("title"),
        "arm": arm,
        "node": PROFITABILITY_EXPERIMENT_NODES[arm].name,
        "target_remaining_seconds": PROFITABILITY_EXPERIMENT_NODES[
            arm
        ].remaining_seconds,
        "measured_remaining_seconds": round(remaining, 3),
        "capture_time": feed.get("captured_at"),
        "capture_epoch_ms": captured_ms,
        "market_start_epoch_ms": market.get("start_at_epoch_ms"),
        "market_end_epoch_ms": end_ms,
        "opening_reference_price": round(start_price, 8),
        "opening_price_source": market.get("price_feed_provider"),
        "spot_source": feed.get("source"),
        "spot_mid": round(spot_mid, 8),
        "signed_distance_usd": round(signed, 8),
        "absolute_distance_usd": round(absolute, 8),
        "absolute_distance_bps": round(absolute / start_price * 10000, 4),
        "signal_distance_interval": distance_interval(absolute),
        "direction": direction,
        "direction_model": (
            "leading_outcome_momentum"
            if arm == "R30_MOMENTUM_CONTROL"
            else "trailing_outcome_reversal"
        ),
        "stake_usdt": float(STAKE_USDT),
        "feed_depth_age_ms": feed.get("depth_age_ms"),
        "feed_trade_age_ms": feed.get("trade_age_ms"),
        "real_data_audit_schema": REAL_DATA_AUDIT_SCHEMA,
        "binance_proxy_url": signal_proxy.get("dedicated_proxy"),
        "proxy_ready_at_signal": dedicated_proxy_ready(signal_proxy),
        "proxy_selected_route_at_signal": signal_proxy.get("selected_route"),
        "proxy_health_latency_ms_at_signal": signal_proxy.get("health_latency_ms"),
        "counterfactual_shadow_only": True,
        "excluded_from_legacy_baseline_totals": True,
        "excluded_from_overall_reversal_pnl": True,
    }
    if direction is None:
        return {**base, "status": "SKIPPED_FLAT", "reason": "spot equals opening"}
    if absolute > 50:
        return {
            **base,
            "status": "SKIPPED_THRESHOLD",
            "reason": "profit experiment keeps the original <=50U scope",
        }
    quote = request_real_quote(
        client,
        wallet_address,
        market_id=market_id,
        title=str(market.get("title", "")),
        direction=direction,
        signal_time=str(feed.get("captured_at") or utc_iso()),
        market_end_epoch_ms=end_ms,
        clock_offset_ms=feed_clock_offset_ms(feed),
    )
    return_feed = read_json(FEED_STATE)
    return_context = quote_return_snapshot(
        return_feed,
        market_id=market_id,
        opening_reference_price=start_price,
        market_end_epoch_ms=end_ms,
        quote_response_epoch_ms=quote.get("quote_response_epoch_ms"),
        signal_distance_interval=distance_interval(absolute),
        signal_signed_distance_usd=signed,
    )
    return_proxy = proxy_status_summary()
    result = {
        **base,
        **quote,
        **return_context,
        "quote_return_proxy_ready": dedicated_proxy_ready(return_proxy),
        "quote_return_proxy_status_updated_at": return_proxy.get("updated_at"),
        "quote_return_proxy_health_latency_ms": return_proxy.get(
            "health_latency_ms"
        ),
        "quote_return_proxy_selected_route": return_proxy.get("selected_route"),
    }
    minimum_return_seconds = 29.0 if arm == "R30_MOMENTUM_CONTROL" else 12.0
    quality_checks = {
        "real_2u_quote": quote.get("quote_contract_valid") is True,
        "signal_proxy_17897_healthy": dedicated_proxy_ready(signal_proxy),
        "return_proxy_17897_healthy": dedicated_proxy_ready(return_proxy),
        "return_feed_healthy": return_context.get("quote_return_feed_valid") is True,
        "return_same_distance_interval": return_context.get(
            "quote_return_same_signal_distance_interval"
        ) is True,
        "return_same_side_of_open": return_context.get(
            "quote_return_same_side_of_open"
        ) is True,
        "quote_latency_under_2s": (
            as_float(quote.get("quote_request_ms")) is not None
            and float(quote["quote_request_ms"]) <= PROFITABILITY_MAX_QUOTE_LATENCY_MS
        ),
        "return_time_remaining": (
            as_float(return_context.get("quote_response_remaining_seconds_wall"))
            is not None
            and float(return_context["quote_response_remaining_seconds_wall"])
            >= minimum_return_seconds
        ),
        "display_quote_difference_lte_0_03": (
            as_float(quote.get("display_to_quote_absolute")) is not None
            and float(quote["display_to_quote_absolute"])
            <= PROFITABILITY_MAX_DISPLAY_QUOTE_DIFFERENCE
        ),
    }
    result.update({
        "experiment_execution_checks": quality_checks,
        "experiment_execution_aligned": all(quality_checks.values()),
        "experiment_failed_reasons": [
            name for name, passed in quality_checks.items() if not passed
        ],
    })
    return result


def missed_profitability_experiment(
    *,
    market: dict[str, Any],
    arm: str,
    remaining_seconds: float,
    reason: str,
) -> dict[str, Any]:
    market_id = str(market.get("market_id", ""))
    node = PROFITABILITY_EXPERIMENT_NODES[arm]
    return {
        "time": utc_iso(),
        "version": VERSION,
        "profitability_experiment_schema": PROFITABILITY_EXPERIMENT_SCHEMA,
        "profitability_analysis_phase": PROFITABILITY_ANALYSIS_PHASE,
        "experiment_id": profitability_experiment_key(market_id, arm),
        "market_id": market_id,
        "market_topic_id": str(market.get("market_topic_id", "")),
        "title": market.get("title"),
        "arm": arm,
        "node": node.name,
        "target_remaining_seconds": node.remaining_seconds,
        "measured_remaining_seconds": round(remaining_seconds, 3),
        "status": "MISSED_TIMING",
        "reason": reason,
        "counterfactual_shadow_only": True,
        "excluded_from_legacy_baseline_totals": True,
        "excluded_from_overall_reversal_pnl": True,
    }


def load_latest_rows(path: Path = OUTPUT_LOG) -> dict[str, dict[str, Any]]:
    latest: dict[str, dict[str, Any]] = {}
    if not path.exists():
        return latest
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue
            key = str(row.get("attempt_id", ""))
            if key:
                latest[key] = row
    return latest


def load_latest_profitability_experiments(
    path: Path = PROFITABILITY_EXPERIMENT_LOG,
) -> dict[str, dict[str, Any]]:
    latest: dict[str, dict[str, Any]] = {}
    if not path.exists():
        return latest
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue
            key = str(row.get("experiment_id", ""))
            if key:
                latest[key] = row
    return latest


def load_latest_trajectory_observations(
    path: Path = TRAJECTORY_LOG,
    *,
    market_ids: set[str] | None = None,
    fields: frozenset[str] | None = None,
) -> dict[str, dict[str, Any]]:
    latest: dict[str, dict[str, Any]] = {}
    if not path.exists():
        return latest
    with open_history_file(path) as handle:
        for line in handle:
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue
            if not isinstance(row, dict):
                continue
            if market_ids is not None and str(row.get("market_id", "")) not in market_ids:
                continue
            key = str(row.get("observation_id", ""))
            if key:
                latest[key] = (
                    row if fields is None else {k: row[k] for k in fields if k in row}
                )
    return latest


def final_path_fields(
    row: dict[str, Any],
    result: dict[str, Any],
    observations: dict[str, dict[str, Any]],
) -> dict[str, Any]:
    market_id = str(row.get("market_id", ""))
    opening = as_float(row.get("opening_reference_price"))
    settlement = as_float(result.get("btc_end"))
    fields: dict[str, Any] = {
        "final_direction_source": "spot_observation_to_official_settlement",
    }
    for seconds in (15, 10, 5):
        prefix = f"final_{seconds}s"
        observation = observations.get(f"{market_id}:OBS_R{seconds}", {})
        observed_spot = as_float(observation.get("spot_mid"))
        observed_distance = as_float(observation.get("absolute_distance_usd"))
        if (
            observation.get("status") != "OBSERVED"
            or observed_spot is None
            or observed_distance is None
            or opening is None
            or settlement is None
        ):
            fields.update({
                f"{prefix}_spot_to_settlement_change_usd": None,
                f"{prefix}_price_direction": None,
                f"{prefix}_distance_change_usd": None,
                f"{prefix}_distance_direction": None,
            })
            continue
        spot_change = settlement - observed_spot
        distance_change = abs(settlement - opening) - observed_distance
        fields.update({
            f"{prefix}_spot_to_settlement_change_usd": round(spot_change, 8),
            f"{prefix}_price_direction": movement_direction(spot_change),
            f"{prefix}_distance_change_usd": round(distance_change, 8),
            f"{prefix}_distance_direction": distance_movement_direction(
                distance_change
            ),
        })
    latest_path_observation: dict[str, Any] = {}
    latest_path_node: str | None = None
    for node in ("R5", "R10", "R15"):
        candidate = observations.get(f"{market_id}:OBS_{node}", {})
        if candidate.get("status") == "OBSERVED" and candidate.get(
            "r30_entry_spot_mid"
        ) is not None:
            latest_path_observation = candidate
            latest_path_node = node
            break
    entry_spot = as_float(latest_path_observation.get("r30_entry_spot_mid"))
    minimum = as_float(latest_path_observation.get("r30_to_node_min_spot_mid"))
    maximum = as_float(latest_path_observation.get("r30_to_node_max_spot_mid"))
    direction = latest_path_observation.get("r30_entry_direction") or row.get("direction")
    if settlement is not None:
        minimum = settlement if minimum is None else min(minimum, settlement)
        maximum = settlement if maximum is None else max(maximum, settlement)
    favorable = adverse = None
    if (
        entry_spot is not None
        and minimum is not None
        and maximum is not None
        and direction in {"UP", "DOWN"}
    ):
        if direction == "UP":
            favorable = maximum - entry_spot
            adverse = entry_spot - minimum
        else:
            favorable = entry_spot - minimum
            adverse = maximum - entry_spot
    fields.update({
        "r30_to_settlement_path_observed_through_node": latest_path_node,
        "r30_to_settlement_path_observation_note": (
            "sampled_continuously_through_last_node_plus_official_settlement_endpoint"
            if latest_path_node else "official_settlement_endpoint_only"
        ),
        "r30_to_settlement_observed_max_favorable_move_usd": (
            round(favorable, 8) if favorable is not None else None
        ),
        "r30_to_settlement_observed_max_adverse_move_usd": (
            round(adverse, 8) if adverse is not None else None
        ),
    })
    return fields


def read_official_results(
    path: Path,
    offset: int,
    known: dict[str, dict[str, Any]],
) -> tuple[int, dict[str, dict[str, Any]]]:
    if not path.exists():
        return 0, known
    size = path.stat().st_size
    if size < offset:
        offset = 0
        known = {}
    with path.open("r", encoding="utf-8") as handle:
        handle.seek(offset)
        while True:
            line_start = handle.tell()
            line = handle.readline()
            if not line:
                break
            if not line.endswith("\n"):
                handle.seek(line_start)
                break
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue
            if (
                row.get("status") == "SETTLED"
                and row.get("settlement_source") == "binance_resolved"
                and row.get("result_direction") in {"UP", "DOWN", "FLAT"}
                and row.get("title")
            ):
                known[str(row["title"])] = {
                    "result_direction": row["result_direction"],
                    "btc_start": row.get("btc_s"),
                    "btc_end": row.get("btc_e"),
                    "settlement_source": "binance_resolved",
                    "observation_source": "official_research_ledger",
                }
        return handle.tell(), known


def query_official_result(client: Any, row: dict[str, Any]) -> dict[str, Any] | None:
    """Read the official resolved market even when no research signal existed."""
    topic_id = str(row.get("market_topic_id", ""))
    market_id = str(row.get("market_id", ""))
    if not topic_id or not market_id:
        return None
    detail = client.prediction_market_detail(topic_id)
    if not isinstance(detail, dict):
        return None
    markets = list(detail.get("markets", [])) + [
        market
        for item in detail.get("timeline", [])
        for market in item.get("markets", [])
    ]
    market = next(
        (item for item in markets if str(item.get("marketId")) == market_id), None
    )
    if not market or market.get("status") != "RESOLVED":
        return None
    winner = next(
        (
            outcome
            for outcome in market.get("outcomes", [])
            if as_float(outcome.get("price")) is not None
            and float(outcome["price"]) >= 0.999
        ),
        None,
    )
    variant = market.get("variantData") or detail.get("variantData") or {}
    if winner and winner.get("name") in {"Up", "Down"}:
        direction = str(winner["name"]).upper()
    else:
        # A resolved 0.5/0.5 market is a draw only with matching official
        # endpoints. Missing prices or ordinary unfinalized 0.5 books are not.
        try:
            start = Decimal(str(variant.get("startPrice")))
            end = Decimal(str(variant.get("endPrice")))
            outcomes = market.get("outcomes", [])
            prices = {item.get("name"): Decimal(str(item.get("price"))) for item in outcomes}
            flat = (
                start.is_finite() and end.is_finite() and start > 0 and start == end
                and len(outcomes) == 2 and set(prices) == {"Up", "Down"}
                and prices["Up"] == Decimal("0.5") and prices["Down"] == Decimal("0.5")
            )
        except (ArithmeticError, TypeError, ValueError):
            flat = False
        if not flat:
            return None
        direction = "FLAT"
    return {
        "result_direction": direction,
        "btc_start": variant.get("startPrice"),
        "btc_end": variant.get("endPrice"),
        "settlement_source": "binance_resolved",
        "observation_source": "official_market_detail",
    }


def probe_unresolved_official_results(
    client: Any,
    latest: dict[str, dict[str, Any]],
    official: dict[str, dict[str, Any]],
    last_probe_by_market: dict[str, float],
    *,
    now: float | None = None,
    max_probes: int = 3,
) -> int:
    now = time.time() if now is None else now
    found = 0
    probes = 0
    # Rotate by last probe time so unresolved historical markets cannot
    # consume every scan. Probe recent unvisited markets first on startup.
    pending = sorted(
        latest.values(),
        key=lambda row: (
            last_probe_by_market.get(str(row.get("market_id", "")), 0),
            -(as_float(row.get("market_end_epoch_ms")) or 0),
        ),
    )
    for row in pending:
        if row.get("status") != "QUOTED" or str(row.get("title", "")) in official:
            continue
        end_ms = as_float(row.get("market_end_epoch_ms"))
        market_id = str(row.get("market_id", ""))
        if end_ms is None or now < end_ms / 1000 + 2 or not market_id:
            continue
        if now - last_probe_by_market.get(market_id, 0) < 10:
            continue
        if probes >= max_probes:
            break
        last_probe_by_market[market_id] = now
        probes += 1
        try:
            result = query_official_result(client, row)
        except Exception as exc:
            health = getattr(client, "probe_health", None)
            if isinstance(health, dict) and not isinstance(exc, LiveSafetyError):
                health["errors"] = int(health.get("errors", 0)) + 1
                health["last_error"] = f"{type(exc).__name__}: {exc}"[:240]
            result = None
        if result:
            official[str(row["title"])] = result
            found += 1
    return found


def settle_quotes(
    latest: dict[str, dict[str, Any]],
    official: dict[str, dict[str, Any]],
    trajectory_observations: dict[str, dict[str, Any]] | None = None,
) -> int:
    pending = [
        (key, row) for key, row in latest.items()
        if row.get("status") == "QUOTED"
        and not row.get("predict_market_id")
        and str(row.get("title", "")) in official
    ]
    if not pending:
        return 0
    observations = (
        load_latest_trajectory_observations(
            market_ids={str(row.get("market_id", "")) for _, row in pending}
        )
        if trajectory_observations is None else trajectory_observations
    )
    settled_count = 0
    for attempt_id, row in pending:
        if row.get("status") != "QUOTED":
            continue
        if row.get('predict_market_id'):
            # Predict orders must use the destination venue's official result.
            # Binance outcomes remain trajectory/reference diagnostics only.
            continue
        result = official.get(str(row.get("title", "")))
        if not result:
            continue
        net_shares = as_float(row.get("net_shares"))
        if net_shares is None or net_shares <= 0:
            continue
        won = row.get("direction") == result["result_direction"]
        payout = net_shares / 2 if result["result_direction"] == "FLAT" else net_shares if won else 0.0
        pnl = payout - float(STAKE_USDT)
        settled = {
            **row,
            "time": utc_iso(),
            "status": "SETTLED",
            "won": won,
            "result_direction": result["result_direction"],
            "official_start_price": result.get("btc_start"),
            "official_settlement_price": result.get("btc_end"),
            "settlement_source": "binance_resolved",
            "settlement_observation_source": result.get("observation_source"),
            "net_pnl_usdt": round(pnl, 8),
            "pnl_source": "predict_estimated_net_shares_plus_binance_matching_settlement",
            **final_path_fields(row, result, observations),
        }
        append_json(OUTPUT_LOG, settled)
        latest[attempt_id] = settled
        settled_count += 1
    return settled_count


def settle_profitability_experiments(
    latest: dict[str, dict[str, Any]],
    official: dict[str, dict[str, Any]],
    *,
    output_path: Path = PROFITABILITY_EXPERIMENT_LOG,
) -> int:
    settled_count = 0
    for experiment_id, row in list(latest.items()):
        if row.get("status") != "QUOTED":
            continue
        result = official.get(str(row.get("title", "")))
        if not result:
            continue
        net_shares = as_float(row.get("net_shares"))
        if net_shares is None or net_shares <= 0:
            continue
        won = row.get("direction") == result.get("result_direction")
        payout = net_shares / 2 if result.get("result_direction") == "FLAT" else net_shares if won else 0.0
        pnl = payout - float(STAKE_USDT)
        settled = {
            **row,
            "time": utc_iso(),
            "status": "SETTLED",
            "won": won,
            "result_direction": result.get("result_direction"),
            "official_start_price": result.get("btc_start"),
            "official_settlement_price": result.get("btc_end"),
            "settlement_source": "binance_resolved",
            "settlement_observation_source": result.get("observation_source"),
            "net_pnl_usdt": round(pnl, 8),
            "pnl_source": "real_2u_quote_net_shares_plus_official_settlement",
            "excluded_from_legacy_baseline_totals": True,
            "excluded_from_overall_reversal_pnl": True,
        }
        append_json(output_path, settled)
        latest[experiment_id] = settled
        settled_count += 1
    return settled_count


def summarize_group(rows: Iterable[dict[str, Any]]) -> dict[str, Any]:
    items = list(rows)
    quoted = [row for row in items if row.get("status") in {"QUOTED", "SETTLED"}]
    settled = [row for row in items if row.get("status") == "SETTLED"]
    stake = len(settled) * float(STAKE_USDT)
    pnl = sum(float(row.get("net_pnl_usdt", 0) or 0) for row in settled)
    distances = [
        float(row["absolute_distance_usd"])
        for row in items
        if row.get("absolute_distance_usd") is not None
    ]
    quote_prices = [
        float(row["quote_price"]) for row in quoted if row.get("quote_price") is not None
    ]
    effective_prices = [
        float(row["effective_price_including_fee"])
        for row in quoted
        if row.get("effective_price_including_fee") is not None
    ]
    fees = [
        float(row["fee_estimated_usdt_at_quote"])
        for row in quoted
        if row.get("fee_estimated_usdt_at_quote") is not None
    ]
    latencies = [
        float(row["quote_request_ms"])
        for row in quoted
        if row.get("quote_request_ms") is not None
    ]
    equity = peak = max_drawdown = 0.0
    for row in sorted(settled, key=lambda item: str(item.get("capture_time", ""))):
        equity += float(row.get("net_pnl_usdt", 0) or 0)
        peak = max(peak, equity)
        max_drawdown = max(max_drawdown, peak - equity)
    return {
        "attempts": len(items),
        "quoted": len(quoted),
        "settled": len(settled),
        "wins": sum(row.get("won") is True for row in settled),
        "losses": sum(row.get("won") is False and row.get("result_direction") != "FLAT" for row in settled),
        "draws": sum(row.get("result_direction") == "FLAT" for row in settled),
        "win_rate": (
            sum(row.get("won") is True for row in settled) / len(settled)
            if settled else None
        ),
        "net_pnl": pnl,
        "roi": pnl / stake if stake else None,
        "max_drawdown": max_drawdown,
        "average_distance": sum(distances) / len(distances) if distances else None,
        "average_quote_price": (
            sum(quote_prices) / len(quote_prices) if quote_prices else None
        ),
        "average_effective_price": (
            sum(effective_prices) / len(effective_prices) if effective_prices else None
        ),
        "average_fee_usdt": sum(fees) / len(fees) if fees else None,
        "average_quote_latency_ms": (
            sum(latencies) / len(latencies) if latencies else None
        ),
    }


def _r30_analysis_rows(latest: dict[str, dict[str, Any]]) -> list[dict[str, Any]]:
    by_market_node: dict[tuple[str, str], dict[str, Any]] = {}
    for row in latest.values():
        market_id = str(row.get("market_id", ""))
        node = str(row.get("node", ""))
        if market_id and node in {"R60", "R30"}:
            by_market_node[(market_id, node)] = row
    derived: list[dict[str, Any]] = []
    for (market_id, node), row in by_market_node.items():
        if node != "R30":
            continue
        if row.get('predict_market_id') and row.get('status')=='SETTLED' and row.get('settlement_source')!='predict_resolved':
            row={**row,'status':'QUOTED','won':None,'net_pnl_usdt':None}
        r60 = by_market_node.get((market_id, "R60"), {})
        r30_abs = as_float(row.get("absolute_distance_usd"))
        r60_abs = as_float(row.get("r60_absolute_distance_usd"))
        if r60_abs is None:
            r60_abs = as_float(r60.get("absolute_distance_usd"))
        change = as_float(row.get("r60_to_r30_distance_change_usd"))
        if change is None and r30_abs is not None and r60_abs is not None:
            change = r30_abs - r60_abs
        r60_signed = as_float(row.get("r60_signed_distance_usd"))
        if r60_signed is None:
            r60_signed = as_float(r60.get("signed_distance_usd"))
        r30_signed = as_float(row.get("signed_distance_usd"))
        sampled_crossing = row.get("trajectory_complete_from_r60") is True
        crossings = int(as_float(row.get("crossing_count_observed")) or 0)
        if not sampled_crossing and r60_signed is not None and r30_signed is not None:
            if r60_signed * r30_signed < 0:
                crossings = max(crossings, 1)
        analysis_phase = (
            FORWARD_ANALYSIS_PHASE
            if row.get("analysis_phase") == FORWARD_ANALYSIS_PHASE
            else DISCOVERY_ANALYSIS_PHASE
        )
        derived.append({
            **row,
            "analysis_phase": analysis_phase,
            "signal_distance_interval": (
                row.get("signal_distance_interval") or distance_interval(r30_abs)
            ),
            "r60_absolute_distance_usd": r60_abs,
            "r60_signed_distance_usd": r60_signed,
            "r60_to_r30_distance_change_usd": change,
            "trajectory_bucket": row.get("trajectory_bucket") or trajectory_bucket(change),
            "crossed_opening_between_r60_r30": crossings > 0,
            "crossing_count_observed": crossings,
            "crossing_count_bucket": row.get("crossing_count_bucket")
            or crossing_count_bucket(crossings, exact=sampled_crossing),
            "crossing_observation_exact": sampled_crossing,
            "crossing_observation_quality": row.get("crossing_observation_quality")
            or ("sampled_forward" if sampled_crossing else "endpoint_inference"),
            "quote_price_interval": quote_price_interval(row.get("quote_price")),
        })
    return sorted(derived, key=lambda item: str(item.get("capture_time", "")))


def summarize_analysis_group(rows: Iterable[dict[str, Any]]) -> dict[str, Any]:
    items = list(rows)
    result = summarize_group(items)
    settled = [row for row in items if row.get("status") == "SETTLED"]
    losses_in_a_row = longest = 0
    for row in sorted(settled, key=lambda item: str(item.get("capture_time", ""))):
        if row.get("won") is False:
            losses_in_a_row += 1
            longest = max(longest, losses_in_a_row)
        else:
            losses_in_a_row = 0
    positive = sorted(
        (float(row.get("net_pnl_usdt", 0) or 0) for row in settled), reverse=True
    )
    positive = [value for value in positive if value > 0]
    positive_total = sum(positive)
    result.update({
        "markets": len({str(row.get("market_id", "")) for row in items if row.get("market_id")}),
        "longest_losing_streak": longest,
        "largest_win": positive[0] if positive else None,
        "largest_win_share_of_positive_gains": (
            positive[0] / positive_total if positive and positive_total > 0 else None
        ),
    })
    return result


def _outlier_sensitivity(rows: Iterable[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    settled = [row for row in rows if row.get("status") == "SETTLED"]
    profitable = sorted(
        (
            row for row in settled
            if float(row.get("net_pnl_usdt", 0) or 0) > 0
        ),
        key=lambda row: float(row.get("net_pnl_usdt", 0) or 0),
        reverse=True,
    )
    result: dict[str, dict[str, Any]] = {}
    for count in (0, 1, 3, 5):
        removed_ids = {id(row) for row in profitable[:count]}
        retained = [row for row in settled if id(row) not in removed_ids]
        pnl = sum(float(row.get("net_pnl_usdt", 0) or 0) for row in retained)
        stake = len(retained) * float(STAKE_USDT)
        result[f"remove_top_{count}"] = {
            "removed_profitable": min(count, len(profitable)),
            "settled": len(retained),
            "net_pnl": pnl,
            "roi": pnl / stake if stake else None,
        }
    return result


def _daily_splits(rows: Iterable[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    by_day: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        captured = str(row.get("capture_time", ""))
        if len(captured) >= 10:
            by_day.setdefault(captured[:10], []).append(row)
    return {day: summarize_analysis_group(items) for day, items in sorted(by_day.items())}


def _path_completeness(
    rows: Iterable[dict[str, Any]],
    observations: Iterable[dict[str, Any]],
) -> dict[str, Any]:
    expected_market_ids = {
        str(row.get("market_id", ""))
        for row in rows
        if row.get("node") == "R30"
        and row.get("analysis_phase") == FORWARD_ANALYSIS_PHASE
        and row.get("market_id")
    }
    observation_map = {
        (str(row.get("market_id", "")), str(row.get("node", ""))): row
        for row in observations
        if row.get("market_id") and row.get("node")
    }
    nodes: dict[str, dict[str, Any]] = {}
    for node in ("R15", "R10", "R5"):
        recorded = [
            observation_map[(market_id, node)]
            for market_id in expected_market_ids
            if (market_id, node) in observation_map
        ]
        observed = sum(row.get("status") == "OBSERVED" for row in recorded)
        missed = sum(row.get("status") == "MISSED_TIMING" for row in recorded)
        nodes[node] = {
            "expected_markets": len(expected_market_ids),
            "recorded": len(recorded),
            "observed": observed,
            "missed": missed,
            "missing": len(expected_market_ids) - len(recorded),
            "complete_rate": (
                observed / len(expected_market_ids) if expected_market_ids else None
            ),
        }
    complete_market_ids = {
        market_id for market_id in expected_market_ids
        if all(
            observation_map.get((market_id, node), {}).get("status") == "OBSERVED"
            for node in ("R15", "R5")
        )
    }
    return {
        "expected_markets": len(expected_market_ids),
        "nodes": nodes,
        "r15_r5_complete_markets": len(complete_market_ids),
        "r15_r5_complete_rate": (
            len(complete_market_ids) / len(expected_market_ids)
            if expected_market_ids else None
        ),
        "complete_market_ids": sorted(complete_market_ids),
    }


def _missed_reasons(
    rows: Iterable[dict[str, Any]],
    observations: Iterable[dict[str, Any]],
    *,
    analysis_phase: str | None = None,
) -> dict[str, dict[str, int]]:
    result: dict[str, dict[str, int]] = {
        node: {} for node in ("R60", "R30", "R15", "R10", "R5")
    }
    for row in [*rows, *observations]:
        if analysis_phase is not None and row.get("analysis_phase") != analysis_phase:
            continue
        if row.get("status") != "MISSED_TIMING":
            continue
        node = str(row.get("node", ""))
        reason = str(row.get("reason") or "unspecified")
        if node not in result:
            result[node] = {}
        result[node][reason] = result[node].get(reason, 0) + 1
    return result


def _candidate_gate(
    rows: Iterable[dict[str, Any]],
    complete_path_market_ids: set[str] | None = None,
) -> dict[str, Any]:
    items = list(rows)
    settled = [row for row in items if row.get("status") == "SETTLED"]
    metrics = summarize_analysis_group(items)
    outliers = _outlier_sensitivity(items)
    rolling = {
        str(size): summarize_analysis_group(settled[-size:])
        for size in (50, 100, 200)
    }
    top_share = metrics.get("largest_win_share_of_positive_gains")
    settled_market_ids = {
        str(row.get("market_id", "")) for row in settled if row.get("market_id")
    }
    item_market_ids = [
        str(row.get("market_id", "")) for row in items if row.get("market_id")
    ]
    required_quote_fields = (
        "capture_time",
        "spot_mid",
        "absolute_distance_usd",
        "signal_distance_interval",
        "quote_request_started_at",
        "quote_response_at",
        "quote_request_ms",
        "quote_return_spot_mid",
        "quote_return_absolute_distance_usd",
        "quote_return_distance_interval",
        "quote_return_remaining_seconds_feed",
        "quote_return_feed_healthy",
        "real_data_audit_schema",
        "proxy_ready_at_signal",
        "quote_return_proxy_ready",
        "display_price",
        "quote_price",
        "fee_estimated_usdt_at_quote",
        "effective_price_including_fee",
        "quote_expire_at_epoch_ms",
        "net_shares",
    )
    evidence_ready = bool(settled)
    checks = {
        "at_least_200_markets": len(settled_market_ids) >= 200,
        "at_least_30_wins": metrics["wins"] >= 30,
        "net_positive": metrics["net_pnl"] > 0,
        "remove_top_3_positive": outliers["remove_top_3"]["net_pnl"] > 0,
        "largest_win_share_lte_25pct": top_share is not None and top_share <= 0.25,
        "one_r30_entry_per_market": (
            bool(item_market_ids)
            and len(item_market_ids) == len(set(item_market_ids))
            and all(row.get("node") == "R30" for row in items)
        ),
        "real_2u_quote_contracts": evidence_ready and all(
            row.get("quote_contract_valid") is True
            and as_float(row.get("stake_usdt")) == float(STAKE_USDT)
            for row in settled
        ),
        "quote_return_band_confirmed": evidence_ready and all(
            row.get("quote_return_same_signal_distance_interval") is True
            for row in settled
        ),
        "quote_return_feed_health_confirmed": evidence_ready and all(
            row.get("quote_return_feed_valid") is True
            and row.get("quote_return_feed_healthy") is True
            for row in settled
        ),
        "dedicated_proxy_confirmed": evidence_ready and all(
            row.get("binance_proxy_url") == REQUIRED_BINANCE_PROXY
            and row.get("proxy_ready_at_signal") is True
            and row.get("quote_return_proxy_ready") is True
            for row in settled
        ),
        "official_settlement_reliable": evidence_ready and all(
            row.get("settlement_source") == "binance_resolved"
            and row.get("result_direction") in {"UP", "DOWN"}
            for row in settled
        ),
        "required_quote_fields_complete": evidence_ready and all(
            all(row.get(field) is not None for field in required_quote_fields)
            for row in settled
        ),
        "r60_r30_trajectory_complete": evidence_ready and all(
            row.get("trajectory_complete_from_r60") is True for row in settled
        ),
        "r15_r5_path_complete": evidence_ready and (
            complete_path_market_ids is not None
            and settled_market_ids <= complete_path_market_ids
        ),
    }
    for size in (50, 100, 200):
        value = rolling[str(size)]
        checks[f"latest_{size}_complete_and_positive"] = (
            value["settled"] >= size and value["net_pnl"] > 0
        )
    return {
        "ready_for_live_discussion": all(checks.values()),
        "checks": checks,
        "metrics": metrics,
        "outlier_sensitivity": outliers,
        "rolling_settled": rolling,
    }


def _profitability_z_band(value: Any) -> str:
    number = as_float(value)
    if number is None:
        return "Z_UNAVAILABLE"
    if number < 0.5:
        return "Z_LT_0_5"
    if number < 1:
        return "Z_0_5_1"
    if number < 2:
        return "Z_1_2"
    return "Z_GE_2"


def _profitability_efficiency_band(value: Any) -> str:
    number = as_float(value)
    if number is None:
        return "EFF_UNAVAILABLE"
    if number <= 0.35:
        return "EFF_CHOP_LIKE"
    if number < 0.65:
        return "EFF_MIXED"
    return "EFF_TREND_LIKE"


def profitability_analysis(
    rows: Iterable[dict[str, Any]],
    complete_path_market_ids: set[str] | None = None,
) -> dict[str, Any]:
    items = [
        row for row in rows
        if row.get("node") == "R30"
        and row.get("profitability_research_schema") == PROFITABILITY_RESEARCH_SCHEMA
        and row.get("profitability_analysis_phase") == PROFITABILITY_ANALYSIS_PHASE
    ]
    strict = [
        row for row in items
        if row.get("forward_candidate_executable") is True
    ]
    quality = [
        row for row in strict
        if row.get("profitability_execution_quality_passed") is True
    ]
    candidates = [
        row for row in quality
        if row.get("profitability_candidate_executable") is True
    ]
    cohort_names = (
        "P_ALL_R30",
        "P_D00_20",
        "P_D00_20_NON_APPROACH",
        "P_D00_20_LOCAL_CHOP",
        "P_CROSS_2_PLUS",
        "P_D20_30_APPROACH_REFERENCE",
    )
    rejection_reasons: dict[str, int] = {}
    for row in items:
        for reason in row.get("profitability_candidate_failed_reasons") or []:
            key = str(reason)
            rejection_reasons[key] = rejection_reasons.get(key, 0) + 1
    return {
        "schema": PROFITABILITY_RESEARCH_SCHEMA,
        "phase": PROFITABILITY_ANALYSIS_PHASE,
        "sample_unit": "one_R30_market;_overlapping_cohorts_never_summed",
        "all_new_r30": summarize_analysis_group(items),
        "strict_real_quote_baseline": summarize_analysis_group(strict),
        "execution_quality_aligned": summarize_analysis_group(quality),
        "profitability_candidates": _candidate_gate(
            candidates,
            complete_path_market_ids,
        ),
        "cohorts": {
            name: summarize_analysis_group(
                row for row in items if name in profitability_cohorts(row)
            )
            for name in cohort_names
        },
        "local_regimes": {
            name: summarize_analysis_group(
                row for row in items if row.get("local_market_regime") == name
            )
            for name in ("CHOP", "UP_TREND", "DOWN_TREND", "UNCERTAIN")
        },
        "volatility_z_bands": {
            name: summarize_analysis_group(
                row for row in items
                if _profitability_z_band(row.get("distance_volatility_z")) == name
            )
            for name in (
                "Z_LT_0_5", "Z_0_5_1", "Z_1_2", "Z_GE_2", "Z_UNAVAILABLE"
            )
        },
        "path_efficiency_bands": {
            name: summarize_analysis_group(
                row for row in items
                if _profitability_efficiency_band(
                    row.get("r60_r30_path_efficiency_ratio")
                ) == name
            )
            for name in (
                "EFF_CHOP_LIKE", "EFF_MIXED", "EFF_TREND_LIKE", "EFF_UNAVAILABLE"
            )
        },
        "candidate_rejection_reasons": dict(sorted(rejection_reasons.items())),
        "strict_outlier_sensitivity": _outlier_sensitivity(strict),
        "quality_outlier_sensitivity": _outlier_sensitivity(quality),
    }


def _profitability_experiment_gate(
    rows: Iterable[dict[str, Any]],
    *,
    expected_arm: str,
) -> dict[str, Any]:
    items = list(rows)
    settled = [row for row in items if row.get("status") == "SETTLED"]
    metrics = summarize_analysis_group(items)
    outliers = _outlier_sensitivity(items)
    rolling = {
        str(size): summarize_analysis_group(settled[-size:])
        for size in (50, 100, 200)
    }
    market_ids = [str(row.get("market_id", "")) for row in items]
    top_share = metrics.get("largest_win_share_of_positive_gains")
    checks = {
        "at_least_200_markets": len(set(market_ids)) >= 200,
        "at_least_30_wins": metrics["wins"] >= 30,
        "net_positive": metrics["net_pnl"] > 0,
        "remove_top_3_positive": outliers["remove_top_3"]["net_pnl"] > 0,
        "largest_win_share_lte_25pct": (
            top_share is not None and top_share <= 0.25
        ),
        "one_experiment_per_market": (
            bool(market_ids) and len(market_ids) == len(set(market_ids))
        ),
        "assigned_arm_only": bool(items)
        and all(row.get("arm") == expected_arm for row in items),
        "real_2u_quotes": bool(settled)
        and all(
            row.get("quote_contract_valid") is True
            and as_float(row.get("stake_usdt")) == float(STAKE_USDT)
            for row in settled
        ),
        "execution_alignment_complete": bool(settled)
        and all(row.get("experiment_execution_aligned") is True for row in settled),
        "official_settlement_reliable": bool(settled)
        and all(row.get("settlement_source") == "binance_resolved" for row in settled),
    }
    for size in (50, 100, 200):
        value = rolling[str(size)]
        checks[f"latest_{size}_complete_and_positive"] = (
            value["settled"] >= size and value["net_pnl"] > 0
        )
    return {
        "ready_for_live_discussion": all(checks.values()),
        "checks": checks,
        "metrics": metrics,
        "outlier_sensitivity": outliers,
        "rolling_settled": rolling,
    }


def profitability_experiment_analysis(
    rows: Iterable[dict[str, Any]],
) -> dict[str, Any]:
    items = [
        row for row in rows
        if row.get("profitability_experiment_schema")
        == PROFITABILITY_EXPERIMENT_SCHEMA
    ]
    arms: dict[str, dict[str, Any]] = {}
    for arm in PROFITABILITY_EXPERIMENT_NODES:
        arm_items = [row for row in items if row.get("arm") == arm]
        aligned = [
            row for row in arm_items
            if row.get("experiment_execution_aligned") is True
        ]
        reasons: dict[str, int] = {}
        for row in arm_items:
            for reason in row.get("experiment_failed_reasons") or []:
                key = str(reason)
                reasons[key] = reasons.get(key, 0) + 1
        arms[arm] = {
            "all": summarize_analysis_group(arm_items),
            "execution_aligned": summarize_analysis_group(aligned),
            "candidate_gate": _profitability_experiment_gate(
                aligned,
                expected_arm=arm,
            ),
            "rejection_reasons": dict(sorted(reasons.items())),
        }
    return {
        "schema": PROFITABILITY_EXPERIMENT_SCHEMA,
        "assignment": "sha256_market_id_mod_2",
        "arms_mutually_exclusive": True,
        "excluded_from_legacy_baseline_totals": True,
        "all": summarize_analysis_group(items),
        "arms": arms,
    }


def _d00_20_candidate_gate(
    rows: Iterable[dict[str, Any]],
    complete_path_market_ids: set[str] | None,
) -> dict[str, Any]:
    items = sorted(rows, key=lambda row: str(row.get("capture_time", "")))
    settled = [row for row in items if row.get("status") == "SETTLED"]
    metrics = summarize_analysis_group(items)
    outliers = _outlier_sensitivity(items)
    rolling = {
        str(size): summarize_analysis_group(items[-size:])
        for size in (50, 100, 200)
    }
    daily = _daily_splits(settled)
    profitable_days = sum(item.get("net_pnl", 0) > 0 for item in daily.values())
    settled_market_ids = {
        str(row.get("market_id", "")) for row in settled if row.get("market_id")
    }
    item_market_ids = [
        str(row.get("market_id", "")) for row in items if row.get("market_id")
    ]
    top_share = metrics.get("largest_win_share_of_positive_gains")
    evidence_ready = bool(settled)
    required_quote_fields = (
        "capture_time",
        "spot_mid",
        "absolute_distance_usd",
        "d00_20_distance_band",
        "quote_request_started_at",
        "quote_response_at",
        "quote_request_ms",
        "quote_return_spot_mid",
        "quote_return_absolute_distance_usd",
        "quote_return_remaining_seconds_feed",
        "display_price",
        "quote_price",
        "fee_estimated_usdt_at_quote",
        "effective_price_including_fee",
        "quote_expire_at_epoch_ms",
        "net_shares",
    )
    checks = {
        "at_least_200_independent_markets": len(settled_market_ids) >= 200,
        "at_least_30_wins": metrics["wins"] >= 30,
        "at_least_30_losses": metrics["losses"] >= 30,
        "net_positive": metrics["net_pnl"] > 0,
        "remove_top_5_positive": outliers["remove_top_5"]["net_pnl"] > 0,
        "largest_win_share_lte_25pct": (
            top_share is not None and top_share <= 0.25
        ),
        "one_r30_entry_per_market": (
            bool(item_market_ids)
            and len(item_market_ids) == len(set(item_market_ids))
            and all(row.get("node") == "R30" for row in items)
        ),
        "real_2u_quote_contracts": evidence_ready and all(
            row.get("quote_contract_valid") is True
            and as_float(row.get("stake_usdt")) == float(STAKE_USDT)
            for row in settled
        ),
        "execution_alignment_complete": evidence_ready and all(
            row.get("d00_20_execution_aligned") is True for row in settled
        ),
        "exact_r60_r30_trajectory": evidence_ready and all(
            row.get("crossing_observation_exact") is True
            and row.get("trajectory_complete_from_r60") is True
            for row in settled
        ),
        "quote_return_still_d00_20": evidence_ready and all(
            row.get("quote_return_distance_interval") == "D00_20"
            and row.get("quote_return_same_side_of_open") is True
            for row in settled
        ),
        "dedicated_proxy_confirmed": evidence_ready and all(
            row.get("binance_proxy_url") == REQUIRED_BINANCE_PROXY
            and row.get("proxy_ready_at_signal") is True
            and row.get("quote_return_proxy_ready") is True
            for row in settled
        ),
        "official_settlement_reliable": evidence_ready and all(
            row.get("settlement_source") == "binance_resolved"
            and row.get("result_direction") in {"UP", "DOWN"}
            for row in settled
        ),
        "required_quote_fields_complete": evidence_ready and all(
            all(row.get(field) is not None for field in required_quote_fields)
            for row in settled
        ),
        "r15_r5_path_complete": evidence_ready and (
            complete_path_market_ids is not None
            and settled_market_ids <= complete_path_market_ids
        ),
        "at_least_5_utc_days": len(daily) >= 5,
        "profitable_utc_day_ratio_ge_60pct": (
            bool(daily) and profitable_days / len(daily) >= 0.60
        ),
    }
    for size in (50, 100, 200):
        window = rolling[str(size)]
        checks[f"latest_{size}_complete_and_positive"] = (
            window["settled"] >= size and window["net_pnl"] > 0
        )
    return {
        "ready_for_live_discussion": all(checks.values()),
        "checks": checks,
        "metrics": metrics,
        "outlier_sensitivity": outliers,
        "rolling_settled": rolling,
        "daily_utc": daily,
        "profitable_days": profitable_days,
        "total_days": len(daily),
    }


def _d00_20_fraction_band(value: Any) -> str:
    number = as_float(value)
    if number is None:
        return "FRAC_UNAVAILABLE"
    if number <= 0.25:
        return "FRAC_00_25"
    if number <= 0.50:
        return "FRAC_25_50"
    if number <= 0.75:
        return "FRAC_50_75"
    return "FRAC_75_100"


def _d00_20_seconds_band(value: Any) -> str:
    number = as_float(value)
    if number is None:
        return "SECONDS_UNAVAILABLE"
    if number <= 5:
        return "SECONDS_00_05"
    if number <= 10:
        return "SECONDS_05_10"
    if number <= 20:
        return "SECONDS_10_20"
    return "SECONDS_GT20"


def d00_20_analysis(
    rows: Iterable[dict[str, Any]],
    complete_path_market_ids: set[str] | None = None,
) -> dict[str, Any]:
    items = [
        row for row in rows
        if row.get("node") == "R30"
        and row.get("d00_20_research_schema") == D00_20_RESEARCH_SCHEMA
        and row.get("d00_20_analysis_phase") == D00_20_ANALYSIS_PHASE
    ]
    in_scope = [
        row for row in items
        if row.get("d00_20_distance_band") in D00_20_DISTANCE_BAND_NAMES
    ]
    aligned = [
        row for row in in_scope if row.get("d00_20_execution_aligned") is True
    ]
    cohort_rows = {
        name: [
            row for row in aligned
            if name in (row.get("d00_20_cohorts") or d00_20_cohort_memberships(row))
        ]
        for name in D00_20_COHORT_NAMES
    }
    rejection_reasons: dict[str, int] = {}
    for row in in_scope:
        for reason in row.get("d00_20_execution_failed_reasons") or []:
            rejection_reasons[str(reason)] = rejection_reasons.get(str(reason), 0) + 1
    quote_bands = ("Q00_02", "Q02_04", "Q04_06", "Q06_10", "Q10_15", "QGT15")
    transition_names = (
        "STAYED_INSIDE",
        "ENTERED_FROM_OUTSIDE",
        "EXITED_AND_REENTERED",
        "ENDED_OUTSIDE",
        "STAYED_OUTSIDE",
        "UNAVAILABLE",
    )
    return {
        "schema": D00_20_RESEARCH_SCHEMA,
        "phase": D00_20_ANALYSIS_PHASE,
        "active_scope": "R30_0_to_20U_reversal_only",
        "one_real_quote_per_market": True,
        "legacy_experiments_active": False,
        "all_observed_r30": summarize_analysis_group(items),
        "in_scope_r30": summarize_analysis_group(in_scope),
        "execution_aligned": summarize_analysis_group(aligned),
        "cohorts": {
            name: summarize_analysis_group(rows_for_name)
            for name, rows_for_name in cohort_rows.items()
        },
        "candidate_gates": {
            name: _d00_20_candidate_gate(cohort_rows[name], complete_path_market_ids)
            for name in (
                "D20_C0_ALL",
                "D20_C1_EXACT_NO_CROSS",
                "D20_C2_DOWN_EXACT_NO_CROSS",
                "D20_C3_DOWN_EXACT_NO_CROSS_FLAT",
                "D20_C4_DOWN_NO_CROSS_D10_20_CHOP_UNCERTAIN",
                "D20_C5_C4_QUOTE_010_029",
            )
        },
        "fine_distance_bands": {
            name: summarize_analysis_group(
                row for row in aligned if row.get("d00_20_distance_band") == name
            )
            for name in D00_20_DISTANCE_BAND_NAMES
        },
        "directions": {
            name: summarize_analysis_group(
                row for row in aligned if row.get("direction") == name
            )
            for name in ("UP", "DOWN")
        },
        "trajectory_details": {
            name: summarize_analysis_group(
                row for row in aligned if row.get("d00_20_trajectory_detail") == name
            )
            for name in D00_20_TRAJECTORY_DETAIL_NAMES
        },
        "crossing_buckets": {
            name: summarize_analysis_group(
                row for row in aligned if row.get("crossing_count_bucket") == name
            )
            for name in (
                "CROSS_0_SAMPLED", "CROSS_1_SAMPLED", "CROSS_2_PLUS_SAMPLED"
            )
        },
        "r60_origin_bands": {
            name: summarize_analysis_group(
                row for row in aligned if row.get("d00_20_r60_origin_band") == name
            )
            for name in ("R60_D00_20", "R60_D20_30", "R60_D30_50", "R60_DGT50")
        },
        "band_transitions": {
            name: summarize_analysis_group(
                row for row in aligned
                if row.get("d00_20_band_transition_type") == name
            )
            for name in transition_names
        },
        "recent_price_vs_shadow": {
            str(seconds): {
                name: summarize_analysis_group(
                    row for row in aligned
                    if row.get(f"recent_{seconds}s_price_vs_shadow_direction") == name
                )
                for name in ("ALIGNED", "OPPOSED", "FLAT")
            }
            for seconds in (30, 15, 10, 5)
        },
        "local_regimes": {
            name: summarize_analysis_group(
                row for row in aligned if row.get("local_market_regime") == name
            )
            for name in ("CHOP", "UP_TREND", "DOWN_TREND", "UNCERTAIN")
        },
        "volatility_z_bands": {
            name: summarize_analysis_group(
                row for row in aligned
                if _profitability_z_band(row.get("distance_volatility_z")) == name
            )
            for name in (
                "Z_LT_0_5", "Z_0_5_1", "Z_1_2", "Z_GE_2", "Z_UNAVAILABLE"
            )
        },
        "path_efficiency_bands": {
            name: summarize_analysis_group(
                row for row in aligned
                if _profitability_efficiency_band(
                    row.get("r60_r30_path_efficiency_ratio")
                ) == name
            )
            for name in (
                "EFF_CHOP_LIKE", "EFF_MIXED", "EFF_TREND_LIKE", "EFF_UNAVAILABLE"
            )
        },
        "inside_dwell_fraction_bands": {
            name: summarize_analysis_group(
                row for row in aligned
                if _d00_20_fraction_band(
                    row.get("d00_20_band_sample_fraction")
                ) == name
            )
            for name in (
                "FRAC_00_25", "FRAC_25_50", "FRAC_50_75",
                "FRAC_75_100", "FRAC_UNAVAILABLE",
            )
        },
        "last_entry_recency_bands": {
            name: summarize_analysis_group(
                row for row in aligned
                if _d00_20_seconds_band(
                    row.get("seconds_since_last_d00_20_entry_at_r30")
                ) == name
            )
            for name in (
                "SECONDS_00_05", "SECONDS_05_10", "SECONDS_10_20",
                "SECONDS_GT20", "SECONDS_UNAVAILABLE",
            )
        },
        "last_crossing_recency_bands": {
            name: summarize_analysis_group(
                row for row in aligned
                if _d00_20_seconds_band(
                    row.get("seconds_since_last_crossing_at_r30")
                ) == name
            )
            for name in (
                "SECONDS_00_05", "SECONDS_05_10", "SECONDS_10_20",
                "SECONDS_GT20", "SECONDS_UNAVAILABLE",
            )
        },
        "quote_price_bands": {
            name: summarize_analysis_group(
                row for row in aligned if row.get("d00_20_quote_price_band") == name
            )
            for name in quote_bands
        },
        "effective_price_bands": {
            name: summarize_analysis_group(
                row for row in aligned if row.get("d00_20_effective_price_band") == name
            )
            for name in quote_bands
        },
        "rolling_settled": {
            str(size): summarize_analysis_group(
                sorted(aligned, key=lambda row: str(row.get("capture_time", "")))[-size:]
            )
            for size in (50, 100, 200)
        },
        "outlier_sensitivity": _outlier_sensitivity(aligned),
        "daily_utc": _daily_splits(aligned),
        "execution_rejection_reasons": dict(sorted(rejection_reasons.items())),
    }


def trajectory_analysis(
    latest: dict[str, dict[str, Any]],
    observations: Iterable[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    rows = _r30_analysis_rows(latest)
    observation_rows = list(
        load_latest_trajectory_observations().values()
        if observations is None else observations
    )
    path_completeness = _path_completeness(rows, observation_rows)
    complete_path_market_ids = set(path_completeness["complete_market_ids"])
    profit_analysis = profitability_analysis(rows, complete_path_market_ids)
    focused_d00_20 = d00_20_analysis(rows, complete_path_market_ids)
    settled = [row for row in rows if row.get("status") == "SETTLED"]
    phase_rows = {
        phase: [row for row in rows if row.get("analysis_phase") == phase]
        for phase in (DISCOVERY_ANALYSIS_PHASE, FORWARD_ANALYSIS_PHASE)
    }
    phases = {
        phase: summarize_analysis_group(phase_rows[phase])
        for phase in (DISCOVERY_ANALYSIS_PHASE, FORWARD_ANALYSIS_PHASE)
    }
    intervals = {
        name: summarize_analysis_group(
            row for row in rows if row.get("signal_distance_interval") == name
        )
        for name in DISTANCE_INTERVAL_NAMES
    }
    cells = {
        f"{distance_name}|{trajectory_name}": summarize_analysis_group(
            row for row in rows
            if row.get("signal_distance_interval") == distance_name
            and row.get("trajectory_bucket") == trajectory_name
        )
        for distance_name in ("D20_25", "D25_30")
        for trajectory_name in TRAJECTORY_BUCKET_NAMES
    }
    crossed = {
        distance_name: summarize_analysis_group(
            row for row in rows
            if row.get("signal_distance_interval") == distance_name
            and row.get("crossed_opening_between_r60_r30") is True
        )
        for distance_name in ("D20_25", "D25_30")
    }
    crossing_buckets = {
        name: summarize_analysis_group(
            row for row in rows if row.get("crossing_count_bucket") == name
        )
        for name in (
            "CROSS_NOT_OBSERVED",
            "CROSS_AT_LEAST_1",
            "CROSS_0_SAMPLED",
            "CROSS_1_SAMPLED",
            "CROSS_2_PLUS_SAMPLED",
        )
    }
    quote_bands = {
        name: summarize_analysis_group(
            row for row in rows if row.get("quote_price_interval") == name
        )
        for name in ("Q00_02", "Q02_04", "Q04_06", "Q06_10", "Q10_15", "QGT15")
    }
    rolling = {
        str(size): summarize_analysis_group(settled[-size:])
        for size in (50, 100, 200)
    }
    quote_return_rows = [
        row for row in rows if row.get("quote_return_feed_valid") is True
    ]
    phase_cells = {
        phase: {
            f"{distance_name}|{trajectory_name}": summarize_analysis_group(
                row for row in rows
                if row.get("analysis_phase") == phase
                and row.get("signal_distance_interval") == distance_name
                and row.get("trajectory_bucket") == trajectory_name
            )
            for distance_name in ("D20_25", "D25_30")
            for trajectory_name in TRAJECTORY_BUCKET_NAMES
        }
        for phase in (DISCOVERY_ANALYSIS_PHASE, FORWARD_ANALYSIS_PHASE)
    }
    phase_crossed = {
        phase: {
            distance_name: summarize_analysis_group(
                row for row in rows
                if row.get("analysis_phase") == phase
                and row.get("signal_distance_interval") == distance_name
                and row.get("crossed_opening_between_r60_r30") is True
            )
            for distance_name in ("D20_25", "D25_30")
        }
        for phase in (DISCOVERY_ANALYSIS_PHASE, FORWARD_ANALYSIS_PHASE)
    }
    phase_distance_intervals = {
        phase: {
            name: summarize_analysis_group(
                row for row in phase_rows[phase]
                if row.get("signal_distance_interval") == name
            )
            for name in DISTANCE_INTERVAL_NAMES
        }
        for phase in (DISCOVERY_ANALYSIS_PHASE, FORWARD_ANALYSIS_PHASE)
    }
    phase_crossing_buckets = {
        phase: {
            name: summarize_analysis_group(
                row for row in phase_rows[phase]
                if row.get("crossing_count_bucket") == name
            )
            for name in (
                "CROSS_NOT_OBSERVED",
                "CROSS_AT_LEAST_1",
                "CROSS_0_SAMPLED",
                "CROSS_1_SAMPLED",
                "CROSS_2_PLUS_SAMPLED",
            )
        }
        for phase in (DISCOVERY_ANALYSIS_PHASE, FORWARD_ANALYSIS_PHASE)
    }
    phase_quote_bands = {
        phase: {
            name: summarize_analysis_group(
                row for row in phase_rows[phase]
                if row.get("quote_price_interval") == name
            )
            for name in ("Q00_02", "Q02_04", "Q04_06", "Q06_10", "Q10_15", "QGT15")
        }
        for phase in (DISCOVERY_ANALYSIS_PHASE, FORWARD_ANALYSIS_PHASE)
    }
    phase_directions = {
        phase: {
            direction: summarize_analysis_group(
                row for row in phase_rows[phase] if row.get("direction") == direction
            )
            for direction in ("UP", "DOWN")
        }
        for phase in (DISCOVERY_ANALYSIS_PHASE, FORWARD_ANALYSIS_PHASE)
    }
    phase_rolling = {
        phase: {
            str(size): summarize_analysis_group(
                [
                    row for row in phase_rows[phase]
                    if row.get("status") == "SETTLED"
                ][-size:]
            )
            for size in (50, 100, 200)
        }
        for phase in (DISCOVERY_ANALYSIS_PHASE, FORWARD_ANALYSIS_PHASE)
    }
    phase_outliers = {
        phase: _outlier_sensitivity(phase_rows[phase])
        for phase in (DISCOVERY_ANALYSIS_PHASE, FORWARD_ANALYSIS_PHASE)
    }
    phase_daily = {
        phase: _daily_splits(phase_rows[phase])
        for phase in (DISCOVERY_ANALYSIS_PHASE, FORWARD_ANALYSIS_PHASE)
    }
    phase_quote_return_audit = {}
    for phase in (DISCOVERY_ANALYSIS_PHASE, FORWARD_ANALYSIS_PHASE):
        valid_rows = [
            row for row in phase_rows[phase]
            if row.get("quote_return_feed_valid") is True
        ]
        phase_quote_return_audit[phase] = {
            "valid": len(valid_rows),
            "same_signal_distance_interval": sum(
                row.get("quote_return_same_signal_distance_interval") is True
                for row in valid_rows
            ),
            "changed_signal_distance_interval": sum(
                row.get("quote_return_same_signal_distance_interval") is False
                for row in valid_rows
            ),
        }
    candidate_filters = {
        "D20_25_APPROACH": lambda row: (
            row.get("signal_distance_interval") == "D20_25"
            and row.get("trajectory_bucket") == "APPROACH_GE5"
        ),
        "D20_25_CROSSED": lambda row: (
            row.get("signal_distance_interval") == "D20_25"
            and row.get("crossed_opening_between_r60_r30") is True
        ),
        "D25_30_APPROACH": lambda row: (
            row.get("signal_distance_interval") == "D25_30"
            and row.get("trajectory_bucket") == "APPROACH_GE5"
        ),
        "D25_30_CROSSED": lambda row: (
            row.get("signal_distance_interval") == "D25_30"
            and row.get("crossed_opening_between_r60_r30") is True
        ),
        "D20_30_FLAT_CONTROL": lambda row: (
            row.get("signal_distance_interval") in {"D20_25", "D25_30"}
            and row.get("trajectory_bucket") == "FLAT_LT5"
        ),
        "D20_30_WIDEN_5_15_FAILURE_CONTROL": lambda row: (
            row.get("signal_distance_interval") in {"D20_25", "D25_30"}
            and row.get("trajectory_bucket") == "WIDEN_5_15"
        ),
    }
    candidates: dict[str, dict[str, Any]] = {}
    for name, predicate in candidate_filters.items():
        all_items = [row for row in rows if predicate(row)]
        historical_items = [
            row for row in all_items
            if row.get("analysis_phase") == DISCOVERY_ANALYSIS_PHASE
        ]
        forward_items = [
            row for row in all_items
            if row.get("analysis_phase") == FORWARD_ANALYSIS_PHASE
        ]
        forward_executable = [
            row for row in forward_items
            if row.get("real_data_audit_schema") == REAL_DATA_AUDIT_SCHEMA
            and row.get("forward_candidate_executable") is True
        ]
        candidates[name] = {
            "historical_discovery": summarize_analysis_group(historical_items),
            "forward_all_r30": summarize_analysis_group(forward_items),
            "forward_execution_aligned": _candidate_gate(
                forward_executable,
                complete_path_market_ids,
            ),
        }
    return {
        "schema": TRAJECTORY_SCHEMA,
        "sample_unit": "one_R30_observation_per_market",
        "all": summarize_analysis_group(rows),
        "phases": phases,
        "distance_intervals": intervals,
        "distance_trajectory_cells": cells,
        "crossed_cells": crossed,
        "crossing_count_buckets": crossing_buckets,
        "phase_distance_trajectory_cells": phase_cells,
        "phase_crossed_cells": phase_crossed,
        "phase_distance_intervals": phase_distance_intervals,
        "phase_crossing_count_buckets": phase_crossing_buckets,
        "phase_quote_price_bands": phase_quote_bands,
        "phase_direction_splits": phase_directions,
        "phase_rolling_settled": phase_rolling,
        "phase_outlier_sensitivity": phase_outliers,
        "phase_daily_utc": phase_daily,
        "phase_quote_return_audit": phase_quote_return_audit,
        "candidate_validation": candidates,
        "quote_price_bands": quote_bands,
        "rolling_settled": rolling,
        "daily_utc": _daily_splits(rows),
        "outlier_sensitivity": _outlier_sensitivity(rows),
        "path_completeness": path_completeness,
        "quote_return_audit": {
            "valid": len(quote_return_rows),
            "same_signal_distance_interval": sum(
                row.get("quote_return_same_signal_distance_interval") is True
                for row in quote_return_rows
            ),
            "changed_signal_distance_interval": sum(
                row.get("quote_return_same_signal_distance_interval") is False
                for row in quote_return_rows
            ),
        },
        "profitability_analysis": profit_analysis,
        "d00_20_analysis": focused_d00_20,
    }


def summary(latest: dict[str, dict[str, Any]] | None = None) -> dict[str, Any]:
    latest_rows = latest or load_latest_rows()
    rows = list(latest_rows.values())
    cohort_names = (
        "T20", "T30", "T50",
        "R60_T20", "R60_T30", "R60_T50",
        "R30_T20", "R30_T30", "R30_T50",
        "R_FIRST_T20", "R_FIRST_T30", "R_FIRST_T50",
    )
    observations = list(load_latest_trajectory_observations().values())
    experiment_rows = list(load_latest_profitability_experiments().values())
    analysis = trajectory_analysis(latest_rows, observations)
    return {
        "total_nodes": len(rows),
        "missed_timing": sum(row.get("status") == "MISSED_TIMING" for row in rows),
        "threshold_skips": sum(
            row.get("status") in {"SKIPPED_THRESHOLD", "SKIPPED_D00_20_SCOPE"}
            for row in rows
        ),
        "quote_failures": sum(row.get("status") == "QUOTE_FAILED" for row in rows),
        "post_entry_observations": {
            "total": len(observations),
            "observed": sum(row.get("status") == "OBSERVED" for row in observations),
            "missed": sum(row.get("status") == "MISSED_TIMING" for row in observations),
            "R15": sum(
                row.get("status") == "OBSERVED" and row.get("node") == "R15"
                for row in observations
            ),
            "R10": sum(
                row.get("status") == "OBSERVED" and row.get("node") == "R10"
                for row in observations
            ),
            "R5": sum(
                row.get("status") == "OBSERVED" and row.get("node") == "R5"
                for row in observations
            ),
            "completeness": analysis["path_completeness"],
        },
        "missed_reasons": _missed_reasons(rows, observations),
        "forward_missed_reasons": _missed_reasons(
            rows,
            observations,
            analysis_phase=FORWARD_ANALYSIS_PHASE,
        ),
        "cohorts": {
            name: summarize_group(
                row for row in rows if name in (row.get("cohorts") or [])
            )
            for name in cohort_names
        },
        "trajectory_analysis": analysis,
        "profitability_experiments": profitability_experiment_analysis(
            experiment_rows
        ),
    }


def active_d00_20_summary(
    latest: dict[str, dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Small runtime summary that does not recompute archived experiments."""
    latest_rows = latest or load_latest_rows()
    rows = list(latest_rows.values())
    observations = list(load_latest_trajectory_observations(
        fields=OBSERVATION_SUMMARY_FIELDS,
    ).values())
    r30_rows = _r30_analysis_rows(latest_rows)
    path_completeness = _path_completeness(r30_rows, observations)
    focused = d00_20_analysis(
        r30_rows, set(path_completeness["complete_market_ids"])
    )
    return {
        "active_research_schema": D00_20_RESEARCH_SCHEMA,
        "active_distance_scope_usd": "0-20",
        "legacy_profitability_experiments_active": False,
        "total_nodes": len(rows),
        "missed_timing": sum(row.get("status") == "MISSED_TIMING" for row in rows),
        "scope_skips": sum(
            row.get("status") == "SKIPPED_D00_20_SCOPE" for row in rows
        ),
        "quote_failures": sum(row.get("status") == "QUOTE_FAILED" for row in rows),
        "post_entry_observations": {
            "total": len(observations),
            "observed": sum(row.get("status") == "OBSERVED" for row in observations),
            "missed": sum(row.get("status") == "MISSED_TIMING" for row in observations),
            "R15": sum(
                row.get("status") == "OBSERVED" and row.get("node") == "R15"
                for row in observations
            ),
            "R10": sum(
                row.get("status") == "OBSERVED" and row.get("node") == "R10"
                for row in observations
            ),
            "R5": sum(
                row.get("status") == "OBSERVED" and row.get("node") == "R5"
                for row in observations
            ),
            "completeness": path_completeness,
        },
        "missed_reasons": _missed_reasons(rows, observations),
        "d00_20_analysis": focused,
    }


def pct(value: Any) -> str:
    return "N/A" if value is None else f"{float(value) * 100:+.2f}%"


def format_analysis_stats(label: str, item: dict[str, Any]) -> str:
    return (
        f"- {label}：市场{item['markets']}，尝试{item['attempts']}，报价{item['quoted']}，"
        f"结算{item['settled']}，{item['wins']}胜/{item['losses']}负，"
        f"胜率 {pct(item['win_rate'])}，净{item['net_pnl']:+.4f}U，"
        f"ROI {pct(item['roi'])}，最大回撤{item['max_drawdown']:.4f}U，"
        f"最长连败{item['longest_losing_streak']}，最大单笔盈利占正收益"
        f"{pct(item['largest_win_share_of_positive_gains'])}"
    )


def write_legacy_report(latest: dict[str, dict[str, Any]] | None = None) -> None:
    stats = summary(latest)
    analysis = stats["trajectory_analysis"]
    profit = analysis["profitability_analysis"]
    experiments = stats["profitability_experiments"]
    saved_state = read_json(OUTPUT_STATE)
    raw_state = read_json(RAW_TRAJECTORY_STATE)
    raw_writer = (
        raw_state.get("writer") if isinstance(raw_state.get("writer"), dict) else {}
    )
    raw_active = (
        raw_state.get("active_market")
        if isinstance(raw_state.get("active_market"), dict)
        else {}
    )
    raw_transport = (
        raw_state.get("transport_status")
        if isinstance(raw_state.get("transport_status"), dict)
        else {}
    )
    proxy = proxy_status_summary()
    path = stats["post_entry_observations"]["completeness"]
    lines = [
        "BTC 最后60/30秒价格反转 Predict 只读订单簿影子",
        "===================================",
        f"更新时间（UTC）：{utc_iso()}",
        f"版本：{VERSION}",
        "安全边界：Binance仅提供BTC信号/轨迹；Predict仅用API Key读取公开市场与订单簿。",
        "不加载私钥、不签名、不生成或提交订单；2U收益按Predict订单簿可成交量和预估手续费模拟。",
        "价格口径：官方开盘参考价 vs Binance Spot depth20@100ms中间价；距离同时记录美元和bps。",
        "策略：当前价高于开盘则影子买DOWN，低于开盘则影子买UP。",
        "三套独立阈值：<=20U、<=30U、<=50U；每套均分别观察R60与R30节点。",
        "同一节点只读取一次Predict订单簿报价，再按阈值分别记账，避免重复请求造成不同延迟；报告同时披露重叠。",
        "R_FIRST_T20/T30/T50分别表示该阈值每市场首次机会；若以后真实化仍应每市场最多一单。",
        "新增研究：R30按互斥距离区间、R60->R30轨迹和穿越次数三维拆分；旧样本=历史发现，新样本=前向验证。",
        "报价审计：同时记录信号时距离与Predict只读2U报价返回时距离；新增分类不提交订单，也不改变实盘。",
        "结算口径：Predict报价使用Predict官方市场结果与BUY份额手续费；Binance结果保留为轨迹参考。",
        f"专用代理：operational={proxy['operational']}，20秒内新鲜={proxy['fresh_within_20s']}，"
        f"地址={proxy['dedicated_proxy']}，线路={proxy['selected_route']}，"
        f"健康延迟={proxy['health_latency_ms']}ms，连续失败={proxy['consecutive_failures']}，"
        f"自动换线={proxy['route_switches']}。",
        f"原始基础轨迹：schema={raw_state.get('schema') or RAW_TRAJECTORY_SCHEMA}，"
        f"起始={raw_state.get('capture_started_at') or '尚未启动'}，"
        f"R125预热/R120-R0正式统计；已完成市场={raw_state.get('total_captured_markets', 0)}，"
        f"待官方结算={len(raw_state.get('pending_settlements') or {})}，"
        f"当前市场={raw_active.get('market_id') or '无'}。",
        f"原始轨迹传输：当前={raw_transport.get('mode') or 'local_handoff_fallback'}，"
        f"直连状态={raw_transport.get('direct_connected', False)}，"
        f"直连重连={raw_transport.get('direct_reconnects', 0)}，"
        f"直连错误={raw_transport.get('direct_errors', 0)}；直连只读且固定复用{REQUIRED_BINANCE_PROXY}。",
        "原始轨迹频率口径：优先通过17897读取Binance depth20@100ms并约200ms落一条；"
        "直连不可用时自动退回Logger约500ms交接。只保存真实新价格，不复制旧价。",
        f"原始轨迹落盘：记录={raw_writer.get('written_records', 0)}，"
        f"缓冲={raw_writer.get('buffered_records', 0)}，"
        f"丢弃={raw_writer.get('dropped_records', 0)}，写入错误={raw_writer.get('write_errors', 0)}，"
        f"最近200市场平均覆盖率={pct(raw_state.get('recent_average_coverage'))}，"
        f"断档事件={raw_state.get('total_gap_events', 0)}；目录={RAW_TRAJECTORY_DIR}。",
        f"节点记录：{stats['total_nodes']} | 错过时机：{stats['missed_timing']} | 超阈值：{stats['threshold_skips']} | 报价失败：{stats['quote_failures']}",
        f"后续路径观察：R15={stats['post_entry_observations']['R15']}，"
        f"R10={stats['post_entry_observations']['R10']}，"
        f"R5={stats['post_entry_observations']['R5']}，"
        f"错过={stats['post_entry_observations']['missed']}。",
        f"前向R15/R5路径完整率：{path['r15_r5_complete_markets']}/"
        f"{path['expected_markets']}={pct(path['r15_r5_complete_rate'])}。",
        f"前向验证起始（UTC）：{saved_state.get('forward_validation_started_at') or '未知'}；"
        f"当前独立R30市场{analysis['phases'][FORWARD_ANALYSIS_PHASE]['markets']}，"
        f"真实报价{analysis['phases'][FORWARD_ANALYSIS_PHASE]['quoted']}，"
        f"已结算{analysis['phases'][FORWARD_ANALYSIS_PHASE]['settled']}。",
        f"严格真实数据硬门槛：schema={REAL_DATA_AUDIT_SCHEMA}，"
        f"起始（UTC）={saved_state.get('real_data_hard_gate_started_at') or '等待新版启动'}；"
        "只有逐笔确认健康行情、17897专用代理、Predict只读2U可执行报价、报价返回区间和官方结算的样本才进入执行对齐候选。",
        f"盈利研究层：schema={PROFITABILITY_RESEARCH_SCHEMA}，"
        f"起始（UTC）={saved_state.get('profitability_forward_started_at') or '等待新版启动'}；"
        "只使用入场前特征和此前已结算样本，绝不把当前结果泄漏进候选判断。",
        "盈利候选硬条件：此前至少30个市场/10胜、Wilson 95%保守胜率高于真实含费成本至少2个百分点；"
        "报价<=2秒、返回仍>=29秒、显示/报价差<=0.03、距离变化<=2U、报价期间未穿越开盘且市场剩余可执行时间>=2秒。",
        f"盈利对照实验：schema={PROFITABILITY_EXPERIMENT_SCHEMA}，"
        f"起始（UTC）={saved_state.get('profitability_experiment_started_at') or '等待新版启动'}；"
        "按市场ID固定二分为R30顺势对照或R15晚入反转，每市场最多一个额外实验，永不与基线收益相加。",
        "",
        "分组结果",
    ]
    for node in ("R60", "R30", "R15", "R5"):
        reasons = stats["forward_missed_reasons"].get(node, {})
        reason_text = "无" if not reasons else "；".join(
            f"{reason}={count}" for reason, count in sorted(reasons.items())
        )
        lines.append(f"- 前向{node}错过原因：{reason_text}")
    for name, item in stats["cohorts"].items():
        if item["average_distance"] is None:
            lines.append(f"- {name}：暂无样本")
            continue
        quote_text = (
            f"{item['average_quote_price']:.4f}/{item['average_effective_price']:.4f}"
            if item["average_quote_price"] is not None
            and item["average_effective_price"] is not None
            else "N/A"
        )
        fee_text = (
            f"{item['average_fee_usdt']:.4f}U"
            if item["average_fee_usdt"] is not None else "N/A"
        )
        latency_text = (
            f"{item['average_quote_latency_ms']:.0f}ms"
            if item["average_quote_latency_ms"] is not None else "N/A"
        )
        lines.append(
            f"- {name}：尝试{item['attempts']}，报价{item['quoted']}，结算{item['settled']}，"
            f"{item['wins']}胜/{item['losses']}负，净{item['net_pnl']:+.4f}U，"
            f"胜率 {pct(item['win_rate'])}，ROI {pct(item['roi'])}，最大回撤{item['max_drawdown']:.4f}U，"
            f"均价差{item['average_distance']:.2f}U，报价/含费有效价{quote_text}，"
            f"均费{fee_text}，报价延迟{latency_text}"
        )
    lines.extend([
        "",
        "R30三维细分（每市场一个R30样本；历史与前向严格隔离）",
        "- 穿越口径：历史只能由R60/R30两端异号推断至少1次；前向使用本地depth20@100ms来源并约200ms轮询，按采样统计0/1/2+次。",
        "- 价格分层只作观察，不是买入规则；低价格不代表高胜率。",
    ])
    phase_labels = {
        DISCOVERY_ANALYSIS_PHASE: "历史发现期",
        FORWARD_ANALYSIS_PHASE: "前向验证期",
    }
    distance_labels = {
        "D00_20": "0-20U",
        "D20_25": "20-25U",
        "D25_30": "25-30U",
        "D30_50": "30-50U",
    }
    trajectory_labels = {
        "APPROACH_GE5": "靠近>=5U",
        "FLAT_LT5": "基本不变(<5U)",
        "WIDEN_5_15": "远离5-15U",
        "WIDEN_GE15": "远离>=15U",
    }
    crossing_labels = {
        "CROSS_NOT_OBSERVED": "历史两端未观察到穿越",
        "CROSS_AT_LEAST_1": "历史至少穿越1次",
        "CROSS_0_SAMPLED": "前向采样0次",
        "CROSS_1_SAMPLED": "前向采样1次",
        "CROSS_2_PLUS_SAMPLED": "前向采样2次以上",
    }
    quote_band_labels = (
        ("Q00_02", "<=0.02"),
        ("Q02_04", "0.02-0.04"),
        ("Q04_06", "0.04-0.06"),
        ("Q06_10", "0.06-0.10"),
        ("Q10_15", "0.10-0.15"),
        ("QGT15", ">0.15"),
    )
    for phase, phase_label in phase_labels.items():
        lines.extend(["", phase_label])
        lines.append(format_analysis_stats("本期全部R30", analysis["phases"][phase]))
        lines.append("- 互斥最终距离区间：")
        for distance_name, distance_label in distance_labels.items():
            lines.append(format_analysis_stats(
                f"  {distance_label}",
                analysis["phase_distance_intervals"][phase][distance_name],
            ))
        lines.append("- 20-30U距离/轨迹单元：")
        for distance_name in ("D20_25", "D25_30"):
            for trajectory_name in TRAJECTORY_BUCKET_NAMES:
                lines.append(format_analysis_stats(
                    f"  {distance_labels[distance_name]}/{trajectory_labels[trajectory_name]}",
                    analysis["phase_distance_trajectory_cells"][phase][
                        f"{distance_name}|{trajectory_name}"
                    ],
                ))
            lines.append(format_analysis_stats(
                f"  {distance_labels[distance_name]}/期间穿越开盘价",
                analysis["phase_crossed_cells"][phase][distance_name],
            ))
        lines.append("- 穿越分类：")
        for name, label in crossing_labels.items():
            item = analysis["phase_crossing_count_buckets"][phase][name]
            if item["attempts"]:
                lines.append(format_analysis_stats(f"  {label}", item))
        lines.append("- 影子买入方向：")
        for direction in ("UP", "DOWN"):
            lines.append(format_analysis_stats(
                f"  {direction}",
                analysis["phase_direction_splits"][phase][direction],
            ))
        lines.append("- 真实2U报价价格带：")
        for name, label in quote_band_labels:
            lines.append(format_analysis_stats(
                f"  {label}",
                analysis["phase_quote_price_bands"][phase][name],
            ))
        audit = analysis["phase_quote_return_audit"][phase]
        lines.append(
            f"- 报价返回距离审计：有效{audit['valid']}，仍在原区间"
            f"{audit['same_signal_distance_interval']}，跨区间"
            f"{audit['changed_signal_distance_interval']}。"
        )
        for count in (0, 1, 3, 5):
            item = analysis["phase_outlier_sensitivity"][phase][f"remove_top_{count}"]
            lines.append(
                f"- 去掉最大盈利{count}笔（实际移除{item['removed_profitable']}笔）："
                f"结算{item['settled']}，净{item['net_pnl']:+.4f}U，ROI {pct(item['roi'])}"
            )
        for size in (50, 100, 200):
            item = analysis["phase_rolling_settled"][phase][str(size)]
            lines.append(
                f"- 最近{size}个独立R30已结算市场：实际{item['markets']}，"
                f"净{item['net_pnl']:+.4f}U，ROI {pct(item['roi'])}"
            )
        daily = analysis["phase_daily_utc"][phase]
        lines.append("- 按UTC日拆分：")
        if not daily:
            lines.append("  - 暂无样本")
        for day, item in daily.items():
            lines.append(format_analysis_stats(f"  {day}", item))

    profit_cohort_labels = {
        "P_ALL_R30": "全部新R30",
        "P_D00_20": "0-20U",
        "P_D00_20_NON_APPROACH": "0-20U且非靠近轨迹",
        "P_D00_20_LOCAL_CHOP": "0-20U且实时CHOP",
        "P_CROSS_2_PLUS": "前向采样穿越2次以上",
        "P_D20_30_APPROACH_REFERENCE": "20-30U靠近>=5U原假设对照",
    }
    regime_labels = {
        "CHOP": "实时CHOP",
        "UP_TREND": "实时上涨趋势",
        "DOWN_TREND": "实时下跌趋势",
        "UNCERTAIN": "实时不确定",
    }
    z_labels = {
        "Z_LT_0_5": "标准化距离<0.5",
        "Z_0_5_1": "标准化距离0.5-1",
        "Z_1_2": "标准化距离1-2",
        "Z_GE_2": "标准化距离>=2",
        "Z_UNAVAILABLE": "标准化距离不可用",
    }
    efficiency_labels = {
        "EFF_CHOP_LIKE": "路径效率<=0.35（震荡型）",
        "EFF_MIXED": "路径效率0.35-0.65（混合型）",
        "EFF_TREND_LIKE": "路径效率>=0.65（趋势型）",
        "EFF_UNAVAILABLE": "路径效率不可用",
    }
    lines.extend([
        "",
        "盈利优化前向研究（仅影子，不计入原有嵌套基线）",
        "- 所有分组可重叠，禁止相加；盈利候选每个R30市场最多一个，当前仍不得自动实盘。",
        format_analysis_stats("新层全部R30", profit["all_new_r30"]),
        format_analysis_stats("严格真实报价基线", profit["strict_real_quote_baseline"]),
        format_analysis_stats("执行质量过滤后", profit["execution_quality_aligned"]),
        format_analysis_stats(
            "保守期望值候选",
            profit["profitability_candidates"]["metrics"],
        ),
        "- 预注册研究组：",
    ])
    for name, label in profit_cohort_labels.items():
        lines.append(format_analysis_stats(f"  {label}", profit["cohorts"][name]))
    lines.append("- R60-R30实时行情分类：")
    for name, label in regime_labels.items():
        lines.append(format_analysis_stats(f"  {label}", profit["local_regimes"][name]))
    lines.append("- 波动率标准化距离：")
    for name, label in z_labels.items():
        lines.append(format_analysis_stats(f"  {label}", profit["volatility_z_bands"][name]))
    lines.append("- 路径效率：")
    for name, label in efficiency_labels.items():
        lines.append(format_analysis_stats(
            f"  {label}", profit["path_efficiency_bands"][name]
        ))
    rejection_text = "；".join(
        f"{name}={count}"
        for name, count in profit["candidate_rejection_reasons"].items()
    ) or "无"
    lines.append(f"- 盈利候选未通过原因：{rejection_text}")
    profit_gate = profit["profitability_candidates"]
    profit_failed = [
        name for name, passed in profit_gate["checks"].items() if not passed
    ]
    lines.append(
        f"- 盈利候选实盘讨论门槛={'通过' if profit_gate['ready_for_live_discussion'] else '未通过'}；"
        f"未满足={','.join(profit_failed) if profit_failed else '无'}"
    )
    experiment_labels = {
        "R30_MOMENTUM_CONTROL": "R30顺势真实2U对照",
        "R15_LATE_REVERSAL": "R15晚入反转真实2U",
    }
    lines.extend([
        "",
        "盈利方向/时点对照实验（独立账本，禁止与基线相加）",
        "- 分流在信号前由market_id的SHA-256固定决定，避免根据结果挑选；所有报价均只请求不提交。",
    ])
    for arm, label in experiment_labels.items():
        item = experiments["arms"][arm]
        lines.append(format_analysis_stats(f"{label}全部", item["all"]))
        lines.append(format_analysis_stats(
            f"{label}执行对齐", item["execution_aligned"]
        ))
        reason_text = "；".join(
            f"{name}={count}" for name, count in item["rejection_reasons"].items()
        ) or "无"
        lines.append(f"  执行未通过原因：{reason_text}")
        gate = item["candidate_gate"]
        failed = [name for name, passed in gate["checks"].items() if not passed]
        lines.append(
            f"  实盘讨论门槛={'通过' if gate['ready_for_live_discussion'] else '未通过'}；"
            f"未满足={','.join(failed) if failed else '无'}"
        )

    candidate_labels = {
        "D20_25_APPROACH": "20-25U/靠近>=5U",
        "D20_25_CROSSED": "20-25U/穿越",
        "D25_30_APPROACH": "25-30U/靠近>=5U",
        "D25_30_CROSSED": "25-30U/穿越",
        "D20_30_FLAT_CONTROL": "20-30U/不变对照",
        "D20_30_WIDEN_5_15_FAILURE_CONTROL": "20-30U/远离5-15U失败对照",
    }
    lines.extend([
        "",
        "重点影子组（历史发现与前向验证分别展示）",
        "- 前向可执行口径：v2启动后、R30每市场最多一次、真实2U报价返回仍在原距离区间。",
    ])
    for name, label in candidate_labels.items():
        candidate = analysis["candidate_validation"][name]
        lines.append(format_analysis_stats(
            f"历史发现 {label}", candidate["historical_discovery"]
        ))
        lines.append(format_analysis_stats(
            f"前向全部R30 {label}", candidate["forward_all_r30"]
        ))
        gate = candidate["forward_execution_aligned"]
        lines.append(format_analysis_stats(
            f"前向可执行 {label}", gate["metrics"]
        ))
        failed = [key for key, passed in gate["checks"].items() if not passed]
        lines.append(
            f"  实盘讨论门槛={'通过' if gate['ready_for_live_discussion'] else '未通过'}；"
            f"未满足={','.join(failed) if failed else '无'}"
        )
    atomic_json(
        OUTPUT_STATE,
        {
            **read_json(OUTPUT_STATE),
            "updated_at": utc_iso(),
            "status": "RUNNING",
            "version": VERSION,
            "read_only_shadow": True,
            "stake_usdt": float(STAKE_USDT),
            "summary": stats,
        },
    )
    OUTPUT_REPORT.parent.mkdir(parents=True, exist_ok=True)
    temporary = OUTPUT_REPORT.with_name(f".{OUTPUT_REPORT.name}.{os.getpid()}.tmp")
    temporary.write_text("\n".join(lines) + "\n", encoding="utf-8-sig")
    os.replace(temporary, OUTPUT_REPORT)


def write_report(
    latest: dict[str, dict[str, Any]] | None = None,
    *, summary: dict[str, Any] | None = None,
) -> None:
    """Write the active 0-20U report; old studies remain only in immutable logs."""
    stats = active_d00_20_summary(latest) if summary is None else summary
    focused = stats["d00_20_analysis"]
    saved_state = read_json(OUTPUT_STATE)
    raw_state = read_json(RAW_TRAJECTORY_STATE)
    raw_writer = raw_state.get("writer") if isinstance(raw_state.get("writer"), dict) else {}
    raw_transport = (
        raw_state.get("transport_status")
        if isinstance(raw_state.get("transport_status"), dict) else {}
    )
    proxy = proxy_status_summary()
    path = stats["post_entry_observations"]["completeness"]
    cohort_labels = {
        "D20_C0_ALL": "C0 全部0-20U反转对照",
        "D20_C1_EXACT_NO_CROSS": "C1 0-20U且实采未穿越",
        "D20_C2_DOWN_EXACT_NO_CROSS": "C2 买DOWN且实采未穿越（主候选）",
        "D20_C3_DOWN_EXACT_NO_CROSS_FLAT": "C3 买DOWN、未穿越且轨迹基本不变（次候选）",
        "D20_C4_DOWN_NO_CROSS_D10_20_CHOP_UNCERTAIN": (
            "C4 新前向：DOWN、未穿越、10-20U、CHOP/UNCERTAIN"
        ),
        "D20_C5_C4_QUOTE_010_029": "C5 新前向：C4且Predict报价0.10-0.29",
        "D20_CTRL_UP": "失败对照：买UP",
        "D20_CTRL_CROSS_1": "失败对照：穿越1次",
        "D20_CTRL_CROSS_2_PLUS": "失败对照：穿越2次以上",
        "D20_CTRL_WIDEN_GE5": "失败对照：继续远离至少5U",
    }
    fine_labels = {
        "D00_05": "0-5U", "D05_10": "5-10U",
        "D10_15": "10-15U", "D15_20": "15-20U",
    }
    trajectory_labels = {
        "APPROACH_GE15": "靠近至少15U",
        "APPROACH_5_15": "靠近5-15U",
        "FLAT_LT5": "基本不变",
        "WIDEN_5_15": "远离5-15U",
        "WIDEN_GE15": "远离至少15U",
    }
    crossing_labels = {
        "CROSS_0_SAMPLED": "实采未穿越",
        "CROSS_1_SAMPLED": "实采穿越1次",
        "CROSS_2_PLUS_SAMPLED": "实采穿越2次以上",
    }
    origin_labels = {
        "R60_D00_20": "R60在0-20U",
        "R60_D20_30": "R60在20-30U",
        "R60_D30_50": "R60在30-50U",
        "R60_DGT50": "R60超过50U",
    }
    transition_labels = {
        "STAYED_INSIDE": "始终留在0-20U",
        "ENTERED_FROM_OUTSIDE": "从20U外进入",
        "EXITED_AND_REENTERED": "离开后重新进入",
        "ENDED_OUTSIDE": "R30前又离开",
        "STAYED_OUTSIDE": "始终在范围外",
        "UNAVAILABLE": "轨迹不可用",
    }
    quote_labels = {
        "Q00_02": "<=0.02", "Q02_04": "0.02-0.04",
        "Q04_06": "0.04-0.06", "Q06_10": "0.06-0.10",
        "Q10_15": "0.10-0.15", "QGT15": ">0.15",
    }
    fraction_labels = {
        "FRAC_00_25": "<=25%", "FRAC_25_50": "25%-50%",
        "FRAC_50_75": "50%-75%", "FRAC_75_100": ">75%",
        "FRAC_UNAVAILABLE": "不可用",
    }
    seconds_labels = {
        "SECONDS_00_05": "<=5秒", "SECONDS_05_10": "5-10秒",
        "SECONDS_10_20": "10-20秒", "SECONDS_GT20": ">20秒",
        "SECONDS_UNAVAILABLE": "无事件/不可用",
    }
    lines = [
        "BTC R30 0-20U全面反转 Predict 只读订单簿影子",
        "=================================",
        f"更新时间（UTC）：{utc_iso()}",
        f"版本：{VERSION}",
        f"专项schema：{D00_20_RESEARCH_SCHEMA}",
        f"新前向起始（UTC）：{saved_state.get('d00_20_forward_started_at') or '等待新版启动'}",
        f"C4/C5预注册起始（UTC）：{saved_state.get('r30_refined_forward_started_at') or '等待新版启动'}",
        "当前唯一主动研究：R30距离0-20U反转；高于开盘买DOWN，低于开盘买UP。",
        "R60仅保存真实观察和启动轨迹，不请求报价；R30超过20U只记录跳过，不请求报价。",
        "旧<=30/<=50、R30顺势和R15晚反转实验已停止新增；历史账本保留且不混入新前向证明。",
        "每个R30市场最多一次Predict只读2U可执行报价；所有标签复用该报价，标签收益禁止相加。",
        "安全边界：Predict仅API Key读订单簿；Binance专用客户端仅签名GET读官方结果；"
        "不加载钱包私钥、不生成订单签名、不提交订单。",
        "结算口径：Predict报价使用Predict官方市场结果与BUY份额手续费；Binance结果保留为轨迹参考。",
        f"Binance轨迹参考读取：{(saved_state.get('official_result_health') or {}).get('client') or '等待启动'}，"
        f"成功={(saved_state.get('official_result_health') or {}).get('successful_responses', 0)}，"
        f"错误={(saved_state.get('official_result_health') or {}).get('errors', 0)}，"
        f"最后错误={(saved_state.get('official_result_health') or {}).get('last_error') or '无'}。",
        f"专用代理：operational={proxy['operational']}，20秒内新鲜={proxy['fresh_within_20s']}，"
        f"地址={proxy['dedicated_proxy']}，线路={proxy['selected_route']}，"
        f"健康延迟={proxy['health_latency_ms']}ms，连续失败={proxy['consecutive_failures']}，"
        f"自动换线={proxy['route_switches']}。",
        f"原始轨迹：传输={raw_transport.get('mode') or 'local_handoff_fallback'}，"
        f"直连={raw_transport.get('direct_connected', False)}，记录={raw_writer.get('written_records', 0)}，"
        f"丢弃={raw_writer.get('dropped_records', 0)}，写入错误={raw_writer.get('write_errors', 0)}，"
        f"最近200市场覆盖率={pct(raw_state.get('recent_average_coverage'))}。",
        f"R15/R5路径完整率：{path['r15_r5_complete_markets']}/{path['expected_markets']}="
        f"{pct(path['r15_r5_complete_rate'])}。",
        "",
        "新前向总览",
        format_analysis_stats("全部R30观察", focused["all_observed_r30"]),
        format_analysis_stats("进入0-20U并请求报价", focused["in_scope_r30"]),
        format_analysis_stats("严格执行对齐", focused["execution_aligned"]),
        "",
        "预注册候选与失败对照",
    ]
    for name, label in cohort_labels.items():
        lines.append(format_analysis_stats(label, focused["cohorts"][name]))
        if name in focused["candidate_gates"]:
            gate = focused["candidate_gates"][name]
            failed = [key for key, passed in gate["checks"].items() if not passed]
            lines.append(
                f"  实盘讨论门槛={'通过' if gate['ready_for_live_discussion'] else '未通过'}；"
                f"未满足={','.join(failed) if failed else '无'}"
            )
    lines.extend(["", "0-20U细距离"])
    for name, label in fine_labels.items():
        lines.append(format_analysis_stats(label, focused["fine_distance_bands"][name]))
    lines.extend(["", "影子方向"])
    for name in ("UP", "DOWN"):
        lines.append(format_analysis_stats(name, focused["directions"][name]))
    lines.extend(["", "R60到R30轨迹"])
    for name, label in trajectory_labels.items():
        lines.append(format_analysis_stats(label, focused["trajectory_details"][name]))
    lines.extend(["", "开盘价穿越"])
    for name, label in crossing_labels.items():
        lines.append(format_analysis_stats(label, focused["crossing_buckets"][name]))
    lines.extend(["", "R60起始距离"])
    for name, label in origin_labels.items():
        lines.append(format_analysis_stats(label, focused["r60_origin_bands"][name]))
    lines.extend(["", "0-20U范围进出路径"])
    for name, label in transition_labels.items():
        lines.append(format_analysis_stats(label, focused["band_transitions"][name]))
    lines.extend(["", "最后30/15/10/5秒价格方向相对影子方向"])
    for seconds in (30, 15, 10, 5):
        for name, label in (("ALIGNED", "同向"), ("OPPOSED", "反向"), ("FLAT", "持平")):
            lines.append(format_analysis_stats(
                f"最后{seconds}秒{label}",
                focused["recent_price_vs_shadow"][str(seconds)][name],
            ))
    lines.extend(["", "实时行情分类"])
    for name in ("CHOP", "UP_TREND", "DOWN_TREND", "UNCERTAIN"):
        lines.append(format_analysis_stats(name, focused["local_regimes"][name]))
    lines.extend(["", "波动率标准化距离"])
    for name, label in (
        ("Z_LT_0_5", "<0.5"), ("Z_0_5_1", "0.5-1"),
        ("Z_1_2", "1-2"), ("Z_GE_2", ">=2"),
        ("Z_UNAVAILABLE", "不可用"),
    ):
        lines.append(format_analysis_stats(label, focused["volatility_z_bands"][name]))
    lines.extend(["", "R60-R30路径效率"])
    for name, label in (
        ("EFF_CHOP_LIKE", "<=0.35震荡型"),
        ("EFF_MIXED", "0.35-0.65混合型"),
        ("EFF_TREND_LIKE", ">=0.65趋势型"),
        ("EFF_UNAVAILABLE", "不可用"),
    ):
        lines.append(format_analysis_stats(label, focused["path_efficiency_bands"][name]))
    lines.extend(["", "R60-R30在0-20U内停留比例"])
    for name, label in fraction_labels.items():
        lines.append(format_analysis_stats(label, focused["inside_dwell_fraction_bands"][name]))
    lines.extend(["", "距最近进入0-20U的时间"])
    for name, label in seconds_labels.items():
        lines.append(format_analysis_stats(label, focused["last_entry_recency_bands"][name]))
    lines.extend(["", "距最近穿越开盘价的时间"])
    for name, label in seconds_labels.items():
        lines.append(format_analysis_stats(label, focused["last_crossing_recency_bands"][name]))
    lines.extend(["", "Predict订单簿报价价格层"])
    for name, label in quote_labels.items():
        lines.append(format_analysis_stats(label, focused["quote_price_bands"][name]))
    lines.extend(["", "手续费后有效价格层"])
    for name, label in quote_labels.items():
        lines.append(format_analysis_stats(label, focused["effective_price_bands"][name]))
    lines.extend(["", "稳健性"])
    for size in (50, 100, 200):
        lines.append(format_analysis_stats(
            f"最近{size}个严格执行对齐报价（含未结算）",
            focused["rolling_settled"][str(size)],
        ))
    for count in (0, 1, 3, 5):
        item = focused["outlier_sensitivity"][f"remove_top_{count}"]
        lines.append(
            f"- 去掉最大盈利{count}笔：实际移除{item['removed_profitable']}笔，"
            f"结算{item['settled']}，净{item['net_pnl']:+.4f}U，ROI {pct(item['roi'])}"
        )
    lines.append("- 按UTC日拆分：")
    if not focused["daily_utc"]:
        lines.append("  - 暂无新前向样本")
    for day, item in focused["daily_utc"].items():
        lines.append(format_analysis_stats(f"  {day}", item))
    rejection_text = "；".join(
        f"{name}={count}"
        for name, count in focused["execution_rejection_reasons"].items()
    ) or "无"
    lines.extend([
        f"- 执行未通过原因：{rejection_text}",
        "",
        "结论",
        "- 新专项处于独立前向验证期；当前不得用旧样本证明新候选有效，也不得自动进入实盘。",
        "- C4/C5从本版本启动后独立累计，发现期旧样本不计入前向验证；程序本身永不下单。",
    ])
    atomic_json(
        OUTPUT_STATE,
        {
            **read_json(OUTPUT_STATE),
            "updated_at": utc_iso(),
            "status": "RUNNING",
            "version": VERSION,
            "read_only_shadow": True,
            "active_research_schema": D00_20_RESEARCH_SCHEMA,
            "active_distance_scope_usd": "0-20",
            "legacy_profitability_experiments_active": False,
            "stake_usdt": float(STAKE_USDT),
            "summary": stats,
        },
    )
    OUTPUT_REPORT.parent.mkdir(parents=True, exist_ok=True)
    temporary = OUTPUT_REPORT.with_name(f".{OUTPUT_REPORT.name}.{os.getpid()}.tmp")
    temporary.write_text("\n".join(lines) + "\n", encoding="utf-8-sig")
    os.replace(temporary, OUTPUT_REPORT)


def missed_record(
    *, market: dict[str, Any], node: TriggerNode, remaining_seconds: float, reason: str
) -> dict[str, Any]:
    result = {
        "time": utc_iso(),
        "version": VERSION,
        "execution_model": EXECUTION_MODEL,
        "attempt_id": attempt_key(market.get("market_id"), node.name),
        "market_id": str(market.get("market_id", "")),
        "market_topic_id": str(market.get("market_topic_id", "")),
        "title": market.get("title"),
        "node": node.name,
        "target_remaining_seconds": node.remaining_seconds,
        "measured_remaining_seconds": round(remaining_seconds, 3),
        "status": "MISSED_TIMING",
        "reason": reason,
        "stake_usdt": float(STAKE_USDT),
        "analysis_phase": FORWARD_ANALYSIS_PHASE,
        "trajectory_schema": TRAJECTORY_SCHEMA,
        "real_data_audit_schema": REAL_DATA_AUDIT_SCHEMA,
        "cohorts": [],
    }
    if node.name == "R30":
        result.update({
            "d00_20_research_schema": D00_20_RESEARCH_SCHEMA,
            "d00_20_analysis_phase": D00_20_ANALYSIS_PHASE,
            "d00_20_shadow_only": True,
            "d00_20_cohorts": [],
        })
    return result


def trajectory_observation_record(
    *,
    feed: dict[str, Any],
    node: TriggerNode,
    trajectory: dict[str, Any] | None = None,
) -> dict[str, Any]:
    market = feed["market"]
    start_price = float(market["start_price"])
    spot_mid = float(feed["spot_mid"])
    captured_ms = int(feed["captured_at_epoch_ms"])
    end_ms = int(market["end_at_epoch_ms"])
    signed = spot_mid - start_price
    return {
        "time": utc_iso(),
        "version": VERSION,
        "trajectory_schema": TRAJECTORY_SCHEMA,
        "analysis_phase": FORWARD_ANALYSIS_PHASE,
        "observation_id": f"{market.get('market_id')}:OBS_{node.name}",
        "market_id": str(market.get("market_id", "")),
        "market_topic_id": str(market.get("market_topic_id", "")),
        "title": market.get("title"),
        "node": node.name,
        "status": "OBSERVED",
        "target_remaining_seconds": node.remaining_seconds,
        "measured_remaining_seconds": round((end_ms - captured_ms) / 1000, 3),
        "capture_time": feed.get("captured_at"),
        "capture_epoch_ms": captured_ms,
        "market_end_epoch_ms": end_ms,
        "opening_reference_price": round(start_price, 8),
        "spot_mid": round(spot_mid, 8),
        "signed_distance_usd": round(signed, 8),
        "absolute_distance_usd": round(abs(signed), 8),
        "distance_interval": distance_interval(abs(signed)),
        "feed_depth_age_ms": feed.get("depth_age_ms"),
        "feed_trade_age_ms": feed.get("trade_age_ms"),
        "read_only_observation": True,
        **latest_regime_snapshot(str(market.get("title", "")), captured_ms),
        **post_entry_path_fields(
            trajectory,
            captured_epoch_ms=captured_ms,
        ),
        **recent_movement_fields(
            trajectory,
            captured_epoch_ms=captured_ms,
            opening_reference_price=start_price,
            seconds=15,
        ),
        **recent_movement_fields(
            trajectory,
            captured_epoch_ms=captured_ms,
            opening_reference_price=start_price,
            seconds=10,
        ),
        **recent_movement_fields(
            trajectory,
            captured_epoch_ms=captured_ms,
            opening_reference_price=start_price,
            seconds=5,
        ),
    }


def missed_trajectory_observation(
    *, market: dict[str, Any], node: TriggerNode, remaining_seconds: float, reason: str
) -> dict[str, Any]:
    return {
        "time": utc_iso(),
        "version": VERSION,
        "trajectory_schema": TRAJECTORY_SCHEMA,
        "analysis_phase": FORWARD_ANALYSIS_PHASE,
        "observation_id": f"{market.get('market_id')}:OBS_{node.name}",
        "market_id": str(market.get("market_id", "")),
        "market_topic_id": str(market.get("market_topic_id", "")),
        "title": market.get("title"),
        "node": node.name,
        "status": "MISSED_TIMING",
        "target_remaining_seconds": node.remaining_seconds,
        "measured_remaining_seconds": round(remaining_seconds, 3),
        "reason": reason,
        "read_only_observation": True,
    }


def evaluate_node(
    client: Any,
    wallet_address: str,
    feed: dict[str, Any],
    node: TriggerNode,
    first_by_threshold: dict[str, dict[str, str]],
    r60_row: dict[str, Any] | None = None,
    trajectory: dict[str, Any] | None = None,
    proxy_status: dict[str, Any] | None = None,
    profitability_history: Iterable[dict[str, Any]] | None = None,
    profitability_forward_started_at: str | None = None,
    d00_20_forward_started_at: str | None = None,
    r30_refined_forward_started_at: str | None = None,
    quote_prefetch_state: dict[str, Any] | None = None,
) -> dict[str, Any]:
    market = feed["market"]
    market_id = str(market["market_id"])
    start_price = float(market["start_price"])
    spot_mid = float(feed["spot_mid"])
    distance = spot_mid - start_price
    absolute_distance = abs(distance)
    captured_ms = int(feed["captured_at_epoch_ms"])
    end_ms = int(market["end_at_epoch_ms"])
    remaining = end_ms / 1000 - captured_ms / 1000
    direction = signal_direction(start_price, spot_mid)
    research_fields = trajectory_fields(node, feed, r60_row, trajectory)
    signal_proxy = proxy_status_summary() if proxy_status is None else proxy_status
    prefetch = quote_prefetch_state or {}
    metadata_ready = (
        prefetch.get("market_id") == market_id and prefetch.get("status") == "READY"
    )
    base = {
        "time": utc_iso(),
        "version": VERSION,
        "execution_model": EXECUTION_MODEL,
        "attempt_id": attempt_key(market_id, node.name),
        "quote_timing_schema": QUOTE_TIMING_SCHEMA,
        "quote_metadata_prefetched": metadata_ready,
        "quote_metadata_prefetch_ms": prefetch.get("elapsed_ms") if metadata_ready else None,
        "market_id": market_id,
        "market_topic_id": str(market.get("market_topic_id", "")),
        "title": market.get("title"),
        "node": node.name,
        "target_remaining_seconds": node.remaining_seconds,
        "measured_remaining_seconds": round(remaining, 3),
        "capture_time": feed.get("captured_at"),
        "capture_epoch_ms": captured_ms,
        "market_start_epoch_ms": market.get("start_at_epoch_ms"),
        "market_end_epoch_ms": end_ms,
        "opening_reference_price": round(start_price, 8),
        "opening_price_source": market.get("price_feed_provider"),
        "spot_source": feed.get("source"),
        "spot_mid": round(spot_mid, 8),
        "spot_best_bid": feed.get("best_bid"),
        "spot_best_ask": feed.get("best_ask"),
        "signed_distance_usd": round(distance, 8),
        "absolute_distance_usd": round(absolute_distance, 8),
        "absolute_distance_bps": round(absolute_distance / start_price * 10000, 4),
        "direction": direction,
        "thresholds_usd": [20],
        "active_distance_scope_usd": "0-20",
        "stake_usdt": float(STAKE_USDT),
        "feed_depth_age_ms": feed.get("depth_age_ms"),
        "feed_trade_age_ms": feed.get("trade_age_ms"),
        "analysis_phase": FORWARD_ANALYSIS_PHASE,
        "trajectory_schema": TRAJECTORY_SCHEMA,
        "real_data_audit_schema": REAL_DATA_AUDIT_SCHEMA,
        "binance_proxy_url": signal_proxy.get("dedicated_proxy"),
        "proxy_operational_at_signal": signal_proxy.get("operational") is True,
        "proxy_status_fresh_at_signal": signal_proxy.get("fresh_within_20s") is True,
        "proxy_consecutive_failures_at_signal": int(
            as_float(signal_proxy.get("consecutive_failures")) or 0
        ),
        "proxy_selected_route_at_signal": signal_proxy.get("selected_route"),
        "proxy_health_latency_ms_at_signal": signal_proxy.get("health_latency_ms"),
        "proxy_ready_at_signal": dedicated_proxy_ready(signal_proxy),
        "cohorts": [],
        **latest_regime_snapshot(str(market.get("title", "")), captured_ms),
        **research_fields,
    }
    if node.name == "R30":
        base.update({
            "d00_20_research_schema": D00_20_RESEARCH_SCHEMA,
            "d00_20_analysis_phase": D00_20_ANALYSIS_PHASE,
            "d00_20_forward_started_at": d00_20_forward_started_at,
            "r30_refined_forward_schema": R30_REFINED_FORWARD_SCHEMA,
            "r30_refined_forward_started_at": r30_refined_forward_started_at,
            "d00_20_shadow_only": True,
            "d00_20_legacy_experiments_active": False,
        })
        base["d00_20_cohorts"] = d00_20_cohort_memberships(base)
    if node.name == "R60":
        return {
            **base,
            "status": "OBSERVED",
            "read_only_observation": True,
            "reason": "R60 retained for real trajectory features; no quote requested",
        }
    if direction is None:
        return {**base, "status": "SKIPPED_FLAT", "reason": "spot equals opening reference"}
    if absolute_distance > 20:
        return {
            **base,
            "status": "SKIPPED_D00_20_SCOPE",
            "reason": "R30 absolute opening distance exceeds active 20U scope",
        }
    quote = request_real_quote(
        client,
        wallet_address,
        market_id=market_id,
        title=str(market.get("title", "")),
        direction=direction,
        signal_time=str(feed.get("captured_at") or utc_iso()),
        market_end_epoch_ms=end_ms,
        clock_offset_ms=feed_clock_offset_ms(feed),
    )
    return_feed = read_json(FEED_STATE)
    return_context = quote_return_snapshot(
        return_feed,
        market_id=market_id,
        opening_reference_price=start_price,
        market_end_epoch_ms=end_ms,
        quote_response_epoch_ms=quote.get("quote_response_epoch_ms"),
        signal_distance_interval=research_fields.get("signal_distance_interval"),
        signal_signed_distance_usd=distance,
    )
    return_proxy = proxy_status_summary()
    result = {
        **base,
        **quote,
        **return_context,
        "quote_signal_to_request_ms": round(
            quote["quote_request_started_epoch_ms"]
            + feed_clock_offset_ms(feed) - captured_ms, 3
        ),
        "quote_return_proxy_ready": dedicated_proxy_ready(return_proxy),
        "quote_return_proxy_status_updated_at": return_proxy.get("updated_at"),
        "quote_return_proxy_health_latency_ms": return_proxy.get("health_latency_ms"),
        "quote_return_proxy_selected_route": return_proxy.get("selected_route"),
    }
    result["forward_candidate_executable"] = bool(
        node.name == "R30"
        and research_fields.get("signal_distance_interval") == "D00_20"
        and quote.get("status") == "QUOTED"
        and quote.get("quote_contract_valid") is True
        and return_context.get("quote_return_feed_valid") is True
        and return_context.get("quote_return_same_signal_distance_interval") is True
        and dedicated_proxy_ready(signal_proxy)
        and dedicated_proxy_ready(return_proxy)
    )
    if node.name == "R30":
        result["d00_20_cohorts"] = d00_20_cohort_memberships(result)
        result.update(d00_20_execution_snapshot(result))
        result["d00_20_break_even_probability"] = result.get(
            "effective_price_including_fee"
        )
        result["d00_20_primary_candidate_at_signal"] = (
            "D20_C2_DOWN_EXACT_NO_CROSS" in result["d00_20_cohorts"]
        )
        result["d00_20_secondary_candidate_at_signal"] = (
            "D20_C3_DOWN_EXACT_NO_CROSS_FLAT" in result["d00_20_cohorts"]
        )
        result["r30_refined_primary_candidate_at_signal"] = (
            "D20_C4_DOWN_NO_CROSS_D10_20_CHOP_UNCERTAIN"
            in result["d00_20_cohorts"]
        )
        result["r30_refined_secondary_candidate_at_signal"] = (
            "D20_C5_C4_QUOTE_010_029" in result["d00_20_cohorts"]
        )
    return result


def restore_runtime_state(
    latest: dict[str, dict[str, Any]], saved: dict[str, Any]
) -> tuple[set[str], dict[str, dict[str, str]]]:
    seen = set(latest)
    seen.update(str(value) for value in saved.get("seen_attempt_ids", []) if value)
    first_by_threshold: dict[str, dict[str, str]] = {
        str(threshold): {
            str(key): str(value)
            for key, value in (
                (saved.get("first_by_threshold") or {}).get(str(threshold), {})
            ).items()
        }
        for threshold in DISTANCE_THRESHOLDS_USD
    }
    for row in latest.values():
        market_id = str(row.get("market_id", ""))
        node = str(row.get("node", ""))
        cohorts = set(row.get("cohorts") or [])
        for threshold in DISTANCE_THRESHOLDS_USD:
            if market_id and f"R_FIRST_T{threshold}" in cohorts:
                first_by_threshold[str(threshold)].setdefault(market_id, node)
    return seen, first_by_threshold


def save_runtime_state(
    *,
    latest: dict[str, dict[str, Any]],
    seen: set[str],
    first_by_threshold: dict[str, dict[str, str]],
    official_offset: int,
    last_feed: dict[str, Any] | None,
    active_trajectory: dict[str, Any] | None,
    forward_validation_started_at: str,
    real_data_hard_gate_started_at: str,
    profitability_forward_started_at: str,
    profitability_experiment_started_at: str,
    d00_20_forward_started_at: str,
    r30_refined_forward_started_at: str,
    official_result_health: dict[str, Any],
    summary: dict[str, Any] | None = None,
    summary_computed_at: str | None = None,
    quote_prefetch_state: dict[str, Any] | None = None,
) -> None:
    atomic_json(
        OUTPUT_STATE,
        {
            "updated_at": utc_iso(),
            "status": "RUNNING",
            "version": VERSION,
            "read_only_shadow": True,
            "trajectory_schema": TRAJECTORY_SCHEMA,
            "forward_validation_started_at": forward_validation_started_at,
            "real_data_audit_schema": REAL_DATA_AUDIT_SCHEMA,
            "real_data_hard_gate_started_at": real_data_hard_gate_started_at,
            "profitability_research_schema": PROFITABILITY_RESEARCH_SCHEMA,
            "profitability_forward_started_at": profitability_forward_started_at,
            "profitability_experiment_schema": PROFITABILITY_EXPERIMENT_SCHEMA,
            "profitability_experiment_started_at": (
                profitability_experiment_started_at
            ),
            "d00_20_research_schema": D00_20_RESEARCH_SCHEMA,
            "d00_20_analysis_phase": D00_20_ANALYSIS_PHASE,
            "d00_20_forward_started_at": d00_20_forward_started_at,
            "r30_refined_forward_schema": R30_REFINED_FORWARD_SCHEMA,
            "r30_refined_forward_started_at": r30_refined_forward_started_at,
            "active_distance_scope_usd": "0-20",
            "legacy_profitability_experiments_active": False,
            "stake_usdt": float(STAKE_USDT),
            "feed_state": str(FEED_STATE),
            "last_feed_at": (last_feed or {}).get("captured_at"),
            "proxy_status": proxy_status_summary(),
            "official_ledger_offset": official_offset,
            "official_result_health": official_result_health,
            "seen_attempt_ids": sorted(seen)[-5000:],
            "first_by_threshold": {
                key: dict(list(value.items())[-1000:])
                for key, value in first_by_threshold.items()
            },
            "active_trajectory": active_trajectory,
            "quote_timing_schema": QUOTE_TIMING_SCHEMA,
            "history_maintenance": HISTORY_MAINTENANCE,
            "quote_metadata_prefetch": quote_prefetch_state or {},
            "summary_computed_at": summary_computed_at,
            "summary": active_d00_20_summary(latest) if summary is None else summary,
        },
    )


def apply_predict_settlements(latest: dict[str, dict[str, Any]]) -> int:
    updated=0
    pending = {}
    for evidence in read_predict_evidence(CONTROL_LOGS_DIR/'predict_r30_evidence.jsonl'):
        key=evidence.get('attempt_id');row=latest.get(key)
        if not row or not evidence.get('settled') or evidence.get('settlement_source')!='predict_resolved':continue
        if row.get('settlement_source')=='predict_resolved' and str(row.get('net_pnl_usdt'))==str(evidence.get('net_pnl_usdt')):continue
        pending[key] = evidence
        if len(pending) >= PREDICT_SETTLEMENT_BATCH_SIZE:
            break
    if not pending:
        return 0
    observations = load_latest_trajectory_observations(
        market_ids={str(latest[key].get('market_id', '')) for key in pending}
    )
    for key, evidence in pending.items():
        row = latest[key]
        result={'result_direction':evidence.get('result_direction'),'btc_start':evidence.get('official_start_price'),'btc_end':evidence.get('official_settlement_price')}
        settled={**row,**evidence,'status':'SETTLED','time':utc_iso(),'event':'PREDICT_SETTLEMENT_RECONCILED',
                 'previous_settlement_source':row.get('settlement_source'),
                 **final_path_fields(row,result,observations)}
        settled['final_direction_source']='spot_observation_to_predict_official_settlement'
        append_json(OUTPUT_LOG,settled);latest[key]=settled;updated+=1
    return updated

def run(*, once: bool = False) -> None:
    configured_proxy = os.environ.get("BTC_BINANCE_PROXY", "")
    if configured_proxy != REQUIRED_BINANCE_PROXY:
        raise LiveSafetyError(
            f"BTC_BINANCE_PROXY must be the dedicated proxy {REQUIRED_BINANCE_PROXY}"
        )
    lock_handle = acquire_lock()
    raw_trajectory = RawTrajectoryRecorder()
    raw_sampler = RawTrajectorySampler(raw_trajectory)
    latest = load_latest_rows()
    run_history_task("settlement_scan", apply_predict_settlements, latest)
    profitability_experiments = load_latest_profitability_experiments()
    seen_profitability_experiments = set(profitability_experiments)
    saved = read_json(OUTPUT_STATE)
    seen, first_by_threshold = restore_runtime_state(latest, saved)
    forward_validation_started_at = str(
        saved.get("forward_validation_started_at") or utc_iso()
    )
    real_data_hard_gate_started_at = str(
        saved.get("real_data_hard_gate_started_at") or utc_iso()
    )
    profitability_forward_started_at = str(
        saved.get("profitability_forward_started_at") or utc_iso()
    )
    profitability_experiment_started_at = str(
        saved.get("profitability_experiment_started_at") or utc_iso()
    )
    d00_20_forward_started_at = str(
        saved.get("d00_20_forward_started_at")
        if saved.get("d00_20_research_schema") == D00_20_RESEARCH_SCHEMA
        and saved.get("d00_20_forward_started_at")
        else utc_iso()
    )
    r30_refined_forward_started_at = str(
        saved.get("r30_refined_forward_started_at")
        if saved.get("r30_refined_forward_schema") == R30_REFINED_FORWARD_SCHEMA
        and saved.get("r30_refined_forward_started_at")
        else utc_iso()
    )
    active_trajectory = saved.get("active_trajectory")
    if not isinstance(active_trajectory, dict) or (
        active_trajectory.get("schema") != TRAJECTORY_SCHEMA
    ):
        active_trajectory = None
    elif active_trajectory:
        active_trajectory = dict(active_trajectory)
        active_trajectory["complete_from_r60"] = False
        active_trajectory["incomplete_reason"] = "process_restart_gap"
    official_offset = 0
    official_results: dict[str, dict[str, Any]] = {}
    official_offset, official_results = read_official_results(
        OFFICIAL_LEDGER, official_offset, official_results
    )
    settle_quotes(latest, official_results)
    settle_profitability_experiments(
        profitability_experiments,
        official_results,
    )
    quote_client = PredictReadOnlyClient()
    official_client = BinanceOfficialResultClient.from_credentials(
        proxy=REQUIRED_BINANCE_PROXY
    )
    wallet_address = ""
    last_report = last_settlement_scan = last_state = 0.0
    last_probe_by_market: dict[str, float] = {}
    last_feed: dict[str, Any] | None = None
    quote_prefetch_state: dict[str, Any] = {}
    cached_summary = saved.get("summary") if isinstance(saved.get("summary"), dict) else {}
    summary_computed_at = saved.get("summary_computed_at")
    print(
        f"[REVERSAL SHADOW] started | version={VERSION} | "
        "signal=Binance | quote=Predict read-only orderbook | "
        "R30 scope=0-20U | stake=2U | no wallet key/order signature/submission"
    )
    raw_sampler.start()
    try:
        while True:
            now = time.time()
            feed = read_json(FEED_STATE)
            last_feed = feed or last_feed
            market = feed.get("market") if isinstance(feed.get("market"), dict) else None
            captured_ms = as_float(feed.get("captured_at_epoch_ms"))
            valid_feed = feed_is_fresh(feed, local_now=now)
            current_proxy_status = proxy_status_summary()
            proxy_ready = dedicated_proxy_ready(current_proxy_status)
            if market and captured_ms is not None and market.get("market_id"):
                end_ms = as_float(market.get("end_at_epoch_ms"))
                remaining = end_ms / 1000 - captured_ms / 1000 if end_ms is not None else None
                market_id = str(market.get("market_id", ""))
                if valid_feed and active_trajectory:
                    if str(active_trajectory.get("market_id", "")) == market_id:
                        active_trajectory = update_trajectory(active_trajectory, feed)
                    else:
                        active_trajectory = None
                if (
                    valid_feed
                    and active_trajectory is None
                    and remaining is not None
                    and 27.0 < remaining < 58.0
                ):
                    r60_existing = latest.get(attempt_key(market_id, "R60"))
                    if r60_existing:
                        active_trajectory = trajectory_from_r60_row(r60_existing)
                        active_trajectory = update_trajectory(active_trajectory, feed)
                if valid_feed and proxy_ready:
                    quote_prefetch_state = prefetch_quote_metadata(
                        quote_client, feed, quote_prefetch_state
                    )
                for node in TRIGGER_NODES:
                    key = attempt_key(market.get("market_id"), node.name)
                    if key in seen or remaining is None:
                        continue
                    if valid_feed and proxy_ready and node_due(node, remaining):
                        r60_row = latest.get(attempt_key(market_id, "R60"))
                        row = evaluate_node(
                            quote_client,
                            wallet_address,
                            feed,
                            node,
                            first_by_threshold,
                            r60_row=r60_row,
                            trajectory=active_trajectory,
                            proxy_status=current_proxy_status,
                            profitability_history=latest.values(),
                            profitability_forward_started_at=(
                                profitability_forward_started_at
                            ),
                            d00_20_forward_started_at=d00_20_forward_started_at,
                            r30_refined_forward_started_at=(
                                r30_refined_forward_started_at
                            ),
                            quote_prefetch_state=quote_prefetch_state,
                        )
                        append_json(OUTPUT_LOG, row)
                        latest[key] = row
                        seen.add(key)
                        if node.name == "R60":
                            active_trajectory = start_trajectory(feed, complete=True)
                        elif node.name == "R30" and row.get("status") == "QUOTED":
                            active_trajectory = mark_r30_shadow_entry(
                                active_trajectory, feed, row.get("direction")
                            )
                        print(
                            f"[REVERSAL {node.name}] {row.get('status')} "
                            f"distance={row.get('absolute_distance_usd')} "
                            f"direction={row.get('direction')} cohorts={row.get('cohorts')}"
                        )
                    elif remaining < node.remaining_seconds - TRIGGER_LATE_SECONDS:
                        if not valid_feed:
                            reason = "feed was unhealthy or stale in trigger window"
                        elif not proxy_ready:
                            reason = (
                                "dedicated Binance proxy was unhealthy, stale, or not 17897 "
                                "in trigger window"
                            )
                        else:
                            reason = "process was not present in trigger window"
                        row = missed_record(
                            market=market, node=node, remaining_seconds=remaining, reason=reason
                        )
                        append_json(OUTPUT_LOG, row)
                        latest[key] = row
                        seen.add(key)
                experiment_arm = profitability_experiment_arm(market_id)
                experiment_node = PROFITABILITY_EXPERIMENT_NODES[experiment_arm]
                experiment_key = profitability_experiment_key(
                    market_id, experiment_arm
                )
                if (
                    LEGACY_PROFITABILITY_EXPERIMENTS_ACTIVE
                    and experiment_key not in seen_profitability_experiments
                ):
                    if (
                        valid_feed
                        and proxy_ready
                        and remaining is not None
                        and node_due(experiment_node, remaining)
                    ):
                        experiment = evaluate_profitability_experiment(
                            quote_client,
                            wallet_address,
                            feed,
                            arm=experiment_arm,
                            proxy_status=current_proxy_status,
                        )
                        append_json(PROFITABILITY_EXPERIMENT_LOG, experiment)
                        profitability_experiments[experiment_key] = experiment
                        seen_profitability_experiments.add(experiment_key)
                        print(
                            f"[REVERSAL PROFIT {experiment_arm}] "
                            f"{experiment.get('status')} "
                            f"distance={experiment.get('absolute_distance_usd')} "
                            f"direction={experiment.get('direction')}"
                        )
                    elif (
                        remaining is not None
                        and remaining
                        < experiment_node.remaining_seconds - TRIGGER_LATE_SECONDS
                    ):
                        if not valid_feed:
                            reason = "feed was unhealthy or stale in experiment window"
                        elif not proxy_ready:
                            reason = (
                                "dedicated Binance proxy was unhealthy, stale, or not "
                                "17897 in experiment window"
                            )
                        else:
                            reason = "process was not present in experiment window"
                        experiment = missed_profitability_experiment(
                            market=market,
                            arm=experiment_arm,
                            remaining_seconds=remaining,
                            reason=reason,
                        )
                        append_json(PROFITABILITY_EXPERIMENT_LOG, experiment)
                        profitability_experiments[experiment_key] = experiment
                        seen_profitability_experiments.add(experiment_key)
                for observation_node in POST_ENTRY_OBSERVATION_NODES:
                    observation_key = f"{market_id}:OBS_{observation_node.name}"
                    if observation_key in seen or remaining is None:
                        continue
                    if valid_feed and node_due(observation_node, remaining):
                        observation = trajectory_observation_record(
                            feed=feed,
                            node=observation_node,
                            trajectory=active_trajectory,
                        )
                        append_json(TRAJECTORY_LOG, observation)
                        seen.add(observation_key)
                    elif remaining < observation_node.remaining_seconds - TRIGGER_LATE_SECONDS:
                        reason = (
                            "feed was unhealthy or stale in observation window"
                            if not valid_feed
                            else "process was not present in observation window"
                        )
                        observation = missed_trajectory_observation(
                            market=market,
                            node=observation_node,
                            remaining_seconds=remaining,
                            reason=reason,
                        )
                        append_json(TRAJECTORY_LOG, observation)
                        seen.add(observation_key)
            critical_window = latency_sensitive_window(feed)
            if not critical_window and now - last_settlement_scan >= 5:
                try:
                    apply_predict_settlements(latest)
                    official_offset, official_results = read_official_results(
                        OFFICIAL_LEDGER, official_offset, official_results
                    )
                    probe_unresolved_official_results(
                        official_client,
                        latest,
                        official_results,
                        last_probe_by_market,
                        now=now,
                    )
                    settle_quotes(latest, official_results)
                    settle_profitability_experiments(
                        profitability_experiments,
                        official_results,
                    )
                    try:
                        raw_sampler.settle_pending(
                            official_client,
                            official_results,
                            last_probe_by_market,
                            now=now,
                        )
                    except Exception as exc:
                        raw_trajectory.runtime_errors += 1
                        raw_trajectory.last_runtime_error = f"{type(exc).__name__}: {exc}"
                except (OSError, MemoryError) as exc:
                    record_history_maintenance("settlement_scan", exc)
                else:
                    record_history_maintenance("settlement_scan")
                last_settlement_scan = now
            if not latency_sensitive_window(feed) and now - last_report >= 10:
                refreshed, next_summary = run_history_task(
                    "summary", active_d00_20_summary, latest
                )
                if refreshed:
                    cached_summary = next_summary
                    summary_computed_at = utc_iso()
                    run_history_task("report", write_report, latest, summary=cached_summary)
                last_report = now
            if now - last_state >= 2:
                save_runtime_state(
                    latest=latest,
                    seen=seen,
                    first_by_threshold=first_by_threshold,
                    official_offset=official_offset,
                    last_feed=last_feed,
                    active_trajectory=active_trajectory,
                    forward_validation_started_at=forward_validation_started_at,
                    real_data_hard_gate_started_at=real_data_hard_gate_started_at,
                    profitability_forward_started_at=(
                        profitability_forward_started_at
                    ),
                    profitability_experiment_started_at=(
                        profitability_experiment_started_at
                    ),
                    d00_20_forward_started_at=d00_20_forward_started_at,
                    r30_refined_forward_started_at=(
                        r30_refined_forward_started_at
                    ),
                    official_result_health=official_client.health_snapshot(),
                    summary=cached_summary,
                    summary_computed_at=summary_computed_at,
                    quote_prefetch_state=quote_prefetch_state,
                )
                last_state = now
            if once:
                break
            time.sleep(POLL_SECONDS)
    finally:
        try:
            raw_sampler.stop()
        except Exception:
            pass
        lock_handle.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="Run the read-only price reversal quote shadow")
    parser.add_argument("--once", action="store_true", help="perform one loop for diagnostics")
    args = parser.parse_args()
    run(once=args.once)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except KeyboardInterrupt:
        pass
    except (LiveSafetyError, RuntimeError) as exc:
        print(f"[BLOCKED] {exc}")
        raise SystemExit(2)
