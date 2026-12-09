#!/usr/bin/env python3
"""Locked-by-default live pilot runner for BTC 5-minute predictions."""

from __future__ import annotations

import argparse
import json
import msvcrt
import os
import threading
import time
from queue import Empty, Full, Queue
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_FLOOR
from pathlib import Path
from typing import Any
from btc_paths import DATA_DIR

import btc_quote_shadow as adaptive_shadow
from btc_exchange_clock import exchange_clock_status
from btc_live_execution import (
    ARM_FILE,
    ARM_PHRASE,
    JOURNAL_FILE,
    KILL_FILE,
    LIVE_CONFIG_VERSION,
    LIVE_EXECUTION_PATH_VERSION,
    PREDICTION_HTTP_TRANSPORT_VERSION,
    LIVE_STRATEGIES,
    LIVE_DIR,
    LiveGate,
    LiveSafetyError,
    LiveStrategyPolicy,
    PilotRisk,
    SubmissionUnknown,
    append_event,
    build_client,
    select_wallet,
    validate_payment_options,
)

SOURCE_LOG = DATA_DIR / "rule_research_trades.jsonl"
RUNNER_LOCK = LIVE_DIR / "btc_live_runner.lock"
REPORT_FILE = LIVE_DIR / "live_report.txt"
TERMINAL_ORDER_STATES = {"CANCELLED", "EXPIRED", "REJECTED", "FAILED"}
REDEEM_INTERVAL_SECONDS = 11 * 60
MIN_EXECUTION_SLIPPAGE_BPS = 100
MAX_EXECUTION_SLIPPAGE_BPS = 200
L3_RETRY_POLICY_ID = None
L3_MAX_RETRIES = 0
L3_TERMINAL_CHECK_SECONDS = 4.0
L3_TERMINAL_POLL_SECONDS = 0.5
SOURCE_WAKE_FALLBACK_SECONDS = 0.05
SOURCE_WATCH_SCAN_SECONDS = 0.02
SHADOW_QUEUE_MAX_BATCHES = 2048
SHADOW_WORKER_IDLE_SECONDS = 0.05
WORKER_RESTART_BACKOFF_SECONDS = 5.0
# No current live strategy is earlier than R120. Keep account reconciliation
# out of the whole R135-to-close critical window so a slow read cannot delay a
# newly appended R120/R60/R30 signal.
RECONCILE_CRITICAL_WINDOW_SECONDS = 135.0


def _source_signature(path: Path) -> tuple[int, int] | None:
    try:
        stat = path.stat()
    except FileNotFoundError:
        return None
    return stat.st_size, stat.st_mtime_ns


class SourceLogWakeup:
    """Wake the live loop promptly when the local source log changes.

    The watcher only examines local file metadata. It never calls Binance and
    therefore cannot increase API weight or IP request frequency. The main
    loop also has a short timeout fallback, so a missed filesystem change can
    delay processing by at most SOURCE_WAKE_FALLBACK_SECONDS.
    """

    def __init__(self, path: Path, *, scan_seconds: float = SOURCE_WATCH_SCAN_SECONDS):
        self.path = path
        self.scan_seconds = scan_seconds
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._thread = threading.Thread(
            target=self._watch, name="btc-source-log-wakeup", daemon=True
        )
        self._thread.start()

    def _watch(self) -> None:
        previous = _source_signature(self.path)
        while not self._stop.wait(self.scan_seconds):
            current = _source_signature(self.path)
            if current != previous:
                previous = current
                self._wake.set()

    def wait(self, timeout: float = SOURCE_WAKE_FALLBACK_SECONDS) -> bool:
        changed = self._wake.wait(timeout)
        self._wake.clear()
        return changed

    def close(self) -> None:
        self._stop.set()
        self._wake.set()
        self._thread.join(timeout=1.0)


def _market_outcome_from_payload(
    payload: dict[str, Any], signal: dict[str, Any], *, use_signal_price: bool,
) -> tuple[dict[str, Any], dict[str, Any]]:
    topics = payload.get("marketTopics", []) if isinstance(payload, dict) else []
    topic = next((item for item in topics if item.get("title") == "BTC Up or Down 5m"), None)
    if not topic:
        raise LiveSafetyError("Current BTC 5m topic was not returned")
    title = signal.get("title")
    signal_market_id = str(signal.get("market_id", "")).strip()
    market = next(
        (
            item for item in topic.get("markets", [])
            if item.get("tradingStatus") == "OPEN"
            and item.get("title") == title
            and (
                not signal_market_id
                or str(item.get("marketId", "")) == signal_market_id
            )
        ),
        None,
    )
    if not market:
        raise LiveSafetyError("Signal no longer matches the open BTC 5m market")
    outcome_name = {"UP": "Up", "DOWN": "Down"}.get(str(signal.get("dir", "")))
    outcome = next(
        (item for item in market.get("outcomes", []) if item.get("name") == outcome_name),
        None,
    )
    if not outcome or not outcome.get("tokenId"):
        raise LiveSafetyError(f"Open BTC 5m market has no {outcome_name} token")
    # A prefetched snapshot is used only as an identity/token directory.  The
    # signal's just-recorded market price is fresher than the early-window
    # snapshot, while the subsequent signed quote remains authoritative.
    if use_signal_price and signal.get("mp") is not None:
        outcome = {**outcome, "price": signal.get("mp")}
    return market, outcome


class LiveMarketDirectory:
    """Prefetch immutable market/token identity outside the live signal path."""

    def __init__(self) -> None:
        self.payload: dict[str, Any] | None = None
        self.refreshed_at: float | None = None
        self.last_lookup_cache_hit = False

    def refresh(self, client) -> int:
        payload = client.prediction_markets()
        topics = payload.get("marketTopics", []) if isinstance(payload, dict) else []
        topic = next(
            (item for item in topics if item.get("title") == "BTC Up or Down 5m"),
            None,
        )
        if not topic:
            raise LiveSafetyError("Current BTC 5m topic was not returned")
        open_markets = [
            item for item in topic.get("markets", [])
            if item.get("tradingStatus") == "OPEN"
        ]
        if not open_markets:
            raise LiveSafetyError("No open BTC 5m market was returned for prefetch")
        self.payload = payload
        self.refreshed_at = time.time()
        return len(open_markets)

    def resolve(self, client, signal: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
        if self.payload is not None:
            try:
                result = _market_outcome_from_payload(
                    self.payload, signal, use_signal_price=True,
                )
                self.last_lookup_cache_hit = True
                return result
            except LiveSafetyError:
                pass
        self.refresh(client)
        self.last_lookup_cache_hit = False
        return _market_outcome_from_payload(
            self.payload or {}, signal, use_signal_price=False,
        )


def seconds_until_5m_close(now: float | None = None) -> float:
    timestamp = time.time() if now is None else now
    return 300.0 - (timestamp % 300.0)


def reconcile_is_outside_execution_window(now: float | None = None) -> bool:
    return seconds_until_5m_close(now) > RECONCILE_CRITICAL_WINDOW_SECONDS


def acquire_instance_lock():
    RUNNER_LOCK.parent.mkdir(parents=True, exist_ok=True)
    handle = RUNNER_LOCK.open("a+b")
    handle.seek(0, os.SEEK_END)
    if handle.tell() == 0:
        handle.write(b"\0")
        handle.flush()
    handle.seek(0)
    try:
        msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
    except OSError as exc:
        handle.close()
        raise LiveSafetyError("Another btc_live_runner instance is active") from exc
    return handle


def as_decimal(value: Any, default: str = "0") -> Decimal:
    try:
        return Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return Decimal(default)


def live_capability_lines(live_requested: bool | None) -> list[str]:
    """Describe order capability independently from runner process health."""
    try:
        arm_valid = (
            ARM_FILE.exists()
            and ARM_FILE.read_text(encoding="utf-8-sig").strip() == ARM_PHRASE
        )
    except (OSError, UnicodeError):
        arm_valid = False
    kill_active = KILL_FILE.exists()

    if kill_active:
        capability = "BLOCKED - LIVE_KILL_SWITCH is present"
    elif live_requested is not True:
        capability = "BLOCKED - runner was not started with --live"
    elif not arm_valid:
        capability = "BLOCKED - live confirmation is absent or invalid"
    else:
        capability = "ARMED - runtime gates permit real-order submission"

    if live_requested is True:
        runtime_mode = "REQUESTED"
    elif live_requested is False:
        runtime_mode = "NOT REQUESTED"
    else:
        runtime_mode = "UNKNOWN"
    return [
        f"LIVE ORDER CAPABILITY: {capability}",
        f"Live runtime mode (--live): {runtime_mode}",
        f"Live confirmation: {'VALID' if arm_valid else 'ABSENT OR INVALID'}",
        (
            "Technical kill switch: ACTIVE - ALL LIVE ORDERS BLOCKED"
            if kill_active else "Technical kill switch: CLEAR"
        ),
        "Runner process health and live order capability are separate states.",
    ]


def append_signal_blocked_event(record: dict[str, Any], error: Exception) -> None:
    """Journal enough signal context to audit a runtime-gate rejection."""
    append_event({
        "event": "SIGNAL_BLOCKED",
        "config_version": LIVE_CONFIG_VERSION,
        "market_title": str(record.get("title", "")),
        "rule": str(record.get("rule", "")),
        "direction": str(record.get("dir", "")),
        "phase": record.get("phase"),
        "signal_price": record.get("mp"),
        "regime": str(record.get("regime", "")),
        "detail": str(error)[:300],
    })


def utc_timestamp(value: str) -> float:
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
    except (TypeError, ValueError):
        return 0.0


def is_live_candidate_shape(record: dict[str, Any], now: float) -> bool:
    try:
        rule = str(record.get("rule", ""))
        direction = str(record.get("dir", ""))
        phase = int(record.get("phase", 0))
        age = now - utc_timestamp(record.get("ts", ""))
        elapsed = float(record.get("elapsed_sec", 0))
    except (TypeError, ValueError):
        return False
    eligible = (
        record.get("status") == "OPEN"
        and (rule, direction, phase) in LIVE_STRATEGIES
        and 0 <= age <= 20
        and phase <= elapsed <= phase + 30
    )
    if not eligible:
        return False

    return True


def signal_policy_error(record: dict[str, Any], risk: PilotRisk | None = None) -> str | None:
    try:
        signal_risk = risk or PilotRisk()
        signal_risk.validate_signal_context(
            rule=str(record.get("rule", "")),
            direction=str(record.get("dir", "")),
            phase=int(record.get("phase", 0)),
            signal_price=record.get("mp"),
            regime=record.get("regime"),
            taker=record.get("tk"),
            btc_move_pct=record.get("btc_move_pct"),
            regime_chg_5m=record.get("regime_chg_5m"),
            orderbook_strength=record.get("ob"),
        )
    except (LiveSafetyError, TypeError, ValueError) as exc:
        return str(exc)
    return None


def is_live_candidate(record: dict[str, Any], now: float) -> bool:
    return is_live_candidate_shape(record, now) and signal_policy_error(record) is None


def select_inline_shadow_candidates(
    records: list[dict[str, Any]],
    tracker: adaptive_shadow.AdaptiveRegimeTracker,
    seen: set[str],
    live_state: dict[str, Any],
    selector: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Select adaptive quotes from the exact source batch consumed by live."""
    prepared = []
    for record in records:
        value = adaptive_shadow.prepare_record(record)
        if value is not None:
            prepared.append(value)
    if not prepared:
        return []
    annotated = adaptive_shadow.annotate_batch(prepared, tracker)
    selector_state = selector if selector is not None else adaptive_shadow.load_json(
        adaptive_shadow.SELECTOR_STATE
    )
    for record in annotated:
        record["_selector_effective_at"] = selector_state.get("effective_at")
    return adaptive_shadow.select_candidates(
        annotated, selector_state, seen, live_state,
    )


def append_inline_shadow_result(result: dict[str, Any]) -> None:
    """Persist a sanitized shadow row; this function has no order path."""
    adaptive_shadow.append_json(adaptive_shadow.OUTPUT_LOG, result)


def capture_live_quote_for_shadow(
    client,
    wallet_address: str,
    candidate: dict[str, Any] | None,
    market: dict[str, Any],
    outcome: dict[str, Any],
    quote: dict[str, Any],
) -> None:
    """Reuse the exact pre-submit live quote without ever submitting from shadow."""
    if candidate is None or candidate.get("_inline_captured") is True:
        return
    try:
        result = adaptive_shadow.quote_candidate(
            client,
            wallet_address,
            candidate,
            market_outcome=(market, outcome),
            quote_response=quote,
            capture_source="live_runner",
            live_quote_reused=True,
        )
        result["live_path_stage"] = "PRE_SUBMIT_QUOTE"
        append_inline_shadow_result(result)
    except Exception as exc:
        append_event({
            "event": "ADAPTIVE_SHADOW_CAPTURE_ERROR",
            "config_version": LIVE_CONFIG_VERSION,
            "detail": f"{type(exc).__name__}: {exc}"[:300],
        })
    finally:
        candidate["_inline_captured"] = True


def capture_live_quote_failure_for_shadow(
    candidate: dict[str, Any] | None, reason: str,
) -> None:
    if candidate is None or candidate.get("_inline_captured") is True:
        return
    try:
        result = adaptive_shadow.quote_failure_result(
            candidate, reason, capture_source="live_runner", live_quote_reused=True,
        )
        result["live_path_stage"] = "PRE_SUBMIT_QUOTE"
        append_inline_shadow_result(result)
    except Exception as exc:
        append_event({
            "event": "ADAPTIVE_SHADOW_CAPTURE_ERROR",
            "config_version": LIVE_CONFIG_VERSION,
            "detail": f"{type(exc).__name__}: {exc}"[:300],
        })
    finally:
        candidate["_inline_captured"] = True


def current_market_for_signal(
    client, signal: dict[str, Any],
    market_directory: LiveMarketDirectory | None = None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    if market_directory is not None:
        return market_directory.resolve(client, signal)
    payload = client.prediction_markets()
    return _market_outcome_from_payload(payload, signal, use_signal_price=False)


class ShadowQuoteWorker:
    """Keep all read-only shadow work off the latency-critical live loop.

    The worker owns a separate HTTP client/session and market directory.  A
    slow shadow quote or report can therefore never delay detection of the
    next live signal.  Queue overflow is fail-open for shadow observation only;
    it never blocks or changes live execution.
    """

    def __init__(self, *, gate: LiveGate, wallet_address: str, source_offset: int,
                 tracker: adaptive_shadow.AdaptiveRegimeTracker,
                 seen: set[str]):
        self.gate = gate
        self.wallet_address = str(wallet_address)
        self.source_offset = int(source_offset)
        self.tracker = tracker
        self.seen = set(seen)
        self.queue: Queue[tuple[list[dict[str, Any]], int, bool] | None] = Queue(
            maxsize=SHADOW_QUEUE_MAX_BATCHES
        )
        self.stop_event = threading.Event()
        self.thread = threading.Thread(
            target=self._run, name="btc-shadow-quote-worker", daemon=True,
        )

    def start(self) -> None:
        self.thread.start()

    def enqueue(self, records: list[dict[str, Any]], source_offset: int, *,
                reset_tracker: bool = False) -> bool:
        if not records and not reset_tracker:
            return True
        try:
            self.queue.put_nowait((records, int(source_offset), reset_tracker))
            return True
        except Full:
            append_event({
                "event": "ADAPTIVE_SHADOW_QUEUE_FULL",
                "config_version": LIVE_CONFIG_VERSION,
                "dropped_records": len(records),
                "source_offset": int(source_offset),
            })
            return False

    def close(self) -> None:
        self.stop_event.set()
        try:
            self.queue.put_nowait(None)
        except Full:
            pass
        self.thread.join(timeout=2.0)

    @staticmethod
    def _write_state(offset: int, seen: set[str], pending_count: int) -> None:
        adaptive_shadow.atomic_json(adaptive_shadow.OUTPUT_STATE, {
            "updated_at": datetime.now(timezone.utc).isoformat(),
            "mode": "BACKGROUND_LIVE_PRIORITY_SHADOW",
            "collector_owner": "btc_live_runner_shadow_worker",
            "quote_protocol_version": adaptive_shadow.QUOTE_PROTOCOL_VERSION,
            "selector_version": adaptive_shadow.SELECTOR_VERSION,
            "offset": int(offset),
            "pending_timing_quotes": int(pending_count),
            "seen_keys": list(seen)[-20000:],
        })

    def _quote_candidate(self, client, market_directory: LiveMarketDirectory,
                         candidate: dict[str, Any]) -> None:
        try:
            market_outcome = current_market_for_signal(
                client, candidate, market_directory,
            )
            result = adaptive_shadow.quote_candidate(
                client,
                self.wallet_address,
                candidate,
                market_outcome=market_outcome,
                capture_source="live_runner_shadow_worker",
                live_quote_reused=False,
            )
        except Exception as exc:
            result = adaptive_shadow.quote_failure_result(
                candidate,
                f"{type(exc).__name__}: quote request failed",
                capture_source="live_runner_shadow_worker",
                live_quote_reused=False,
            )
        append_inline_shadow_result(result)

    def _run(self) -> None:
        try:
            client, _ = build_client()
            market_directory = LiveMarketDirectory()
            tracker = self.tracker
            seen = self.seen
            pending_timing: list[dict[str, Any]] = []
            try:
                self._write_state(self.source_offset, seen, len(pending_timing))
            except Exception as exc:
                append_event({
                    "event": "ADAPTIVE_SHADOW_REPORT_ERROR",
                    "detail": f"{type(exc).__name__}: {exc}"[:300],
                })

            while not self.stop_event.is_set() or not self.queue.empty():
                item = None
                try:
                    item = self.queue.get(timeout=SHADOW_WORKER_IDLE_SECONDS)
                except Empty:
                    pass
                if item is not None:
                    records, offset, reset_tracker = item
                    self.source_offset = offset
                    try:
                        if reset_tracker:
                            tracker = adaptive_shadow.AdaptiveRegimeTracker()
                            self.tracker = tracker
                            adaptive_shadow.warm_tracker(SOURCE_LOG, tracker)
                        candidates = select_inline_shadow_candidates(
                            records, tracker, seen, self.gate.load_state(),
                        )
                        pending_timing.extend(
                            adaptive_shadow.schedule_s3_timing_experiments(
                                candidates, seen,
                            )
                        )
                        for candidate in candidates:
                            self._quote_candidate(client, market_directory, candidate)
                    except Exception as exc:
                        append_event({
                            "event": "ADAPTIVE_SHADOW_WORKER_ERROR",
                            "detail": f"{type(exc).__name__}: {exc}"[:300],
                        })
                    finally:
                        self.queue.task_done()

                due_timing, pending_timing = (
                    adaptive_shadow.split_due_timing_experiments(pending_timing)
                )
                for candidate in due_timing:
                    self._quote_candidate(client, market_directory, candidate)
                if item is not None or due_timing:
                    try:
                        self._write_state(
                            self.source_offset, seen, len(pending_timing),
                        )
                    except Exception as exc:
                        append_event({
                            "event": "ADAPTIVE_SHADOW_REPORT_ERROR",
                            "detail": f"{type(exc).__name__}: {exc}"[:300],
                        })
        except Exception as exc:
            append_event({
                "event": "ADAPTIVE_SHADOW_WORKER_FATAL",
                "config_version": LIVE_CONFIG_VERSION,
                "detail": f"{type(exc).__name__}: {exc}"[:300],
            })


class ReconcileWorker:
    """Run account reads and redemption away from live signal detection."""

    def __init__(self, *, gate: LiveGate, wallet: dict[str, Any], live: bool):
        self.gate = gate
        self.wallet = dict(wallet)
        self.live = live
        self.stop_event = threading.Event()
        self.thread = threading.Thread(
            target=self._run, name="btc-live-reconcile-worker", daemon=True,
        )

    def start(self) -> None:
        self.thread.start()

    def close(self) -> None:
        self.stop_event.set()
        self.thread.join(timeout=2.0)

    def _run(self) -> None:
        try:
            client, _ = build_client()
            last_reconcile = 0.0
            last_redeem = 0.0
            failures = 0
            while not self.stop_event.wait(0.25):
                now = time.time()
                if now - last_reconcile < 15 or not reconcile_is_outside_execution_window(now):
                    continue
                state = self.gate.load_state()
                actionable_statuses = {
                    "SUBMITTING", "SUBMITTED", "SUBMISSION_UNKNOWN", "FILLED",
                    "SETTLED", "SETTLED_WAIT_CLAIM", "REDEEM_SUBMITTING",
                    "REDEEM_SUBMITTED", "REDEEM_UNKNOWN",
                }
                if not any(
                    intent.get("status") in actionable_statuses
                    for intent in state.get("intents", {}).values()
                ):
                    # No account action is possible. Avoid rebuilding the
                    # full live report every 15 seconds in this idle state.
                    last_reconcile = now
                    continue
                redeem_due = now - last_redeem >= REDEEM_INTERVAL_SECONDS
                try:
                    reconcile(
                        client, self.gate, self.wallet,
                        allow_redeem=redeem_due, live=self.live,
                    )
                    failures = 0
                except Exception as exc:
                    failures += 1
                    handle_reconcile_failure(
                        self.gate,
                        live_requested=self.live,
                        failure_count=failures,
                        error=exc,
                    )
                if redeem_due:
                    last_redeem = time.time()
                last_reconcile = time.time()
        except Exception as exc:
            append_event({
                "event": "RECONCILE_WORKER_FATAL",
                "config_version": LIVE_CONFIG_VERSION,
                "detail": f"{type(exc).__name__}: {exc}"[:300],
            })


def validate_quote(quote: dict[str, Any], *, token_id: str, risk: PilotRisk,
                   amount_usdt: Decimal,
                   policy: LiveStrategyPolicy, feed_age: float) -> Decimal:
    if not isinstance(quote, dict) or not quote.get("quoteId"):
        raise LiveSafetyError("Quote response has no quoteId")
    if str(quote.get("tokenId")) != str(token_id) or quote.get("side") != "BUY":
        raise LiveSafetyError("Quote token or side does not match the intent")
    expected_wei = int(amount_usdt * Decimal(10) ** 18)
    try:
        amount_in = int(quote.get("amountIn", 0))
        expire_at = int(quote.get("expireAt", 0))
    except (TypeError, ValueError, OverflowError) as exc:
        raise LiveSafetyError("Quote amount or expiry is invalid") from exc
    if amount_in != expected_wei:
        raise LiveSafetyError("Quote amount differs from configured stake")
    if expire_at <= int(time.time() * 1000) + 750:
        raise LiveSafetyError("Quote expires too soon")
    price = as_decimal(quote.get("averagePrice"), "-1")
    risk.validate_candidate(policy=policy, effective_price=price, feed_age=feed_age)
    risk.validate_execution_quote(policy=policy, quote_price=price)
    return price


def execution_slippage_bps(*, execution_ceiling: Decimal,
                           quote_price: Decimal) -> int:
    """Allow up to 2% slippage without crossing the reviewed price ceiling."""
    if execution_ceiling <= 0 or quote_price <= 0:
        raise LiveSafetyError("Cannot calculate slippage for an unapproved candidate")
    headroom_bps = int(
        (((execution_ceiling / quote_price) - Decimal("1")) * Decimal("10000"))
        .to_integral_value(rounding=ROUND_FLOOR)
    )
    if headroom_bps < MIN_EXECUTION_SLIPPAGE_BPS:
        raise LiveSafetyError("Quote is too close to the approved price ceiling")
    return min(MAX_EXECUTION_SLIPPAGE_BPS, headroom_bps)


def validate_fill_price(*, execution_ceiling: Decimal, fill_price: Decimal) -> None:
    """Reject invalid or overpriced BUY fills; a lower fill is favorable."""
    if execution_ceiling <= 0:
        raise LiveSafetyError("Filled order is outside the approved live strategy allowlist")
    if fill_price <= 0 or fill_price > execution_ceiling:
        raise LiveSafetyError(
            f"Filled price {fill_price} is invalid or above the approved "
            f"{execution_ceiling:.2f} ceiling"
        )


def intent_execution_ceiling(intent: dict[str, Any], risk: PilotRisk) -> Decimal:
    stored = as_decimal(intent.get("approved_execution_max"), "-1")
    if stored > 0:
        return stored
    policy = risk.approve_signal(
        rule=str(intent.get("rule", "")),
        direction=str(intent.get("direction", "")),
        phase=int(intent.get("phase", 0)),
        signal_price=intent.get("signal_price"),
        regime=intent.get("signal_regime"),
        taker=intent.get("signal_taker"),
    )
    return policy.execution_max


def summarize_live_performance(intents: list[dict[str, Any]]) -> dict[str, Any]:
    """Summarize order-level execution and market-level economic risk events."""
    submitted = [intent for intent in intents if intent.get("order_counted")]
    filled = [intent for intent in submitted if as_decimal(intent.get("filled_usdt")) > 0]
    settled = [intent for intent in filled if intent.get("settlement_counted")]
    ordered = sorted(settled, key=lambda intent: float(intent.get("created_at", 0)))
    wins = sum(as_decimal(intent.get("realized_pnl")) > 0 for intent in ordered)
    losses = sum(as_decimal(intent.get("realized_pnl")) < 0 for intent in ordered)
    fees = sum(as_decimal(intent.get("official_fee_usdt")) for intent in ordered)
    net_pnl = sum(as_decimal(intent.get("realized_pnl")) for intent in ordered)
    stake = sum(as_decimal(intent.get("filled_usdt")) for intent in ordered)

    equity = Decimal("0")
    peak = Decimal("0")
    max_drawdown = Decimal("0")
    loss_streak = 0
    max_loss_streak = 0
    for intent in ordered:
        pnl = as_decimal(intent.get("realized_pnl"))
        equity += pnl
        peak = max(peak, equity)
        max_drawdown = max(max_drawdown, peak - equity)
        if pnl < 0:
            loss_streak += 1
            max_loss_streak = max(max_loss_streak, loss_streak)
        elif pnl > 0:
            loss_streak = 0

    slippage = []
    for intent in filled:
        quote_price = as_decimal(intent.get("quote_price"))
        fill_price = as_decimal(intent.get("fill_price"))
        if quote_price > 0 and fill_price > 0:
            slippage.append((fill_price - quote_price, (fill_price / quote_price - 1) * 10000))

    by_market: dict[str, list[dict[str, Any]]] = {}
    for intent in submitted:
        market_id = str(intent.get("market_id", ""))
        if market_id:
            by_market.setdefault(market_id, []).append(intent)
    committed_by_market = {
        market_id: sum(as_decimal(intent.get("amount_usdt")) for intent in rows)
        for market_id, rows in by_market.items()
    }
    settled_markets = []
    for market_id, rows in by_market.items():
        economic_rows = [row for row in rows if as_decimal(row.get("filled_usdt")) > 0]
        if economic_rows and all(row.get("settlement_counted") for row in economic_rows):
            settled_markets.append((
                market_id,
                sum(as_decimal(row.get("realized_pnl")) for row in economic_rows),
            ))
    market_wins = sum(pnl > 0 for _, pnl in settled_markets)
    market_losses = sum(pnl < 0 for _, pnl in settled_markets)

    def average_latency_ms(field: str) -> tuple[float, int]:
        values: list[float] = []
        for intent in intents:
            try:
                value = float(intent.get(field))
            except (TypeError, ValueError):
                continue
            if value >= 0:
                values.append(value)
        return ((sum(values) / len(values)) if values else 0.0, len(values))

    quote_latency_ms, quote_latency_samples = average_latency_ms("quote_api_latency_ms")
    market_lookup_latency_ms, market_lookup_latency_samples = average_latency_ms(
        "market_lookup_latency_ms"
    )
    presubmit_state_latency_ms, presubmit_state_latency_samples = average_latency_ms(
        "presubmit_state_latency_ms"
    )
    order_latency_ms, order_latency_samples = average_latency_ms("order_api_latency_ms")
    quote_to_order_id_ms, quote_to_order_id_samples = average_latency_ms(
        "quote_to_order_id_ms"
    )
    source_to_detect_ms, source_to_detect_samples = average_latency_ms(
        "source_to_runner_detect_ms"
    )
    source_to_order_request_ms, source_to_order_request_samples = average_latency_ms(
        "source_to_order_request_ms"
    )

    return {
        "attempts": len(intents),
        "submitted": len(submitted),
        "filled": len(filled),
        "fok_zero": sum(
            intent.get("status") == "ORDER_TERMINAL"
            and as_decimal(intent.get("filled_usdt")) <= 0
            for intent in submitted
        ),
        "quote_rejected": sum(intent.get("status") == "REJECTED" for intent in intents),
        "settled": len(ordered),
        "wins": wins,
        "losses": losses,
        "win_rate": wins / (wins + losses) if wins + losses else 0.0,
        "stake": stake,
        "net_pnl": net_pnl,
        "fees": fees,
        "roi": net_pnl / stake if stake else Decimal("0"),
        "fill_rate": len(filled) / len(submitted) if submitted else 0.0,
        "max_drawdown": max_drawdown,
        "max_loss_streak": max_loss_streak,
        "average_slippage": (
            sum(value[0] for value in slippage) / len(slippage)
            if slippage else Decimal("0")
        ),
        "average_slippage_bps": (
            sum(value[1] for value in slippage) / len(slippage)
            if slippage else Decimal("0")
        ),
        "settled_markets": len(settled_markets),
        "market_wins": market_wins,
        "market_losses": market_losses,
        "market_win_rate": (
            market_wins / (market_wins + market_losses)
            if market_wins + market_losses else 0.0
        ),
        "overlap_markets": sum(len(rows) > 1 for rows in by_market.values()),
        "max_committed_market_usdt": max(
            committed_by_market.values(), default=Decimal("0")
        ),
        "average_quote_api_latency_ms": quote_latency_ms,
        "quote_latency_samples": quote_latency_samples,
        "average_market_lookup_latency_ms": market_lookup_latency_ms,
        "market_lookup_latency_samples": market_lookup_latency_samples,
        "average_order_api_latency_ms": order_latency_ms,
        "order_latency_samples": order_latency_samples,
        "average_presubmit_state_latency_ms": presubmit_state_latency_ms,
        "presubmit_state_latency_samples": presubmit_state_latency_samples,
        "average_quote_to_order_id_ms": quote_to_order_id_ms,
        "quote_to_order_id_samples": quote_to_order_id_samples,
        "average_source_to_runner_detect_ms": source_to_detect_ms,
        "source_to_runner_detect_samples": source_to_detect_samples,
        "average_source_to_order_request_ms": source_to_order_request_ms,
        "source_to_order_request_samples": source_to_order_request_samples,
    }


def performance_lines(label: str, stats: dict[str, Any]) -> list[str]:
    return [
        label,
        f"Attempts/submitted/filled/FOK-zero: {stats['attempts']}/{stats['submitted']}/"
        f"{stats['filled']}/{stats['fok_zero']} | quote rejects: {stats['quote_rejected']}",
        f"Settled orders: {stats['settled']} | {stats['wins']}W/{stats['losses']}L | "
        f"win rate {stats['win_rate'] * 100:.2f}% | fill rate {stats['fill_rate'] * 100:.2f}%",
        f"Official net PnL: {stats['net_pnl']:+.4f} USDT | official fees: "
        f"{stats['fees']:.4f} USDT | ROI {stats['roi'] * 100:+.2f}%",
        f"Max drawdown: {stats['max_drawdown']:.4f} USDT | longest order loss streak: "
        f"{stats['max_loss_streak']}",
        f"Average quote-to-fill slippage: {stats['average_slippage']:+.6f} "
        f"({stats['average_slippage_bps']:+.1f} bps)",
        f"Independent settled markets: {stats['settled_markets']} | "
        f"{stats['market_wins']}W/{stats['market_losses']}L | "
        f"market win rate {stats['market_win_rate'] * 100:.2f}%",
        f"Markets with multiple real orders: {stats['overlap_markets']} | "
        f"maximum committed in one market: {stats['max_committed_market_usdt']:.2f} USDT",
        f"Average API latency: quote {stats['average_quote_api_latency_ms']:.1f} ms "
        f"(n={stats['quote_latency_samples']}) | order "
        f"{stats['average_order_api_latency_ms']:.1f} ms "
        f"(n={stats['order_latency_samples']}) | quote-to-orderId "
        f"{stats['average_quote_to_order_id_ms']:.1f} ms "
        f"(n={stats['quote_to_order_id_samples']})",
        f"Average market-identity lookup latency: "
        f"{stats['average_market_lookup_latency_ms']:.1f} ms "
        f"(n={stats['market_lookup_latency_samples']})",
        f"Average pre-submit durable-guard latency: "
        f"{stats['average_presubmit_state_latency_ms']:.1f} ms "
        f"(n={stats['presubmit_state_latency_samples']})",
        f"Average source-signal-to-runner-detect latency: "
        f"{stats['average_source_to_runner_detect_ms']:.1f} ms "
        f"(n={stats['source_to_runner_detect_samples']})",
        f"Average source-signal-to-order-request latency: "
        f"{stats['average_source_to_order_request_ms']:.1f} ms "
        f"(n={stats['source_to_order_request_samples']})",
    ]


def policy_performance_lines(intents: list[dict[str, Any]]) -> list[str]:
    grouped: dict[str, list[dict[str, Any]]] = {}
    for intent in intents:
        policy_id = str(intent.get("policy_id") or "legacy_unclassified")
        grouped.setdefault(policy_id, []).append(intent)
    lines = ["Current cohort by approved policy tier"]
    if not grouped:
        return [*lines, "No current-cohort intents yet."]
    for policy_id, rows in sorted(grouped.items()):
        stats = summarize_live_performance(rows)
        lines.append(
            f"{policy_id}: {stats['settled']} settled | {stats['wins']}W/"
            f"{stats['losses']}L | official net {stats['net_pnl']:+.4f} USDT | "
            f"fees {stats['fees']:.4f} | ROI {stats['roi'] * 100:+.2f}%"
        )
    return lines


def write_report(gate: LiveGate, live_requested: bool | None = None) -> None:
    state = gate.load_state()
    intents = state.get("intents", {})
    counts: dict[str, int] = {}
    for intent in intents.values():
        status = str(intent.get("status", "UNKNOWN"))
        counts[status] = counts.get(status, 0) + 1
    intent_rows = [intent for intent in intents.values() if isinstance(intent, dict)]
    current_batch = [
        intent for intent in intent_rows
        if intent.get("config_version") == LIVE_CONFIG_VERSION
    ]
    current_stats = summarize_live_performance(current_batch)
    lifetime_stats = summarize_live_performance(intent_rows)
    phase_clock = exchange_clock_status()
    filtered: dict[str, int] = {}
    if JOURNAL_FILE.exists():
        for line in JOURNAL_FILE.read_text(encoding="utf-8").splitlines():
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            if (event.get("event") != "SIGNAL_FILTERED"
                    or event.get("config_version") != LIVE_CONFIG_VERSION
                    or not str(event.get("market_title", "")).strip()):
                continue
            label = (
                f"{event.get('rule')} {event.get('direction')} {event.get('phase')}s "
                f"@ {event.get('regime')}"
            )
            filtered[label] = filtered.get(label, 0) + 1
    lines = [
        "BTC 5m Live Pilot",
        "=================",
        *live_capability_lines(live_requested),
        "",
        f"Updated UTC: {datetime.now(timezone.utc).isoformat()}",
        f"UTC date: {state.get('utc_date')}",
        f"Configuration batch: {LIVE_CONFIG_VERSION}",
        f"HTTP transport: {PREDICTION_HTTP_TRANSPORT_VERSION} (persistent proxy/TCP/TLS connection reuse)",
        f"Execution path: {LIVE_EXECUTION_PATH_VERSION} (Binance-synchronized phase clock; prefetched market identity; 20ms local wake scan; compact durable pre-submit guard; isolated self-recovering shadow/reconcile workers)",
        (
            f"Signal phase clock: {'SYNCED' if phase_clock.get('synced') else 'UNAVAILABLE'} "
            f"| Binance offset {phase_clock.get('offset_ms', 'N/A')} ms "
            f"| RTT {phase_clock.get('rtt_ms', 'N/A')} ms "
            f"| reason {phase_clock.get('reason', 'unknown')}"
        ),
        "Order sizes: every approved live policy is 2 USDT; all research-only cells remain 2 USDT quote-only shadows",
        f"Maximum total reserved exposure per market: {gate.risk.max_market_exposure_usdt} USDT",
        "Same-market rule: reviewed S1/S5 DOWN policies may coexist; S7 is exclusive with both; every UP policy is shadow-only",
        "Automatic redemption: claimable live positions checked once every 11 minutes",
        "Live primary slots: S1 ob DOWN30, S5 ob DOWN120 UNCERTAIN, and S7 strict_down DOWN60 UNCERTAIN",
        "Live confirmation-only slots: none",
        "Live signal bands: S1/S5=0.40-0.54; S7=0.55-0.69",
        "Execution ceilings: S1/S5=0.54; S7=0.69 with dynamic 1%-2% slippage",
        "Regime/context gates: S1 CHOP/DOWN_TREND requires BTC drop >=0.007%; S5 UNCERTAIN requires BTC not above open; S7 UNCERTAIN keeps quote 0.60-0.69; promoted S3 CHOP and selected UP CHOP/UNCERTAIN cells use their reviewed bands",
        f"Current-cohort policy-filtered signals: {sum(filtered.values())} | {json.dumps(filtered, sort_keys=True)}",
        "UP live: ob UP60/UP120 0.40-0.54 in CHOP/UNCERTAIN at 8U; strict_up UP30 and all other UP combinations are 2U quote-shadow only",
        "S2/S4/S6, non-approved S1/S5/S7/S3 regimes, and every non-promoted UP cell: 2U live-equivalent quote shadow only",
        f"Adaptive quote shadow: {adaptive_shadow.QUOTE_PROTOCOL_VERSION}; owned by this live process; live candidates reuse the exact pre-submit quote",
        "All shadow groups mirror the live pre-submit path; no shadow order is submitted; retry disabled",
        "Same-market follow-up: only the reviewed S1/S5 combination is allowed; S7 and duplicate policies are blocked when that market is occupied",
        "Execution: MARKET + FOK with dynamic 1%-2% slippage bounded by each price ceiling",
        "Account-level order/loss stops: disabled",
        f"Daily accepted orders: {state.get('daily_orders', 0)} (monitoring only; no limit)",
        f"Daily realized PnL: {state.get('daily_realized_pnl', '0')} USDT",
        f"Consecutive losing orders: {state.get('consecutive_losses', 0)} (monitoring only)",
        f"Intent states: {json.dumps(counts, sort_keys=True)}",
        "",
        *performance_lines("Current configuration cohort", current_stats),
        "",
        *policy_performance_lines(current_batch),
        "",
        *performance_lines("Current Bot lifetime", lifetime_stats),
        "",
        "Market-level results use one live entry per market in the current configuration.",
        "Historical amount/configuration cohorts and adjacent ob60 price tiers remain separate.",
        "",
        "The runner remains locked unless --live and LIVE_ARMED.confirm are both present.",
    ]
    REPORT_FILE.write_text("\n".join(lines) + "\n", encoding="utf-8")


def write_report_safely(
    gate: LiveGate,
    *,
    live_requested: bool | None,
    trigger: str,
) -> bool:
    """Refresh status telemetry without allowing report I/O to stop the runner."""
    try:
        write_report(gate, live_requested=live_requested)
    except Exception as exc:
        try:
            append_event({
                "event": "LIVE_REPORT_WRITE_ERROR",
                "trigger": trigger,
                "detail": f"{type(exc).__name__}: {exc}"[:300],
            })
        except Exception:
            # Both outputs are telemetry only; neither may affect execution.
            pass
        return False
    return True


def handle_reconcile_failure(
    gate: LiveGate,
    *,
    live_requested: bool,
    failure_count: int,
    error: Exception,
) -> None:
    try:
        append_event({"event": "RECONCILE_ERROR", "detail": str(error)[:300]})
    except Exception:
        # Journal telemetry must never prevent the fail-closed path below.
        pass
    if failure_count >= 3:
        try:
            gate.activate_technical_stop("Three consecutive reconciliation failures")
        except Exception:
            # LiveGate creates the switch before journaling. If its journal write
            # failed earlier (or a custom gate did not create it), make one direct
            # fallback attempt. Failure to create the switch still escapes and
            # terminates the runner, which is the safe outcome.
            if not KILL_FILE.exists():
                KILL_FILE.parent.mkdir(parents=True, exist_ok=True)
                KILL_FILE.touch(exist_ok=True)
    # In particular, publish the newly BLOCKED state immediately after the
    # third failure instead of leaving a stale ARMED report on disk.
    write_report_safely(
        gate,
        live_requested=live_requested,
        trigger="reconcile_error",
    )


def stop_on_uncertain_restart(gate: LiveGate) -> list[str]:
    state = gate.load_state()
    uncertain = [
        intent_id for intent_id, intent in state.get("intents", {}).items()
        if intent.get("status") in {"SUBMITTING", "SUBMISSION_UNKNOWN", "REDEEM_SUBMITTING"}
    ]
    load_guard = getattr(gate, "load_presubmit_guard", None)
    clear_guard = getattr(gate, "clear_presubmit_guard", None)
    if callable(load_guard):
        try:
            guard = load_guard()
        except LiveSafetyError:
            uncertain.append("UNREADABLE_PRESUBMIT_GUARD")
            guard = None
        if guard is not None:
            intent_id = str(guard.get("intent_id", ""))
            intent = state.get("intents", {}).get(intent_id, {})
            known_status = str(intent.get("status", ""))
            if known_status in {
                "SUBMITTED", "FILLED", "SETTLED", "SETTLED_WAIT_CLAIM",
                "REDEEM_SUBMITTING", "REDEEM_SUBMITTED", "REDEEM_UNKNOWN",
                "REDEEMED", "CLOSED_LOSS", "ORDER_TERMINAL", "REJECTED",
            }:
                if callable(clear_guard):
                    clear_guard(intent_id)
            else:
                if intent_id and intent_id not in uncertain:
                    gate.update_intent(
                        intent_id, "SUBMISSION_UNKNOWN",
                        reason="Runner restarted with an unresolved pre-submit safety guard",
                        presubmit_guard=guard,
                    )
                    uncertain.append(intent_id)
    if uncertain:
        gate.activate_technical_stop(
            "Runner restarted with unresolved state-changing requests: " + ", ".join(uncertain)
        )
    return uncertain


def release_presubmit_intents_on_restart(gate: LiveGate) -> list[str]:
    """Release quotes that cannot have submitted an order before restart."""
    released = []
    for intent_id, intent in gate.load_state().get("intents", {}).items():
        if intent.get("status") not in {"INTENT", "QUOTING", "QUOTED"}:
            continue
        gate.update_intent(
            intent_id,
            "REJECTED",
            reason="Runner restarted before submission; no order request was sent",
        )
        released.append(intent_id)
    return released


def order_matches_intent(order: dict[str, Any], intent: dict[str, Any]) -> bool:
    if str(order.get("marketId", "")) != str(intent.get("market_id", "")):
        return False
    order_index = order.get("outcomeIndex")
    intent_index = intent.get("outcome_index")
    if order_index is not None and intent_index is not None:
        return str(order_index) == str(intent_index)
    expected = str(intent.get("outcome_name", "")).casefold()
    return expected in {
        str(order.get("outcome", "")).casefold(),
        str(order.get("marketTitle", "")).casefold(),
    }


def find_order(history: list[dict[str, Any]], intent: dict[str, Any]) -> dict[str, Any] | None:
    order_id = str(intent.get("order_id", ""))
    if order_id:
        return next((order for order in history if str(order.get("orderId")) == order_id), None)
    token_created = int(float(intent.get("submitted_at", intent.get("created_at", 0))) * 1000)
    matches = [order for order in history
               if order_matches_intent(order, intent)
               and abs(int(order.get("createTime", 0)) - token_created) <= 30_000]
    return matches[0] if len(matches) == 1 else None


def wait_for_official_order_terminal(client, wallet_address: str, order_id: str,
                                     *, timeout_seconds: float = L3_TERMINAL_CHECK_SECONDS,
                                     poll_seconds: float = L3_TERMINAL_POLL_SECONDS,
                                     ) -> dict[str, Any] | None:
    """Return only an exact, official terminal order record.

    A timeout or history-read error is deliberately treated as unknown, never
    as permission to submit another order.
    """
    deadline = time.monotonic() + max(0.0, timeout_seconds)
    while True:
        try:
            payload = client.order_history(wallet_address)
            history = payload.get("orders", []) if isinstance(payload, dict) else []
        except Exception as exc:
            append_event({
                "event": "L3_RETRY_CHECK_ERROR",
                "order_id": str(order_id),
                "detail": f"{type(exc).__name__}: official order history unavailable",
            })
            return None
        order = next(
            (item for item in history
             if str(item.get("orderId", "")) == str(order_id)),
            None,
        )
        if order is not None:
            status = str(order.get("status", "")).upper()
            if status == "FILLED" or status in TERMINAL_ORDER_STATES:
                return order
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            append_event({
                "event": "L3_RETRY_CHECK_TIMEOUT",
                "order_id": str(order_id),
            })
            return None
        time.sleep(min(max(0.0, poll_seconds), remaining))


def redeem_position(client, gate: LiveGate, wallet: dict[str, Any],
                    intent_id: str, intent: dict[str, Any], position: dict[str, Any],
                    *, live: bool) -> None:
    if not position.get("canClaim"):
        return
    token_id = str(intent.get("token_id", ""))
    if token_id != str(position.get("tokenId", "")):
        raise LiveSafetyError("Settled position token does not match the recorded order")
    gate.require_armed(live)
    gate.update_intent(intent_id, "REDEEM_SUBMITTING", redeem_started_at=time.time())
    try:
        response = client.batch_redeem(wallet_address=wallet["walletAddress"],
                                       wallet_id=wallet["walletId"], token_ids=[token_id])
    except SubmissionUnknown as exc:
        gate.record_redeem_unknown(intent_id, f"redeem: {exc}")
        return
    except LiveSafetyError as exc:
        gate.update_intent(intent_id, "SETTLED_WAIT_CLAIM", redeem_error=str(exc)[:300])
        return
    results = response.get("results", []) if isinstance(response, dict) else []
    result = results[0] if results else {}
    if str(result.get("status", "")).upper() == "FAILED":
        gate.update_intent(
            intent_id, "SETTLED_WAIT_CLAIM",
            redeem_status="FAILED", redeem_error=str(result.get("error", ""))[:300],
        )
        return
    tx_hash = result.get("txHash")
    if not tx_hash:
        gate.record_redeem_unknown(intent_id, "redeem response did not include txHash")
        return
    gate.update_intent(intent_id, "REDEEM_SUBMITTED", tx_hash=tx_hash,
                       redeem_batch_id=response.get("batchId"), redeem_status=result.get("status"))


def allocated_order_pnl(position: dict[str, Any], intent: dict[str, Any],
                        history: list[dict[str, Any]]) -> Decimal:
    """Allocate an aggregated token-position PnL to one filled order."""
    account_stake = sum(
        (as_decimal(order.get("filledUsdtAmount")) for order in history
         if order_matches_intent(order, intent)
         and str(order.get("side", "BUY")).upper() == "BUY"
         and as_decimal(order.get("filledUsdtAmount")) > 0),
        Decimal("0"),
    )
    order_stake = as_decimal(intent.get("filled_usdt"))
    if account_stake <= 0 or order_stake <= 0:
        raise LiveSafetyError("Cannot allocate settled PnL without filled order amounts")
    position_pnl = as_decimal(position.get("realizedPnl", position.get("pnl", "0")))
    if str(position.get("positionStatus", "")).upper() == "PENDING_CLAIM" \
            and position.get("isWinner") is True:
        if position.get("unrealizedPnl") is not None:
            position_pnl = as_decimal(position.get("unrealizedPnl"))
        else:
            position_pnl = as_decimal(position.get("value")) - as_decimal(position.get("totalCost"))
    return position_pnl * order_stake / account_stake


def filled_sell_settlement(history: list[dict[str, Any]],
                           intent: dict[str, Any]) -> dict[str, Any] | None:
    """Return an official full-position SELL settlement for an intent.

    Some BTC 5m markets settle by creating a filled SELL order instead of a
    settled or claimable position. Only accept this fallback when the matching
    outcome's complete filled share balance was sold and Binance supplied PnL.
    """
    matching = [order for order in history if order_matches_intent(order, intent)]
    buys = [
        order for order in matching
        if str(order.get("side", "")).upper() == "BUY"
        and str(order.get("status", "")).upper() == "FILLED"
    ]
    sells = [
        order for order in matching
        if str(order.get("side", "")).upper() == "SELL"
        and str(order.get("status", "")).upper() == "FILLED"
        and order.get("realizedPnl") is not None
    ]
    order_id = str(intent.get("order_id", ""))
    if not order_id or not any(str(order.get("orderId", "")) == order_id for order in buys):
        return None
    bought_shares = sum(
        (as_decimal(order.get("filledShareQty")) for order in buys), Decimal("0")
    )
    sold_shares = sum(
        (as_decimal(order.get("filledShareQty")) for order in sells), Decimal("0")
    )
    if bought_shares <= 0 or sold_shares + Decimal("0.00000001") < bought_shares:
        return None
    account_stake = sum(
        (as_decimal(order.get("filledUsdtAmount")) for order in buys), Decimal("0")
    )
    order_stake = as_decimal(intent.get("filled_usdt"))
    if account_stake <= 0 or order_stake <= 0:
        raise LiveSafetyError("Cannot allocate SELL settlement without filled BUY amounts")
    total_pnl = sum(
        (as_decimal(order.get("realizedPnl")) for order in sells), Decimal("0")
    )
    latest = max(sells, key=lambda order: int(order.get("terminalTime", 0)
                                              or order.get("createTime", 0)))
    return {
        "pnl": total_pnl * order_stake / account_stake,
        "settlement_order_id": str(latest.get("orderId", "")),
        "official_outcome": latest.get("outcome"),
        "settlement_price": str(latest.get("price", "")),
    }


def resolved_pnl_settlement(client, wallet_address: str,
                            intent: dict[str, Any], *, wait_for_final: bool = True
                            ) -> dict[str, Any] | None:
    """Read final Binance PnL when position and SELL histories omit a token."""
    phase = int(intent.get("phase", 0) or 0)
    fallback_age = max(60, 330 - phase)
    if wait_for_final and time.time() - float(intent.get("created_at", 0) or 0) < fallback_age:
        return None
    token_id = str(intent.get("token_id", ""))
    if not token_id:
        return None
    payload = client.pnl(wallet_address, token_id)
    record = payload.get("pnl") if isinstance(payload, dict) else None
    if not isinstance(record, dict) or record.get("isResolved") is not True:
        return None
    if str(record.get("tokenId", "")) != token_id:
        raise LiveSafetyError("Resolved PnL token does not match the recorded order")
    if str(record.get("marketId", "")) != str(intent.get("market_id", "")):
        raise LiveSafetyError("Resolved PnL market does not match the recorded order")
    account_stake = as_decimal(record.get("buyAmtUsd"))
    order_stake = as_decimal(intent.get("filled_usdt"))
    if account_stake <= 0 or order_stake <= 0:
        raise LiveSafetyError("Cannot allocate resolved PnL without filled BUY amounts")
    pnl_value = record.get("totalPnl")
    if pnl_value in {None, ""}:
        pnl_value = record.get("realizedPnl")
    if pnl_value in {None, ""}:
        raise LiveSafetyError("Resolved Binance PnL has no total or realized value")
    buy_count = int(record.get("buyCount", 0) or 0)
    fraction = Decimal("1") if buy_count == 1 else order_stake / account_stake
    return {
        "pnl": as_decimal(pnl_value) * fraction,
        "fee": as_decimal(record.get("totalFeeUsd")) * fraction,
        "official_is_winner": record.get("isWinner") is True,
        "redeem_count": int(record.get("redeemCount", 0) or 0),
        "current_shares": as_decimal(record.get("currentShares")),
    }


def update_token_intents(gate: LiveGate, token_id: str, statuses: set[str],
                         new_status: str, **fields: Any) -> None:
    state = gate.load_state()
    for intent_id, intent in state.get("intents", {}).items():
        if str(intent.get("token_id", "")) == token_id and intent.get("status") in statuses:
            gate.update_intent(intent_id, new_status, **fields)


def reconcile(client, gate: LiveGate, wallet: dict[str, Any], *,
              allow_redeem: bool = False, live: bool = False) -> None:
    claimable_positions: list[dict[str, Any]] = []
    if allow_redeem:
        claimable_positions = client.positions(
            wallet["walletAddress"], tab="PENDING_CLAIM"
        ).get("positions", [])

    state = gate.load_state()
    intents = state.get("intents", {})

    # Redemption is token-wide. If one intent already confirmed the claim, all
    # settled claim states for that token must be terminal before another call.
    redeemed_tokens = {
        str(intent.get("token_id", ""))
        for intent in intents.values()
        if intent.get("status") == "REDEEMED" and intent.get("token_id")
    }
    for token_id in redeemed_tokens:
        update_token_intents(
            gate,
            token_id,
            {"SETTLED", "SETTLED_WAIT_CLAIM", "REDEEM_SUBMITTING",
             "REDEEM_SUBMITTED", "REDEEM_UNKNOWN"},
            "REDEEMED",
            redeem_status="CONFIRMED_BY_TOKEN_PEER",
        )
    if redeemed_tokens:
        state = gate.load_state()
        intents = state.get("intents", {})

    active = {key: value for key, value in intents.items()
              if value.get("status") in {"SUBMITTING", "SUBMITTED", "SUBMISSION_UNKNOWN", "FILLED",
                                         "SETTLED", "SETTLED_WAIT_CLAIM",
                                         "REDEEM_SUBMITTING", "REDEEM_SUBMITTED", "REDEEM_UNKNOWN"}}
    if not active:
        write_report_safely(
            gate, live_requested=live, trigger="reconcile_no_active_intents",
        )
        return

    if any(value.get("status") in {"SUBMITTING", "SUBMITTED", "SUBMISSION_UNKNOWN"}
           for value in active.values()):
        history = client.order_history(wallet["walletAddress"]).get("orders", [])
        for intent_id, intent in list(active.items()):
            if intent.get("status") not in {"SUBMITTING", "SUBMITTED", "SUBMISSION_UNKNOWN"}:
                continue
            order = find_order(history, intent)
            if not order:
                continue
            status = str(order.get("status", ""))
            if status == "FILLED":
                fill_price = as_decimal(order.get("price"), "-1")
                gate.update_intent(intent_id, "FILLED", order_id=str(order.get("orderId")),
                                   filled_usdt=str(order.get("filledUsdtAmount", "0")),
                                   filled_shares=str(order.get("filledShareQty", "0")),
                                   fill_price=str(order.get("price", "0")))
                try:
                    validate_fill_price(
                        execution_ceiling=intent_execution_ceiling(intent, gate.risk),
                        fill_price=fill_price,
                    )
                except LiveSafetyError as exc:
                    detail = str(exc)
                    gate.update_intent(intent_id, "FILLED", execution_safety_error=detail)
                    gate.activate_technical_stop(detail)
            elif status in TERMINAL_ORDER_STATES:
                filled_usdt = as_decimal(order.get("filledUsdtAmount"))
                filled_shares = as_decimal(order.get("filledShareQty"))
                if filled_usdt > 0 or filled_shares > 0:
                    detail = (
                        f"Official {status} order reports a nonzero fill; "
                        "terminal exposure release is blocked"
                    )
                    gate.update_intent(
                        intent_id, "FILLED", order_id=str(order.get("orderId")),
                        order_status=f"{status}_WITH_NONZERO_FILL",
                        order_error=str(order.get("errorMessage", ""))[:300],
                        filled_usdt=str(order.get("filledUsdtAmount", "0")),
                        filled_shares=str(order.get("filledShareQty", "0")),
                        fill_price=str(order.get("price", "0")),
                        execution_safety_error=detail,
                    )
                    gate.activate_technical_stop(detail)
                else:
                    gate.update_intent(
                        intent_id, "ORDER_TERMINAL",
                        order_id=str(order.get("orderId")),
                        order_status=status,
                        order_error=str(order.get("errorMessage", ""))[:300],
                        filled_usdt="0", filled_shares="0",
                    )

    state = gate.load_state()
    settle_statuses = {"FILLED", "SETTLED"}
    if allow_redeem:
        settle_statuses.add("SETTLED_WAIT_CLAIM")
    settle_targets = {key: value for key, value in state.get("intents", {}).items()
                      if value.get("status") in settle_statuses}
    if settle_targets:
        positions = client.settled_positions(wallet["walletAddress"]).get("positions", [])
        settled_by_token = {
            str(position.get("tokenId", "")): position
            for position in positions
            if position.get("tokenId")
        }
        claimable_by_token = {
            str(position.get("tokenId", "")): position
            for position in claimable_positions
            if position.get("tokenId") and position.get("canClaim") is True
        }
        history = client.order_history(wallet["walletAddress"]).get("orders", [])
        token_ids = {str(intent.get("token_id", "")) for intent in settle_targets.values()}
        for token_id in token_ids:
            token_intents = {key: value for key, value in settle_targets.items()
                             if str(value.get("token_id", "")) == token_id}
            position = settled_by_token.get(token_id) or claimable_by_token.get(token_id)
            if not position:
                for intent_id, intent in token_intents.items():
                    sell_settlement = filled_sell_settlement(history, intent)
                    pnl_settlement = None
                    if not sell_settlement:
                        pnl_settlement = resolved_pnl_settlement(
                            client, wallet["walletAddress"], intent
                        )
                    if not sell_settlement and not pnl_settlement:
                        continue
                    settlement = sell_settlement or pnl_settlement
                    pnl = settlement["pnl"]
                    economic_won = pnl > 0
                    economic_result = "WIN" if economic_won else ("LOSS" if pnl < 0 else "FLAT")
                    if sell_settlement:
                        gate.record_settlement(
                            intent_id, pnl, economic_won,
                            official_outcome=sell_settlement["official_outcome"],
                            official_is_winner=economic_won,
                            economic_result=economic_result,
                            position_status="CLOSED_BY_FILLED_SELL",
                            redeem_status="NOT_REQUIRED",
                            settlement_source="official_order_history",
                            settlement_order_id=sell_settlement["settlement_order_id"],
                            settlement_price=sell_settlement["settlement_price"],
                            pnl_allocation="filled_usdt_share",
                        )
                        gate.update_intent(
                            intent_id,
                            "REDEEMED" if economic_won else "CLOSED_LOSS",
                            redeem_status="NOT_REQUIRED",
                        )
                        continue
                    official_winner = pnl_settlement["official_is_winner"]
                    already_redeemed = (
                        pnl_settlement["redeem_count"] > 0
                        and pnl_settlement["current_shares"] <= 0
                    )
                    gate.record_settlement(
                        intent_id, pnl, economic_won,
                        official_is_winner=official_winner,
                        economic_result=economic_result,
                        position_status="RESOLVED_PNL",
                        redeem_status="CONFIRMED_BY_PNL" if already_redeemed else "",
                        settlement_source="official_pnl",
                        official_fee_usdt=str(pnl_settlement["fee"]),
                        pnl_allocation="filled_usdt_share",
                    )
                    if not official_winner:
                        gate.update_intent(intent_id, "CLOSED_LOSS")
                    elif already_redeemed:
                        gate.update_intent(
                            intent_id, "REDEEMED", redeem_status="CONFIRMED_BY_PNL"
                        )
                    else:
                        gate.update_intent(intent_id, "SETTLED_WAIT_CLAIM")
                continue
            # Binance also marks split-payout/tie positions as claimable winners.
            # Keep claim eligibility separate from the trade's economic result.
            claim_winner = position.get("isWinner") is True
            redeem_status = str(position.get("redeemStatus", "")).upper()
            position_status = str(position.get("positionStatus", "")).upper()
            already_claimed = redeem_status in {"CONFIRMED", "CLAIMED", "SUCCESS"} \
                or position_status == "CLAIMED"
            for intent_id, intent in token_intents.items():
                if intent.get("status") in {"FILLED", "SETTLED"}:
                    pnl_settlement = resolved_pnl_settlement(
                        client, wallet["walletAddress"], intent, wait_for_final=False
                    )
                    pnl = (
                        pnl_settlement["pnl"] if pnl_settlement
                        else allocated_order_pnl(position, intent, history)
                    )
                    economic_won = pnl > 0
                    economic_result = "WIN" if economic_won else ("LOSS" if pnl < 0 else "FLAT")
                    settlement_fields = {
                        "position_id": position.get("positionId"),
                        "official_outcome": position.get("finalOutcome"),
                        "official_is_winner": claim_winner,
                        "economic_result": economic_result,
                        "position_status": position_status,
                        "redeem_status": redeem_status,
                        "pnl_allocation": "filled_usdt_share",
                    }
                    if pnl_settlement:
                        settlement_fields.update(
                            settlement_source="official_pnl",
                            official_fee_usdt=str(pnl_settlement["fee"]),
                        )
                    gate.record_settlement(
                        intent_id, pnl, economic_won, **settlement_fields
                    )
                if not claim_winner:
                    gate.update_intent(intent_id, "CLOSED_LOSS")
                else:
                    gate.update_intent(intent_id, "SETTLED_WAIT_CLAIM")
            if not claim_winner:
                continue
            if already_claimed:
                update_token_intents(
                    gate, token_id,
                    {"SETTLED", "SETTLED_WAIT_CLAIM", "REDEEM_SUBMITTING",
                     "REDEEM_SUBMITTED", "REDEEM_UNKNOWN"},
                    "REDEEMED", redeem_status=redeem_status or position_status,
                )

    if allow_redeem:
        state = gate.load_state()
        for intent_id, intent in state.get("intents", {}).items():
            if intent.get("status") != "REDEEM_SUBMITTED" or not intent.get("tx_hash"):
                continue
            result = client.redeem_status(wallet["walletAddress"], intent["tx_hash"])
            status = str(result.get("status", ""))
            if status == "CONFIRMED":
                update_token_intents(gate, str(intent.get("token_id", "")),
                                     {"SETTLED", "SETTLED_WAIT_CLAIM", "REDEEM_SUBMITTED"},
                                     "REDEEMED", redeem_status=status)
            elif status == "FAILED":
                update_token_intents(gate, str(intent.get("token_id", "")),
                                     {"SETTLED", "SETTLED_WAIT_CLAIM", "REDEEM_SUBMITTED"},
                                     "SETTLED_WAIT_CLAIM", redeem_status=status,
                                     failed_tx_hash=intent["tx_hash"])

        state = gate.load_state()
        intents = state.get("intents", {})
        redeem_in_flight = any(
            intent.get("status") in {"REDEEM_SUBMITTING", "REDEEM_SUBMITTED", "REDEEM_UNKNOWN"}
            for intent in intents.values()
        )
        waiting_tokens: dict[str, float] = {}
        for intent in intents.values():
            if intent.get("status") not in {"SETTLED", "SETTLED_WAIT_CLAIM"}:
                continue
            token_id = str(intent.get("token_id", ""))
            if not token_id:
                continue
            created_at = float(intent.get("created_at", 0))
            waiting_tokens[token_id] = min(waiting_tokens.get(token_id, created_at), created_at)

        for token_id in sorted(waiting_tokens, key=waiting_tokens.get):
            if redeem_in_flight:
                break
            position = next(
                (item for item in claimable_positions
                 if str(item.get("tokenId", "")) == token_id and item.get("canClaim") is True),
                None,
            )
            if not position:
                continue
            refreshed = gate.load_state().get("intents", {})
            token_state = {key: value for key, value in refreshed.items()
                           if str(value.get("token_id", "")) == token_id}
            if any(value.get("status") in {"REDEEMED", "REDEEM_SUBMITTING",
                                            "REDEEM_SUBMITTED", "REDEEM_UNKNOWN"}
                   for value in token_state.values()):
                continue
            redeemable = {key: value for key, value in token_state.items()
                          if value.get("status") in {"SETTLED", "SETTLED_WAIT_CLAIM"}}
            if not redeemable:
                continue
            owner_id, owner = min(redeemable.items(), key=lambda item: item[1].get("created_at", 0))
            redeem_position(client, gate, wallet, owner_id, owner, position, live=live)
            break
    write_report_safely(gate, live_requested=live, trigger="reconcile_complete")


def submit_signal(client, gate: LiveGate, wallet: dict[str, Any], signal: dict[str, Any],
                  live: bool, account_type: str = "SPOT", *,
                  _retry_index: int = 0,
                  _shadow_candidate: dict[str, Any] | None = None,
                  _runner_detected_at: float | None = None,
                  _market_directory: LiveMarketDirectory | None = None) -> None:
    if _retry_index not in range(L3_MAX_RETRIES + 1):
        raise LiveSafetyError("Order retries are disabled in the current configuration")
    now = time.time()
    runner_detected_at = now if _runner_detected_at is None else _runner_detected_at
    source_timestamp: float | None = None
    try:
        source_timestamp = utc_timestamp(signal["ts"])
        source_to_detect_ms = round(
            max(0.0, runner_detected_at - source_timestamp) * 1000, 3
        )
    except (KeyError, TypeError, ValueError):
        source_to_detect_ms = None
    if not is_live_candidate_shape(signal, now):
        return
    policy_error = signal_policy_error(signal, gate.risk)
    if policy_error is not None:
        append_event({
            "event": "SIGNAL_FILTERED",
            "config_version": LIVE_CONFIG_VERSION,
            "market_title": str(signal.get("title", "")),
            "rule": str(signal.get("rule", "")),
            "direction": str(signal.get("dir", "")),
            "phase": int(signal.get("phase", 0)),
            "signal_price": signal.get("mp"),
            "signal_btc_move_pct": signal.get("btc_move_pct"),
            "regime": str(signal.get("regime", "")),
            "taker": signal.get("tk"),
            "source_to_runner_detect_ms": source_to_detect_ms,
            "reason": policy_error[:300],
        })
        return
    gate.require_armed(live)
    rule = str(signal["rule"])
    direction = str(signal["dir"])
    phase = int(signal["phase"])
    try:
        signal_move = float(signal.get("btc_move_pct"))
    except (TypeError, ValueError):
        signal_move = None
    direction_alignment = "UNKNOWN"
    if signal_move is not None:
        direction_alignment = (
            "ALIGNED"
            if (direction == "UP" and signal_move >= 0)
            or (direction == "DOWN" and signal_move <= 0)
            else "CONFLICT"
        )
    policy = gate.risk.validate_signal_context(
        rule=rule, direction=direction, phase=phase,
        signal_price=signal.get("mp"), regime=signal.get("regime"),
        taker=signal.get("tk"), btc_move_pct=signal.get("btc_move_pct"),
        regime_chg_5m=signal.get("regime_chg_5m"),
        orderbook_strength=signal.get("ob"),
    )
    market_lookup_started_perf = time.perf_counter()
    market, outcome = current_market_for_signal(client, signal, _market_directory)
    market_lookup_latency_ms = round(
        (time.perf_counter() - market_lookup_started_perf) * 1000, 3
    )
    market_directory_cache_hit = bool(
        _market_directory is not None and _market_directory.last_lookup_cache_hit
    )
    display_price = as_decimal(outcome.get("price"), "-1")
    gate.risk.validate_candidate(policy=policy, effective_price=display_price,
                                 feed_age=now - utc_timestamp(signal["ts"]))
    base_intent_id = f"{market['marketId']}:{rule}:{phase}"
    intent_id = (
        base_intent_id if _retry_index == 0
        else f"{base_intent_id}:retry{_retry_index}"
    )
    reserved_state = gate.reserve_intent(
        intent_id, market_id=str(market["marketId"]),
        rule=rule, direction=direction, phase=phase,
        signal_price=signal.get("mp"), signal_regime=signal.get("regime"),
        signal_taker=signal.get("tk"), signal_btc_move_pct=signal.get("btc_move_pct"),
    )
    reserved_intent = reserved_state["intents"][intent_id]
    if reserved_intent.get("policy_id") != policy.policy_id:
        raise LiveSafetyError("Reserved live policy differs from the approved signal tier")
    amount_usdt = as_decimal(reserved_intent.get("amount_usdt"), "0")
    if amount_usdt <= 0:
        raise LiveSafetyError("Reserved live amount is missing or invalid")
    gate.update_intent(intent_id, "QUOTING", market_id=str(market["marketId"]),
                       market_title=market["title"], token_id=str(outcome["tokenId"]),
                       outcome_name=outcome["name"], outcome_index=outcome.get("index"),
                       rule=rule, direction=direction, phase=phase,
                       config_version=LIVE_CONFIG_VERSION,
                       signal_time=signal["ts"], signal_price=str(signal.get("mp")),
                       signal_regime=str(signal.get("regime", "")),
                       signal_taker=str(signal.get("tk", "")),
                       signal_btc_move_pct=(
                           "" if signal_move is None else str(signal_move)
                       ),
                       signal_direction_alignment=direction_alignment,
                       runner_detected_at=runner_detected_at,
                       source_to_runner_detect_ms=source_to_detect_ms,
                       displayed_price=str(display_price),
                       market_lookup_latency_ms=market_lookup_latency_ms,
                       market_directory_cache_hit=market_directory_cache_hit,
                       amount_usdt=str(amount_usdt), policy_id=policy.policy_id,
                       retry_index=_retry_index,
                       retry_of_intent_id=(base_intent_id if _retry_index else ""),
                       approved_signal_min=str(policy.signal_min),
                       approved_signal_max=str(policy.signal_max),
                       approved_execution_min=str(policy.execution_min),
                       approved_execution_max=str(policy.execution_max),
                       approved_quote_min=str(policy.approved_quote_min),
                       approved_quote_max=str(policy.approved_quote_max),
                       approved_primary_stake_usdt=str(policy.stake_usdt),
                       http_transport_version=PREDICTION_HTTP_TRANSPORT_VERSION,
                       execution_path_version=LIVE_EXECUTION_PATH_VERSION)
    quote: dict[str, Any] | None = None
    quote_request_started_perf: float | None = None
    quote_response_perf: float | None = None
    quote_api_latency_ms: float | None = None
    order_api_latency_ms: float | None = None
    try:
        quote_request_started_perf = time.perf_counter()
        quote = client.quote(wallet_address=wallet["walletAddress"], token_id=str(outcome["tokenId"]),
                             amount_usdt=amount_usdt,
                             slippage_bps=MAX_EXECUTION_SLIPPAGE_BPS)
        quote_response_perf = time.perf_counter()
        quote_api_latency_ms = round(
            (quote_response_perf - quote_request_started_perf) * 1000, 3
        )
        price = validate_quote(quote, token_id=str(outcome["tokenId"]), risk=gate.risk,
                               amount_usdt=amount_usdt,
                               policy=policy,
                               feed_age=time.time() - utc_timestamp(signal["ts"]))
        slippage_bps = execution_slippage_bps(
            execution_ceiling=policy.execution_max, quote_price=price
        )
        gate.require_armed(live)
        quote_fields = {
            "quote_id": quote["quoteId"],
            "quote_price": str(price),
            "quote_expire_at": quote["expireAt"],
            "fee_amount_wei": str(quote.get("feeAmount", "0")),
            "execution_slippage_bps": slippage_bps,
            "quote_api_latency_ms": quote_api_latency_ms,
            "http_transport_version": PREDICTION_HTTP_TRANSPORT_VERSION,
            "execution_path_version": LIVE_EXECUTION_PATH_VERSION,
        }
        # Keep the append-only QUOTED audit event.  The compact SUBMITTING guard
        # below persists the critical fields atomically before the
        # state-changing request, without rewriting the large historical state.
        gate.record_quote_event(intent_id, **quote_fields)
        submitted_at = time.time()
        quote_remaining_ms_before_state = max(
            0, int(quote["expireAt"]) - int(submitted_at * 1000)
        )
        if quote_remaining_ms_before_state <= 750:
            raise LiveSafetyError("Quote expires too soon before pre-submit guard")
        presubmit_state_started_perf = time.perf_counter()
        gate.record_presubmit_guard(
            intent_id, submitted_at=submitted_at,
            quote_remaining_ms_before_state=quote_remaining_ms_before_state,
            market_id=str(market["marketId"]), token_id=str(outcome["tokenId"]),
            amount_usdt=str(amount_usdt), config_version=LIVE_CONFIG_VERSION,
            **quote_fields,
        )
        order_request_started_perf = time.perf_counter()
        order_request_started_at = time.time()
        source_to_order_request_ms = (
            round(max(0.0, order_request_started_at - source_timestamp) * 1000, 3)
            if source_timestamp is not None else None
        )
        presubmit_state_latency_ms = round(
            (order_request_started_perf - presubmit_state_started_perf) * 1000, 3
        )
        quote_to_order_request_ms = round(
            (order_request_started_perf - quote_response_perf) * 1000, 3
        )
        quote_remaining_ms_at_submit = max(
            0, int(quote["expireAt"]) - int(order_request_started_at * 1000)
        )
        if quote_remaining_ms_at_submit <= 750:
            gate.clear_presubmit_guard(intent_id)
            raise LiveSafetyError("Quote expires too soon after pre-submit state persistence")
        try:
            response = client.place_market_order(
                wallet_address=wallet["walletAddress"],
                wallet_id=wallet["walletId"],
                quote_id=quote["quoteId"], slippage_bps=slippage_bps,
                account_type=account_type,
            )
        except Exception as order_exc:
            order_api_latency_ms = round(
                (time.perf_counter() - order_request_started_perf) * 1000, 3
            )
            if isinstance(order_exc, LiveSafetyError) and not isinstance(
                order_exc, SubmissionUnknown
            ):
                gate.clear_presubmit_guard(intent_id)
            capture_live_quote_for_shadow(
                client, str(wallet["walletAddress"]), _shadow_candidate,
                market, outcome, quote,
            )
            raise
        order_response_perf = time.perf_counter()
        order_api_latency_ms = round(
            (order_response_perf - order_request_started_perf) * 1000, 3
        )
        quote_to_order_id_ms = round(
            (order_response_perf - quote_response_perf) * 1000, 3
        )
        order_id = response.get("orderId") if isinstance(response, dict) else None
        if not order_id:
            gate.update_intent(
                intent_id, "SUBMITTING",
                order_api_latency_ms=order_api_latency_ms,
                quote_to_order_id_ms=quote_to_order_id_ms,
                http_transport_version=PREDICTION_HTTP_TRANSPORT_VERSION,
                execution_path_version=LIVE_EXECUTION_PATH_VERSION,
            )
            capture_live_quote_for_shadow(
                client, str(wallet["walletAddress"]), _shadow_candidate,
                market, outcome, quote,
            )
            gate.record_submission_unknown(intent_id, "order response did not include orderId")
            return
        gate.record_order_accepted(intent_id, str(order_id), submitted_at=submitted_at,
                                   market_id=str(market["marketId"]), token_id=str(outcome["tokenId"]),
                                   quote_price=str(price), amount_usdt=str(amount_usdt),
                                   config_version=LIVE_CONFIG_VERSION,
                                   market_lookup_latency_ms=market_lookup_latency_ms,
                                   market_directory_cache_hit=market_directory_cache_hit,
                                   source_to_order_request_ms=source_to_order_request_ms,
                                   execution_slippage_bps=slippage_bps,
                                   quote_api_latency_ms=quote_api_latency_ms,
                                   quote_to_order_request_ms=quote_to_order_request_ms,
                                   presubmit_state_latency_ms=presubmit_state_latency_ms,
                                   order_api_latency_ms=order_api_latency_ms,
                                   quote_to_order_id_ms=quote_to_order_id_ms,
                                   quote_remaining_ms_at_submit=quote_remaining_ms_at_submit,
                                   http_transport_version=PREDICTION_HTTP_TRANSPORT_VERSION,
                                   execution_path_version=LIVE_EXECUTION_PATH_VERSION,
                                   retry_index=_retry_index,
                                   retry_of_intent_id=(base_intent_id if _retry_index else ""))
        try:
            gate.clear_presubmit_guard(intent_id)
        except Exception as exc:
            gate.activate_technical_stop(
                f"Accepted order has an uncleared pre-submit guard: {intent_id}: {exc}"
            )
            return
        capture_live_quote_for_shadow(
            client, str(wallet["walletAddress"]), _shadow_candidate,
            market, outcome, quote,
        )
        if (L3_RETRY_POLICY_ID is not None
                and policy.policy_id == L3_RETRY_POLICY_ID and _retry_index == 0):
            official = wait_for_official_order_terminal(
                client, wallet["walletAddress"], str(order_id)
            )
            if official is None:
                return
            official_status = str(official.get("status", "")).upper()
            filled_usdt = as_decimal(official.get("filledUsdtAmount"))
            filled_shares = as_decimal(official.get("filledShareQty"))
            if official_status == "FILLED":
                fill_price = as_decimal(official.get("price"), "-1")
                gate.update_intent(
                    intent_id, "FILLED", order_id=str(order_id),
                    order_status=official_status,
                    filled_usdt=str(official.get("filledUsdtAmount", "0")),
                    filled_shares=str(official.get("filledShareQty", "0")),
                    fill_price=str(official.get("price", "0")),
                )
                try:
                    if filled_usdt <= 0 or filled_shares <= 0:
                        raise LiveSafetyError(
                            "Official FILLED L3 order has no positive filled amount"
                        )
                    validate_fill_price(
                        execution_ceiling=policy.execution_max,
                        fill_price=fill_price,
                    )
                except LiveSafetyError as exc:
                    detail = str(exc)
                    gate.update_intent(intent_id, "FILLED", execution_safety_error=detail)
                    gate.activate_technical_stop(detail)
                return
            if (official_status in TERMINAL_ORDER_STATES
                    and (filled_usdt > 0 or filled_shares > 0)):
                detail = (
                    f"Official {official_status} L3 order reports a nonzero fill; "
                    "retry is blocked"
                )
                gate.update_intent(
                    intent_id, "FILLED", order_id=str(order_id),
                    order_status=f"{official_status}_WITH_NONZERO_FILL",
                    filled_usdt=str(official.get("filledUsdtAmount", "0")),
                    filled_shares=str(official.get("filledShareQty", "0")),
                    fill_price=str(official.get("price", "0")),
                    execution_safety_error=detail,
                )
                gate.activate_technical_stop(detail)
                return
            if official_status == "FAILED" and filled_usdt == 0 and filled_shares == 0:
                retry_intent_id = f"{base_intent_id}:retry1"
                gate.update_intent(
                    intent_id, "ORDER_TERMINAL", order_id=str(order_id),
                    order_status=official_status,
                    order_error=str(official.get("errorMessage", ""))[:300],
                    filled_usdt="0", filled_shares="0",
                )
                append_event({
                    "event": "L3_RETRY_CONFIRMED",
                    "config_version": LIVE_CONFIG_VERSION,
                    "intent_id": intent_id,
                    "retry_intent_id": retry_intent_id,
                    "order_id": str(order_id),
                    "reason": "official FAILED with zero fill",
                })
                try:
                    submit_signal(
                        client, gate, wallet, signal, live, account_type,
                        _retry_index=1,
                        _market_directory=_market_directory,
                    )
                except LiveSafetyError as exc:
                    append_event({
                        "event": "L3_RETRY_BLOCKED",
                        "config_version": LIVE_CONFIG_VERSION,
                        "intent_id": intent_id,
                        "retry_intent_id": retry_intent_id,
                        "reason": str(exc)[:300],
                    })
                return
            gate.update_intent(
                intent_id, "ORDER_TERMINAL", order_id=str(order_id),
                order_status=official_status,
                order_error=str(official.get("errorMessage", ""))[:300],
                filled_usdt=str(official.get("filledUsdtAmount", "0")),
                filled_shares=str(official.get("filledShareQty", "0")),
            )
    except SubmissionUnknown as exc:
        gate.record_submission_unknown(intent_id, f"order: {exc}")
    except LiveSafetyError as exc:
        if quote is None:
            capture_live_quote_failure_for_shadow(_shadow_candidate, str(exc))
        else:
            capture_live_quote_for_shadow(
                client, str(wallet["walletAddress"]), _shadow_candidate,
                market, outcome, quote,
            )
        rejected_quote_price = None if quote is None else quote.get("averagePrice")
        gate.update_intent(intent_id, "REJECTED", reason=str(exc)[:300],
                           rejected_quote_price=rejected_quote_price,
                           quote_api_latency_ms=quote_api_latency_ms,
                           order_api_latency_ms=order_api_latency_ms,
                           http_transport_version=PREDICTION_HTTP_TRANSPORT_VERSION,
                           execution_path_version=LIVE_EXECUTION_PATH_VERSION)


def run(live: bool) -> None:
    lock_handle = acquire_instance_lock()
    client, env = build_client()
    gate = LiveGate()
    stop_on_uncertain_restart(gate)
    gate.cleanup_safe_stale_state_temp()
    release_presubmit_intents_on_restart(gate)
    wallets = client.wallets().get("wallets", [])
    wallet = select_wallet(wallets, env)
    account_type = env.get("BINANCE_ACCOUNT_TYPE", "SPOT").strip().upper()
    if account_type not in {"SPOT", "FUNDING"}:
        raise LiveSafetyError("BINANCE_ACCOUNT_TYPE must be SPOT or FUNDING")
    validate_payment_options(
        client.payment_options(wallet["walletAddress"]), account_type,
        gate.risk.maximum_order_amount_usdt
    )
    market_directory = LiveMarketDirectory()
    prefetched_market_window: int | None = None
    market_prefetch_last_attempt = 0.0
    if reconcile_is_outside_execution_window():
        market_prefetch_last_attempt = time.time()
        try:
            market_directory.refresh(client)
            prefetched_market_window = int(time.time() // 300)
        except LiveSafetyError as exc:
            append_event({
                "event": "MARKET_DIRECTORY_PREFETCH_ERROR",
                "config_version": LIVE_CONFIG_VERSION,
                "detail": str(exc)[:300],
            })
    offset = SOURCE_LOG.stat().st_size if SOURCE_LOG.exists() else 0
    # Build the historical selector context before declaring the runner ready.
    # Doing this once at startup avoids a long CPU/GIL-heavy scan competing
    # with live signal detection inside the background worker.
    shadow_tracker = adaptive_shadow.AdaptiveRegimeTracker()
    adaptive_shadow.warm_tracker(SOURCE_LOG, shadow_tracker)
    shadow_state = adaptive_shadow.load_json(adaptive_shadow.OUTPUT_STATE)
    shadow_seen = {
        str(item) for item in [
            *shadow_state.get("seen_market_directions", []),
            *shadow_state.get("seen_keys", []),
        ] if item
    }
    shadow_worker = ShadowQuoteWorker(
        gate=gate,
        wallet_address=str(wallet["walletAddress"]),
        source_offset=offset,
        tracker=shadow_tracker,
        seen=shadow_seen,
    )
    shadow_worker.start()
    reconcile_worker = ReconcileWorker(gate=gate, wallet=wallet, live=live)
    reconcile_worker.start()
    shadow_restart_not_before = 0.0
    reconcile_restart_not_before = 0.0
    append_event({"event": "RUNNER_START", "live_requested": live,
                  "config_version": LIVE_CONFIG_VERSION, "source_offset": offset,
                  "source_wake_fallback_ms": int(SOURCE_WAKE_FALLBACK_SECONDS * 1000),
                  "source_watch_scan_ms": int(SOURCE_WATCH_SCAN_SECONDS * 1000),
                  "shadow_mode": "BACKGROUND_LIVE_PRIORITY_SHADOW",
                  "reconcile_mode": "BACKGROUND_LIVE_PRIORITY_RECONCILE",
                  "reconcile_critical_window_seconds": RECONCILE_CRITICAL_WINDOW_SECONDS,
                  "market_directory_prefetched": market_directory.payload is not None,
                  "execution_path_version": LIVE_EXECUTION_PATH_VERSION})
    print(f"[LIVE RUNNER] started | live_requested={live} | existing signals ignored")
    source_wakeup = SourceLogWakeup(SOURCE_LOG)
    try:
        while True:
            worker_now = time.monotonic()
            if (
                not shadow_worker.thread.is_alive()
                and worker_now >= shadow_restart_not_before
            ):
                append_event({
                    "event": "ADAPTIVE_SHADOW_WORKER_RESTARTING",
                    "config_version": LIVE_CONFIG_VERSION,
                })
                shadow_worker = ShadowQuoteWorker(
                    gate=gate,
                    wallet_address=str(wallet["walletAddress"]),
                    source_offset=offset,
                    tracker=shadow_worker.tracker,
                    seen=shadow_worker.seen,
                )
                shadow_worker.start()
                shadow_restart_not_before = (
                    worker_now + WORKER_RESTART_BACKOFF_SECONDS
                )
            if (
                not reconcile_worker.thread.is_alive()
                and worker_now >= reconcile_restart_not_before
            ):
                append_event({
                    "event": "RECONCILE_WORKER_RESTARTING",
                    "config_version": LIVE_CONFIG_VERSION,
                })
                reconcile_worker = ReconcileWorker(
                    gate=gate, wallet=wallet, live=live,
                )
                reconcile_worker.start()
                reconcile_restart_not_before = (
                    worker_now + WORKER_RESTART_BACKOFF_SECONDS
                )
            if SOURCE_LOG.exists():
                size = SOURCE_LOG.stat().st_size
                if size < offset:
                    offset = size
                    shadow_worker.enqueue([], offset, reset_tracker=True)
                if size > offset:
                    # Timestamp detection before file parsing or any shadow work.
                    # This is the first point where the live loop observes the
                    # append and is the latency boundary reported in the journal.
                    runner_detected_at = time.time()
                    raw_records: list[dict[str, Any]] = []
                    with SOURCE_LOG.open("r", encoding="utf-8") as handle:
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
                                record = json.loads(line)
                                raw_records.append(record)
                            except json.JSONDecodeError:
                                append_event({"event": "SOURCE_JSON_ERROR"})
                        offset = handle.tell()
                    for record in raw_records:
                        try:
                            submit_signal(
                                client, gate, wallet, record, live, account_type,
                                _runner_detected_at=runner_detected_at,
                                _market_directory=market_directory,
                            )
                        except LiveSafetyError as exc:
                            append_signal_blocked_event(record, exc)
                    # Enqueue only after every live record in the batch has
                    # been handled. The bounded queue is non-blocking.
                    shadow_worker.enqueue(raw_records, offset)
            # Reconciliation is deliberately lower priority than new signal
            # handling and never starts during the R135-to-close execution
            # window. This keeps slow account reads out of the live path while
            # preserving frequent reconciliation earlier in every 5m window.
            source_pending = False
            try:
                source_pending = SOURCE_LOG.exists() and SOURCE_LOG.stat().st_size > offset
            except OSError as exc:
                append_event({
                    "event": "SOURCE_STAT_ERROR",
                    "detail": f"{type(exc).__name__}: {exc}"[:300],
                })
            prefetch_now = time.time()
            prefetch_window = int(prefetch_now // 300)
            seconds_into_window = prefetch_now % 300
            if (
                not source_pending
                and prefetched_market_window != prefetch_window
                and 5 <= seconds_into_window <= 120
                and prefetch_now - market_prefetch_last_attempt >= 10
            ):
                market_prefetch_last_attempt = prefetch_now
                try:
                    open_market_count = market_directory.refresh(client)
                    prefetched_market_window = prefetch_window
                    append_event({
                        "event": "MARKET_DIRECTORY_PREFETCHED",
                        "config_version": LIVE_CONFIG_VERSION,
                        "window": prefetch_window,
                        "open_market_count": open_market_count,
                    })
                except LiveSafetyError as exc:
                    append_event({
                        "event": "MARKET_DIRECTORY_PREFETCH_ERROR",
                        "config_version": LIVE_CONFIG_VERSION,
                        "window": prefetch_window,
                        "detail": str(exc)[:300],
                    })
            source_wakeup.wait()
    finally:
        source_wakeup.close()
        shadow_worker.close()
        reconcile_worker.close()
        lock_handle.close()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--live", action="store_true", help="Request live mode; arm file is also required")
    args = parser.parse_args()
    run(args.live)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
    except LiveSafetyError as exc:
        print(f"[BLOCKED] {exc}")
        raise SystemExit(2)
