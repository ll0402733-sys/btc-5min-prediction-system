#!/usr/bin/env python3
"""Predict.fun live executor fed by the unchanged Binance signal stream."""

from __future__ import annotations

import argparse
import json
import signal as os_signal
import threading
import time
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from queue import Empty, Full, Queue
from typing import Any

import btc_quote_shadow as adaptive_shadow
from btc_live_execution import (
    LIVE_CONFIG_VERSION, LIVE_STRATEGIES, LIVE_STRATEGY_POLICIES, LiveSafetyError, PilotRisk,
)
from predict_accounting import ACCOUNTING_VERSION, buy_match_accounting, matching_taker_events
from predict_budget_trial import effective_trial_policy
from btc_paths import DATA_DIR
from predict_execution import (
    ARM_FILE,
    ARM_PHRASE,
    EXECUTION_VERSION,
    JOURNAL_FILE,
    KILL_FILE,
    PRESUBMIT_GUARD_FILE,
    REPORT_FILE,
    SHADOW_LOG_FILE,
    SHADOW_REPORT_FILE,
    SHADOW_STATE_FILE,
    PredictClient,
    PredictLiveGate,
    PredictSubmissionUnknown,
    acquire_runner_lock,
    append_event,
    append_json,
    atomic_json,
    decimal_value,
    new_entries_paused,
    public_prepared_summary,
    require_new_entries_enabled,
)
from predict_orderbook_ws import PredictOrderbookWS


SOURCE_LOG = DATA_DIR / "rule_research_trades.jsonl"
POLL_SECONDS = 0.05
MAX_SIGNAL_AGE_SECONDS = 20.0
SHADOW_QUEUE_SIZE = 4096
SHADOW_STAKE_USDT = Decimal("2")
RECONCILE_SECONDS = 20.0
TERMINAL_ZERO_FILL_STATUSES = {"CANCELLED", "EXPIRED", "REJECTED", "FAILED"}

# Forward-only, quote-only controls requested on 2026-10-04.  These cohorts
# retain each strategy's original regime and signal-price cell while omitting
# only the newer confirmation gate named in the label.  They never enter the
# live candidate path below and are always quoted at SHADOW_STAKE_USDT.
UNCONFIRMED_COMPARISON_SHADOW_SCHEMA = "regime_only_controls_v1"
UNCONFIRMED_COMPARISON_SHADOW_STARTED_AT = "2026-10-03T20:23:33+00:00"
UNCONFIRMED_COMPARISON_SHADOWS = {
    "S1_REGIME_ONLY_NO_BTC_DROP_CONFIRMATION": {
        "cell_id": "ob:DOWN:30:0.40-0.54",
        "regimes": frozenset({"CHOP", "DOWN_TREND"}),
        "description": "S1 CHOP/DOWN_TREND; no BTC drop >=0.007% confirmation",
    },
    "S5_UNCERTAIN_NO_BTC_OPEN_CONFIRMATION": {
        "cell_id": "ob:DOWN:120:0.40-0.54",
        "regimes": frozenset({"UNCERTAIN"}),
        "description": "S5 UNCERTAIN; no BTC-at-or-below-open confirmation",
    },
    "S7_UNCERTAIN_NO_PREDICT_QUOTE_FLOOR": {
        "cell_id": "strict_down:DOWN:60:0.55-0.69",
        "regimes": frozenset({"UNCERTAIN"}),
        "description": "S7 UNCERTAIN; no Predict quote >=0.60 confirmation",
    },
}

# Forward-only counterfactual requested on 2026-10-05 after a five-loss
# direction-conflict cluster. These cohorts remain comparison metadata; the
# OB90 threshold is also enforced by the live PilotRisk policy from v58 onward.
DIRECTION_CONFLICT_SHADOW_SCHEMA = "live_filter_comparison_v2"
DIRECTION_CONFLICT_SHADOW_STARTED_AT = "2026-10-06T07:16:03+00:00"
DIRECTION_CONFLICT_SHADOWS = {
    "STRICT_UP30_REQUIRE_5M_UP": {
        "cell_id": "strict_up:UP:30:0.55-0.69",
        "regimes": frozenset({"CHOP", "UNCERTAIN"}),
        "description": "strict_up UP30; require 5-minute momentum > 0",
    },
    "S1_REQUIRE_5M_DOWN": {
        "cell_id": "ob:DOWN:30:0.40-0.54",
        "regimes": frozenset({"CHOP", "DOWN_TREND"}),
        "description": "S1 DOWN30; existing BTC-drop gate plus 5-minute momentum < 0",
    },
    "OB_UP60_STRONG_CONFLICT_VETO": {
        "cell_id": "ob:UP:60:0.40-0.54",
        "regimes": frozenset({"CHOP", "UNCERTAIN"}),
        "description": (
            "ob UP60; veto when BTC, 3-minute and 5-minute momentum are down "
            "and taker strength <= -40"
        ),
    },
    "S5_REQUIRE_5M_UP": {
        "cell_id": "ob:DOWN:120:0.40-0.54",
        "regimes": frozenset({"UNCERTAIN"}),
        "description": "S5 DOWN120; retain existing BTC-open gate and require 5-minute momentum > 0",
    },
    "S7_BULLISH_CONFLICT_VETO": {
        "cell_id": "strict_down:DOWN:60:0.55-0.69",
        "regimes": frozenset({"UNCERTAIN"}),
        "description": "S7 DOWN60; veto when 3-minute momentum and taker strength are both positive",
    },
    "OB_UP120_REQUIRE_OB90": {
        "cell_id": "ob:UP:120:0.40-0.54",
        "regimes": frozenset({"CHOP", "UNCERTAIN"}),
        "description": "ob UP120; require Binance order-book strength >= 90",
    },
}


def utc_timestamp(value: Any) -> float:
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
    except (TypeError, ValueError):
        return 0.0


def is_live_candidate_shape(record: dict[str, Any], now: float) -> bool:
    try:
        rule = str(record.get("rule", ""))
        direction = str(record.get("dir", ""))
        phase = int(record.get("phase", 0))
        age = now - utc_timestamp(record.get("ts"))
        elapsed = float(record.get("elapsed_sec", 0))
    except (TypeError, ValueError):
        return False
    return bool(
        record.get("status") == "OPEN"
        and (rule, direction, phase) in LIVE_STRATEGIES
        and 0 <= age <= MAX_SIGNAL_AGE_SECONDS
        and phase <= elapsed <= phase + 30
    )


def unconfirmed_comparison_cohorts(record: dict[str, Any]) -> list[str]:
    """Return regime-only quote-shadow controls matched by *record*.

    This classifier deliberately ignores BTC confirmation fields and Predict
    quote-price confirmation.  It does not approve a live policy.
    """
    cell_id = str(record.get("_cell_id", record.get("cell_id", "")))
    regime = str(record.get("regime", "")).strip().upper()
    return [
        cohort for cohort, definition in UNCONFIRMED_COMPARISON_SHADOWS.items()
        if cell_id == definition["cell_id"] and regime in definition["regimes"]
    ]


def add_unconfirmed_comparison_candidates(
    annotated: list[dict[str, Any]], candidates: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Ensure every requested comparison signal receives a 2U real quote."""
    selected = list(candidates)
    keys = {PredictShadowWorker._shadow_key(row) for row in selected}
    for record in annotated:
        if record.get("status") != "OPEN" or not unconfirmed_comparison_cohorts(record):
            continue
        key = PredictShadowWorker._shadow_key(record)
        if key in keys:
            continue
        selected.append(record)
        keys.add(key)
    return selected


def direction_conflict_shadow_cohort(record: dict[str, Any]) -> str | None:
    """Classify one of the three forward-only direction-veto experiments."""
    cell_id = str(record.get("_cell_id", record.get("cell_id", "")))
    regime = str(record.get("regime", "")).strip().upper()
    for cohort, definition in DIRECTION_CONFLICT_SHADOWS.items():
        if cell_id == definition["cell_id"] and regime in definition["regimes"]:
            return cohort
    return None


def _finite_float(value: Any) -> float | None:
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed == parsed and abs(parsed) != float("inf") else None


def direction_conflict_shadow_decision(record: dict[str, Any]) -> dict[str, Any]:
    """Return auditable shadow-only pass/veto fields for a target signal."""
    cohort = direction_conflict_shadow_cohort(record)
    if cohort is None:
        return {
            "direction_conflict_shadow_schema": None,
            "direction_conflict_shadow_started_at": None,
            "direction_conflict_shadow_cohort": None,
            "direction_conflict_shadow_would_allow": None,
            "direction_conflict_shadow_reason": None,
        }

    btc = _finite_float(record.get("btc_move_pct"))
    chg3 = _finite_float(record.get("regime_chg_3m"))
    chg5 = _finite_float(record.get("regime_chg_5m"))
    taker = _finite_float(record.get("tk"))
    orderbook = _finite_float(record.get("ob"))
    allow = False
    reason = "missing_required_momentum"
    if cohort == "STRICT_UP30_REQUIRE_5M_UP" and chg5 is not None:
        allow = chg5 > 0
        reason = "five_minute_up" if allow else "five_minute_not_up"
    elif cohort == "S1_REQUIRE_5M_DOWN" and chg5 is not None:
        allow = chg5 < 0
        reason = "five_minute_down" if allow else "five_minute_not_down"
    elif cohort == "OB_UP60_STRONG_CONFLICT_VETO":
        if None not in (btc, chg3, chg5, taker):
            strong_conflict = (
                btc < 0 and chg3 < 0 and chg5 < 0 and taker <= -40
            )
            allow = not strong_conflict
            reason = "strong_down_conflict" if strong_conflict else "no_strong_down_conflict"
    elif cohort == "S5_REQUIRE_5M_UP" and chg5 is not None:
        allow = chg5 > 0
        reason = "five_minute_up" if allow else "five_minute_not_up"
    elif cohort == "S7_BULLISH_CONFLICT_VETO":
        if None not in (chg3, taker):
            bullish_conflict = chg3 > 0 and taker > 0
            allow = not bullish_conflict
            reason = "bullish_direction_conflict" if bullish_conflict else "no_bullish_conflict"
    elif cohort == "OB_UP120_REQUIRE_OB90" and orderbook is not None:
        allow = orderbook >= 90
        reason = "orderbook_at_least_90" if allow else "orderbook_below_90"

    return {
        "direction_conflict_shadow_schema": DIRECTION_CONFLICT_SHADOW_SCHEMA,
        "direction_conflict_shadow_started_at": DIRECTION_CONFLICT_SHADOW_STARTED_AT,
        "direction_conflict_shadow_cohort": cohort,
        "direction_conflict_shadow_would_allow": allow,
        "direction_conflict_shadow_reason": reason,
        "direction_conflict_btc_move_pct": btc,
        "direction_conflict_chg_3m": chg3,
        "direction_conflict_chg_5m": chg5,
        "direction_conflict_taker": taker,
        "direction_conflict_orderbook": orderbook,
    }


def direction_conflict_shadow_base_executable(
    record: dict[str, Any], prepared: Any,
) -> bool:
    """Apply the former live cell's quote/confirmation gates for comparison.

    S1 and strict_up UP30 are no longer live in V53, but their veto experiments
    must continue as like-for-like 2U shadows instead of disappearing from the
    forward report when the current-live allowlist changes.
    """
    cohort = direction_conflict_shadow_cohort(record)
    bounds = {
        "STRICT_UP30_REQUIRE_5M_UP": (Decimal("0.55"), Decimal("0.69")),
        "S1_REQUIRE_5M_DOWN": (Decimal("0.40"), Decimal("0.54")),
        "OB_UP60_STRONG_CONFLICT_VETO": (Decimal("0.40"), Decimal("0.54")),
        "S5_REQUIRE_5M_UP": (Decimal("0.40"), Decimal("0.54")),
        "S7_BULLISH_CONFLICT_VETO": (Decimal("0.60"), Decimal("0.69")),
        "OB_UP120_REQUIRE_OB90": (Decimal("0.40"), Decimal("0.54")),
    }.get(cohort)
    if bounds is None:
        return False
    if cohort == "S1_REQUIRE_5M_DOWN":
        btc = _finite_float(record.get("btc_move_pct"))
        if btc is None or btc > -0.007:
            return False
    if cohort == "S5_REQUIRE_5M_UP":
        btc = _finite_float(record.get("btc_move_pct"))
        if btc is None or btc > 0:
            return False
    floor, ceiling = bounds
    return bool(
        floor <= prepared.average_price <= ceiling
        and prepared.worst_book_price <= ceiling
        and prepared.signed_max_price <= ceiling
    )


def add_direction_conflict_shadow_candidates(
    annotated: list[dict[str, Any]], candidates: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Guarantee a real Predict quote for every target shadow signal."""
    selected = list(candidates)
    keys = {PredictShadowWorker._shadow_key(row) for row in selected}
    for record in annotated:
        if record.get("status") != "OPEN" or direction_conflict_shadow_cohort(record) is None:
            continue
        key = PredictShadowWorker._shadow_key(record)
        if key in keys:
            continue
        selected.append(record)
        keys.add(key)
    return selected


def approved_policy(record: dict[str, Any], risk: PilotRisk):
    return risk.validate_signal_context(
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


def sanitized_quote(prepared) -> dict[str, Any]:
    summary = public_prepared_summary(prepared)
    market = summary.pop("market")
    market.pop("token_id", None)
    return {**summary, "market": market}


def process_live_record(client: PredictClient, gate: PredictLiveGate,
                        record: dict[str, Any], *, explicit_live: bool,
                        ws_orderbook: PredictOrderbookWS | None = None) -> None:
    require_new_entries_enabled()
    runner_detected_at = time.time()
    signal_timestamp = utc_timestamp(record.get("ts"))
    source_to_runner_detect_ms = (
        round(max(0.0, runner_detected_at - signal_timestamp) * 1000, 1)
        if signal_timestamp > 0
        else None
    )
    risk = gate.risk
    policy = gate.effective_policy(approved_policy(record, risk))
    market_started = time.perf_counter()
    market = client.resolve_market(record)
    market_lookup_ms = round((time.perf_counter() - market_started) * 1000, 1)
    intent_id = f"{market.market_id}:{policy.policy_id}"
    reserved = False
    guard_written = False
    request_started = False
    response_received = False
    try:
        gate.require_armed(explicit_live)
        gate.reserve(
            intent_id=intent_id,
            market=market,
            policy=policy,
            signal=record,
            runner_detected_at=runner_detected_at,
            source_to_runner_detect_ms=source_to_runner_detect_ms,
        )
        reserved = True
        quote_started = time.perf_counter()
        ws_book, ws_age_ms, ws_reason = (
            ws_orderbook.snapshot(market.market_id)
            if ws_orderbook is not None else (None, None, "disabled")
        )
        quote_source = "predict_ws" if ws_book is not None else "predict_rest"
        prepared = client.prepare_market_buy(
            market=market,
            direction=str(record.get("dir", "")),
            stake_usdt=policy.stake_usdt,
            policy=policy,
            orderbook=ws_book,
        )
        quote_latency_ms = round((time.perf_counter() - quote_started) * 1000, 1)
        public_quote = sanitized_quote(prepared)
        gate.update_intent(
            intent_id,
            "QUOTED",
            market_lookup_ms=market_lookup_ms,
            quote_latency_ms=quote_latency_ms,
            quote_source=quote_source,
            ws_book_age_ms=ws_age_ms,
            ws_fallback_reason=None if ws_book is not None else ws_reason,
            quote_average_price=str(prepared.average_price),
            quote_worst_price=str(prepared.worst_book_price),
            signed_max_price=str(prepared.signed_max_price),
            planned_spend_usdt=str(prepared.planned_spend_usdt),
            slippage_bps=prepared.slippage_bps,
            partial_fill_allowed=True,
        )

        # Re-check the runtime gates immediately before the only state-changing
        # request.  A durable order-hash guard is written before sending it.
        gate.require_armed(explicit_live)
        require_new_entries_enabled()
        gate.write_presubmit_guard(intent_id=intent_id, prepared=prepared)
        guard_written = True
        gate.update_intent(intent_id, "SUBMITTING")
        request_started = True
        order_request_started_at = time.time()
        source_to_order_request_ms = (
            round(max(0.0, order_request_started_at - signal_timestamp) * 1000, 1)
            if signal_timestamp > 0
            else None
        )
        order_started = time.perf_counter()
        response = client.submit_prepared_order(prepared)
        response_received = True
        order_latency_ms = round((time.perf_counter() - order_started) * 1000, 1)
        try:
            submitted_at = time.time()
            gate.update_intent(
                intent_id,
                "SUBMITTED",
                order_id=response["order_id"],
                order_hash=response["order_hash"],
                response_code=response["code"],
                removal_locked_until=response["removal_locked_until"],
                order_latency_ms=order_latency_ms,
                source_to_order_request_ms=source_to_order_request_ms,
                partial_fill_allowed=True,
                submitted_at=submitted_at,
            )
            gate.clear_presubmit_guard(intent_id)
        except Exception as exc:
            # Predict accepted the order but local durable state did not finish.
            # Retain the pre-submit guard and stop instead of risking a retry.
            gate.activate_technical_stop(
                f"Predict order accepted but local state commit failed: {type(exc).__name__}"
            )
            raise PredictSubmissionUnknown(
                "Predict order was accepted but local state commit is incomplete"
            ) from exc
        append_event({
            "event": "ORDER_ACCEPTED",
            "intent_id": intent_id,
            "policy_id": policy.policy_id,
            "predict_market_id": market.market_id,
            "amount_usdt": str(policy.stake_usdt),
            "order_latency_ms": order_latency_ms,
            "source_to_runner_detect_ms": source_to_runner_detect_ms,
            "source_to_order_request_ms": source_to_order_request_ms,
            "quote_source": quote_source,
            "ws_book_age_ms": ws_age_ms,
            "ws_fallback_reason": None if ws_book is not None else ws_reason,
            "quote": public_quote,
        })
    except PredictSubmissionUnknown as exc:
        if reserved:
            gate.update_intent(intent_id, "SUBMISSION_UNKNOWN", reason=str(exc)[:300])
        gate.activate_technical_stop(str(exc))
        raise
    except Exception as exc:
        # A received 4xx or pre-submit validation failure is a definite reject.
        # A transport failure after POST is converted to PredictSubmissionUnknown
        # above and deliberately retains the guard.
        if reserved and not request_started:
            gate.update_intent(intent_id, "REJECTED", reason=str(exc)[:300])
        elif reserved and request_started and not response_received:
            gate.update_intent(intent_id, "REJECTED", reason=str(exc)[:300])
            if guard_written:
                gate.clear_presubmit_guard(intent_id)
        raise


class PredictShadowWorker:
    """Real Predict quote observation with no order-submission call path."""

    def __init__(self, gate: PredictLiveGate):
        self.gate = gate
        self.queue: Queue[list[dict[str, Any]] | None] = Queue(maxsize=SHADOW_QUEUE_SIZE)
        self.stop = threading.Event()
        self.thread = threading.Thread(
            target=self._run, name="predict-real-quote-shadow", daemon=True
        )
        self.seen: set[str] = set()

    def start(self) -> None:
        self.thread.start()

    def enqueue(self, records: list[dict[str, Any]]) -> None:
        if not records:
            return
        try:
            self.queue.put_nowait(records)
        except Full:
            append_event({"event": "PREDICT_SHADOW_QUEUE_FULL", "records": len(records)})

    def close(self) -> None:
        self.stop.set()
        try:
            self.queue.put_nowait(None)
        except Full:
            pass
        self.thread.join(timeout=3.0)

    @staticmethod
    def _shadow_key(record: dict[str, Any]) -> str:
        return "|".join(map(str, (
            record.get("title"), record.get("rule"), record.get("dir"),
            record.get("phase"), record.get("regime"), record.get("mp"),
        )))

    def _quote(self, client: PredictClient, record: dict[str, Any]) -> None:
        key = self._shadow_key(record)
        if key in self.seen:
            return
        self.seen.add(key)
        comparison_cohorts = unconfirmed_comparison_cohorts(record)
        conflict_shadow = direction_conflict_shadow_decision(record)
        base = {
            "shadow_version": EXECUTION_VERSION,
            "config_version": LIVE_CONFIG_VERSION,
            "source": "binance_signal_predict_execution_quote",
            "title": record.get("title"),
            "rule": record.get("rule"),
            "direction": record.get("dir"),
            "phase": record.get("phase"),
            "regime": record.get("regime"),
            "signal_price": record.get("mp"),
            "btc_move_pct": record.get("btc_move_pct"),
            "regime_chg_3m": record.get("regime_chg_3m"),
            "regime_chg_5m": record.get("regime_chg_5m"),
            "taker_strength": record.get("tk"),
            "cell_id": record.get("_cell_id"),
            "amount_usdt": str(SHADOW_STAKE_USDT),
            "comparison_shadow_schema": UNCONFIRMED_COMPARISON_SHADOW_SCHEMA,
            "comparison_shadow_started_at": UNCONFIRMED_COMPARISON_SHADOW_STARTED_AT,
            "comparison_shadow_cohorts": comparison_cohorts,
            "comparison_shadow_confirmation_filters_applied": (
                False if comparison_cohorts else None
            ),
            **conflict_shadow,
        }
        try:
            market = client.resolve_market(record)
            prepared = client.prepare_market_buy(
                market=market,
                direction=str(record.get("dir", "")),
                stake_usdt=SHADOW_STAKE_USDT,
                policy=None,
            )
            policy_approved = False
            policy_reason = "not_current_live_policy"
            try:
                policy = approved_policy(record, self.gate.risk)
                self.gate.risk.validate_execution_quote(
                    policy=policy, quote_price=prepared.average_price
                )
                policy_approved = (
                    prepared.worst_book_price <= policy.execution_max
                    and prepared.signed_max_price <= policy.execution_max
                )
                policy_reason = "" if policy_approved else "execution_ceiling"
            except Exception as exc:
                policy_reason = str(exc)[:180]
            append_json(SHADOW_LOG_FILE, {
                **base,
                "status": "QUOTED",
                "predict_market_id": market.market_id,
                "quote_average_price": str(prepared.average_price),
                "quote_worst_price": str(prepared.worst_book_price),
                "signed_max_price": str(prepared.signed_max_price),
                "planned_spend_usdt": str(prepared.planned_spend_usdt),
                "planned_shares": str(prepared.planned_shares),
                "slippage_bps": prepared.slippage_bps,
                "partial_fill_allowed": True,
                "live_policy_executable": policy_approved,
                "live_policy_reason": policy_reason,
                "direction_conflict_shadow_base_executable": (
                    direction_conflict_shadow_base_executable(record, prepared)
                ),
            })
        except Exception as exc:
            append_json(SHADOW_LOG_FILE, {
                **base,
                "status": "QUOTE_FAILED",
                "reason": f"{type(exc).__name__}: {exc}"[:220],
            })

    def _run(self) -> None:
        try:
            client = PredictClient()
            tracker = adaptive_shadow.AdaptiveRegimeTracker()
            try:
                adaptive_shadow.warm_tracker(SOURCE_LOG, tracker)
            except Exception:
                tracker = adaptive_shadow.AdaptiveRegimeTracker()
            selector = adaptive_shadow.load_json(adaptive_shadow.SELECTOR_STATE)
            while not self.stop.is_set() or not self.queue.empty():
                try:
                    records = self.queue.get(timeout=0.1)
                except Empty:
                    continue
                if records is None:
                    continue
                try:
                    prepared = [
                        value for row in records
                        if (value := adaptive_shadow.prepare_record(row)) is not None
                    ]
                    annotated = adaptive_shadow.annotate_batch(prepared, tracker) if prepared else []
                    candidates = adaptive_shadow.select_candidates(
                        annotated, selector, set(), self.gate.load_state()
                    )
                    candidates = add_unconfirmed_comparison_candidates(
                        annotated, candidates
                    )
                    candidates = add_direction_conflict_shadow_candidates(
                        annotated, candidates
                    )
                    for candidate in candidates:
                        self._quote(client, candidate)
                    atomic_json(SHADOW_STATE_FILE, {
                        "updated_at": datetime.now(timezone.utc).isoformat(),
                        "collector": "predict_live_runner",
                        "seen": len(self.seen),
                        "queue_depth": self.queue.qsize(),
                    })
                except Exception as exc:
                    append_event({
                        "event": "PREDICT_SHADOW_ERROR",
                        "detail": f"{type(exc).__name__}: {exc}"[:240],
                    })
                finally:
                    self.queue.task_done()
        except Exception as exc:
            append_event({
                "event": "PREDICT_SHADOW_FATAL",
                "detail": f"{type(exc).__name__}: {exc}"[:240],
            })


class ReconcileWorker:
    """Read-only order monitoring; Predict web auto-claim remains authoritative."""

    def __init__(self, gate: PredictLiveGate):
        self.gate = gate
        self.stop = threading.Event()
        self.thread = threading.Thread(
            target=self._run, name="predict-order-reconcile", daemon=True
        )

    def start(self) -> None:
        self.thread.start()

    def close(self) -> None:
        self.stop.set()
        self.thread.join(timeout=3.0)

    def _run(self) -> None:
        try:
            client = PredictClient()
            while not self.stop.wait(RECONCILE_SECONDS):
                state = self.gate.load_state()
                for intent_id, intent in list(state.get("intents", {}).items()):
                    if intent.get("status") not in {
                        "SUBMITTED", "OPEN", "PARTIALLY_FILLED", "FILLED"
                    }:
                        continue
                    order_hash = str(intent.get("order_hash", ""))
                    if not order_hash:
                        continue
                    try:
                        order = client.order_by_hash(order_hash)
                        status = str(order.get("status", "UNKNOWN")).upper()
                        amount = str(order.get("amount", "0"))
                        filled = str(order.get("amountFilled", "0"))
                        match_rows = client.matches(
                            market_id=int(intent.get("predict_market_id"))
                        )
                        submitted_at = float(
                            intent.get("submitted_at", intent.get("created_at", 0))
                        )
                        matched = matching_taker_events(
                            match_rows, account=client.account,
                            direction=str(intent.get("direction", "")),
                            submitted_at=submitted_at,
                            market_id=int(intent["predict_market_id"]),
                            order_hash=order_hash,
                        )
                        previous_shares = decimal_value(intent.get("matched_shares"))
                        if not matched and previous_shares > 0:
                            raise LiveSafetyError("Previously filled Predict order has no verified match events")
                        accounting = buy_match_accounting(matched)
                        shares = decimal_value(accounting["matched_shares"])
                        if shares < previous_shares:
                            raise LiveSafetyError("Predict match events would reduce a previously verified fill")
                        resolution = accounting["outcome_resolution"]

                        mapped = {
                            "OPEN": "OPEN",
                            "PARTIALLY_FILLED": "PARTIALLY_FILLED",
                            "FILLED": "FILLED",
                            "CANCELLED": "CANCELLED",
                            "EXPIRED": "CANCELLED",
                            "REJECTED": "REJECTED",
                        }.get(status, "SUBMITTED")
                        if shares > 0 and mapped in {"SUBMITTED", "OPEN", "CANCELLED"}:
                            mapped = "PARTIALLY_FILLED"
                        if resolution in {"WON", "LOST"} and shares > 0:
                            mapped = "SETTLED"
                        self.gate.update_intent(
                            intent_id, mapped,
                            predict_order_status=status,
                            order_amount=amount,
                            order_amount_filled=filled,
                            **accounting,
                            last_reconciled_at=time.time(),
                            auto_claim_owner="predict_web",
                        )
                    except Exception as exc:
                        append_event({
                            "event": "RECONCILE_READ_ERROR",
                            "intent_id": intent_id,
                            "detail": f"{type(exc).__name__}: {exc}"[:220],
                        })
        except Exception as exc:
            append_event({
                "event": "RECONCILE_WORKER_FATAL",
                "detail": f"{type(exc).__name__}: {exc}"[:220],
            })


def read_shadow_rows(limit: int = 10000) -> list[dict[str, Any]]:
    if not SHADOW_LOG_FILE.is_file():
        return []
    rows: list[dict[str, Any]] = []
    for line in SHADOW_LOG_FILE.read_text(encoding="utf-8").splitlines()[-limit:]:
        try:
            value = json.loads(line)
        except ValueError:
            continue
        if isinstance(value, dict):
            rows.append(value)
    return rows


def write_reports(gate: PredictLiveGate, *, explicit_live: bool,
                  source_offset: int) -> None:
    entry_paused = new_entries_paused()
    state = gate.load_state()
    budget_trial = state.get("budget_trial", {})
    effective_policies = tuple(effective_trial_policy(p, budget_trial)
                               for p in LIVE_STRATEGY_POLICIES)
    intents = list(state.get("intents", {}).values())
    counts = Counter(str(intent.get("status", "UNKNOWN")) for intent in intents)
    submitted = [intent for intent in intents if intent.get("order_hash")]
    filled = [intent for intent in submitted if decimal_value(intent.get("matched_shares")) > 0]
    partial_fills = [
        intent for intent in filled
        if decimal_value(intent.get("order_amount")) > 0
        and decimal_value(intent.get("order_amount_filled"))
        < decimal_value(intent.get("order_amount"))
    ]
    terminal_zero_fills = [
        intent for intent in submitted
        if decimal_value(intent.get("matched_shares")) <= 0
        and (
            str(intent.get("status", "")).upper() in TERMINAL_ZERO_FILL_STATUSES
            or str(intent.get("predict_order_status", "")).upper()
            in TERMINAL_ZERO_FILL_STATUSES
        )
    ]
    pending_submissions = [
        intent for intent in submitted
        if intent not in filled and intent not in terminal_zero_fills
    ]
    all_settled = [intent for intent in filled if intent.get("status") == "SETTLED"]
    settled = [intent for intent in all_settled
               if intent.get("accounting_version") == ACCOUNTING_VERSION]
    wins = sum(decimal_value(intent.get("realized_pnl_usdt")) > 0 for intent in settled)
    losses = sum(decimal_value(intent.get("realized_pnl_usdt")) < 0 for intent in settled)
    net_pnl = sum(
        (decimal_value(intent.get("realized_pnl_usdt")) for intent in settled),
        Decimal("0"),
    )
    matched_cost = sum(
        (decimal_value(intent.get("matched_cost_usdt")) for intent in settled),
        Decimal("0"),
    )
    official_fees = sum(
        (decimal_value(intent.get("official_fee_usdt")) for intent in settled),
        Decimal("0"),
    )
    official_share_fee_value = sum(
        (decimal_value(intent.get("official_share_fee_value_usdt")) for intent in settled),
        Decimal("0"),
    )
    roi = net_pnl / matched_cost if matched_cost else Decimal("0")

    def average_ms(field: str, rows: list[dict[str, Any]]) -> str:
        values = [
            float(row[field]) for row in rows
            if row.get(field) is not None
        ]
        return f"{sum(values) / len(values):.1f}ms (n={len(values)})" if values else "N/A"

    any_fill_rate = (
        f"{len(filled) / len(submitted) * 100:.2f}%" if submitted else "N/A"
    )
    arm_valid = (
        ARM_FILE.is_file()
        and ARM_FILE.read_text(encoding="utf-8-sig").strip() == ARM_PHRASE
    )
    report = [
        "BTC 5m Predict Live Executor",
        "============================",
        f"Updated UTC: {datetime.now(timezone.utc).isoformat()}",
        f"Runner mode: {'ENTRY_PAUSED' if entry_paused else 'LIVE' if explicit_live else 'READ_ONLY'}",
        f"New live entries: {'PAUSED (persistent)' if entry_paused else 'ENABLED' if explicit_live else 'DISABLED'}",
        "Entry pause scope: new orders only; shadows and existing-order reconciliation remain enabled",
        f"Predict live arm: {'VALID' if arm_valid else 'ABSENT/INVALID'}",
        f"Predict kill switch: {'ACTIVE' if KILL_FILE.exists() else 'CLEAR'}",
        "Signal/data source: Binance collector (unchanged)",
        "Strategy/risk source: Binance-derived live policy configuration",
        "Real execution destination: Predict.fun only",
        "Binance real execution: disabled and separately disarmed",
        "Network route: independent Mihomo 127.0.0.1:17897; no direct fallback",
        "Order model: MARKET, partial fills allowed, min-amount-out protection",
        "Auto-claim: Predict web setting is authoritative; runner is read-only for claims",
        f"Configuration: {LIVE_CONFIG_VERSION}",
        f"Execution version: {EXECUTION_VERSION}",
        (
            "Stakes: live policy sizes="
            + "/".join(f"{amount:g}U" for amount in sorted({p.stake_usdt for p in effective_policies}))
            + "; "
            f"comparison shadows={SHADOW_STAKE_USDT:g}U; "
            f"max market exposure={gate.risk.max_market_exposure_usdt:g}U"
        ),
        f"Source byte offset: {source_offset}",
        f"Accounting: {ACCOUNTING_VERSION}; verified settlements {len(settled)}/{len(all_settled)}; "
        "BUY share fees reduce net payout shares and are not deducted twice",
        f"Intent states: {json.dumps(dict(counts), sort_keys=True)}",
        (
            f"Accepted/filled/settled: {len(submitted)}/{len(filled)}/{len(settled)} | "
            f"settled {wins}W/{losses}L"
        ),
        (
            f"Execution quality: any-fill rate {any_fill_rate} | partial fills "
            f"{len(partial_fills)} | terminal zero-fills {len(terminal_zero_fills)} | "
            f"pending {len(pending_submissions)}"
        ),
        (
            "Average latency: signal-to-detect "
            f"{average_ms('source_to_runner_detect_ms', intents)} | "
            f"signal-to-order-request {average_ms('source_to_order_request_ms', submitted)} | "
            f"Predict order API {average_ms('order_latency_ms', submitted)}"
        ),
        (
            f"Matched cost: {matched_cost:.6f}U | realized PnL: {net_pnl:+.6f}U | "
            f"ROI: {roi * 100:+.2f}% | cash fees: {official_fees:.6f}U | "
            f"share-fee value at execution: {official_share_fee_value:.6f}U (informational)"
        ),
        f"Unresolved pre-submit guard: {'YES' if PRESUBMIT_GUARD_FILE.exists() else 'NO'}",
    ]
    if budget_trial:
        report.extend([
            "Budget trial: S3 and UP30 only; starts " + str(budget_trial.get("started_at_utc")),
            f"Budget trial status: {budget_trial.get('status')} | "
            f"settled={budget_trial.get('settled_count', 0)}/20 | "
            f"net={budget_trial.get('realized_pnl_usdt', '0')}U | "
            f"rollback at net<=-12U | review_due={budget_trial.get('review_due', False)}",
            "Budget trial rollback is persistent; outstanding accepted orders may settle later.",
        ])
    report.extend(["", "Active live policies"])
    for policy in effective_policies:
        confirmations = []
        if policy.orderbook_min is not None:
            confirmations.append(f"OB>={policy.orderbook_min:g}")
        if policy.regime_chg_5m_min_exclusive is not None:
            confirmations.append(f"5m>{policy.regime_chg_5m_min_exclusive:g}")
        report.append(
            f"- {policy.policy_id}: {policy.stake_usdt:g}U | "
            f"regimes={'/'.join(sorted(policy.allowed_regimes))} | "
            f"signal={policy.signal_min:.2f}-{policy.signal_max:.2f} | "
            f"quote={policy.approved_quote_min:.2f}-{policy.approved_quote_max:.2f} | "
            f"extra={'/'.join(confirmations) or 'none'}"
        )
    if settled:
        report.extend(["", "Settled by policy"])
        policies = sorted({str(intent.get("policy_id", "UNKNOWN")) for intent in settled})
        for policy_id in policies:
            rows = [intent for intent in settled if str(intent.get("policy_id")) == policy_id]
            policy_pnl = sum(
                (decimal_value(row.get("realized_pnl_usdt")) for row in rows), Decimal("0")
            )
            policy_wins = sum(decimal_value(row.get("realized_pnl_usdt")) > 0 for row in rows)
            report.append(
                f"- {policy_id}: {len(rows)} settled, {policy_wins}W/"
                f"{len(rows) - policy_wins}L, {policy_pnl:+.6f}U"
            )
    REPORT_FILE.write_text("\n".join(report) + "\n", encoding="utf-8-sig")

    all_shadow_rows = read_shadow_rows()
    rows = [
        row for row in all_shadow_rows
        if row.get("config_version") == LIVE_CONFIG_VERSION
    ]
    archived_shadow_rows = len(all_shadow_rows) - len(rows)
    quoted = [row for row in rows if row.get("status") == "QUOTED"]
    executable = [row for row in quoted if row.get("live_policy_executable") is True]
    failures = [row for row in rows if row.get("status") == "QUOTE_FAILED"]
    by_regime = Counter(str(row.get("regime", "UNKNOWN")) for row in quoted)
    comparison_counts = Counter(
        cohort
        for row in quoted
        if row.get("comparison_shadow_schema")
        == UNCONFIRMED_COMPARISON_SHADOW_SCHEMA
        for cohort in row.get("comparison_shadow_cohorts", [])
    )
    conflict_rows = [
        row for row in quoted
        if row.get("direction_conflict_shadow_schema")
        == DIRECTION_CONFLICT_SHADOW_SCHEMA
    ]
    conflict_executable = [
        row for row in conflict_rows
        if row.get("direction_conflict_shadow_base_executable") is True
    ]
    conflict_counts = Counter(
        (
            str(row.get("direction_conflict_shadow_cohort")),
            "ALLOW" if row.get("direction_conflict_shadow_would_allow") is True else "VETO",
        )
        for row in conflict_executable
    )
    shadow_report = [
        "BTC 5m Predict Real-Quote Shadow",
        "=================================",
        f"Updated UTC: {datetime.now(timezone.utc).isoformat()}",
        "Binance provides signals; Predict provides executable orderbook quotes.",
        "This worker has no order-submission call and never claims funds.",
        f"Configuration: {LIVE_CONFIG_VERSION} | archived rows from older configurations: {archived_shadow_rows}",
        f"Quoted: {len(quoted)} | quote failures: {len(failures)} | current-live-policy executable: {len(executable)}",
        "Regimes: " + json.dumps(dict(by_regime), sort_keys=True),
        "",
        (
            "Regime-only comparison shadows: forward-only 2U real Predict quotes; "
            "no signing or submission; current live confirmations are unchanged."
        ),
        f"Comparison schema: {UNCONFIRMED_COMPARISON_SHADOW_SCHEMA}",
        f"Comparison started UTC: {UNCONFIRMED_COMPARISON_SHADOW_STARTED_AT}",
    ]
    for cohort, definition in UNCONFIRMED_COMPARISON_SHADOWS.items():
        shadow_report.append(
            f"- {cohort}: {comparison_counts[cohort]} quoted | "
            f"{definition['description']}"
        )
    shadow_report.extend([
        "",
        (
            "Live-filter comparison shadow: forward-only 2U real Predict quotes; "
            "S7 retains its signal and quote gates; "
            + ("S5 remains live with its reviewed filters; "
               if ("ob", "DOWN", 120) in LIVE_STRATEGIES else "S5 is shadow-only; ")
            + "ob UP120 retains OB90 live. Comparison cohorts continue quoting baseline candidates."
        ),
        f"Direction-conflict schema: {DIRECTION_CONFLICT_SHADOW_SCHEMA}",
        f"Direction-conflict started UTC: {DIRECTION_CONFLICT_SHADOW_STARTED_AT}",
    ])
    for cohort, definition in DIRECTION_CONFLICT_SHADOWS.items():
        shadow_report.append(
            f"- {cohort}: {conflict_counts[(cohort, 'ALLOW')]} allow / "
            f"{conflict_counts[(cohort, 'VETO')]} veto among base-cell "
            f"executable quotes | {definition['description']}"
        )
    SHADOW_REPORT_FILE.parent.mkdir(parents=True, exist_ok=True)
    SHADOW_REPORT_FILE.write_text("\n".join(shadow_report) + "\n", encoding="utf-8-sig")


def read_appended_records(handle, offset: int) -> tuple[list[dict[str, Any]], int]:
    handle.seek(offset)
    rows: list[dict[str, Any]] = []
    while True:
        position = handle.tell()
        line = handle.readline()
        if not line:
            return rows, position
        if not line.endswith("\n"):
            return rows, position
        try:
            payload = json.loads(line)
        except ValueError:
            continue
        if isinstance(payload, dict):
            rows.append(payload)


def run(*, explicit_live: bool) -> None:
    lock = acquire_runner_lock()
    gate = PredictLiveGate()
    gate.require_armed(explicit_live)
    gate.fail_closed_on_restart()
    client = PredictClient()
    account = client.account_info()
    returned = str(account.get("address", account.get("account", "")))
    if returned and returned.lower() != client.account.lower():
        raise LiveSafetyError("Authenticated Predict account does not match local configuration")

    if not SOURCE_LOG.is_file():
        raise LiveSafetyError("Binance research signal stream is missing")
    stop = threading.Event()
    for sig in (os_signal.SIGINT, os_signal.SIGTERM):
        try:
            os_signal.signal(sig, lambda *_: stop.set())
        except (ValueError, OSError):
            pass

    shadow = PredictShadowWorker(gate)
    reconcile = ReconcileWorker(gate)
    ws_orderbook = PredictOrderbookWS(str(client.session.headers["x-api-key"]))
    ws_orderbook.start()
    shadow.start()
    reconcile.start()
    append_event({
        "event": "RUNNER_STARTED",
        "live": explicit_live,
        "new_entries_paused": new_entries_paused(),
        "signal_source": "binance",
        "execution_destination": "predict",
        "source_start_policy": "EOF",
    })
    last_report = 0.0
    prefetched_slug = ""
    try:
        with SOURCE_LOG.open("r", encoding="utf-8", newline="") as handle:
            handle.seek(0, 2)
            offset = handle.tell()
            write_reports(gate, explicit_live=explicit_live, source_offset=offset)
            while not stop.wait(POLL_SECONDS):
                if KILL_FILE.exists():
                    raise LiveSafetyError("Predict technical kill switch became active")
                # Fetch immutable market identity at the five-minute boundary,
                # well before the earliest 30-second signal.  The live path then
                # needs only the fresh Predict orderbook plus the order POST.
                current_slug = f"btc-updown-5m-{int(time.time() // 300) * 300}"
                if current_slug != prefetched_slug:
                    try:
                        category = client.category(current_slug, refresh=True)
                        client.ensure_authenticated()
                        open_markets = [market for market in category.get("markets", [])
                                        if str(market.get("tradingStatus", "")).upper() == "OPEN"]
                        ws_orderbook.set_market(
                            int(open_markets[0]["id"]) if len(open_markets) == 1 else None
                        )
                        prefetched_slug = current_slug
                        append_event({
                            "event": "MARKET_PREFETCHED",
                            "category_slug": current_slug,
                        })
                    except Exception as exc:
                        append_event({
                            "event": "MARKET_PREFETCH_FAILED",
                            "category_slug": current_slug,
                            "detail": f"{type(exc).__name__}: {exc}"[:220],
                        })
                size = SOURCE_LOG.stat().st_size
                if size < offset:
                    handle.seek(0)
                    offset = 0
                    append_event({"event": "SOURCE_ROTATED"})
                records, new_offset = read_appended_records(handle, offset)
                offset = new_offset
                if records:
                    now = time.time()
                    for record in records:
                        if not is_live_candidate_shape(record, now):
                            continue
                        if new_entries_paused():
                            append_event({
                                "event": "LIVE_ENTRY_SKIPPED_PAUSED",
                                "rule": record.get("rule"),
                                "direction": record.get("dir"),
                                "phase": record.get("phase"),
                            })
                            continue
                        try:
                            process_live_record(
                                client, gate, record, explicit_live=explicit_live,
                                ws_orderbook=ws_orderbook,
                            )
                        except PredictSubmissionUnknown:
                            raise
                        except Exception as exc:
                            append_event({
                                "event": "SIGNAL_REJECTED",
                                "rule": record.get("rule"),
                                "direction": record.get("dir"),
                                "phase": record.get("phase"),
                                "regime": record.get("regime"),
                                "detail": f"{type(exc).__name__}: {exc}"[:260],
                            })
                    # Shadow is queued only after every live candidate in the
                    # batch has completed its latency-critical path.
                    shadow.enqueue(records)
                if time.time() - last_report >= 15:
                    write_reports(gate, explicit_live=explicit_live, source_offset=offset)
                    last_report = time.time()
    finally:
        ws_orderbook.close()
        reconcile.close()
        shadow.close()
        write_reports(gate, explicit_live=explicit_live, source_offset=locals().get("offset", 0))
        append_event({"event": "RUNNER_STOPPED"})
        lock.close()


def preflight() -> dict[str, Any]:
    client = PredictClient()
    started = time.perf_counter()
    account = client.account_info()
    auth_ms = round((time.perf_counter() - started) * 1000, 1)
    returned = str(account.get("address", account.get("account", "")))
    if returned and returned.lower() != client.account.lower():
        raise LiveSafetyError("Authenticated Predict account does not match local configuration")
    now = time.time()
    slug = f"btc-updown-5m-{int(now // 300) * 300}"
    category = client.category(slug)
    markets = [
        market for market in category.get("markets", [])
        if str(market.get("tradingStatus", "")).upper() == "OPEN"
    ]
    if not markets:
        raise LiveSafetyError("No open Predict BTC five-minute market was found")
    market = markets[0]
    market_id = int(market["id"])
    orderbook = client.orderbook(market_id)
    # Validate both complementary executable views without creating an order.
    from predict_execution import executable_asks
    up = executable_asks(orderbook, "UP", int(market.get("decimalPrecision", 2)))
    down = executable_asks(orderbook, "DOWN", int(market.get("decimalPrecision", 2)))
    outcomes = [
        outcome for outcome in market.get("outcomes", [])
        if str(outcome.get("name", outcome.get("title", ""))).casefold() == "up"
    ]
    if len(outcomes) != 1:
        raise LiveSafetyError("Current Predict market has no unambiguous Up outcome")
    from predict_execution import PredictMarket
    dry_market = PredictMarket(
        category_id=str(category.get("id", "")),
        category_slug=slug,
        market_id=market_id,
        question=str(market.get("question", "")),
        outcome_name="Up",
        token_id=str(outcomes[0].get("onChainId", outcomes[0].get("tokenId"))),
        fee_rate_bps=int(market.get("feeRateBps", 0)),
        decimal_precision=int(market.get("decimalPrecision", 2)),
        is_neg_risk=bool(category.get("isNegRisk", market.get("isNegRisk", False))),
        is_yield_bearing=bool(
            category.get("isYieldBearing", market.get("isYieldBearing", False))
        ),
    )
    approvals_satisfied, approvals_total = client.approvals_ready(dry_market)
    dry_order = client.prepare_market_buy(
        market=dry_market, direction="UP", stake_usdt=Decimal("2"), policy=None
    )
    if dry_order.body["data"].get("isFillOrKill") is not False:
        raise LiveSafetyError("Predict dry-run did not preserve partial-fill mode")
    return {
        "ok": True,
        "transport": "mihomo_127.0.0.1:17897",
        "signal_source": "binance",
        "execution_destination": "predict",
        "account_match": True,
        "auth_and_account_ms": auth_ms,
        "category_slug": slug,
        "open_market_id": market_id,
        "up_depth_levels": len(up),
        "down_depth_levels": len(down),
        "buy_approvals_satisfied": approvals_satisfied,
        "buy_approvals_total": approvals_total,
        "dry_run_signed_order": True,
        "partial_fill_mode": True,
        "order_post_performed": False,
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--live", action="store_true")
    parser.add_argument("--preflight", action="store_true")
    args = parser.parse_args()
    if args.preflight:
        print(json.dumps(preflight(), ensure_ascii=False, sort_keys=True))
        return
    run(explicit_live=args.live)


if __name__ == "__main__":
    main()
