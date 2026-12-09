#!/usr/bin/env python3
"""Collect real Binance Prediction quotes for v2 shadow selections.

This process can request a quote but has no order-submission path. It stores
only aggregate execution research fields and never writes wallet, token,
quote, transaction, or credential identifiers.
"""

from __future__ import annotations

import argparse
import json
import msvcrt
import os
import time
from collections import defaultdict
from datetime import datetime, timezone
from decimal import Decimal, ROUND_FLOOR
from pathlib import Path
from typing import Any
from btc_paths import CONTROL_DIR as BOT_DIR, DATA_DIR, LIVE_DIR

from btc_live_execution import (
    LIVE_STRATEGIES,
    LiveSafetyError,
    PilotRisk,
    build_client,
    same_market_policy_pair_allowed,
    select_wallet,
)
from btc_strategy_selector import (
    CURRENT_LIVE_CELL_STAKES,
    CURRENT_LIVE_CELLS,
    CURRENT_LIVE_CONFIRMATION_ONLY_REGIME_CELLS,
    CURRENT_LIVE_REGIME_CELLS,
    AdaptiveRegimeTracker,
    LEGACY_QUOTE_WATCHLIST_CELLS,
    LOW_PRICE_SHADOW_CELLS,
    REGIMES,
    S3_CELL,
    S3_TIMING_COHORTS,
    S3_TIMING_TARGET_PHASES,
    SELECTOR_VERSION,
    UP_POSITIVE_SHADOW_CELLS,
    UP_POSITIVE_SHADOW_POLICY,
    UP_POSITIVE_SHADOW_REGIME_CELLS,
    parse_time,
    prepare_regime_snapshot,
    price_band,
    quote_experiment_tags,
    stable_strategy_name,
)


RESEARCH_LOG = DATA_DIR / "rule_research_trades.jsonl"
SELECTOR_STATE = BOT_DIR / "logs" / "adaptive_selector_v2_state.json"
OUTPUT_LOG = BOT_DIR / "logs" / "adaptive_quote_shadow.jsonl"
OUTPUT_STATE = BOT_DIR / "logs" / "adaptive_quote_shadow_state.json"
OUTPUT_REPORT = BOT_DIR / "reports" / "adaptive_quote_shadow_report.txt"
LIVE_STATE_FILE = LIVE_DIR / "live_state.json"
LOCK_FILE = BOT_DIR / "logs" / "adaptive_quote_shadow.lock"
POLL_SECONDS = 1.0
MAX_SIGNAL_AGE_SECONDS = 20.0
SLIPPAGE_BPS = 200
QUOTE_PROTOCOL_VERSION = "live_equivalent_shadow_v29_no_s1_no_strictup30_8u"
QUOTE_RESEARCH_STAKE_USDT = Decimal("2.0")
QUOTE_LIVE_PRIMARY_STAKE_USDT = Decimal("8.0")
OPPOSITE_PROTECTION_STAKE_USDT = Decimal("2.0")
MIN_EXECUTION_SLIPPAGE_BPS = 100
MAX_EXECUTION_SLIPPAGE_BPS = 200
SHADOW_EXECUTION_MODEL = "live_pre_submit_equivalent_no_order_v1"
UP_EXECUTION_FILTER_CELL = "market_ob_taker:UP:30:0.70-0.80"
SHADOW_EXECUTION_CEILINGS = {
    "market_ob_taker:UP:30:0.55-0.69": 0.69,
    "market_ob_taker:UP:30:0.70-0.80": 0.74,
}
FINANCIALLY_ACTIVE_STATUSES = frozenset({
    "FILLED", "SETTLED", "SETTLED_WAIT_CLAIM",
    "REDEEM_SUBMITTING", "REDEEM_SUBMITTED", "REDEEMED",
})


def shadow_amount_for_record(record: dict[str, Any]) -> Decimal:
    cell_id = str(record.get("_cell_id", ""))
    regime = str(record.get("regime", "")).strip().upper()
    if (regime, cell_id) not in CURRENT_LIVE_REGIME_CELLS:
        return QUOTE_RESEARCH_STAKE_USDT
    return Decimal(str(CURRENT_LIVE_CELL_STAKES.get(
        cell_id, float(QUOTE_RESEARCH_STAKE_USDT))))


def is_current_live_record(record: dict[str, Any]) -> bool:
    return (
        str(record.get("regime", "")).strip().upper(),
        str(record.get("_cell_id", "")),
    ) in CURRENT_LIVE_REGIME_CELLS


def classify_direction_alignment(direction: Any, btc_move_pct: Any) -> str:
    """Classify whether BTC's entry move agrees with the predicted direction."""
    try:
        move = float(btc_move_pct)
    except (TypeError, ValueError):
        return "UNKNOWN"
    direction = str(direction).upper()
    if direction == "UP":
        return "ALIGNED" if move >= 0 else "CONFLICT"
    if direction == "DOWN":
        return "ALIGNED" if move <= 0 else "CONFLICT"
    return "UNKNOWN"


def cell_price_limits(cell_id: str) -> tuple[float, float] | None:
    try:
        label = cell_id.rsplit(":", 1)[-1]
        low, high = (float(value) for value in label.split("-", 1))
    except (AttributeError, TypeError, ValueError):
        return None
    return low, high


def has_execution_headroom(quote_price: float, max_price: float) -> bool:
    if quote_price <= 0:
        return False
    headroom_bps = ((max_price / quote_price) - 1) * 10000
    return headroom_bps >= MIN_EXECUTION_SLIPPAGE_BPS


def execution_slippage_bps(quote_price: float, max_price: float) -> int:
    """Mirror the live runner's dynamic 1%-2% ceiling-bounded slippage."""
    price = Decimal(str(quote_price))
    ceiling = Decimal(str(max_price))
    if price <= 0 or ceiling <= 0:
        raise LiveSafetyError("Cannot calculate shadow execution slippage")
    headroom = int(
        (((ceiling / price) - Decimal("1")) * Decimal("10000"))
        .to_integral_value(rounding=ROUND_FLOOR)
    )
    if headroom < MIN_EXECUTION_SLIPPAGE_BPS:
        raise LiveSafetyError("Quote is too close to the approved price ceiling")
    return min(MAX_EXECUTION_SLIPPAGE_BPS, headroom)


def decimal_wei(value: Any) -> float | None:
    try:
        return float(Decimal(str(value)) / (Decimal(10) ** 18))
    except (ArithmeticError, TypeError, ValueError):
        return None


def atomic_json(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(value, ensure_ascii=True, indent=2), encoding="utf-8")
    os.replace(temp, path)


def append_json(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(value, ensure_ascii=True, separators=(",", ":")) + "\n")


def load_json(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8-sig"))
        return value if isinstance(value, dict) else {}
    except (OSError, json.JSONDecodeError):
        return {}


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
        raise RuntimeError("Another quote-shadow process is active") from exc
    return handle


def snapshot_key(record: dict[str, Any]) -> tuple[Any, ...]:
    return (record.get("ts"), record.get("title"), record.get("phase"))


def prepare_record(record: dict[str, Any]) -> dict[str, Any] | None:
    return prepare_regime_snapshot(record)


def warm_tracker(path: Path, tracker: AdaptiveRegimeTracker) -> int:
    if not path.exists():
        return 0
    seen: set[tuple[Any, ...]] = set()
    with path.open("r", encoding="utf-8") as handle:
        while True:
            line = handle.readline()
            if not line:
                break
            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                continue
            prepared = prepare_record(record)
            if prepared is None:
                continue
            key = snapshot_key(prepared)
            if key in seen:
                continue
            seen.add(key)
            tracker.classify(prepared)
        return handle.tell()


def annotate_batch(records: list[dict[str, Any]],
                   tracker: AdaptiveRegimeTracker) -> list[dict[str, Any]]:
    grouped: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
    for record in records:
        grouped.setdefault(snapshot_key(record), []).append(record)
    for rows in grouped.values():
        result = tracker.classify(rows[0])
        for record in rows:
            record["_adaptive_regime"] = result["regime"]
            record["_raw_regime"] = result["raw_regime"]
            record["_regime_score"] = result["score"]
            record["_regime_trend_threshold"] = result["trend_threshold"]
            record["_regime_confirmed"] = result["confirmed"]
    return records


def first_live_order_by_market(live_state: dict[str, Any]) -> dict[str, dict[str, Any]]:
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    intents = live_state.get("intents", {}) if isinstance(live_state, dict) else {}
    for intent in intents.values():
        if not isinstance(intent, dict):
            continue
        market_id = str(intent.get("market_id", ""))
        if not market_id or intent.get("status") not in FINANCIALLY_ACTIVE_STATUSES:
            continue
        try:
            filled_usdt = Decimal(str(intent.get("filled_usdt", "0")))
        except (ArithmeticError, ValueError):
            filled_usdt = Decimal("0")
        if not intent.get("order_counted") or filled_usdt <= 0:
            continue
        grouped[market_id].append(intent)
    return {
        market_id: min(rows, key=lambda row: float(row.get("created_at", 0)))
        for market_id, rows in grouped.items()
    }


def is_confirmation_only_record(record: dict[str, Any]) -> bool:
    return (
        str(record.get("regime", "")).strip().upper(),
        str(record.get("_cell_id", "")),
    ) in CURRENT_LIVE_CONFIRMATION_ONLY_REGIME_CELLS


def is_positive_up_shadow_record(record: dict[str, Any]) -> bool:
    """Return whether a signal belongs to the frozen positive-UP cohort."""
    return (
        str(record.get("regime", "")).strip().upper(),
        str(record.get("_cell_id", "")),
    ) in UP_POSITIVE_SHADOW_REGIME_CELLS


def positive_up_shadow_policy(record: dict[str, Any]) -> str | None:
    return UP_POSITIVE_SHADOW_POLICY if is_positive_up_shadow_record(record) else None


def annotate_live_entry_role(record: dict[str, Any],
                             first_orders: dict[str, dict[str, Any]]) -> None:
    if not is_confirmation_only_record(record):
        first = first_orders.get(str(record.get("market_id", "")))
        if first is None:
            record["_live_entry_role"] = "PRIMARY"
            record["_live_entry_role_approved"] = True
            return
        try:
            policy = PilotRisk().approve_signal(
                rule=str(record.get("rule", "")),
                direction=str(record.get("dir", "")),
                phase=int(record.get("phase", 0)),
                signal_price=record.get("mp"),
                regime=record.get("regime"),
                taker=record.get("tk"),
            )
        except (LiveSafetyError, TypeError, ValueError):
            policy = None
        approved = bool(
            policy is not None
            and same_market_policy_pair_allowed(
                first.get("policy_id"), policy.policy_id
            )
        )
        record["_live_entry_role"] = (
            "APPROVED_DISTINCT_POLICY_ADDITION" if approved
            else "SAME_MARKET_DEDUP_BLOCKED"
        )
        record["_live_entry_role_approved"] = approved
        return
    first = first_orders.get(str(record.get("market_id", "")))
    try:
        first_strategy = (
            str(first.get("rule", "")),
            str(first.get("direction", "")),
            int(first.get("phase", 0)),
        ) if first else None
    except (TypeError, ValueError):
        first_strategy = None
    approved = first_strategy == ("ob", "DOWN", 60)
    record["_live_entry_role"] = (
        "SAME_DIRECTION_CONFIRMATION" if approved else "CONFIRMATION_REQUIRED"
    )
    record["_live_entry_role_approved"] = approved


def select_candidates(records: list[dict[str, Any]], selector: dict[str, Any],
                      already_seen: set[str],
                      live_state: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    first_orders = first_live_order_by_market(live_state or {})

    def is_opposite_protection(record: dict[str, Any]) -> bool:
        first = first_orders.get(str(record.get("market_id", "")))
        strategy = (
            str(record.get("rule", "")),
            str(record.get("dir", "")),
            int(record.get("phase", 0)),
        )
        return bool(
            first and strategy in LIVE_STRATEGIES
            and is_current_live_record(record)
            and str(first.get("direction", "")) != strategy[1]
        )

    plan = selector.get("plan", {}) if isinstance(selector.get("plan"), dict) else {}
    watchlist = {
        str(cell) for cell in selector.get("quote_watchlist", [])
        if isinstance(cell, str) and cell
    }
    candidates = []
    for record in records:
        if is_opposite_protection(record):
            continue
        regime = str(record.get("_adaptive_regime", "UNCERTAIN"))
        cells = plan.get(regime, []) if regime in REGIMES else []
        if record.get("_cell_id") not in cells:
            continue
        market_direction = f"{record.get('title')}|{record.get('dir')}"
        if market_direction in already_seen:
            continue
        candidates.append((cells.index(record["_cell_id"]), record, market_direction))
    # Resolve selector priority inside each market/direction before timestamp
    # ordering so near-simultaneous nested signals cannot select a lower rank.
    candidates.sort(key=lambda item: (item[2], item[0], item[1]["_dt"]))
    selected: list[dict[str, Any]] = []
    selected_by_quote_key: dict[str, dict[str, Any]] = {}
    for _, record, market_direction in candidates:
        if market_direction in already_seen:
            continue
        quote_key = f"{record.get('title')}|{record.get('_cell_id')}"
        if quote_key in already_seen:
            continue
        already_seen.add(market_direction)
        already_seen.add(quote_key)
        prepared = {
            **record,
            "_quote_sources": ["selector_plan"],
            "_up_shadow_policy": positive_up_shadow_policy(record),
            "_shadow_amount_usdt": float(shadow_amount_for_record(record)),
        }
        selected.append(prepared)
        selected_by_quote_key[quote_key] = prepared

    watched = sorted(
        (record for record in records
         if (
             not is_opposite_protection(record)
             and (
                 is_positive_up_shadow_record(record)
                 or (
                     record.get("_cell_id") in watchlist
                     and (
                         record.get("_cell_id") in LEGACY_QUOTE_WATCHLIST_CELLS
                         or record.get("_cell_id") not in UP_POSITIVE_SHADOW_CELLS
                         or is_positive_up_shadow_record(record)
                     )
                 )
             )
         )),
        key=lambda record: (record["_dt"], str(record.get("_cell_id"))),
    )
    for record in watched:
        quote_key = f"{record.get('title')}|{record.get('_cell_id')}"
        existing = selected_by_quote_key.get(quote_key)
        if existing is not None:
            existing["_quote_sources"].append("candidate_watchlist")
            if record.get("_cell_id") == UP_EXECUTION_FILTER_CELL:
                existing["_shadow_cohort"] = "up_execution_filter"
            if is_positive_up_shadow_record(record):
                existing["_up_shadow_policy"] = UP_POSITIVE_SHADOW_POLICY
            continue
        if quote_key in already_seen:
            continue
        already_seen.add(quote_key)
        prepared = {
            **record,
            "_quote_sources": ["candidate_watchlist"],
            "_shadow_cohort": (
                "up_execution_filter"
                if record.get("_cell_id") == UP_EXECUTION_FILTER_CELL
                else record.get("_shadow_cohort")
            ),
            "_up_shadow_policy": positive_up_shadow_policy(record),
            "_shadow_amount_usdt": float(shadow_amount_for_record(record)),
        }
        selected.append(prepared)
        selected_by_quote_key[quote_key] = prepared

    hedge_candidates = sorted(records, key=lambda record: record["_dt"])
    for record in hedge_candidates:
        strategy = (
            str(record.get("rule", "")),
            str(record.get("dir", "")),
            int(record.get("phase", 0)),
        )
        if strategy not in LIVE_STRATEGIES or not is_current_live_record(record):
            continue
        first = first_orders.get(str(record.get("market_id", "")))
        if not first or str(first.get("direction", "")) == strategy[1]:
            continue
        hedge_market_key = f"opposite-protection|{record.get('title')}"
        if hedge_market_key in already_seen:
            continue
        already_seen.add(hedge_market_key)
        selected.append({
            **record,
            "_quote_sources": ["opposite_protection_shadow"],
            "_shadow_cohort": "opposite_protection",
            "_shadow_amount_usdt": float(OPPOSITE_PROTECTION_STAKE_USDT),
            "_first_live_rule": str(first.get("rule", "")),
            "_first_live_direction": str(first.get("direction", "")),
            "_first_live_phase": int(first.get("phase", 0)),
            "_first_live_amount_usdt": float(first.get("amount_usdt", 0)),
        })
    for record in selected:
        annotate_live_entry_role(record, first_orders)
    return selected


def open_market_outcome(client, record: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    payload = client.prediction_markets()
    topics = payload.get("marketTopics", []) if isinstance(payload, dict) else []
    topic = next((item for item in topics if item.get("title") == "BTC Up or Down 5m"), None)
    if not topic:
        raise LiveSafetyError("BTC 5m topic is unavailable")
    market = next(
        (item for item in topic.get("markets", [])
         if item.get("tradingStatus") == "OPEN" and item.get("title") == record.get("title")),
        None,
    )
    if not market:
        raise LiveSafetyError("Signal market is no longer open")
    outcome_name = {"UP": "Up", "DOWN": "Down"}.get(str(record.get("dir")))
    outcome = next(
        (item for item in market.get("outcomes", []) if item.get("name") == outcome_name),
        None,
    )
    if not outcome or not outcome.get("tokenId"):
        raise LiveSafetyError("Signal outcome token is unavailable")
    return market, outcome


def candidate_key(record: dict[str, Any]) -> tuple[str, str, str, str, int]:
    """Return the stable key shared by raw, prepared, and live-path records."""
    try:
        phase = int(record.get("phase", 0))
    except (TypeError, ValueError):
        phase = 0
    return (
        str(record.get("ts", "")),
        str(record.get("title", "")),
        str(record.get("rule", "")),
        str(record.get("dir", record.get("direction", ""))),
        phase,
    )


def schedule_s3_timing_experiments(
    candidates: list[dict[str, Any]], already_seen: set[str],
) -> list[dict[str, Any]]:
    """Create quote-only S3 rechecks due at 110s and 105s remaining."""
    scheduled: list[dict[str, Any]] = []
    for candidate in candidates:
        if str(candidate.get("_cell_id", "")) != S3_CELL:
            continue
        try:
            source_phase = int(candidate.get("phase", 0))
            source_epoch = candidate["_dt"].timestamp()
        except (KeyError, TypeError, ValueError, AttributeError):
            continue
        for target_phase in S3_TIMING_TARGET_PHASES:
            if target_phase >= source_phase:
                continue
            key = f"timing|{candidate.get('title')}|{S3_CELL}|{target_phase}"
            if key in already_seen:
                continue
            already_seen.add(key)
            prepared = dict(candidate)
            prepared.pop("_inline_captured", None)
            prepared.update(
                _quote_sources=["timing_experiment"],
                _shadow_cohort=S3_TIMING_COHORTS[target_phase],
                _shadow_amount_usdt=float(QUOTE_RESEARCH_STAKE_USDT),
                _quote_not_before_epoch=source_epoch + (source_phase - target_phase),
                _experimental_quote_phase=target_phase,
            )
            scheduled.append(prepared)
    return scheduled


def split_due_timing_experiments(
    pending: list[dict[str, Any]], now_epoch: float | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    now_epoch = time.time() if now_epoch is None else now_epoch
    due: list[dict[str, Any]] = []
    future: list[dict[str, Any]] = []
    for candidate in pending:
        target = float(candidate.get("_quote_not_before_epoch", 0))
        (due if target <= now_epoch else future).append(candidate)
    due.sort(key=lambda candidate: float(candidate.get("_quote_not_before_epoch", 0)))
    return due, future


def finalize_experiment_tags(result: dict[str, Any]) -> dict[str, Any]:
    result["experiment_tags"] = quote_experiment_tags(result)
    return result


def quote_failure_result(record: dict[str, Any], reason: str, *,
                         capture_source: str = "live_runner",
                         live_quote_reused: bool = False) -> dict[str, Any]:
    """Build a sanitized failure row without exposing quote or wallet identifiers."""
    try:
        age = (datetime.now(timezone.utc) - record["_dt"]).total_seconds()
    except (KeyError, TypeError, ValueError):
        age = 0.0
    return finalize_experiment_tags({
        "time": datetime.now(timezone.utc).isoformat(),
        "quote_protocol_version": QUOTE_PROTOCOL_VERSION,
        "selector_version": SELECTOR_VERSION,
        "selector_effective_at": record.get("_selector_effective_at"),
        "title": record.get("title"),
        "rule": record.get("rule"),
        "direction": record.get("dir"),
        "phase": record.get("phase"),
        "experimental_quote_phase": record.get("_experimental_quote_phase"),
        "cell_id": record.get("_cell_id"),
        "shadow_cohort": record.get("_shadow_cohort") or "strategy_candidate",
        "up_shadow_policy": record.get("_up_shadow_policy"),
        "quote_sources": record.get("_quote_sources", ["selector_plan"]),
        "regime": record.get("_adaptive_regime"),
        "live_signal_regime": record.get("regime"),
        "signal_price": record.get("_price"),
        "signal_age_seconds": round(age, 3),
        "amount_usdt": float(
            record.get("_shadow_amount_usdt", shadow_amount_for_record(record))
        ),
        "capture_source": capture_source,
        "live_quote_reused": live_quote_reused,
        "status": "QUOTE_FAILED",
        "reason": str(reason)[:200],
    })


def quote_candidate(client, wallet_address: str,
                    record: dict[str, Any], *,
                    market_outcome: tuple[dict[str, Any], dict[str, Any]] | None = None,
                    quote_response: dict[str, Any] | None = None,
                    capture_source: str = "standalone_quote_shadow",
                    live_quote_reused: bool = False) -> dict[str, Any]:
    age = (datetime.now(timezone.utc) - record["_dt"]).total_seconds()
    base = {
        "time": datetime.now(timezone.utc).isoformat(),
        "quote_protocol_version": QUOTE_PROTOCOL_VERSION,
        "shadow_execution_model": SHADOW_EXECUTION_MODEL,
        "selector_version": SELECTOR_VERSION,
        "selector_effective_at": record.get("_selector_effective_at"),
        "title": record.get("title"),
        "rule": record.get("rule"),
        "direction": record.get("dir"),
        "phase": record.get("phase"),
        "experimental_quote_phase": record.get("_experimental_quote_phase"),
        "cell_id": record.get("_cell_id"),
        "shadow_cohort": record.get("_shadow_cohort") or (
            "low_price_signal"
            if record.get("_cell_id") in LOW_PRICE_SHADOW_CELLS
            else "strategy_candidate"
        ),
        "up_shadow_policy": record.get("_up_shadow_policy"),
        "quote_sources": record.get("_quote_sources", ["selector_plan"]),
        "regime": record.get("_adaptive_regime"),
        "raw_regime": record.get("_raw_regime"),
        "regime_score": record.get("_regime_score"),
        "regime_trend_threshold": record.get("_regime_trend_threshold"),
        "regime_confirmed": record.get("_regime_confirmed"),
        "signal_price": record.get("_price"),
        "live_signal_regime": record.get("regime"),
        "taker": record.get("tk"),
        "entry_btc_move_pct": record.get("btc_move_pct"),
        "direction_alignment": classify_direction_alignment(
            record.get("dir"), record.get("btc_move_pct")
        ),
        "signal_age_seconds": round(age, 3),
        "amount_usdt": float(
            record.get("_shadow_amount_usdt", shadow_amount_for_record(record))
        ),
        "first_live_rule": record.get("_first_live_rule"),
        "first_live_direction": record.get("_first_live_direction"),
        "first_live_phase": record.get("_first_live_phase"),
        "first_live_amount_usdt": record.get("_first_live_amount_usdt"),
        "live_entry_role": record.get("_live_entry_role") or (
            "CONFIRMATION_REQUIRED"
            if is_confirmation_only_record(record) else "PRIMARY"
        ),
        "live_entry_role_approved": bool(
            record.get("_live_entry_role_approved", not is_confirmation_only_record(record))
        ),
        "capture_source": capture_source,
        "live_quote_reused": live_quote_reused,
    }
    if age < 0 or age > MAX_SIGNAL_AGE_SECONDS:
        return finalize_experiment_tags({**base, "status": "SKIPPED_STALE"})
    try:
        if market_outcome is None:
            _, outcome = open_market_outcome(client, record)
        else:
            _, outcome = market_outcome
        amount = Decimal(str(base["amount_usdt"]))
        display_price = float(outcome.get("price"))
        quote = quote_response
        if quote is None:
            quote = client.quote(
                wallet_address=wallet_address,
                token_id=str(outcome["tokenId"]),
                amount_usdt=amount,
                side="BUY",
                slippage_bps=SLIPPAGE_BPS,
            )
        if str(quote.get("tokenId")) != str(outcome["tokenId"]):
            raise LiveSafetyError("Quote outcome mismatch")
        if not quote.get("quoteId") or quote.get("side") != "BUY":
            raise LiveSafetyError("Quote id or side does not match the live intent")
        expected_wei = int(amount * Decimal(10) ** 18)
        try:
            amount_in = int(quote.get("amountIn", 0))
            expire_at = int(quote.get("expireAt", 0))
        except (TypeError, ValueError, OverflowError) as exc:
            raise LiveSafetyError("Quote amount or expiry is invalid") from exc
        if amount_in != expected_wei:
            raise LiveSafetyError("Quote amount mismatch")
        if expire_at <= int(time.time() * 1000) + 750:
            raise LiveSafetyError("Quote expires too soon")
        quote_price = float(quote.get("averagePrice"))
        quote_band = price_band(quote_price)
        display_band = price_band(display_price)
        selected_band = str(record["_cell_id"]).rsplit(":", 1)[-1]
        limits = cell_price_limits(str(record["_cell_id"]))
        if limits is None:
            raise LiveSafetyError("Selected quote cell has invalid price limits")
        _, max_price = limits
        strategy = (
            str(record.get("rule", "")),
            str(record.get("dir", "")),
            int(record.get("phase", 0)),
        )
        configured_policy = None
        if record.get("_cell_id") in CURRENT_LIVE_CELLS:
            try:
                configured_policy = PilotRisk().policy_for_signal(
                    rule=strategy[0], direction=strategy[1], phase=strategy[2],
                    signal_price=record.get("mp"),
                )
            except LiveSafetyError:
                configured_policy = None
        execution_ceiling = (
            float(configured_policy.execution_max)
            if record.get("_cell_id") in CURRENT_LIVE_CELLS
            and configured_policy is not None
            else min(
                max_price,
                SHADOW_EXECUTION_CEILINGS.get(str(record.get("_cell_id")), max_price),
            )
        )
        quote_band_match = quote_band == selected_band
        display_band_match = display_band == selected_band
        signal_policy_approved = record.get("_cell_id") in CURRENT_LIVE_CELLS
        signal_policy_reason = (
            "" if signal_policy_approved
            else "Cell is not in the current live configuration"
        )
        if signal_policy_approved:
            try:
                PilotRisk().validate_signal_context(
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
            except LiveSafetyError as exc:
                signal_policy_approved = False
                signal_policy_reason = str(exc)
        quote_signal_drift_approved = True
        quote_signal_drift_reason = ""
        quote_within_execution_ceiling = quote_price <= execution_ceiling
        execution_headroom = has_execution_headroom(quote_price, execution_ceiling)
        net_shares = decimal_wei(quote.get("amountOut"))
        fee_share_qty = decimal_wei(quote.get("feeAmount"))
        if net_shares is None or net_shares <= 0:
            raise LiveSafetyError("Quote net share amount is missing or invalid")
        if fee_share_qty is None or fee_share_qty < 0:
            raise LiveSafetyError("Quote fee amount is missing or invalid")
        shadow_live_equivalent_executable = (
            display_band_match
            and quote_band_match
            and quote_within_execution_ceiling
            and execution_headroom
            and quote_signal_drift_approved
            and base["live_entry_role_approved"]
        )
        selected_slippage_bps = (
            execution_slippage_bps(quote_price, execution_ceiling)
            if shadow_live_equivalent_executable else None
        )
        # Backward-compatible alias for selector/report readers. In v18 this
        # means the same pre-submit checks as live, not a looser research gate.
        research_executable = shadow_live_equivalent_executable
        live_executable = (
            shadow_live_equivalent_executable
            and signal_policy_approved
        )
        effective_price = float(amount) / net_shares
        return finalize_experiment_tags({
            **base,
            "status": "QUOTED",
            "display_price": round(display_price, 8),
            "quote_price": round(quote_price, 8),
            "price_drift": round(quote_price - float(record["_price"]), 8),
            "signal_to_display_drift": round(display_price - float(record["_price"]), 8),
            "display_to_quote_drift": round(quote_price - display_price, 8),
            "quote_band": quote_band,
            "display_band": display_band,
            "display_matches_selected_band": display_band_match,
            "quote_matches_selected_band": quote_band_match,
            "signal_policy_approved": signal_policy_approved,
            "signal_policy_reason": signal_policy_reason,
            "quote_signal_drift": round(quote_price - float(record["_price"]), 8),
            "quote_signal_drift_approved": quote_signal_drift_approved,
            "quote_signal_drift_reason": quote_signal_drift_reason,
            "execution_ceiling": round(execution_ceiling, 8),
            "quote_within_execution_ceiling": quote_within_execution_ceiling,
            "has_execution_headroom": execution_headroom,
            "quote_contract_valid": True,
            "fee_source": "binance_quote_feeAmount",
            "pnl_source": "binance_quote_net_shares_plus_official_settlement",
            "execution_slippage_bps": selected_slippage_bps,
            "shadow_live_equivalent_executable": shadow_live_equivalent_executable,
            "research_executable": research_executable,
            "live_executable": live_executable,
            "matches_selected_band": live_executable,
            "net_shares": round(net_shares, 8),
            "fee_share_qty": round(fee_share_qty, 8),
            "effective_price_including_fee": round(effective_price, 8),
        })
    except (LiveSafetyError, TypeError, ValueError, OverflowError) as exc:
        return finalize_experiment_tags({
            **base, "status": "QUOTE_FAILED", "reason": str(exc)[:200],
        })
    except Exception as exc:
        # Keep network/client failures observable without persisting response
        # bodies that could contain account-specific details.
        return finalize_experiment_tags({
            **base,
            "status": "QUOTE_FAILED",
            "reason": f"{type(exc).__name__}: quote request failed",
        })


def read_output() -> list[dict[str, Any]]:
    if not OUTPUT_LOG.exists():
        return []
    rows = []
    for line in OUTPUT_LOG.read_text(encoding="utf-8").splitlines():
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return rows


def _write_legacy_report() -> None:
    rows = read_output()
    legacy_count = sum(
        row.get("quote_protocol_version") != QUOTE_PROTOCOL_VERSION for row in rows
    )
    rows = [
        row for row in rows
        if row.get("quote_protocol_version") == QUOTE_PROTOCOL_VERSION
    ]
    groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        groups[str(row.get("cell_id", "UNKNOWN"))].append(row)
    quoted = [row for row in rows if row.get("status") == "QUOTED"]
    display_matching = [
        row for row in quoted if row.get("display_matches_selected_band") is True
    ]
    quote_matching = [
        row for row in quoted if row.get("quote_matches_selected_band") is True
    ]
    executable = [
        row for row in quoted
        if row.get("shadow_live_equivalent_executable") is True
    ]
    average_drift = (
        sum(float(row.get("price_drift", 0)) for row in quoted) / len(quoted)
        if quoted else 0.0
    )
    lines = [
        "BTC 5 分钟自适应真实报价影子",
        "=============================",
        f"更新时间（UTC）：{datetime.now(timezone.utc).isoformat()}",
        "安全边界：只请求真实报价，不调用任何下单、领取或资金接口。",
        "口径：当前实盘与研究影子均按2U报价；信号时机、市场、方向、展示价、报价有效期、金额及1%-2%执行余量与实盘提交前路径一致。",
        "手续费：只采用币安真实报价返回的feeAmount和扣费后amountOut；缺少任一字段则报价失败，不计入收益。",
        "实盘：S5(+5分钟动量>0)、S7原样、S3 CHOP、ob UP120原条件为8U；OB90及S7冲突否决保留2U真实报价影子。",
        f"新口径尝试：{len(rows)} | 报价成功：{len(quoted)} | 影子实盘等价可执行：{len(executable)}",
        f"展示价在带内：{len(display_matching)} | 报价在带内：{len(quote_matching)} | 旧报价口径仅存档：{legacy_count}",
        f"平均报价减信号价：{average_drift:+.6f}",
        "",
        "按选择器策略分组",
    ]
    for cell, items in sorted(groups.items()):
        cell_quotes = [row for row in items if row.get("status") == "QUOTED"]
        cell_display_matches = [
            row for row in cell_quotes if row.get("display_matches_selected_band") is True
        ]
        cell_quote_matches = [
            row for row in cell_quotes if row.get("quote_matches_selected_band") is True
        ]
        cell_executable = [
            row for row in cell_quotes
            if row.get("shadow_live_equivalent_executable") is True
        ]
        drift = (
            sum(float(row.get("price_drift", 0)) for row in cell_quotes) / len(cell_quotes)
            if cell_quotes else 0.0
        )
        signal_to_display = (
            sum(float(row.get("signal_to_display_drift", 0)) for row in cell_quotes)
            / len(cell_quotes) if cell_quotes else 0.0
        )
        display_to_quote = (
            sum(float(row.get("display_to_quote_drift", 0)) for row in cell_quotes)
            / len(cell_quotes) if cell_quotes else 0.0
        )
        lines.append(
            f"- {cell}: 尝试 {len(items)}，报价成功 {len(cell_quotes)}，"
            f"展示价带内 {len(cell_display_matches)}，报价带内 {len(cell_quote_matches)}，"
            f"实盘可执行 {len(cell_executable)}，总偏差 {drift:+.6f}，"
            f"信号→展示 {signal_to_display:+.6f}，展示→报价 {display_to_quote:+.6f}"
        )
    OUTPUT_REPORT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT_REPORT.write_text("\n".join(lines) + "\n", encoding="utf-8-sig")


def summarize_opposite_protection(rows: list[dict[str, Any]]) -> dict[str, Any]:
    settled_research: dict[tuple[str, str, str, int], dict[str, Any]] = {}
    if RESEARCH_LOG.exists():
        for line in RESEARCH_LOG.read_text(encoding="utf-8").splitlines():
            try:
                row = json.loads(line)
                key = (
                    str(row.get("title", "")), str(row.get("rule", "")),
                    str(row.get("dir", "")), int(row.get("phase", 0)),
                )
            except (json.JSONDecodeError, TypeError, ValueError):
                continue
            if row.get("status") == "SETTLED" and str(
                row.get("strategy_version", "")
            ).startswith("research_v73_"):
                settled_research[key] = row

    first_live: dict[tuple[str, str, str, int], dict[str, Any]] = {}
    live_state = load_json(LIVE_STATE_FILE)
    for intent in live_state.get("intents", {}).values():
        if not isinstance(intent, dict) or not intent.get("settlement_counted"):
            continue
        try:
            key = (
                str(intent.get("market_title", "")), str(intent.get("rule", "")),
                str(intent.get("direction", "")), int(intent.get("phase", 0)),
            )
            float(intent.get("realized_pnl"))
        except (TypeError, ValueError):
            continue
        first_live[key] = intent

    settled = []
    for quote in rows:
        if not (
            quote.get("shadow_cohort") == "opposite_protection"
            and quote.get("status") == "QUOTED"
            and quote.get("live_executable") is True
        ):
            continue
        try:
            second_key = (
                str(quote.get("title", "")), str(quote.get("rule", "")),
                str(quote.get("direction", "")), int(quote.get("phase", 0)),
            )
            first_key = (
                str(quote.get("title", "")), str(quote.get("first_live_rule", "")),
                str(quote.get("first_live_direction", "")),
                int(quote.get("first_live_phase", 0)),
            )
            research = settled_research.get(second_key)
            first = first_live.get(first_key)
            stake = float(quote.get("amount_usdt", 0))
            net_shares = float(quote.get("net_shares", 0))
            fee_shares = float(quote.get("fee_share_qty", 0))
            quote_price = float(quote.get("quote_price", 0))
            first_pnl = float(first.get("realized_pnl")) if first else 0.0
        except (TypeError, ValueError):
            continue
        if research is None or first is None or stake <= 0 or net_shares <= 0:
            continue
        second_won = research.get("ok") is True
        second_pnl = net_shares - stake if second_won else -stake
        settled.append({
            "first_pnl": first_pnl,
            "second_pnl": second_pnl,
            "combined_pnl": first_pnl + second_pnl,
            "estimated_fee_usdt": fee_shares * quote_price,
        })
    attempts = [row for row in rows if row.get("shadow_cohort") == "opposite_protection"]
    quoted = [row for row in attempts if row.get("status") == "QUOTED"]
    executable = [
        row for row in quoted
        if row.get(
            "shadow_live_equivalent_executable", row.get("research_executable")
        ) is True
    ]
    return {
        "attempts": len(attempts),
        "quoted": len(quoted),
        "executable": len(executable),
        "settled": len(settled),
        "improved": sum(row["combined_pnl"] > row["first_pnl"] for row in settled),
        "losses_reduced": sum(
            row["first_pnl"] < 0 and row["combined_pnl"] > row["first_pnl"]
            for row in settled
        ),
        "wins_turned_to_losses": sum(
            row["first_pnl"] > 0 and row["combined_pnl"] < 0 for row in settled
        ),
        "loss_reduction_usdt": sum(
            max(0.0, row["combined_pnl"] - row["first_pnl"])
            for row in settled if row["first_pnl"] < 0
        ),
        "profit_sacrificed_usdt": sum(
            max(0.0, row["first_pnl"] - row["combined_pnl"])
            for row in settled if row["first_pnl"] > 0
        ),
        "first_pnl": sum(row["first_pnl"] for row in settled),
        "protection_pnl": sum(row["second_pnl"] for row in settled),
        "combined_pnl": sum(row["combined_pnl"] for row in settled),
        "estimated_fee_usdt": sum(row["estimated_fee_usdt"] for row in settled),
    }


def summarize_direction_alignment(rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Compare a possible direction-alignment gate using quote-realistic outcomes."""
    settled_research: dict[tuple[str, str, str, int], dict[str, Any]] = {}
    if RESEARCH_LOG.exists():
        for line in RESEARCH_LOG.read_text(encoding="utf-8").splitlines():
            try:
                row = json.loads(line)
                key = (
                    str(row.get("title", "")), str(row.get("rule", "")),
                    str(row.get("dir", "")), int(row.get("phase", 0)),
                )
            except (json.JSONDecodeError, TypeError, ValueError):
                continue
            if (
                row.get("status") == "SETTLED"
                and str(row.get("strategy_version", "")).startswith("research_v73_")
                and row.get("settlement_source") == "binance_resolved"
            ):
                settled_research[key] = row

    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    seen: set[tuple[str, str, str, int]] = set()
    for quote in rows:
        alignment = str(quote.get("direction_alignment", "UNKNOWN"))
        if (
            alignment not in {"ALIGNED", "CONFLICT"}
            or quote.get("status") != "QUOTED"
            or quote.get(
                "shadow_live_equivalent_executable", quote.get("live_executable")
            ) is not True
        ):
            continue
        try:
            key = (
                str(quote.get("title", "")), str(quote.get("rule", "")),
                str(quote.get("direction", "")), int(quote.get("phase", 0)),
            )
            stake = float(quote.get("amount_usdt", 0))
            net_shares = float(quote.get("net_shares", 0))
            fee_shares = float(quote.get("fee_share_qty", 0))
            quote_price = float(quote.get("quote_price", 0))
        except (TypeError, ValueError):
            continue
        if key in seen or stake <= 0 or net_shares <= 0:
            continue
        seen.add(key)
        research = settled_research.get(key)
        grouped[alignment].append({
            "settled": research is not None,
            "won": research.get("ok") is True if research else False,
            "stake": stake,
            "net_pnl": (
                net_shares - stake if research and research.get("ok") is True
                else -stake if research else 0.0
            ),
            "estimated_fee_usdt": fee_shares * quote_price,
        })

    result: dict[str, dict[str, Any]] = {}
    for alignment in ("ALIGNED", "CONFLICT"):
        attempts = grouped.get(alignment, [])
        settled = [row for row in attempts if row["settled"]]
        stake = sum(row["stake"] for row in settled)
        net_pnl = sum(row["net_pnl"] for row in settled)
        wins = sum(row["won"] for row in settled)
        result[alignment] = {
            "executable": len(attempts),
            "settled": len(settled),
            "wins": wins,
            "losses": len(settled) - wins,
            "net_pnl": net_pnl,
            "net_roi": net_pnl / stake if stake else 0.0,
            "estimated_fee_usdt": sum(
                row["estimated_fee_usdt"] for row in settled
            ),
        }
    return result


def write_report() -> None:
    all_rows = read_output()
    legacy_count = sum(
        row.get("quote_protocol_version") != QUOTE_PROTOCOL_VERSION for row in all_rows
    )
    rows = [
        row for row in all_rows
        if row.get("quote_protocol_version") == QUOTE_PROTOCOL_VERSION
    ]
    groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        group = (
            f"{row.get('shadow_cohort', 'strategy_candidate')} | "
            f"{stable_strategy_name(str(row.get('cell_id', 'UNKNOWN')))} | {row.get('amount_usdt', 0)}U"
        )
        groups[group].append(row)
    quoted = [row for row in rows if row.get("status") == "QUOTED"]
    research_executable = [
        row for row in quoted
        if row.get("shadow_live_equivalent_executable") is True
    ]
    executable = [row for row in quoted if row.get("live_executable") is True]
    over_execution_ceiling = [
        row for row in quoted
        if row.get("quote_within_execution_ceiling") is False
    ]
    policy_rejected = [
        row for row in quoted
        if row.get("signal_policy_approved") is False
    ]
    entry_role_rejected = [
        row for row in quoted
        if row.get("live_entry_role_approved") is False
    ]
    protection = summarize_opposite_protection(rows)
    alignment = summarize_direction_alignment(rows)
    average_drift = (
        sum(float(row.get("price_drift", 0)) for row in quoted) / len(quoted)
        if quoted else 0.0
    )
    lines = [
        "BTC 5分钟真实报价影子",
        "=====================",
        f"更新时间（UTC）：{datetime.now(timezone.utc).isoformat()}",
        "安全边界：影子分支只读取市场并请求或复用报价，不调用下单、领取或资金接口。",
        "采集方式：由实盘进程同源驱动；实盘候选复用提交前的同一次报价，非白名单候选只请求报价。",
        "当前实盘候选与研究影子均使用2U报价；影子按实盘提交前完整门槛判定，唯一不执行的是订单提交。",
        "手续费：来自币安真实报价feeAmount；收益使用真实报价扣费后净份额与官方结算结果计算。",
        "实盘：S5(+5分钟动量>0)、S7原样、S3 CHOP、ob UP120原条件为8U；OB90及S7冲突否决保留2U真实报价影子。",
        "UP前向组：ob UP60/UP120 0.40-0.54仅在CHOP/UNCERTAIN实盘8U；strict_up UP30及其他UP组合继续2U真实报价影子。",
        "完整复盘中UP与S1-S7 DOWN影子均固定按UNCERTAIN/UP_TREND/DOWN_TREND/CHOP四行展示，零样本不省略。",
        f"本口径尝试：{len(rows)} | 报价成功：{len(quoted)} | 影子实盘等价可执行：{len(research_executable)} | 当前实盘白名单可执行：{len(executable)} | 旧口径归档：{legacy_count}",
        f"同源采集：{sum(row.get('capture_source') == 'live_runner' for row in rows)} | 复用实盘原报价：{sum(row.get('live_quote_reused') is True for row in rows)}",
        f"报价超过执行上限：{len(over_execution_ceiling)}（仅影子，不下单）",
        f"平均报价减信号价：{average_drift:+.6f}",
        "",
        "反向2U保护影子",
        f"- 尝试 {protection['attempts']} | 报价 {protection['quoted']} | 可执行 {protection['executable']} | 已结算 {protection['settled']}",
        f"- 首单单独净收益 {protection['first_pnl']:+.4f}U | 保护腿增量 {protection['protection_pnl']:+.4f}U | 联合净收益 {protection['combined_pnl']:+.4f}U",
        f"- 改善 {protection['improved']}/{protection['settled']} 场 | 保护腿估算费用 {protection['estimated_fee_usdt']:.4f}U",
        f"- 首单亏损得到缓解 {protection['losses_reduced']} 场，共少亏 {protection['loss_reduction_usdt']:.4f}U",
        f"- 首单盈利被转成亏损 {protection['wins_turned_to_losses']} 场，共牺牲收益 {protection['profit_sacrificed_usdt']:.4f}U",
        "",
        "方向一致性过滤影子（只观察，不拦截实盘）",
        "- 定义：UP入场时BTC不低于本局开盘、DOWN入场时BTC不高于本局开盘，记为方向一致；否则记为方向冲突。",
        f"- 方向一致：可执行 {alignment['ALIGNED']['executable']} | 已结算 {alignment['ALIGNED']['settled']} | "
        f"{alignment['ALIGNED']['wins']}W/{alignment['ALIGNED']['losses']}L | "
        f"净收益 {alignment['ALIGNED']['net_pnl']:+.4f}U | ROI {alignment['ALIGNED']['net_roi'] * 100:+.2f}%",
        f"- 方向冲突：可执行 {alignment['CONFLICT']['executable']} | 已结算 {alignment['CONFLICT']['settled']} | "
        f"{alignment['CONFLICT']['wins']}W/{alignment['CONFLICT']['losses']}L | "
        f"净收益 {alignment['CONFLICT']['net_pnl']:+.4f}U | ROI {alignment['CONFLICT']['net_roi'] * 100:+.2f}%",
        "- 本统计从v9新口径开始积累；只有方向冲突组持续明显更差，才考虑加入实盘过滤。",
        "",
        "按策略、影子类型和金额分组",
    ]
    lines.insert(
        7,
        f"行情门控拒绝：{len(policy_rejected)}（仍保留真实报价影子，不会下单）",
    )
    lines.insert(
        8,
        "当前门控：S5(+5分钟动量>0)、S7原样、S3 CHOP、ob UP120原条件为8U实盘；OB90及S7冲突否决为2U影子；"
        "全部实盘对齐组每笔8U，其余研究策略保留2U真实报价影子；单市场最多48U。",
    )
    lines.insert(
        9,
        f"同市场去重拒绝：{len(entry_role_rejected)}（仍保留真实报价影子，不会下单）",
    )
    for group, items in sorted(groups.items()):
        group_quotes = [row for row in items if row.get("status") == "QUOTED"]
        group_research_executable = [
            row for row in group_quotes
            if row.get("shadow_live_equivalent_executable") is True
        ]
        group_executable = [row for row in group_quotes if row.get("live_executable") is True]
        group_over_ceiling = [
            row for row in group_quotes
            if row.get("quote_within_execution_ceiling") is False
        ]
        group_policy_rejected = [
            row for row in group_quotes
            if row.get("signal_policy_approved") is False
        ]
        drift = (
            sum(float(row.get("price_drift", 0)) for row in group_quotes)
            / len(group_quotes) if group_quotes else 0.0
        )
        lines.append(
            f"- {group}: 尝试 {len(items)}，报价 {len(group_quotes)}，"
            f"原始可执行 {len(group_research_executable)}，实盘可执行 {len(group_executable)}，"
            f"超执行上限 {len(group_over_ceiling)}，"
            f"报价减信号均值 {drift:+.6f}"
        )
        if group_policy_rejected:
            lines.append(f"  行情门控拒绝 {len(group_policy_rejected)}（仅影子）")
    OUTPUT_REPORT.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT_REPORT.write_text("\n".join(lines) + "\n", encoding="utf-8-sig")


def run_forever(*, once: bool = False) -> None:
    tracker = AdaptiveRegimeTracker()
    offset = warm_tracker(RESEARCH_LOG, tracker)
    state = load_json(OUTPUT_STATE)
    seen_list = [
        *state.get("seen_market_directions", []),
        *state.get("seen_keys", []),
    ]
    seen = set(str(item) for item in seen_list if item)
    client, env = build_client()
    wallets = client.wallets()
    entries = wallets.get("wallets") or wallets.get("data", {}).get("wallets", [])
    wallet = select_wallet(entries, env)
    wallet_address = str(wallet["walletAddress"])
    last_state_write = 0.0
    write_report()

    while True:
        if not RESEARCH_LOG.exists():
            if once:
                return
            time.sleep(POLL_SECONDS)
            continue
        size = RESEARCH_LOG.stat().st_size
        if size < offset:
            tracker = AdaptiveRegimeTracker()
            offset = warm_tracker(RESEARCH_LOG, tracker)
        raw_records = []
        with RESEARCH_LOG.open("r", encoding="utf-8") as handle:
            handle.seek(offset)
            while True:
                line = handle.readline()
                if not line:
                    break
                try:
                    prepared = prepare_record(json.loads(line))
                except json.JSONDecodeError:
                    prepared = None
                if prepared is not None:
                    raw_records.append(prepared)
            offset = handle.tell()
        if raw_records:
            selector = load_json(SELECTOR_STATE)
            annotated = annotate_batch(raw_records, tracker)
            for record in annotated:
                record["_selector_effective_at"] = selector.get("effective_at")
            live_state = load_json(LIVE_STATE_FILE)
            for record in select_candidates(annotated, selector, seen, live_state):
                result = quote_candidate(client, wallet_address, record)
                append_json(OUTPUT_LOG, result)
            write_report()
        now_monotonic = time.monotonic()
        if raw_records or now_monotonic - last_state_write >= 30:
            state = {
                "updated_at": datetime.now(timezone.utc).isoformat(),
                "mode": "QUOTE_ONLY_SHADOW",
                "quote_protocol_version": QUOTE_PROTOCOL_VERSION,
                "selector_version": SELECTOR_VERSION,
                "offset": offset,
                "seen_keys": list(seen)[-20000:],
            }
            atomic_json(OUTPUT_STATE, state)
            last_state_write = now_monotonic
        if once:
            return
        time.sleep(POLL_SECONDS)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true")
    parser.add_argument(
        "--allow-standalone", action="store_true",
        help="diagnostic fallback only; production quote collection is owned by btc_live_runner",
    )
    args = parser.parse_args()
    if not args.allow_standalone:
        raise RuntimeError(
            "Quote collection is owned by btc_live_runner; standalone collection is disabled"
        )
    lock = acquire_lock()
    try:
        run_forever(once=args.once)
    finally:
        lock.seek(0)
        msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)
        lock.close()


if __name__ == "__main__":
    main()
