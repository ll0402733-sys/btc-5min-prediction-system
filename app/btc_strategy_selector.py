#!/usr/bin/env python3
"""Read-only adaptive strategy selector for BTC 5-minute paper research.

The selector never imports live execution code, reads credentials, calls a
network API, or places orders. It periodically ranks fixed research rules and
records what it would select for future signals.
"""

from __future__ import annotations

import argparse
import json
import math
import msvcrt
import os
import statistics
import time
from collections import defaultdict, deque
from datetime import date, datetime, time as datetime_time, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable
from btc_paths import CONTROL_DIR as BOT_DIR, DATA_DIR, LIVE_DIR
from predict_shadow_evidence import PROTOCOL as PREDICT_QUOTE_PROTOCOL, stamp as evidence_stamp

RESEARCH_LOG = DATA_DIR / "rule_research_trades.jsonl"
REPORT_FILE = BOT_DIR / "reports" / "adaptive_selector_v2_report.txt"
CANDIDATE_SCORECARD_FILE = BOT_DIR / "reports" / "candidate_live_scorecard.txt"
LOW_PRICE_SHADOW_REPORT_FILE = BOT_DIR / "reports" / "low_price_up_shadow_report.txt"
DECISION_LOG = BOT_DIR / "logs" / "adaptive_selector_v2_decisions.jsonl"
SHADOW_LOG = BOT_DIR / "logs" / "adaptive_selector_v2_shadow_trades.jsonl"
STATE_FILE = BOT_DIR / "logs" / "adaptive_selector_v2_state.json"
LOCK_FILE = BOT_DIR / "logs" / "adaptive_selector.lock"
QUOTE_SHADOW_LOG = BOT_DIR / "logs" / "predict_quote_evidence.jsonl"
LIVE_JOURNAL = LIVE_DIR / "live_orders.jsonl"

REGIMES = ("UP_TREND", "DOWN_TREND", "CHOP", "UNCERTAIN")
LOOKBACK_DAYS = 14
MIN_INDEPENDENT_MARKETS = 50
TOP_K = 2
PAPER_PROVIDER_FEE_BASE = 0.018
PAPER_FEE_MODEL = "binance_empirical_1p8_profit_curve"
SWITCH_MARGIN = 0.03
WILSON_Z = 1.645  # One-sided 95% lower confidence bound.
SELECTOR_VERSION = "predict_official_quote_selector_v1"
RANKING_QUALITY = "OFFICIAL"
LIVE_NEGATIVE_MIN_SETTLED = 10
QUOTE_PILOT_MIN_SETTLED = 30
QUOTE_MIN_BAND_MATCH_RATE = 0.70
QUOTE_PROTOCOL_VERSION = "live_equivalent_shadow_v29_no_s1_no_strictup30_8u"
CURRENT_QUOTE_STAKE_USDT = 8.0
S1_CELL = "ob:DOWN:30:0.40-0.54"
S2_CELL = "ob:DOWN:120:0.55-0.69"
S3_CELL = "strict_down:DOWN:120:0.55-0.69"
S4_CELL = "ob:DOWN:60:0.40-0.54"
S5_CELL = "ob:DOWN:120:0.40-0.54"
S6_CELL = "ob:DOWN:60:0.55-0.69"
S7_CELL = "strict_down:DOWN:60:0.55-0.69"
LOW_UP_CELL = "market_ob_taker:UP:30:0.55-0.69"
LOW_UP_DRIFT_MAX = 0.02
S1_QUOTE_FLOOR = 0.50
S6_EXPERIMENT_EFFECTIVE_UTC = datetime(2026, 9, 11, 22, 39, tzinfo=timezone.utc)
S6_EXPERIMENT_DROP_PCT = -0.025
S6_EXPERIMENT_QUOTE_CEILING = 0.64
UP_POSITIVE_SHADOW_POLICY = "up_positive_7d_regime_v1"
UP_POSITIVE_SHADOW_PRICE_BANDS = (
    "0.20-0.39", "0.40-0.54", "0.55-0.69", "0.70-0.80",
)
UP_POSITIVE_SHADOW_RULES = (
    ("ob UP 120秒", "ob", 120),
    ("market_ob_taker UP 60秒", "market_ob_taker", 60),
    ("ob UP 60秒", "ob", 60),
    ("strict_up UP 60秒", "strict_up", 60),
    ("market_ob_taker UP 30秒", "market_ob_taker", 30),
    ("ob UP 30秒", "ob", 30),
    ("strict_up UP 30秒", "strict_up", 30),
    ("strict_up UP 120秒", "strict_up", 120),
)
# Frozen from the 2026-09-04 seven-day, fee-model simulation review.  The
# forward quote cohort is deliberately explicit so later reports cannot
# silently reclassify old observations after the lookback window moves.
UP_POSITIVE_SHADOW_RULE_REGIMES = {
    ("ob", 120): frozenset(REGIMES),
    ("market_ob_taker", 60): frozenset({"UP_TREND", "DOWN_TREND", "CHOP"}),
    ("ob", 60): frozenset(REGIMES),
    ("strict_up", 60): frozenset({"UP_TREND", "CHOP"}),
    ("market_ob_taker", 30): frozenset({"UNCERTAIN", "DOWN_TREND", "CHOP"}),
    ("ob", 30): frozenset({"UP_TREND", "DOWN_TREND"}),
    ("strict_up", 30): frozenset({"UNCERTAIN", "UP_TREND", "CHOP"}),
    ("strict_up", 120): frozenset({"UP_TREND", "CHOP"}),
}
UP_POSITIVE_SHADOW_CELLS = frozenset(
    f"{rule}:UP:{phase}:{band}"
    for _, rule, phase in UP_POSITIVE_SHADOW_RULES
    for band in UP_POSITIVE_SHADOW_PRICE_BANDS
)
UP_POSITIVE_SHADOW_REGIME_CELLS = frozenset(
    (regime, f"{rule}:UP:{phase}:{band}")
    for (rule, phase), regimes in UP_POSITIVE_SHADOW_RULE_REGIMES.items()
    for regime in regimes
    for band in UP_POSITIVE_SHADOW_PRICE_BANDS
)
S3_TIMING_TARGET_PHASES = (110, 105)
S3_TIMING_COHORTS = {
    phase: f"s3_timing_{phase}s" for phase in S3_TIMING_TARGET_PHASES
}
U1_CELLS = frozenset(
    f"ob:UP:60:{band}" for band in UP_POSITIVE_SHADOW_PRICE_BANDS
)
STRICT_UP_30_CHOP_LIVE_CELL = "strict_up:UP:30:0.55-0.69"
U2_LIVE_CELLS = frozenset({STRICT_UP_30_CHOP_LIVE_CELL})
STRICT_UP_60_UP_TREND_LIVE_CELL = "strict_up:UP:60:0.55-0.69"
MARKET_OB_TAKER_UP_60_LIVE_CELL = "market_ob_taker:UP:60:0.55-0.69"
OB_UP_30_LIVE_CELLS = frozenset({
    "ob:UP:30:0.40-0.54",
    "ob:UP:30:0.55-0.69",
})
CURRENT_LIVE_PRIMARY_REGIME_CELLS = frozenset({
    ("UNCERTAIN", S5_CELL),
    ("UNCERTAIN", S7_CELL),
    ("CHOP", S3_CELL),
    ("CHOP", "ob:UP:120:0.40-0.54"),
    ("UNCERTAIN", "ob:UP:120:0.40-0.54"),
    ("CHOP", "market_ob_taker:UP:30:0.55-0.69"),
    ("CHOP", "ob:UP:120:0.55-0.69"),
})
CURRENT_LIVE_CONFIRMATION_ONLY_REGIME_CELLS = frozenset()
CURRENT_LIVE_REGIME_CELLS = frozenset(
    CURRENT_LIVE_PRIMARY_REGIME_CELLS
    | CURRENT_LIVE_CONFIRMATION_ONLY_REGIME_CELLS
)
CURRENT_LIVE_CELLS = frozenset({
    cell_id for _, cell_id in CURRENT_LIVE_REGIME_CELLS
})
CURRENT_LIVE_CELL_STAKES = {
    cell_id: (2.0 if cell_id in {LOW_UP_CELL, "ob:UP:120:0.55-0.69"} else 4.0)
    for cell_id in CURRENT_LIVE_CELLS
}
LEGACY_QUOTE_WATCHLIST_CELLS = (
    S1_CELL,
    S2_CELL,
    S3_CELL,
    S4_CELL,
    S5_CELL,
    S6_CELL,
    S7_CELL,
    LOW_UP_CELL,
    "market_ob_taker:UP:30:0.70-0.80",
)
QUOTE_WATCHLIST_CELLS = tuple(dict.fromkeys((
    *LEGACY_QUOTE_WATCHLIST_CELLS,
    *sorted(UP_POSITIVE_SHADOW_CELLS),
)))
STABLE_STRATEGY_LABELS = {
    "ob:DOWN:30:0.40-0.54": "S1",
    "ob:DOWN:120:0.55-0.69": "S2",
    "strict_down:DOWN:120:0.55-0.69": "S3",
    "ob:DOWN:60:0.40-0.54": "S4",
    "ob:DOWN:120:0.40-0.54": "S5",
    "ob:DOWN:60:0.55-0.69": "S6",
    "strict_down:DOWN:60:0.55-0.69": "S7",
}
LOW_PRICE_SHADOW_CELLS = frozenset({
    LOW_UP_CELL,
})


def stable_strategy_name(cell_id: str) -> str:
    label = STABLE_STRATEGY_LABELS.get(cell_id)
    return f"{label} | {cell_id}" if label else cell_id


def quote_is_live_equivalent(row: dict[str, Any]) -> bool:
    """Read the v18 pre-submit parity gate with compatibility for test fixtures."""
    return row.get(
        "shadow_live_equivalent_executable", row.get("research_executable")
    ) is True
REGIME_VOL_WINDOW = 60
REGIME_CONFIRMATIONS = 2
REGIME_TREND_FLOOR = 0.03
REGIME_CHOP_FLOOR = 0.015
REGIME_VOL_MULTIPLIER = 1.25
PRICE_BANDS = (
    (0.20, 0.40, "0.20-0.39"),
    (0.40, 0.55, "0.40-0.54"),
    (0.55, 0.70, "0.55-0.69"),
    (0.70, 0.8000001, "0.70-0.80"),
)


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def parse_time(value: Any) -> datetime | None:
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def regime_score(record: dict[str, Any]) -> float | None:
    try:
        change_3m = float(record["regime_chg_3m"])
        change_5m = float(record["regime_chg_5m"])
    except (KeyError, TypeError, ValueError):
        return None
    return change_5m * 0.7 + change_3m * 0.3


class AdaptiveRegimeTracker:
    """Volatility-aware, two-confirmation regime classifier.

    Thresholds use only scores observed before the current snapshot. This
    preserves the selector's no-lookahead boundary in backtests and live
    quote-shadow collection.
    """

    def __init__(self) -> None:
        self.scores: deque[float] = deque(maxlen=REGIME_VOL_WINDOW)
        self.current: str | None = None
        self.pending: str | None = None
        self.pending_count = 0

    def thresholds(self) -> tuple[float, float]:
        median_score = statistics.median(self.scores) if len(self.scores) >= 10 else 0.0
        trend = max(REGIME_TREND_FLOOR, median_score * REGIME_VOL_MULTIPLIER)
        chop = min(trend * 0.5, max(REGIME_CHOP_FLOOR, median_score * 0.5))
        return trend, chop

    def classify(self, record: dict[str, Any]) -> dict[str, Any]:
        score = regime_score(record)
        trend_threshold, chop_threshold = self.thresholds()
        if score is None:
            raw = str(record.get("regime", "UNCERTAIN"))
            if raw not in REGIMES:
                raw = "UNCERTAIN"
        else:
            try:
                up_steps = int(record.get("regime_up_steps", 0))
                down_steps = int(record.get("regime_down_steps", 0))
            except (TypeError, ValueError):
                up_steps = down_steps = 0
            if score > trend_threshold and up_steps >= down_steps:
                raw = "UP_TREND"
            elif score < -trend_threshold and down_steps >= up_steps:
                raw = "DOWN_TREND"
            elif abs(score) <= chop_threshold:
                raw = "CHOP"
            else:
                raw = "UNCERTAIN"

        if raw == self.current:
            self.pending = None
            self.pending_count = 0
        else:
            if raw == self.pending:
                self.pending_count += 1
            else:
                self.pending = raw
                self.pending_count = 1
            if self.pending_count >= REGIME_CONFIRMATIONS:
                self.current = raw
                self.pending = None
                self.pending_count = 0

        confirmed = self.current or "UNCERTAIN"
        if score is not None:
            self.scores.append(abs(score))
        return {
            "regime": confirmed,
            "raw_regime": raw,
            "score": score,
            "trend_threshold": trend_threshold,
            "chop_threshold": chop_threshold,
            "confirmed": confirmed == raw,
        }


def prepare_regime_snapshot(record: dict[str, Any]) -> dict[str, Any] | None:
    """Normalize an OPEN fixed-research row for the shared regime timeline."""
    try:
        timestamp = parse_time(record.get("ts"))
        phase = int(record.get("phase"))
        price = float(record.get("mp"))
    except (TypeError, ValueError):
        return None
    if timestamp is None or price_band(price) is None:
        return None
    if record.get("status") != "OPEN":
        return None
    if not str(record.get("strategy_version", "")).startswith("research_v73_"):
        return None
    if record.get("regime") not in REGIMES:
        return None
    prepared = dict(record)
    prepared.update(_dt=timestamp, _price=price, _phase=phase)
    prepared["_cell_id"] = ":".join(
        (str(record.get("rule")), str(record.get("dir")), str(phase), price_band(price))
    )
    return prepared


def annotate_adaptive_regimes(
    records: list[dict[str, Any]],
    history: Iterable[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    tracker = AdaptiveRegimeTracker()
    snapshots: dict[tuple[Any, ...], dict[str, Any]] = {}
    source = list(history) if history is not None else records
    for record in source:
        key = (record.get("ts"), record.get("title"), record.get("phase"))
        snapshots.setdefault(key, record)
    # Older logs may not contain their original OPEN row. Keep those settled
    # rows classifiable while preferring the shared OPEN history when present.
    for record in records:
        key = (record.get("ts"), record.get("title"), record.get("phase"))
        snapshots.setdefault(key, record)
    annotations: dict[tuple[Any, ...], dict[str, Any]] = {}
    for snapshot in sorted(snapshots.values(), key=lambda item: item["_dt"]):
        key = (snapshot.get("ts"), snapshot.get("title"), snapshot.get("phase"))
        annotations[key] = tracker.classify(snapshot)
    for record in records:
        key = (record.get("ts"), record.get("title"), record.get("phase"))
        result = annotations[key]
        record["_raw_regime"] = result["raw_regime"]
        record["_adaptive_regime"] = result["regime"]
        record["_regime_score"] = result["score"]
        record["_regime_trend_threshold"] = result["trend_threshold"]
        record["_regime_chop_threshold"] = result["chop_threshold"]
        record["_regime_confirmed"] = result["confirmed"]
    return records


def price_band(price: float) -> str | None:
    for low, high, label in PRICE_BANDS:
        if low <= price < high:
            return label
    return None


def atomic_write(path: Path, text: str, *, encoding: str = "utf-8") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(text, encoding=encoding)
    os.replace(temp, path)


def append_json(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(value, ensure_ascii=True, separators=(",", ":")) + "\n")


def load_json_lines(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    rows = []
    with path.open("r", encoding="utf-8-sig") as handle:
        for line in handle:
            try:
                value = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(value, dict):
                rows.append(value)
    return rows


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
    except OSError:
        handle.close()
        raise RuntimeError("Another adaptive selector instance is already active")
    return handle


def record_identity(record: dict[str, Any]) -> tuple[Any, ...]:
    return (
        record.get("trade_id"),
        record.get("strategy_version"),
        record.get("rule"),
        record.get("dir"),
        record.get("phase"),
        record.get("title"),
    )


def load_records(path: Path = RESEARCH_LOG) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    latest: dict[tuple[Any, ...], dict[str, Any]] = {}
    regime_history: dict[tuple[Any, ...], dict[str, Any]] = {}
    with path.open("r", encoding="utf-8") as handle:
        for line in handle:
            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                continue
            snapshot = prepare_regime_snapshot(record)
            if snapshot is not None:
                key = (snapshot.get("ts"), snapshot.get("title"), snapshot.get("phase"))
                regime_history.setdefault(key, snapshot)
            try:
                timestamp = parse_time(record.get("ts"))
                price = float(record.get("mp"))
                phase = int(record.get("phase"))
                pnl = float(record.get("pnl"))
            except (TypeError, ValueError):
                continue
            if record.get("status") != "SETTLED":
                continue
            if not str(record.get("strategy_version", "")).startswith("research_v73_"):
                continue
            if record.get("regime") not in REGIMES or timestamp is None:
                continue
            band = price_band(price)
            if band is None:
                continue
            prepared = dict(record)
            prepared.update(_dt=timestamp, _price=price, _phase=phase, _pnl=pnl)
            prepared["_cell_id"] = ":".join(
                (str(record.get("rule")), str(record.get("dir")), str(phase), band)
            )
            latest[record_identity(prepared)] = prepared
    records = sorted(latest.values(), key=lambda item: item["_dt"])
    return annotate_adaptive_regimes(records, regime_history.values())


def ranking_records(records: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Keep only official Binance settlements for v2 ranking and validation."""
    return [record for record in records if settlement_quality(record) == RANKING_QUALITY]


def wilson_lower_bound(wins: int, samples: int, z: float = WILSON_Z) -> float:
    if samples <= 0:
        return 0.0
    probability = wins / samples
    denominator = 1 + z * z / samples
    center = (probability + z * z / (2 * samples)) / denominator
    adjustment = z * math.sqrt(
        probability * (1 - probability) / samples + z * z / (4 * samples * samples)
    ) / denominator
    return max(0.0, center - adjustment)


def normalized_fee_impact(price: float) -> float:
    """Return the winning-PnL reduction for a normalized one-share position.

    Live orders use strategy-specific stakes and the observed Binance fee/stake ratio is
    approximately 1.8% * (1-price) / price. Because the fee reduces the
    shares received, the winning payout loses this amount. A losing order is
    still capped at its original stake, so this impact is not deducted twice.
    """
    if not 0 < price < 1:
        raise ValueError("price must be between zero and one")
    return PAPER_PROVIDER_FEE_BASE * (1 - price) / price


def normalized_provider_fee(price: float) -> float:
    """Return the fee paid inside a normalized one-share order's stake."""
    if not 0 < price < 1:
        raise ValueError("price must be between zero and one")
    return PAPER_PROVIDER_FEE_BASE * (1 - price)


def summarize(records: Iterable[dict[str, Any]]) -> dict[str, Any]:
    rows = list(records)
    samples = len(rows)
    wins = sum(record.get("ok") is True for record in rows)
    cost = sum(record["_price"] for record in rows)
    gross_pnl = sum(record["_pnl"] for record in rows)
    estimated_fees = sum(normalized_provider_fee(record["_price"]) for record in rows)
    estimated_pnl_fee_impact = sum(
        normalized_fee_impact(record["_price"])
        for record in rows if record.get("ok") is True
    )
    avg_price = cost / samples if samples else 0.0
    win_rate = wins / samples if samples else 0.0
    gross_roi = gross_pnl / cost if cost else 0.0
    net_roi = (gross_pnl - estimated_pnl_fee_impact) / cost if cost else 0.0
    lower_win_rate = wilson_lower_bound(wins, samples)
    average_win_fee_impact = (
        sum(normalized_fee_impact(record["_price"]) for record in rows) / samples
        if samples else 0.0
    )
    conservative_fee_impact = lower_win_rate * average_win_fee_impact
    conservative_roi = (
        (lower_win_rate - avg_price - conservative_fee_impact) / avg_price
        if avg_price else -1.0
    )
    return {
        "samples": samples,
        "unique_markets": len({record.get("title") for record in rows}),
        "wins": wins,
        "losses": samples - wins,
        "win_rate": win_rate,
        "avg_price": avg_price,
        "gross_pnl": gross_pnl,
        "estimated_fees": estimated_fees,
        "estimated_pnl_fee_impact": estimated_pnl_fee_impact,
        "net_pnl": gross_pnl - estimated_pnl_fee_impact,
        "gross_roi": gross_roi,
        "net_roi": net_roi,
        "lower_win_rate": lower_win_rate,
        "conservative_roi": conservative_roi,
    }


def estimated_order_pnl(*, won: bool, stake: float, price: float) -> float:
    """Estimate order PnL using the same embedded-fee model as paper research."""
    if stake <= 0 or not 0 < price < 1:
        return 0.0
    if not won:
        return -stake
    provider_fee = stake * PAPER_PROVIDER_FEE_BASE * (1 - price) / price
    return (stake - provider_fee) / price - stake


def summarize_execution_rows(rows: Iterable[dict[str, Any]]) -> dict[str, Any]:
    items = [row for row in rows if row.get("settled") is True]
    wins = sum(row.get("won") is True for row in items)
    stake = sum(float(row.get("filled_usdt", 0)) for row in items)
    pnl = sum(float(row.get("realized_pnl", 0)) for row in items)
    return {
        "samples": len(items),
        "unique_markets": len({row.get("market_title") for row in items}),
        "wins": wins,
        "losses": len(items) - wins,
        "stake": stake,
        "net_pnl": pnl,
        "net_roi": pnl / stake if stake else 0.0,
    }


def quote_risk_metrics(rows: Iterable[dict[str, Any]]) -> dict[str, float]:
    """Return confidence and drawdown diagnostics for quote-realistic outcomes."""
    items = list(rows)
    samples = len(items)
    wins = sum(row.get("won") is True for row in items)
    lower_win_rate = wilson_lower_bound(wins, samples)
    win_returns = [
        float(row.get("estimated_net_pnl", 0)) / float(row.get("stake", 0))
        for row in items
        if row.get("won") is True and float(row.get("stake", 0)) > 0
    ]
    loss_returns = [
        float(row.get("estimated_net_pnl", 0)) / float(row.get("stake", 0))
        for row in items
        if row.get("won") is not True and float(row.get("stake", 0)) > 0
    ]
    average_win_roi = sum(win_returns) / len(win_returns) if win_returns else 0.0
    average_loss_roi = sum(loss_returns) / len(loss_returns) if loss_returns else -1.0
    conservative_roi = (
        lower_win_rate * average_win_roi
        + (1 - lower_win_rate) * average_loss_roi
        if samples else -1.0
    )
    running = peak = max_drawdown = 0.0
    for row in sorted(items, key=lambda item: str(item.get("time", ""))):
        running += float(row.get("estimated_net_pnl", 0))
        peak = max(peak, running)
        max_drawdown = max(max_drawdown, peak - running)
    return {
        "lower_win_rate": lower_win_rate,
        "conservative_roi": conservative_roi,
        "max_drawdown_usdt": max_drawdown,
    }


def load_live_execution_rows(
    research_records: Iterable[dict[str, Any]],
    path: Path = LIVE_JOURNAL,
) -> list[dict[str, Any]]:
    """Build a secret-free, settled-order view from the append-only live journal."""
    events: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for event in load_json_lines(path):
        intent_id = str(event.get("intent_id", ""))
        if intent_id:
            events[intent_id].append(event)

    research_lookup = {
        (
            str(record.get("title")), str(record.get("rule")),
            str(record.get("dir")), int(record.get("phase", 0)),
        ): record
        for record in research_records
    }
    rows = []
    for intent_id, history in events.items():
        quoting = next(
            (event for event in reversed(history) if event.get("event") == "QUOTING"),
            None,
        )
        if not quoting:
            continue
        filled = next(
            (event for event in reversed(history) if event.get("event") == "FILLED"),
            None,
        )
        quoted = next(
            (event for event in reversed(history) if event.get("event") == "QUOTED"),
            None,
        )
        submitted = next(
            (event for event in reversed(history) if event.get("event") == "SUBMITTED"),
            None,
        )
        settled = next(
            (event for event in reversed(history) if event.get("event") == "SETTLED"),
            None,
        )
        try:
            phase = int(quoting.get("phase", 0))
            fill_price = float((filled or {}).get("fill_price", 0))
            selection_price = float(
                (quoted or {}).get("quote_price")
                or quoting.get("displayed_price")
                or fill_price
            )
            requested_amount = float(
                quoting.get("amount_usdt")
                or (submitted or {}).get("amount_usdt")
                or 0
            )
            filled_usdt = float((filled or {}).get("filled_usdt", 0))
            realized_pnl = float((settled or {}).get("realized_pnl", 0))
        except (TypeError, ValueError):
            continue
        # The strategy is approved against its fresh quote. A favorable fill
        # below the lower bound still belongs to the originally approved cell.
        band = price_band(selection_price) if selection_price else None
        if band is None:
            continue
        rule = str(quoting.get("rule", ""))
        direction = str(quoting.get("direction", ""))
        title = str(quoting.get("market_title", ""))
        research = research_lookup.get((title, rule, direction, phase), {})
        rows.append({
            "intent_id": intent_id,
            "time": quoting.get("time"),
            "market_title": title,
            "cell_id": f"{rule}:{direction}:{phase}:{band}",
            "rule": rule,
            "direction": direction,
            "phase": phase,
            "price_band": band,
            "regime": research.get("_adaptive_regime", research.get("regime", "UNKNOWN")),
            "adaptive_regime": research.get(
                "_adaptive_regime", research.get("regime", "UNKNOWN")
            ),
            "raw_signal_regime": research.get("regime", "UNKNOWN"),
            "config_version": str(quoting.get("config_version", "legacy-unversioned")),
            "requested_amount_usdt": requested_amount,
            "filled_usdt": filled_usdt,
            "fill_price": fill_price,
            "selection_price": selection_price,
            "settled": settled is not None,
            "won": None if settled is None else settled.get("won") is True,
            "realized_pnl": realized_pnl,
        })
    return rows


def summarize_quote_shadow(
    research_records: Iterable[dict[str, Any]],
    path: Path = QUOTE_SHADOW_LOG,
    *,
    regime_field: str = "regime",
    required_up_shadow_policy: str | None = None,
) -> dict[tuple[str, str], dict[str, Any]]:
    official_lookup = {
        (
            str(record.get("title")), str(record.get("rule")),
            str(record.get("dir")), int(record.get("phase", 0)),
        ): record
        for record in research_records if settlement_quality(record) == RANKING_QUALITY
    }
    grouped: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for quote in load_json_lines(path):
        if quote.get("quote_protocol_version") == PREDICT_QUOTE_PROTOCOL:
            captured = evidence_stamp(quote.get("time"))
            if not utc_now().timestamp()-LOOKBACK_DAYS*86400 <= captured <= utc_now().timestamp():
                continue
            if required_up_shadow_policy is not None and quote.get("up_shadow_policy") != required_up_shadow_policy:
                continue
            cell_id = str(quote.get("cell_id", ""))
            regime = str(quote.get(regime_field) or quote.get("regime", "UNKNOWN"))
            if cell_id and regime:
                enriched = dict(quote)
                enriched["settled"] = bool(quote.get("settled") and quote.get("settlement_source") == "predict_resolved")
                grouped[(regime, cell_id)].append(enriched)
            continue
        if quote.get("quote_protocol_version") != QUOTE_PROTOCOL_VERSION:
            continue
        if (
            required_up_shadow_policy is not None
            and quote.get("up_shadow_policy") != required_up_shadow_policy
        ):
            continue
        if quote.get("shadow_cohort") == "opposite_protection":
            continue
        if quote.get("experimental_quote_phase") is not None:
            # Timed S3 re-quotes are separate experiments and must not alter
            # the base 120-second cell score.
            continue
        cell_id = str(quote.get("cell_id", ""))
        regime = str(quote.get(regime_field, "UNCERTAIN"))
        if not cell_id:
            continue
        key = (
            str(quote.get("title")), str(quote.get("rule")),
            str(quote.get("direction")), int(quote.get("phase", 0)),
        )
        settled = official_lookup.get(key)
        enriched = dict(quote)
        enriched["settled"] = settled is not None
        if settled is not None and quote.get("status") == "QUOTED":
            try:
                stake = float(quote.get("amount_usdt", 0))
                price = float(quote.get("quote_price", 0))
            except (TypeError, ValueError):
                stake = price = 0.0
            won = settled.get("ok") is True
            try:
                net_shares = float(quote.get("net_shares", 0))
            except (TypeError, ValueError):
                net_shares = 0.0
            enriched.update(
                won=won,
                stake=stake,
                estimated_net_pnl=(
                    net_shares - stake if won and net_shares > 0
                    else estimated_order_pnl(won=won, stake=stake, price=price)
                ),
            )
        grouped[(regime, cell_id)].append(enriched)

    summaries = {}
    for key, items in grouped.items():
        quoted = [row for row in items if row.get("status") == "QUOTED"]
        matching = [row for row in quoted if quote_is_live_equivalent(row)]
        settled = [row for row in matching if row.get("settled") is True]
        wins = sum(row.get("won") is True for row in settled)
        stake = sum(float(row.get("stake", 0)) for row in settled)
        pnl = sum(float(row.get("estimated_net_pnl", 0)) for row in settled)
        risk = quote_risk_metrics(settled)
        summaries[key] = {
            "attempts": len(items),
            "quoted": len(quoted),
            "band_matches": len(matching),
            "band_match_rate": len(matching) / len(quoted) if quoted else 0.0,
            "display_band_matches": sum(
                row.get("display_matches_selected_band") is True for row in quoted
            ),
            "quote_band_matches": sum(
                row.get("quote_matches_selected_band") is True for row in quoted
            ),
            "average_signal_to_display_drift": (
                sum(float(row.get("signal_to_display_drift", 0)) for row in quoted)
                / len(quoted) if quoted else 0.0
            ),
            "average_display_to_quote_drift": (
                sum(float(row.get("display_to_quote_drift", 0)) for row in quoted)
                / len(quoted) if quoted else 0.0
            ),
            "samples": len(settled),
            "unique_markets": len({row.get("predict_market_id") or row.get("title") for row in settled}),
            "avg_price": sum(float(row.get("quote_price",0)) for row in settled)/len(settled) if settled else 0.0,
            "wins": wins,
            "losses": len(settled) - wins,
            "stake": stake,
            "net_pnl": pnl,
            "net_roi": pnl / stake if stake else 0.0,
            **risk,
        }
    return summaries


def quote_experiment_tags(quote: dict[str, Any]) -> list[str]:
    """Classify optimization cohorts, including historical v16 rows."""
    cohort = str(quote.get("shadow_cohort", ""))
    if cohort in set(S3_TIMING_COHORTS.values()):
        return [cohort]
    if quote.get("status") != "QUOTED":
        return []
    tags: list[str] = []
    cell_id = str(quote.get("cell_id", ""))
    try:
        quote_price = float(quote.get("quote_price"))
        drift = float(quote.get("price_drift"))
    except (TypeError, ValueError):
        return tags
    if cell_id == LOW_UP_CELL:
        tags.append(
            "low_up_drift_le_0.02" if drift <= LOW_UP_DRIFT_MAX
            else "low_up_drift_gt_0.02"
        )
    if cell_id == S1_CELL:
        tags.append(
            "s1_quote_gte_0.50" if quote_price >= S1_QUOTE_FLOOR
            else "s1_quote_lt_0.50"
        )
    if cell_id == S6_CELL:
        quote_time = parse_time(quote.get("time"))
        if quote_time is not None and quote_time >= S6_EXPERIMENT_EFFECTIVE_UTC:
            try:
                btc_move_pct = float(quote.get("entry_btc_move_pct"))
            except (TypeError, ValueError):
                btc_move_pct = None
            if btc_move_pct is not None:
                tags.append(
                    "s6_btc_drop_ge_0.025"
                    if btc_move_pct <= S6_EXPERIMENT_DROP_PCT
                    else "s6_btc_drop_lt_0.025"
                )
            tags.append(
                "s6_quote_le_0.64"
                if quote_price <= S6_EXPERIMENT_QUOTE_CEILING
                else "s6_quote_gt_0.64"
            )
            if (btc_move_pct is not None
                    and btc_move_pct <= S6_EXPERIMENT_DROP_PCT
                    and quote_price <= S6_EXPERIMENT_QUOTE_CEILING):
                tags.append("s6_drop_ge_0.025_and_quote_le_0.64")
    return tags


def summarize_quote_experiments(
    research_records: Iterable[dict[str, Any]],
    path: Path = QUOTE_SHADOW_LOG,
) -> dict[str, dict[str, Any]]:
    """Score quote-derived and timed optimization cohorts independently."""
    official_lookup = {
        (
            str(record.get("title")), str(record.get("rule")),
            str(record.get("dir")), int(record.get("phase", 0)),
        ): record
        for record in research_records if settlement_quality(record) == RANKING_QUALITY
    }
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    seen: set[tuple[str, str, str, int, str]] = set()
    for quote in load_json_lines(path):
        if quote.get("quote_protocol_version") != QUOTE_PROTOCOL_VERSION:
            continue
        # Recompute derived tags from the persisted quote fields so a reporting
        # definition correction never requires rewriting the append-only log.
        tags = quote_experiment_tags(quote)
        for tag in tags:
            key = (
                str(quote.get("title")), str(quote.get("rule")),
                str(quote.get("direction")), int(quote.get("phase", 0)), str(tag),
            )
            if key in seen:
                continue
            seen.add(key)
            enriched = dict(quote)
            settlement = official_lookup.get(key[:4])
            enriched["settled"] = settlement is not None
            if settlement is not None and quote.get("status") == "QUOTED":
                try:
                    stake = float(quote.get("amount_usdt", 0))
                    price = float(quote.get("quote_price", 0))
                    net_shares = float(quote.get("net_shares", 0))
                except (TypeError, ValueError):
                    stake = price = net_shares = 0.0
                won = settlement.get("ok") is True
                enriched.update(
                    won=won,
                    stake=stake,
                    estimated_net_pnl=(
                        net_shares - stake if won and net_shares > 0
                        else estimated_order_pnl(won=won, stake=stake, price=price)
                    ),
                )
            grouped[str(tag)].append(enriched)

    result: dict[str, dict[str, Any]] = {}
    expected = {
        "low_up_drift_le_0.02", "low_up_drift_gt_0.02",
        "s1_quote_gte_0.50", "s1_quote_lt_0.50",
        "s6_btc_drop_ge_0.025", "s6_btc_drop_lt_0.025",
        "s6_quote_le_0.64", "s6_quote_gt_0.64",
        "s6_drop_ge_0.025_and_quote_le_0.64",
        *S3_TIMING_COHORTS.values(),
    }
    for tag in sorted(expected | set(grouped)):
        items = grouped.get(tag, [])
        quoted = [row for row in items if row.get("status") == "QUOTED"]
        executable = [row for row in quoted if quote_is_live_equivalent(row)]
        settled = [row for row in executable if row.get("settled") is True]
        wins = sum(row.get("won") is True for row in settled)
        stake = sum(float(row.get("stake", 0)) for row in settled)
        pnl = sum(float(row.get("estimated_net_pnl", 0)) for row in settled)
        result[tag] = {
            "attempts": len(items),
            "quoted": len(quoted),
            "executable": len(executable),
            "execution_rate": len(executable) / len(quoted) if quoted else 0.0,
            "samples": len(settled),
            "wins": wins,
            "losses": len(settled) - wins,
            "stake": stake,
            "net_pnl": pnl,
            "net_roi": pnl / stake if stake else 0.0,
            **quote_risk_metrics(settled),
        }
    return result


def summarize_live_path_adaptive_shadow(
    research_records: Iterable[dict[str, Any]],
    path: Path = QUOTE_SHADOW_LOG,
) -> dict[str, Any]:
    """Summarize selector-plan quotes captured by the production live process."""
    official_lookup = {
        (
            str(record.get("title")), str(record.get("rule")),
            str(record.get("dir")), int(record.get("phase", 0)),
        ): record
        for record in research_records if settlement_quality(record) == RANKING_QUALITY
    }
    attempts: list[dict[str, Any]] = []
    seen: set[tuple[str, str, str, int]] = set()
    for quote in load_json_lines(path):
        if (
            quote.get("quote_protocol_version") != QUOTE_PROTOCOL_VERSION
            or quote.get("capture_source") != "live_runner"
            or "selector_plan" not in quote.get("quote_sources", [])
            or quote.get("shadow_cohort") == "opposite_protection"
        ):
            continue
        key = (
            str(quote.get("title")), str(quote.get("rule")),
            str(quote.get("direction")), int(quote.get("phase", 0)),
        )
        if key in seen:
            continue
        seen.add(key)
        enriched = dict(quote)
        settlement = official_lookup.get(key)
        enriched["settled"] = settlement is not None
        if settlement is not None and quote.get("status") == "QUOTED":
            try:
                stake = float(quote.get("amount_usdt", 0))
                price = float(quote.get("quote_price", 0))
                net_shares = float(quote.get("net_shares", 0))
            except (TypeError, ValueError):
                stake = price = net_shares = 0.0
            won = settlement.get("ok") is True
            enriched.update(
                won=won,
                stake=stake,
                estimated_net_pnl=(
                    net_shares - stake if won and net_shares > 0
                    else estimated_order_pnl(won=won, stake=stake, price=price)
                ),
            )
        attempts.append(enriched)

    quoted = [row for row in attempts if row.get("status") == "QUOTED"]
    executable = [row for row in quoted if quote_is_live_equivalent(row)]
    settled = [row for row in executable if row.get("settled") is True]
    stake = sum(float(row.get("stake", 0)) for row in settled)
    net_pnl = sum(float(row.get("estimated_net_pnl", 0)) for row in settled)
    wins = sum(row.get("won") is True for row in settled)
    return {
        "attempts": len(attempts),
        "quoted": len(quoted),
        "quote_failures": sum(row.get("status") == "QUOTE_FAILED" for row in attempts),
        "executable": len(executable),
        "settled": len(settled),
        "wins": wins,
        "losses": len(settled) - wins,
        "stake": stake,
        "net_pnl": net_pnl,
        "net_roi": net_pnl / stake if stake else 0.0,
        "live_quote_reused": sum(row.get("live_quote_reused") is True for row in attempts),
        "shadow_only_quotes": sum(row.get("live_quote_reused") is not True for row in attempts),
    }


def combine_quote_shadow_cell(
    quote_stats: dict[tuple[str, str], dict[str, Any]], cell_id: str,
) -> dict[str, Any]:
    """Combine regime rows for one quote-only shadow cell."""
    items = [value for (regime, key), value in quote_stats.items() if key == cell_id]
    attempts = sum(int(item.get("attempts", 0)) for item in items)
    quoted = sum(int(item.get("quoted", 0)) for item in items)
    samples = sum(int(item.get("samples", 0)) for item in items)
    stake = sum(float(item.get("stake", 0)) for item in items)
    pnl = sum(float(item.get("net_pnl", 0)) for item in items)
    return {
        "attempts": attempts,
        "quoted": quoted,
        "band_matches": sum(int(item.get("band_matches", 0)) for item in items),
        "samples": samples,
        "wins": sum(int(item.get("wins", 0)) for item in items),
        "losses": sum(int(item.get("losses", 0)) for item in items),
        "stake": stake,
        "net_pnl": pnl,
        "net_roi": pnl / stake if stake else 0.0,
        "average_signal_to_display_drift": (
            sum(float(item.get("average_signal_to_display_drift", 0))
                * int(item.get("quoted", 0)) for item in items) / quoted
            if quoted else 0.0
        ),
        "average_display_to_quote_drift": (
            sum(float(item.get("average_display_to_quote_drift", 0))
                * int(item.get("quoted", 0)) for item in items) / quoted
            if quoted else 0.0
        ),
    }


def summarize_rejected_price_drop_shadow(
    research_records: Iterable[dict[str, Any]], path: Path = LIVE_JOURNAL,
) -> dict[str, Any]:
    """Score UP quotes that fell below the live floor before submission.

    These are quote-only counterfactuals. The real runner rejected them and no
    order, fee, or balance change occurred.
    """
    official_lookup = {
        (
            str(record.get("title")), str(record.get("rule")),
            str(record.get("dir")), int(record.get("phase", 0)),
        ): record
        for record in research_records if settlement_quality(record) == RANKING_QUALITY
    }
    events: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for event in load_json_lines(path):
        intent_id = str(event.get("intent_id", ""))
        if intent_id:
            events[intent_id].append(event)
    rows = []
    for history in events.values():
        quoting = next(
            (event for event in reversed(history) if event.get("event") == "QUOTING"),
            None,
        )
        rejected = next(
            (event for event in reversed(history) if event.get("event") == "REJECTED"),
            None,
        )
        if not quoting or not rejected:
            continue
        try:
            display_price = float(quoting.get("displayed_price", 0))
            quote_price = float(rejected.get("rejected_quote_price", 0))
            phase = int(quoting.get("phase", 0))
            stake = float(quoting.get("amount_usdt", 0))
        except (TypeError, ValueError):
            continue
        rule = str(quoting.get("rule", ""))
        direction = str(quoting.get("direction", ""))
        if not (
            rule == "market_ob_taker" and direction == "UP" and phase == 30
            and 0.70 <= display_price <= 0.80 and 0.55 <= quote_price < 0.70
            and abs(stake - CURRENT_QUOTE_STAKE_USDT) < 1e-9
        ):
            continue
        title = str(quoting.get("market_title", ""))
        settled = official_lookup.get((title, rule, direction, phase))
        won = None if settled is None else settled.get("ok") is True
        rows.append({
            "title": title,
            "display_price": display_price,
            "quote_price": quote_price,
            "stake": stake,
            "settled": settled is not None,
            "won": won,
            "estimated_net_pnl": (
                0.0 if settled is None
                else estimated_order_pnl(won=bool(won), stake=stake, price=quote_price)
            ),
        })
    settled_rows = [row for row in rows if row["settled"]]
    wins = sum(row["won"] is True for row in settled_rows)
    stake = sum(row["stake"] for row in settled_rows)
    pnl = sum(row["estimated_net_pnl"] for row in settled_rows)
    return {
        "attempts": len(rows),
        "samples": len(settled_rows),
        "wins": wins,
        "losses": len(settled_rows) - wins,
        "stake": stake,
        "net_pnl": pnl,
        "net_roi": pnl / stake if stake else 0.0,
        "average_display_to_quote_drift": (
            sum(row["quote_price"] - row["display_price"] for row in rows) / len(rows)
            if rows else 0.0
        ),
    }


def render_low_price_shadow_report(
    now: datetime, research_records: list[dict[str, Any]],
    quote_stats: dict[tuple[str, str], dict[str, Any]],
) -> str:
    cell_id = "market_ob_taker:UP:30:0.55-0.69"
    official = [
        row for row in ranking_records(research_records)
        if row.get("_cell_id") == cell_id
    ]
    paper = summarize(official)
    quoted = combine_quote_shadow_cell(quote_stats, cell_id)
    dropped = summarize_rejected_price_drop_shadow(research_records)
    lines = [
        "BTC 5分钟 UP低价独立影子报告",
        "============================",
        f"更新时间（UTC）：{now.isoformat()}",
        "安全边界：固定模拟和真实2U报价研究；不会提交影子订单、领取或改变实盘白名单。",
        "研究对象：market_ob_taker UP 30s。低价指所买UP Token价格0.55-0.69。",
        "分类原则：信号本来低价与报价突然跌破0.70分开统计，不合并抬高排名。",
        "",
        "A. 信号本来就在0.55-0.69（官方模拟）",
        f"- {paper['samples']}个独立市场 | {paper['wins']}W/{paper['losses']}L | "
        f"胜率 {paper['win_rate'] * 100:.2f}% | 平均价 {paper['avg_price']:.4f} | "
        f"扣费后ROI {paper['net_roi'] * 100:+.2f}% | "
        f"保守ROI {paper['conservative_roi'] * 100:+.2f}%",
        "",
        "B. 信号本来低价的2U真实报价影子（不下单）",
        f"- 尝试 {quoted['attempts']} | 报价成功 {quoted['quoted']} | "
        f"满足该影子价格带与1%余量 {quoted['band_matches']}",
        f"- 官方已结算 {quoted['samples']} | {quoted['wins']}W/{quoted['losses']}L | "
        f"估算净收益 {quoted['net_pnl']:+.4f}U | ROI {quoted['net_roi'] * 100:+.2f}%",
        f"- 信号到展示均值 {quoted['average_signal_to_display_drift']:+.4f} | "
        f"展示到2U报价均值 {quoted['average_display_to_quote_drift']:+.4f}",
        "",
        "C. 显示价原本0.70-0.80、2U报价突然跌破0.70（实盘拒绝反事实）",
        f"- 拒绝样本 {dropped['attempts']} | 官方已结算 {dropped['samples']} | "
        f"{dropped['wins']}W/{dropped['losses']}L",
        f"- 假设按拒绝报价成交：估算净收益 {dropped['net_pnl']:+.4f}U | "
        f"ROI {dropped['net_roi'] * 100:+.2f}% | "
        f"展示到报价均值 {dropped['average_display_to_quote_drift']:+.4f}",
        "",
        "启用门槛",
        "- 两类低价样本分别累计至少30个独立、官方结算、2U真实报价样本。",
        "- 只看扣费后净收益、真实可执行率和保守置信区间，不因低价本身直接启用。",
        "- 达标也只形成建议；实盘价格带不会自动修改。",
    ]
    return "\n".join(lines)


def annotate_live_evidence(
    cells: dict[str, list[dict[str, Any]]],
    live_rows: Iterable[dict[str, Any]],
) -> None:
    by_cell: dict[str, list[dict[str, Any]]] = defaultdict(list)
    by_regime_cell: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    by_raw_regime_cell: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for row in live_rows:
        by_cell[str(row.get("cell_id"))].append(row)
        by_regime_cell[
            (str(row.get("adaptive_regime", row.get("regime"))), str(row.get("cell_id")))
        ].append(row)
        by_raw_regime_cell[
            (str(row.get("raw_signal_regime", "UNKNOWN")), str(row.get("cell_id")))
        ].append(row)
    for regime, regime_cells in cells.items():
        for cell in regime_cells:
            overall = summarize_execution_rows(by_cell.get(cell["cell_id"], []))
            same_regime = summarize_execution_rows(
                by_regime_cell.get((regime, cell["cell_id"]), [])
            )
            same_raw_regime = summarize_execution_rows(
                by_raw_regime_cell.get((regime, cell["cell_id"]), [])
            )
            if overall["samples"] >= LIVE_NEGATIVE_MIN_SETTLED and overall["net_pnl"] <= 0:
                gate = "LIVE_NEGATIVE"
            elif overall["samples"] and overall["net_pnl"] <= 0:
                gate = "LIVE_CONFLICT"
            elif overall["samples"]:
                gate = "LIVE_POSITIVE"
            else:
                gate = "NO_LIVE_HISTORY"
            cell.update(
                live_gate=gate,
                live_overall=overall,
                live_same_regime=same_regime,
                live_same_raw_regime=same_raw_regime,
            )


def candidate_decision(regime: str, cell: dict[str, Any], quote: dict[str, Any]) -> str:
    if (regime, cell["cell_id"]) in CURRENT_LIVE_CONFIRMATION_ONLY_REGIME_CELLS:
        return "CURRENT_LIVE_CONFIRMATION_ONLY"
    if (regime, cell["cell_id"]) in CURRENT_LIVE_REGIME_CELLS:
        return "CURRENT_LIVE"
    if cell.get("live_gate") == "LIVE_NEGATIVE":
        recovered = (
            quote.get("samples", 0) >= QUOTE_PILOT_MIN_SETTLED
            and quote.get("net_pnl", 0) > 0
            and quote.get("conservative_roi", -1) > 0
            and quote.get("band_match_rate", 0) >= QUOTE_MIN_BAND_MATCH_RATE
        )
        return "RETEST_READY" if recovered else "DO_NOT_LIVE"
    if cell.get("live_gate") == "LIVE_CONFLICT":
        return "LIVE_CONFLICT"
    if (
        cell.get("eligible")
        and quote.get("samples", 0) >= QUOTE_PILOT_MIN_SETTLED
        and quote.get("net_pnl", 0) > 0
        and quote.get("conservative_roi", -1) > 0
        and quote.get("band_match_rate", 0) >= QUOTE_MIN_BAND_MATCH_RATE
    ):
        return "PILOT_READY"
    return "OBSERVE"


def compute_cells(records: Iterable[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    grouped: dict[tuple[str, str], dict[str, dict[str, Any]]] = defaultdict(dict)
    for record in records:
        regime = str(record.get("_adaptive_regime", record.get("regime", "UNCERTAIN")))
        key = (regime, record["_cell_id"])
        grouped[key][str(record.get("title"))] = record
    by_regime: dict[str, list[dict[str, Any]]] = {regime: [] for regime in REGIMES}
    for (regime, cell_id), independent in grouped.items():
        stats = summarize(independent.values())
        rule, direction, phase, band = cell_id.split(":", 3)
        cell = {
            "cell_id": cell_id,
            "rule": rule,
            "direction": direction,
            "phase": int(phase),
            "price_band": band,
            **stats,
        }
        cell["eligible"] = (
            stats["unique_markets"] >= MIN_INDEPENDENT_MARKETS
            and stats["net_roi"] > 0
            and stats["conservative_roi"] > 0
        )
        by_regime[regime].append(cell)
    for regime in REGIMES:
        by_regime[regime].sort(
            key=lambda cell: (cell["conservative_roi"], cell["net_roi"], cell["samples"]),
            reverse=True,
        )
    return by_regime


def choose_plan(cells: dict[str, list[dict[str, Any]]],
                previous: dict[str, list[str]] | None = None) -> dict[str, list[dict[str, Any]]]:
    previous = previous or {}
    plan: dict[str, list[dict[str, Any]]] = {}
    for regime in REGIMES:
        eligible = [cell for cell in cells.get(regime, []) if cell["eligible"]]
        by_id = {cell["cell_id"]: cell for cell in eligible}
        selected = [by_id[cell_id] for cell_id in previous.get(regime, []) if cell_id in by_id]
        selected = selected[:TOP_K]
        for challenger in eligible:
            if challenger["cell_id"] in {cell["cell_id"] for cell in selected}:
                continue
            if len(selected) < TOP_K:
                selected.append(challenger)
                continue
            weakest = min(selected, key=lambda cell: cell["conservative_roi"])
            if challenger["conservative_roi"] >= weakest["conservative_roi"] + SWITCH_MARGIN:
                selected.remove(weakest)
                selected.append(challenger)
        selected.sort(key=lambda cell: cell["conservative_roi"], reverse=True)
        plan[regime] = selected
    return plan


def choose_quote_realistic_plan(
    cells: dict[str, list[dict[str, Any]]],
    quote_stats: dict[tuple[str, str], dict[str, Any]],
    previous: dict[str, list[str]] | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """Rank the shadow plan only with executable v18 official outcomes."""
    previous = previous or {}
    plan: dict[str, list[dict[str, Any]]] = {}
    for regime in REGIMES:
        eligible: list[dict[str, Any]] = []
        for cell in cells.get(regime, []):
            quote = quote_stats.get((regime, cell["cell_id"]), {})
            if not (
                cell.get("eligible")
                and quote.get("samples", 0) >= QUOTE_PILOT_MIN_SETTLED
                and quote.get("net_pnl", 0) > 0
                and quote.get("conservative_roi", -1) > 0
                and quote.get("band_match_rate", 0) >= QUOTE_MIN_BAND_MATCH_RATE
            ):
                continue
            eligible.append({
                **cell,
                "quote_samples": int(quote.get("samples", 0)),
                "quote_net_pnl": float(quote.get("net_pnl", 0)),
                "quote_net_roi": float(quote.get("net_roi", 0)),
                "quote_conservative_roi": float(quote.get("conservative_roi", -1)),
                "quote_max_drawdown_usdt": float(quote.get("max_drawdown_usdt", 0)),
                "quote_execution_rate": float(quote.get("band_match_rate", 0)),
            })
        eligible.sort(
            key=lambda cell: (
                cell["quote_conservative_roi"], cell["quote_net_roi"],
                -cell["quote_max_drawdown_usdt"], cell["quote_samples"],
            ),
            reverse=True,
        )
        by_id = {cell["cell_id"]: cell for cell in eligible}
        selected = [
            by_id[cell_id] for cell_id in previous.get(regime, []) if cell_id in by_id
        ][:TOP_K]
        for challenger in eligible:
            if challenger["cell_id"] in {cell["cell_id"] for cell in selected}:
                continue
            if len(selected) < TOP_K:
                selected.append(challenger)
                continue
            weakest = min(selected, key=lambda cell: cell["quote_conservative_roi"])
            if (
                challenger["quote_conservative_roi"]
                >= weakest["quote_conservative_roi"] + SWITCH_MARGIN
            ):
                selected.remove(weakest)
                selected.append(challenger)
        selected.sort(key=lambda cell: cell["quote_conservative_roi"], reverse=True)
        plan[regime] = selected
    return plan


def compact_plan(plan: dict[str, list[dict[str, Any]]]) -> dict[str, list[str]]:
    return {regime: [cell["cell_id"] for cell in plan.get(regime, [])] for regime in REGIMES}


def load_state() -> dict[str, Any]:
    if not STATE_FILE.exists():
        return {}
    try:
        return json.loads(STATE_FILE.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return {}


def load_decisions() -> list[dict[str, Any]]:
    decisions = []
    if not DECISION_LOG.exists():
        return decisions
    for line in DECISION_LOG.read_text(encoding="utf-8").splitlines():
        try:
            decision = json.loads(line)
            decision["_dt"] = parse_time(decision.get("effective_at"))
        except json.JSONDecodeError:
            continue
        if decision["_dt"] is not None:
            decisions.append(decision)
    return sorted(decisions, key=lambda item: item["_dt"])


def selected_by_plan(record: dict[str, Any], plan: dict[str, list[str]]) -> bool:
    regime = str(record.get("_adaptive_regime", record.get("regime", "UNCERTAIN")))
    return record["_cell_id"] in plan.get(regime, [])


def plan_rank(record: dict[str, Any], plan: dict[str, list[str]]) -> int:
    regime = str(record.get("_adaptive_regime", record.get("regime", "UNCERTAIN")))
    try:
        return plan.get(regime, []).index(record["_cell_id"])
    except ValueError:
        return TOP_K + 1


def select_records_by_plan(records: Iterable[dict[str, Any]],
                           plan: dict[str, list[str]]) -> list[dict[str, Any]]:
    """Select at most one order per market and direction without lookahead."""
    candidates = [record for record in records if selected_by_plan(record, plan)]
    candidates.sort(key=lambda record: (record["_dt"], plan_rank(record, plan)))
    selected: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for record in candidates:
        key = (str(record.get("title")), str(record.get("dir")))
        if key in seen:
            continue
        seen.add(key)
        selected.append(record)
    return selected


def build_forward_shadow(records: list[dict[str, Any]],
                         decisions: list[dict[str, Any]]) -> list[dict[str, Any]]:
    if not decisions:
        return []
    candidates: list[tuple[dict[str, Any], dict[str, Any]]] = []
    decision_index = 0
    active = decisions[0]
    for record in records:
        if record["_dt"] < decisions[0]["_dt"]:
            continue
        while (decision_index + 1 < len(decisions)
               and decisions[decision_index + 1]["_dt"] <= record["_dt"]):
            decision_index += 1
            active = decisions[decision_index]
        if selected_by_plan(record, active.get("plan", {})):
            candidates.append((record, active))

    candidates.sort(
        key=lambda item: (
            item[0]["_dt"],
            plan_rank(item[0], item[1].get("plan", {})),
        )
    )
    selected = []
    seen: set[tuple[str, str]] = set()
    for record, active in candidates:
        market_direction = (str(record.get("title")), str(record.get("dir")))
        if market_direction in seen:
            continue
        seen.add(market_direction)
        provider_fee = normalized_provider_fee(record["_price"])
        fee_impact = (
            normalized_fee_impact(record["_price"])
            if record.get("ok") is True else 0.0
        )
        selected.append({
                "ts": record.get("ts"),
                "selector_effective_at": active.get("effective_at"),
                "title": record.get("title"),
                "regime": record.get("_adaptive_regime", record.get("regime")),
                "source_regime": record.get("regime"),
                "raw_regime": record.get("_raw_regime"),
                "regime_strength": record.get("regime_strength"),
                "regime_score": record.get("_regime_score"),
                "regime_trend_threshold": record.get("_regime_trend_threshold"),
                "regime_confirmed": record.get("_regime_confirmed"),
                "regime_chg_3m": record.get("regime_chg_3m"),
                "regime_chg_5m": record.get("regime_chg_5m"),
                "regime_reason": record.get("regime_reason"),
                "regime_up_steps": record.get("regime_up_steps"),
                "regime_down_steps": record.get("regime_down_steps"),
                "cell_id": record["_cell_id"],
                "rule": record.get("rule"),
                "direction": record.get("dir"),
                "phase": record.get("phase"),
                "price": record["_price"],
                "won": record.get("ok") is True,
                "gross_pnl": record["_pnl"],
                "fee_model": PAPER_FEE_MODEL,
                "estimated_fee": provider_fee,
                "estimated_pnl_fee": fee_impact,
            "estimated_net_pnl": record["_pnl"] - fee_impact,
        })
    return selected


def write_shadow_log(shadow: list[dict[str, Any]]) -> None:
    text = "".join(json.dumps(row, ensure_ascii=True, separators=(",", ":")) + "\n"
                   for row in shadow)
    atomic_write(SHADOW_LOG, text)


def walk_forward(records: list[dict[str, Any]]) -> tuple[dict[str, Any], dict[str, Any]]:
    if not records:
        return summarize([]), summarize([])
    first_day = records[0]["_dt"].date()
    final_day = records[-1]["_dt"].date()
    current_day = first_day + timedelta(days=7)
    selected: list[dict[str, Any]] = []
    baseline: list[dict[str, Any]] = []
    previous: dict[str, list[str]] = {}
    while current_day <= final_day:
        day_start = datetime.combine(current_day, datetime_time.min, tzinfo=timezone.utc)
        day_end = day_start + timedelta(days=1)
        train_start = day_start - timedelta(days=LOOKBACK_DAYS)
        training = [record for record in records if train_start <= record["_dt"] < day_start]
        todays = [record for record in records if day_start <= record["_dt"] < day_end]
        plan = choose_plan(compute_cells(training), previous)
        previous = compact_plan(plan)
        selected.extend(select_records_by_plan(todays, previous))
        baseline.extend(todays)
        current_day += timedelta(days=1)
    return summarize(selected), summarize(baseline)


def pct(value: float) -> str:
    return f"{value * 100:+.2f}%"


def settlement_quality(record: dict[str, Any]) -> str:
    source = str(record.get("settlement_source", "")).strip().lower()
    if source == "binance_resolved":
        return "OFFICIAL"
    if source == "next_window_reference":
        try:
            near_zero = abs(float(record.get("ch", 0))) <= 0.0001
        except (TypeError, ValueError):
            near_zero = False
        return "FALLBACK_ZERO" if near_zero else "FALLBACK"
    return "LEGACY"


def render_quality_appendix(now: datetime, records: list[dict[str, Any]]) -> list[str]:
    """Render read-only quality and live-accounting comparisons."""
    groups = {
        "Official Binance": [row for row in records if settlement_quality(row) == "OFFICIAL"],
        "Legacy unmarked": [row for row in records if settlement_quality(row) == "LEGACY"],
        "Fallback total": [row for row in records if settlement_quality(row).startswith("FALLBACK")],
        "Fallback near-zero": [row for row in records if settlement_quality(row) == "FALLBACK_ZERO"],
    }
    lines = [
        "",
        "Settlement quality appendix",
        "-----------------------------",
        "Official Binance is the primary ranking reference; fallback is diagnostic-only.",
    ]
    for label, rows in groups.items():
        stats = summarize(rows)
        lines.append(
            f"{label}: {stats['samples']} trades / {stats['unique_markets']} markets | "
            f"{stats['wins']}W/{stats['losses']}L ({stats['win_rate'] * 100:.2f}%) | "
            f"estimated net ROI {pct(stats['net_roi'])}"
        )

    aligned = [
        row for row in records
        if str(row.get("paper_accounting_version", "")).startswith("live_aligned_")
        and row.get("live_net_pnl_usdt") is not None
    ]
    if aligned:
        stake = sum(float(row.get("paper_stake_usdt", 2.0)) for row in aligned)
        fees = sum(float(row.get("estimated_fee_usdt", 0)) for row in aligned)
        net = sum(float(row.get("live_net_pnl_usdt", 0)) for row in aligned)
        wins = sum(row.get("ok") is True for row in aligned)
        lines.extend([
            "",
            "Live-aligned forward cohort",
            f"{len(aligned)} trades | {wins}W/{len(aligned)-wins}L | stake {stake:.2f} USDT | "
            f"provider fees inside stakes {fees:.4f} USDT | net PnL {net:+.4f} USDT | "
            f"ROI {net/stake*100:+.2f}%",
        ])
    else:
        lines.extend(["", "Live-aligned forward cohort: waiting for the first new settlement."])

    official_recent = [
        row for row in groups["Official Binance"]
        if row["_dt"] >= now - timedelta(days=LOOKBACK_DAYS)
    ]
    official_cells = compute_cells(official_recent)
    lines.extend(["", "Official-only candidates (same quality gate as the v2 main plan)"])
    for regime in REGIMES:
        eligible = [cell for cell in official_cells.get(regime, []) if cell["eligible"]]
        if eligible:
            lines.append(f"[{regime}] " + " ; ".join(format_cell(cell) for cell in eligible[:TOP_K]))
        else:
            top = official_cells.get(regime, [])[:1]
            detail = format_cell(top[0]) if top else "no official samples"
            lines.append(f"[{regime}] no eligible cell yet | top reference: {detail}")
    lines.extend([
        "",
        "Policy: v2 ranks only official Binance settlements; legacy and fallback stay diagnostic.",
    ])
    return lines


def format_cell(cell: dict[str, Any]) -> str:
    live_gate = cell.get("live_gate")
    gate_note = {
        "LIVE_NEGATIVE": " | historical live: NEGATIVE (deployment veto)",
        "LIVE_CONFLICT": " | historical live: conflict",
        "LIVE_POSITIVE": " | historical live: positive",
    }.get(live_gate, "")
    return (
        f"{cell['rule']} {cell['direction']} {cell['phase']}s @ {cell['price_band']} | "
        f"{cell['wins']}W/{cell['losses']}L ({cell['win_rate'] * 100:.1f}%) | "
        f"net ROI {pct(cell['net_roi'])} | conservative {pct(cell['conservative_roi'])}"
        f"{gate_note}"
    )


def render_candidate_scorecard(
    now: datetime,
    cells: dict[str, list[dict[str, Any]]],
    plan: dict[str, list[dict[str, Any]]],
    live_rows: list[dict[str, Any]],
    quote_stats: dict[tuple[str, str], dict[str, Any]],
) -> str:
    decisions_cn = {
        "CURRENT_LIVE": "当前实盘，按新金额批次继续观察",
        "CURRENT_LIVE_CONFIRMATION_ONLY": "当前实盘确认单专用，不允许独立首单",
        "DO_NOT_LIVE": "不建议实盘：历史实盘达到否决门槛且净收益不正",
        "RETEST_READY": "可2U重新验证：新真实报价样本已达到复验门槛",
        "LIVE_CONFLICT": "历史实盘冲突：继续影子观察",
        "PILOT_READY": "可小额验证：仍需人工确认后才能修改白名单",
        "OBSERVE": "继续观察：证据不足",
    }
    selected_ids = {
        (regime, cell["cell_id"])
        for regime, selected in plan.items() for cell in selected
    }
    candidates: dict[tuple[str, str], dict[str, Any]] = {}
    for regime, regime_cells in cells.items():
        for cell in regime_cells[:3]:
            candidates[(regime, cell["cell_id"])] = cell
        for cell in regime_cells:
            if (
                (regime, cell["cell_id"]) in CURRENT_LIVE_REGIME_CELLS
                or cell["cell_id"] in QUOTE_WATCHLIST_CELLS
                or cell.get("live_gate") == "LIVE_NEGATIVE"
            ):
                candidates[(regime, cell["cell_id"])] = cell

    lines = [
        "BTC 5分钟候选策略证据总表",
        "==========================",
        f"更新时间（UTC）：{now.isoformat()}",
        "用途：同时核对官方模拟、真实报价影子和历史实盘；本报告不会修改实盘白名单。",
        f"历史实盘否决：同一 rule+direction+phase+价格带至少 {LIVE_NEGATIVE_MIN_SETTLED} 笔已结算且累计净收益不正。",
        f"小额验证门槛：至少 {QUOTE_PILOT_MIN_SETTLED} 个按2U真实报价且满足实盘价格与执行余量、"
        f"官方结算的样本；可执行率至少 {QUOTE_MIN_BAND_MATCH_RATE * 100:.0f}%，"
        "净收益和95%保守ROI均为正。",
        "注意：影子选择用于继续采样；历史实盘否决只阻止推荐，不停止模拟研究。",
        "",
        "候选证据",
        "--------",
    ]
    for (regime, cell_id), cell in sorted(
        candidates.items(),
        key=lambda item: (REGIMES.index(item[0][0]), -item[1]["conservative_roi"]),
    ):
        quote = quote_stats.get((regime, cell_id), {})
        live = cell.get("live_overall", summarize_execution_rows([]))
        live_regime = cell.get("live_same_regime", summarize_execution_rows([]))
        live_raw_regime = cell.get("live_same_raw_regime", summarize_execution_rows([]))
        decision = candidate_decision(regime, cell, quote)
        marker = " [影子入选]" if (regime, cell_id) in selected_ids else ""
        lines.extend([
            f"[{regime}] {stable_strategy_name(cell_id)}{marker}",
            f"  官方模拟：{cell['samples']}个市场，{cell['wins']}W/{cell['losses']}L，"
            f"胜率 {cell['win_rate'] * 100:.2f}%，净ROI {pct(cell['net_roi'])}，"
            f"保守ROI {pct(cell['conservative_roi'])}",
            f"  真实报价影子：尝试 {quote.get('attempts', 0)}，实盘可执行 {quote.get('band_matches', 0)}，"
            f"已结算 {quote.get('samples', 0)}，{quote.get('wins', 0)}W/{quote.get('losses', 0)}L，"
            f"估算净ROI {pct(float(quote.get('net_roi', 0)))}，"
            f"保守ROI {pct(float(quote.get('conservative_roi', -1)))}，"
            f"最大回撤 {float(quote.get('max_drawdown_usdt', 0)):.4f}U",
            f"  报价诊断：展示价带内 {quote.get('display_band_matches', 0)}，"
            f"报价带内 {quote.get('quote_band_matches', 0)}，"
            f"信号→展示 {float(quote.get('average_signal_to_display_drift', 0)):+.4f}，"
            f"展示→报价 {float(quote.get('average_display_to_quote_drift', 0)):+.4f}",
            f"  历史实盘（全行情）：{live['samples']}笔，{live['wins']}W/{live['losses']}L，"
            f"净收益 {live['net_pnl']:+.4f}U，ROI {pct(live['net_roi'])}",
            f"  历史实盘（同自适应状态）：{live_regime['samples']}笔，"
            f"{live_regime['wins']}W/{live_regime['losses']}L，"
            f"净收益 {live_regime['net_pnl']:+.4f}U，ROI {pct(live_regime['net_roi'])}",
            f"  历史实盘（同原始信号状态）：{live_raw_regime['samples']}笔，"
            f"{live_raw_regime['wins']}W/{live_raw_regime['losses']}L，"
            f"净收益 {live_raw_regime['net_pnl']:+.4f}U，ROI {pct(live_raw_regime['net_roi'])}",
            f"  结论：{decisions_cn[decision]}",
            "",
        ])

    lines.extend(["实盘配置批次与金额", "----------------"])
    cohorts: dict[tuple[str, str, float], list[dict[str, Any]]] = defaultdict(list)
    for row in live_rows:
        cohorts[(
            str(row.get("config_version", "legacy-unversioned")),
            str(row.get("cell_id", "UNKNOWN")),
            float(row.get("requested_amount_usdt", 0)),
        )].append(row)
    for (version, cell_id, amount), items in sorted(cohorts.items()):
        stats = summarize_execution_rows(items)
        if not stats["samples"]:
            continue
        times = sorted(str(item.get("time", "")) for item in items if item.get("time"))
        period = f"{times[0][:10]} 至 {times[-1][:10]}" if times else "时间未知"
        lines.append(
            f"- {version} | {stable_strategy_name(cell_id)} | 请求 {amount:g}U | {period} | "
            f"{stats['samples']}笔 {stats['wins']}W/{stats['losses']}L | "
            f"净收益 {stats['net_pnl']:+.4f}U | ROI {pct(stats['net_roi'])}"
        )
    if not any(summarize_execution_rows(items)["samples"] for items in cohorts.values()):
        lines.append("尚无已结算实盘批次。")
    lines.extend([
        "",
        "状态定义",
        "--------",
        "- 当前实盘：已经在白名单中，仅按对应金额批次评估。",
        "- 不建议实盘：历史真实成交达到否决门槛且累计净收益不正。",
        "- 历史实盘冲突：真实样本为负但尚未达到否决样本量。",
        "- 可小额验证：只表示证据达到候选门槛，不会自动下单。",
        "- 继续观察：模拟继续运行，等待更多真实报价或官方结算样本。",
    ])
    return "\n".join(lines)


def render_report(now: datetime, records: list[dict[str, Any]],
                  cells: dict[str, list[dict[str, Any]]],
                  plan: dict[str, list[dict[str, Any]]],
                  shadow: list[dict[str, Any]],
                  walk_selected: dict[str, Any], walk_baseline: dict[str, Any],
                  quality_records: list[dict[str, Any]]) -> str:
    recent_start = now - timedelta(days=LOOKBACK_DAYS)
    shadow_stats = summarize([
        {"_price": row["price"], "_pnl": row["gross_pnl"], "ok": row["won"],
         "title": row["title"]}
        for row in shadow
    ])
    live_path_shadow = summarize_live_path_adaptive_shadow(quality_records)
    experiments = summarize_quote_experiments(quality_records)
    lines = [
        "BTC 5分钟自适应策略选择器（影子模式）",
        "====================================",
        f"更新时间（UTC）：{now.isoformat()}",
        "安全边界：只读取模拟研究日志；不读取密钥、不访问网络、不修改或提交实盘订单。",
        f"训练窗口：最近 {LOOKBACK_DAYS} 天；每组最少 {MIN_INDEPENDENT_MARKETS} 个独立市场；最多选择 {TOP_K} 个策略。",
        "成本假设：按实盘校准的币安价格相关手续费曲线计算；v18真实报价影子统一采用2U；"
        f"切换门槛：保守ROI至少领先 {SWITCH_MARGIN * 100:.1f} 个百分点。",
        "执行范围：研究信号按信号价视为全部成交；FOK零成交、部分成交和滑点仅在实盘执行统计中衡量。",
        "当前排名口径：只使用v18实盘等价报价可执行且官方结算的结果；信号价模拟只作为诊断参考。",
        f"排名准入：至少 {QUOTE_PILOT_MIN_SETTLED} 个已结算样本、可执行率至少 "
        f"{QUOTE_MIN_BAND_MATCH_RATE * 100:.0f}%、净收益和95%保守ROI均为正。",
        f"可用固定研究记录：{len(records)} 条；独立市场：{len({row.get('title') for row in records})} 个。",
        f"本轮训练起点：{recent_start.isoformat()}",
        "",
        "当前影子选择方案",
        "----------------",
    ]
    for regime in REGIMES:
        lines.append(f"[{regime}]")
        selected = plan.get(regime, [])
        if not selected:
            lines.append("  不交易：没有策略通过样本量、成本和95%保守收益门槛。")
        else:
            lines.extend(
                f"  {index}. {stable_strategy_name(cell['cell_id'])} | "
                f"报价样本 {cell['quote_samples']} | ROI {pct(cell['quote_net_roi'])} | "
                f"保守ROI {pct(cell['quote_conservative_roi'])} | "
                f"最大回撤 {cell['quote_max_drawdown_usdt']:.4f}U"
                for index, cell in enumerate(selected, 1)
            )
        alternatives = [cell for cell in cells.get(regime, []) if cell["eligible"]
                        and cell["cell_id"] not in {item["cell_id"] for item in selected}]
        if alternatives:
            lines.append("  信号价模拟参考（不参与当前排名）：" + format_cell(alternatives[0]))
        lines.append("")
    lines.extend([
        "历史滚动样本外验证",
        "------------------",
        f"选择器：{walk_selected['samples']} 笔，{walk_selected['wins']}W/{walk_selected['losses']}L，"
        f"胜率 {walk_selected['win_rate'] * 100:.2f}%，估算净ROI {pct(walk_selected['net_roi'])}。",
        f"全部固定研究信号基准：{walk_baseline['samples']} 笔，"
        f"胜率 {walk_baseline['win_rate'] * 100:.2f}%，估算净ROI {pct(walk_baseline['net_roi'])}。",
        "注意：历史滚动结果用于筛查，不等于未来真实收益。",
        "",
        "启用后的未来影子表现",
        "--------------------",
    ])
    if shadow:
        lines.append(
            f"{shadow_stats['samples']} 笔，{shadow_stats['wins']}W/{shadow_stats['losses']}L，"
            f"胜率 {shadow_stats['win_rate'] * 100:.2f}%，估算净ROI {pct(shadow_stats['net_roi'])}。"
        )
    else:
        lines.append("尚无未来样本。首次选择方案已经记录，后续新结算信号才计入这里。")
    lines.extend([
        "",
        "同源实盘链路影子（v18新口径）",
        "----------------------------",
        "该口径由实盘进程驱动；实盘候选复用同一次提交前报价。S5(+5分钟动量>0)、S7原样、S3 CHOP、ob UP120原条件为8U实盘；OB90及S7冲突否决保留2U真实报价影子，其余单元也只做真实报价影子。",
        "状态口径分列：原始信号状态来自实盘信号；自适应状态由选择器重算，两者可能不同，不再表述为同一状态。",
    ])
    if live_path_shadow["attempts"]:
        lines.extend([
            f"尝试 {live_path_shadow['attempts']} | 报价 {live_path_shadow['quoted']} | "
            f"报价失败 {live_path_shadow['quote_failures']} | 原始可执行 {live_path_shadow['executable']}",
            f"复用实盘原报价 {live_path_shadow['live_quote_reused']} | "
            f"非白名单影子报价 {live_path_shadow['shadow_only_quotes']}",
            f"官方已结算 {live_path_shadow['settled']} | "
            f"{live_path_shadow['wins']}W/{live_path_shadow['losses']}L | "
            f"估算净收益 {live_path_shadow['net_pnl']:+.4f}U | "
            f"ROI {pct(live_path_shadow['net_roi'])}",
        ])
    else:
        lines.append("等待实盘进程捕获第一条新自适应信号；旧口径不混入本统计。")
    experiment_names = {
        "low_up_drift_le_0.02": "低价UP，最终报价－信号价≤0.02",
        "low_up_drift_gt_0.02": "低价UP，最终报价－信号价>0.02（对照）",
        "s1_quote_gte_0.50": "S1，实际报价≥0.50",
        "s1_quote_lt_0.50": "S1，实际报价<0.50（对照）",
        "s6_btc_drop_ge_0.025": "S6，BTC跌幅≥0.025%",
        "s6_btc_drop_lt_0.025": "S6，BTC跌幅<0.025%（对照）",
        "s6_quote_le_0.64": "S6，实际报价≤0.64",
        "s6_quote_gt_0.64": "S6，实际报价>0.64（对照）",
        "s6_drop_ge_0.025_and_quote_le_0.64": "S6，BTC跌幅≥0.025%且实际报价≤0.64",
        "s3_timing_110s": "S3，在剩余110秒重新报价",
        "s3_timing_105s": "S3，在剩余105秒重新报价",
    }
    lines.extend(["", "优化影子组", "----------"])
    for tag in experiment_names:
        item = experiments[tag]
        lines.append(
            f"- {experiment_names[tag]}：尝试 {item['attempts']}，可执行 {item['executable']}，"
            f"官方已结算 {item['samples']}，{item['wins']}W/{item['losses']}L，"
            f"净收益 {item['net_pnl']:+.4f}U，ROI {pct(item['net_roi'])}，"
            f"保守ROI {pct(item['conservative_roi'])}，最大回撤 {item['max_drawdown_usdt']:.4f}U"
        )
    lines.extend([
        "",
        "部署规则",
        "--------",
        "- 影子选择结果不会自动改变实盘白名单。",
        "- 至少运行7至14天或累计300个独立未来市场后，再比较固定策略与选择器。",
        "- 实盘启用前必须单独审计手续费、最大回撤、状态稳定性和同市场相关订单。",
        "",
    ])
    lines.extend(render_quality_appendix(now, quality_records))
    return "\n".join(lines)


def load_predict_live_rows() -> list[dict[str, Any]]:
    try:state=json.loads((LIVE_DIR/'predict_live_state.json').read_text(encoding='utf-8-sig'))
    except (OSError,ValueError):return []
    output=[]
    for row in state.get('intents',{}).values():
        band=price_band(float(row.get('signal_price') or 0))
        if band is None:continue
        regime=row.get('signal_regime','UNKNOWN')
        output.append(dict(cell_id=f"{row.get('rule')}:{row.get('direction')}:{row.get('phase')}:{band}",
                           time=datetime.fromtimestamp(row.get('created_at',0),timezone.utc).isoformat(),
                           market_title=row.get('market_title'),regime=regime,adaptive_regime=regime,
                           raw_signal_regime=regime,config_version=row.get('config_version'),
                           requested_amount_usdt=float(row.get('reserved_usdt') or 0),
                           filled_usdt=float(row.get('matched_cost_usdt') or 0),
                           settled=row.get('status')=='SETTLED',won=row.get('outcome_resolution')=='WON',
                           realized_pnl=float(row.get('realized_pnl_usdt') or 0)))
    return output

def render_predict_selector_report(now,cells,compact,fresh):
    lines=['BTC 5分钟Predict策略选择器（影子模式）',now.isoformat(),
           f'证据文件：{QUOTE_SHADOW_LOG}；新鲜={fresh}',
           '排名：最近14天Predict官方结果、市场费用、捕获时行情分类；每市场/规则单元取第一条报价。',
           '收益是假设全额成交，不是账户利润；所有选择只影响研究，不会修改实盘白名单。',
           f'准入：至少{MIN_INDEPENDENT_MARKETS}个独立市场、报价带与上限合格率至少70%、净收益与95%保守ROI均为正。',
           '旧Binance信号价未来影子账本保留为历史参考，本报告不继续按旧费用模型改写它。']
    for regime,values in cells.items():
        lines.append('\n'+regime+'：'+(', '.join(compact[regime]) or 'NO_TRADE'))
        for c in values:lines.append(format_cell(c)+f" | 独立市场={c['unique_markets']} | 报价准入率={c['band_match_rate']:.1%}")
    return '\n'.join(lines)+'\n'

def run_once() -> None:
    now = utc_now()
    quality_records = load_records()
    records = ranking_records(quality_records)
    if not records:
        raise RuntimeError(f"No settled research records found in {RESEARCH_LOG}")
    training_start = now - timedelta(days=LOOKBACK_DAYS)
    training = [record for record in records if training_start <= record["_dt"] <= now]
    state = load_state()
    previous = state.get("plan", {}) if isinstance(state.get("plan"), dict) else {}
    quote_stats = summarize_quote_shadow(quality_records)
    cells = {regime: [] for regime in REGIMES}
    for (regime, cell_id), q in quote_stats.items():
        if regime not in cells: continue
        rule, direction, phase, band = cell_id.split(":",3)
        cells[regime].append({**q,"cell_id":cell_id,"rule":rule,"direction":direction,"phase":int(phase),"price_band":band,
                              "win_rate":q["wins"]/q["samples"] if q["samples"] else 0.0,
                              "eligible":q["unique_markets"]>=MIN_INDEPENDENT_MARKETS and q["net_pnl"]>0 and q["conservative_roi"]>0})
    for values in cells.values():values.sort(key=lambda c:c['conservative_roi'],reverse=True)
    live_rows = load_predict_live_rows()
    annotate_live_evidence(cells, live_rows)
    plan = choose_quote_realistic_plan(cells, quote_stats, previous)
    evidence_fresh = QUOTE_SHADOW_LOG.exists() and time.time()-QUOTE_SHADOW_LOG.stat().st_mtime < 180
    if not evidence_fresh:plan={regime: [] for regime in REGIMES}
    compact = compact_plan(plan)
    decision = {
        "effective_at": now.isoformat(),
        "mode": "SHADOW_ONLY",
        "selector_version": SELECTOR_VERSION,
        "ranking_quality": RANKING_QUALITY,
        "ranking_basis": "predict_official_quote_full_fill_estimate",
        "quote_evidence_fresh": evidence_fresh,
        "regime_confirmations": REGIME_CONFIRMATIONS,
        "regime_volatility_window": REGIME_VOL_WINDOW,
        "one_order_per_market_direction": True,
        "lookback_days": LOOKBACK_DAYS,
        "minimum_independent_markets": MIN_INDEPENDENT_MARKETS,
        "estimated_fee_model": "predict_official_buy_share_fee",
        "provider_fee_base": None,
        "switch_margin": SWITCH_MARGIN,
        "plan": compact,
        "quote_watchlist": list(QUOTE_WATCHLIST_CELLS),
    }
    append_json(DECISION_LOG, decision)
    state_value = {**decision, "updated_at": now.isoformat()}
    atomic_write(STATE_FILE, json.dumps(state_value, ensure_ascii=True, indent=2) + "\n")
    report = render_predict_selector_report(now,cells,compact,evidence_fresh)
    atomic_write(REPORT_FILE, report, encoding="utf-8-sig")
    scorecard = render_candidate_scorecard(now, cells, plan, live_rows, quote_stats)
    scorecard = scorecard.replace("官方模拟：", "Predict官方结算报价：")
    atomic_write(CANDIDATE_SCORECARD_FILE, scorecard, encoding="utf-8-sig")
    low_price_report = '\n'.join(["Predict低价UP报价证据（假设全额成交）",now.isoformat(),*[
        f"{regime} {cell_id}: {q['samples']} settled, net={q['net_pnl']:+.4f}U, ROI={q['net_roi']:+.2%}"
        for (regime,cell_id),q in quote_stats.items() if cell_id==LOW_UP_CELL]])+'\n'
    atomic_write(LOW_PRICE_SHADOW_REPORT_FILE, low_price_report, encoding="utf-8-sig")
    print(f"[SHADOW SELECTOR] updated | Predict quote groups={len(quote_stats)} | evidence_fresh={evidence_fresh}")
    for regime in REGIMES:
        selected = ", ".join(compact[regime]) or "NO_TRADE"
        print(f"  {regime}: {selected}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true", help="Run one read-only selection cycle")
    parser.add_argument("--interval-hours", type=float, default=6.0)
    args = parser.parse_args()
    if args.interval_hours <= 0:
        raise SystemExit("--interval-hours must be positive")
    lock_handle = acquire_lock()
    try:
        while True:
            if not args.once:
                saved_state=load_state()
                previous_run = parse_time(saved_state.get("updated_at")) if saved_state.get('selector_version')==SELECTOR_VERSION else None
                if previous_run is not None:
                    due_at = previous_run.timestamp() + args.interval_hours * 3600
                    delay = max(0.0, due_at - time.time())
                    if delay > 0:
                        print(
                            f"[SHADOW SELECTOR] next update in {delay / 3600:.2f}h",
                            flush=True,
                        )
                        time.sleep(delay)
            try:
                run_once()
            except Exception as exc:
                print(f"[SHADOW SELECTOR ERROR] {type(exc).__name__}: {exc}", flush=True)
                if args.once:
                    raise
            if args.once:
                break
            time.sleep(args.interval_hours * 3600)
    finally:
        lock_handle.seek(0)
        msvcrt.locking(lock_handle.fileno(), msvcrt.LK_UNLCK, 1)
        lock_handle.close()


if __name__ == "__main__":
    main()
