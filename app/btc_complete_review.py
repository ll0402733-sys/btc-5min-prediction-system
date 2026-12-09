#!/usr/bin/env python3
"""Generate one complete, fixed-scope review for the BTC 5-minute system.

The report is read-only except for its own output file. It deliberately keeps
logger, simulations, quote shadow, adaptive selection, and official live
execution separate so overlapping evidence is never added together.
"""

from __future__ import annotations

import argparse
import ast
import csv
import json
import os
import subprocess
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable
from zoneinfo import ZoneInfo

import btc_quote_shadow as quote_shadow
import btc_price_reversal_shadow as reversal_shadow
import btc_strategy_selector as selector
from btc_prediction_bot import PAPER_ACCOUNTING_VERSION
from btc_live_execution import (
    ARM_FILE,
    ARM_PHRASE,
    KILL_FILE,
    LIVE_CONFIG_VERSION,
    LIVE_STRATEGY_POLICIES,
    build_client,
    select_wallet,
)
from btc_live_runner import LiveGate, summarize_live_performance
from btc_paths import APP_DIR, CONTROL_DIR, DATA_DIR, LIVE_DIR, REPORTS_DIR, ROOT


LOCAL_TZ = ZoneInfo("Asia/Shanghai")
OUTPUT_FILE = REPORTS_DIR / "complete_review_report.txt"
SPREAD_TRACKER_REPORT = ROOT / "spread_tracker" / "reports" / "latest_report.txt"
SPREAD_TRACKER_STATE = ROOT / "spread_tracker" / "state" / "tracker_state.json"
DEDICATED_PROXY_STATUS = CONTROL_DIR / "proxy" / "status.json"
REQUIRED_SECTIONS = (
    "一、运行健康",
    "二、Logger 数据层",
    "三、通用模拟盘",
    "四、v7.3 固定研究盘",
    "五、v7.4 精度研究盘",
    "六、v7.5 去重候选盘",
    "七、固定 S1-S7 对比",
    "八、真实报价影子与优化实验",
    "八（二）、价格反转真实报价影子",
    "八（三）、UP方向专项审计",
    "九、自适应策略",
    "十、官方实盘与账户",
    "十一、重叠审计",
    "十二、结论与建议",
)
STABLE_CELLS = {
    "S1": "ob:DOWN:30:0.40-0.54",
    "S2": "ob:DOWN:120:0.55-0.69",
    "S3": "strict_down:DOWN:120:0.55-0.69",
    "S4": "ob:DOWN:60:0.40-0.54",
    "S5": "ob:DOWN:120:0.40-0.54",
    "S6": "ob:DOWN:60:0.55-0.69",
    "S7": "strict_down:DOWN:60:0.55-0.69",
}
STABLE_CELL_LABELS = {cell_id: label for label, cell_id in STABLE_CELLS.items()}
UP_QUOTE_SHADOW_CELLS = (
    ("UP30 0.55-0.69", selector.LOW_UP_CELL),
    ("UP30 0.70-0.80", "market_ob_taker:UP:30:0.70-0.80"),
)
UP_SHADOW_REPORT_REGIMES = ("UNCERTAIN", "UP_TREND", "DOWN_TREND", "CHOP")
LIVE_POLICY_PREFIXES = {
    "S1": "ob_down_30_040_054",
    "S2": "ob_down_120_055_069",
    "S3": "strict_down_down_120_055_069",
    "S4": "ob_down_60_040_054",
    "S5": "ob_down_120_040_054",
    "S6": "ob_down_60_055_069",
    "S7": "strict_down_down_60_055_069",
    "U1": "ob_up_60_",
    "U2": "strict_up_up_30_055_069_chop",
    "U3": "ob_up_30_",
    "U4": "market_ob_taker_up_60_055_069_up_trend",
    "U5": "strict_up_up_60_055_069_up_trend",
}
U1_LIVE_LABEL = "U1"
U2_LIVE_LABEL = "U2"
U3_LIVE_LABEL = "U3"
U4_LIVE_LABEL = "U4"
U5_LIVE_LABEL = "U5"
UNCLASSIFIED_LIVE_LABEL = "其他/无法归入S1-S7或U1-U5"
LIVE_REPORT_LABELS = (
    *STABLE_CELLS, U1_LIVE_LABEL, U2_LIVE_LABEL, U3_LIVE_LABEL, U4_LIVE_LABEL,
    U5_LIVE_LABEL,
    UNCLASSIFIED_LIVE_LABEL,
)
S3_SHADOW_PHASES = (120, 110, 105)
S3_NON_CHOP_REGIMES = ("DOWN_TREND", "UNCERTAIN", "UP_TREND")
S3_SHADOW_PERIODS = (
    ("全部历史", None),
    ("最近7天", timedelta(days=7)),
    ("最近3天", timedelta(days=3)),
    ("最近24小时", timedelta(hours=24)),
)
PREVIOUS_LIVE_BASELINE_VERSION = "s1_s4_s5_s6_chop_2u_each_20260830_v18"
HISTORICAL_LIVE_BASELINE_VERSION = "s1_s3_chop_2u_20260823_v15"
COMPONENTS = {
    "Binance专用代理": "dedicated_binance_proxy.py",
    "Logger": "btc_5min_logger.py",
    "固定模拟盘": "btc_prediction_bot.py",
    "自适应选择器": "btc_strategy_selector.py",
    "价格反转影子": "btc_price_reversal_shadow.py",
    "实盘执行器": "btc_live_runner.py",
    "Binance-PM跟踪器": "binance_polymarket_tracker.py",
}


def parse_time(value: Any) -> datetime | None:
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError):
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def local_time(value: Any) -> str:
    parsed = value if isinstance(value, datetime) else parse_time(value)
    return parsed.astimezone(LOCAL_TZ).strftime("%Y-%m-%d %H:%M:%S") if parsed else "无"


def pct(value: Any) -> str:
    try:
        return f"{float(value) * 100:+.2f}%"
    except (TypeError, ValueError):
        return "N/A"


def number(value: Any, digits: int = 4) -> str:
    try:
        return f"{float(value):+.{digits}f}"
    except (TypeError, ValueError):
        return "N/A"


def stable_live_label(row: dict[str, Any]) -> str:
    """Assign a historical live intent to one fixed S1-S7 or UP definition.

    Newer records have an audited policy id, which is authoritative even when
    the executable quote drifted from the signal band. Older records predate
    those ids, so they are classified only when their rule, direction, phase,
    and recorded selection/display price reproduce an exact fixed cell.
    """
    policy_id = str(row.get("policy_id") or "")
    for label, prefix in LIVE_POLICY_PREFIXES.items():
        if policy_id.startswith(prefix):
            return label

    raw_price = (
        row.get("signal_price")
        or row.get("displayed_price")
        or row.get("quote_price")
        or row.get("fill_price")
    )
    try:
        band = selector.price_band(float(raw_price))
        phase = int(row.get("phase", 0))
    except (TypeError, ValueError):
        return UNCLASSIFIED_LIVE_LABEL
    if band is None:
        return UNCLASSIFIED_LIVE_LABEL
    cell_id = f"{row.get('rule')}:{row.get('direction')}:{phase}:{band}"
    if cell_id in selector.U1_CELLS:
        return U1_LIVE_LABEL
    if cell_id in selector.U2_LIVE_CELLS:
        return U2_LIVE_LABEL
    if cell_id in selector.OB_UP_30_LIVE_CELLS:
        return U3_LIVE_LABEL
    return STABLE_CELL_LABELS.get(cell_id, UNCLASSIFIED_LIVE_LABEL)


def live_intent_time(row: dict[str, Any]) -> datetime | None:
    """Return the UTC creation time used to place a live trade in a period."""
    try:
        return datetime.fromtimestamp(float(row.get("created_at")), timezone.utc)
    except (TypeError, ValueError, OSError):
        pass
    for key in ("signal_time", "submitted_at", "updated_at"):
        parsed = parse_time(row.get(key))
        if parsed is not None:
            return parsed
    return None


def summarize_live_strategies(
    rows: Iterable[dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        grouped[stable_live_label(row)].append(row)
    return {
        label: summarize_live_performance(grouped.get(label, []))
        for label in LIVE_REPORT_LABELS
    }


def live_signal_regime(row: dict[str, Any]) -> str:
    """Return the market regime recorded when the live intent was created."""
    value = str(
        row.get("signal_regime")
        or row.get("live_signal_regime")
        or row.get("regime")
        or "UNKNOWN"
    ).strip().upper()
    return value if value in selector.REGIMES else "UNKNOWN"


def summarize_live_regimes(
    rows: Iterable[dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    """Split live evidence by its entry-time regime without reclassification."""
    items = list(rows)
    return {
        regime: {
            "total": summarize_live_performance([
                row for row in items if live_signal_regime(row) == regime
            ]),
            "by_strategy": summarize_live_strategies([
                row for row in items if live_signal_regime(row) == regime
            ]),
        }
        for regime in (*UP_SHADOW_REPORT_REGIMES, "UNKNOWN")
    }


def format_live_strategy_summary(label: str, value: dict[str, Any]) -> str:
    return (
        f"- {label}：尝试{value['attempts']}，提交{value['submitted']}，成交{value['filled']}，"
        f"结算{value['settled']}笔，{value['wins']}胜/{value['losses']}负，"
        f"胜率{float(value['win_rate']) * 100:.2f}%，投入{float(value['stake']):.2f}U，"
        f"费用{float(value['fees']):.4f}U，净{number(value['net_pnl'])}U，"
        f"ROI {pct(value['roi'])}，最大回撤{float(value['max_drawdown']):.4f}U，"
        f"成交率{float(value['fill_rate']) * 100:.2f}%"
    )


def summarize_live_directions(
    rows: Iterable[dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    """Keep UP and DOWN live execution evidence explicit and non-overlapping."""
    items = list(rows)
    return {
        direction: summarize_live_performance([
            row for row in items
            if str(row.get("direction", "")).upper() == direction
        ])
        for direction in ("UP", "DOWN")
    }


def configured_live_directions(
    policies: Iterable[Any] = LIVE_STRATEGY_POLICIES,
) -> tuple[str, ...]:
    """Return the directions actually present in the authoritative live allowlist."""
    directions = {
        str(policy.strategy[1]).upper()
        for policy in policies
        if getattr(policy, "strategy", None) and len(policy.strategy) >= 2
    }
    return tuple(sorted(directions))


def format_live_direction_summary(
    period_label: str, direction: str, value: dict[str, Any],
) -> str:
    return (
        f"- {period_label} {direction}实盘：尝试{value['attempts']}，提交{value['submitted']}，"
        f"成交{value['filled']}，FOK零成交{value['fok_zero']}，报价拒绝{value['quote_rejected']}；"
        f"结算{value['settled']}笔，{value['wins']}胜/{value['losses']}负，"
        f"投入{float(value['stake']):.2f}U，费用{float(value['fees']):.4f}U，"
        f"净{number(value['net_pnl'])}U，ROI {pct(value['roi'])}"
    )


def summarize_s3_shadow_rows(rows: Iterable[dict[str, Any]]) -> dict[str, Any]:
    items = list(rows)
    quoted = [row for row in items if row.get("status") == "QUOTED"]
    executable = [row for row in quoted if row.get("_executable") is True]
    settled = [row for row in executable if row.get("settled") is True]
    wins = sum(row.get("won") is True for row in settled)
    stake = sum(float(row.get("stake", 0)) for row in settled)
    pnl = sum(float(row.get("estimated_net_pnl", 0)) for row in settled)
    fees = sum(float(row.get("estimated_fee_usdt", 0)) for row in settled)
    risk = selector.quote_risk_metrics(settled)
    disagreements = sum(
        str(row.get("live_signal_regime")) in selector.REGIMES
        and str(row.get("regime")) in selector.REGIMES
        and str(row.get("live_signal_regime")) != str(row.get("regime"))
        for row in items
    )
    execution_rate = len(executable) / len(quoted) if quoted else 0.0
    initial_review_ready = len(settled) >= selector.QUOTE_PILOT_MIN_SETTLED
    deployment_evidence_ready = (
        len({str(row.get("title")) for row in settled}) >= selector.MIN_INDEPENDENT_MARKETS
        and execution_rate >= selector.QUOTE_MIN_BAND_MATCH_RATE
        and pnl > 0
        and risk["conservative_roi"] > 0
    )
    return {
        "attempts": len(items),
        "quoted": len(quoted),
        "quote_success_rate": len(quoted) / len(items) if items else 0.0,
        "quote_failures": sum(row.get("status") == "QUOTE_FAILED" for row in items),
        "executable": len(executable),
        "execution_rate": execution_rate,
        "settled": len(settled),
        "unique_markets": len({str(row.get("title")) for row in settled}),
        "wins": wins,
        "losses": len(settled) - wins,
        "win_rate": wins / len(settled) if settled else 0.0,
        "stake": stake,
        "fees": fees,
        "net_pnl": pnl,
        "net_roi": pnl / stake if stake else 0.0,
        "average_quote_price": (
            sum(float(row.get("quote_price", 0)) for row in executable) / len(executable)
            if executable else 0.0
        ),
        "average_effective_price": (
            sum(float(row.get("effective_price_including_fee", 0)) for row in executable)
            / len(executable) if executable else 0.0
        ),
        "average_signal_to_display_drift": (
            sum(float(row.get("signal_to_display_drift", 0)) for row in quoted) / len(quoted)
            if quoted else 0.0
        ),
        "average_display_to_quote_drift": (
            sum(float(row.get("display_to_quote_drift", 0)) for row in quoted) / len(quoted)
            if quoted else 0.0
        ),
        "regime_disagreements": disagreements,
        "initial_review_ready": initial_review_ready,
        "deployment_evidence_ready": deployment_evidence_ready,
        **risk,
    }


def format_s3_shadow_summary(label: str, value: dict[str, Any]) -> str:
    return (
        f"- {label}：尝试{value['attempts']}，报价{value['quoted']}，"
        f"报价成功率{value['quote_success_rate'] * 100:.2f}%，"
        f"报价失败{value['quote_failures']}，可执行{value['executable']}"
        f"（报价后可执行率{value['execution_rate'] * 100:.2f}%），"
        f"结算{value['settled']}笔/{value['unique_markets']}个独立市场，"
        f"{value['wins']}胜/{value['losses']}负，胜率{value['win_rate'] * 100:.2f}%，"
        f"投入{value['stake']:.2f}U，费用{value['fees']:.4f}U，"
        f"净{number(value['net_pnl'])}U，ROI {pct(value['net_roi'])}，"
        f"95%保守ROI {pct(value['conservative_roi'])}，"
        f"最大回撤{value['max_drawdown_usdt']:.4f}U，"
        f"报价/含费有效均价{value['average_quote_price']:.4f}/"
        f"{value['average_effective_price']:.4f}，"
        f"信号→显示/显示→报价漂移{value['average_signal_to_display_drift']:+.4f}/"
        f"{value['average_display_to_quote_drift']:+.4f}，"
        f"实时/自适应行情分类分歧{value['regime_disagreements']}次，"
        f"证据状态={'可讨论实盘' if value['deployment_evidence_ready'] else ('已到首次复核' if value['initial_review_ready'] else '继续积累')}"
    )


def s3_shadow_metrics(
    now: datetime,
    research_records: Iterable[dict[str, Any]],
    rows: Iterable[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Split one all-regime S3 quote stream into live-relevant cohorts.

    CHOP and NON_CHOP are mutually exclusive. The three named non-CHOP regimes
    are diagnostic children of NON_CHOP and must never be added to it again.
    Base 120-second quotes and timed 110/105-second re-quotes are also kept
    separate because they share markets and outcomes.
    """
    official_lookup: dict[tuple[str, str, str, int], dict[str, Any]] = {}
    for record in research_records:
        if selector.settlement_quality(record) != selector.RANKING_QUALITY:
            continue
        try:
            phase = int(record.get("phase", 0))
        except (TypeError, ValueError):
            continue
        official_lookup[(
            str(record.get("title")), str(record.get("rule")),
            str(record.get("dir")), phase,
        )] = record
    source = list(rows) if rows is not None else quote_shadow.read_output()
    enriched: list[dict[str, Any]] = []
    seen: set[tuple[str, int]] = set()
    for quote in source:
        if (
            quote.get("quote_protocol_version") != quote_shadow.QUOTE_PROTOCOL_VERSION
            or quote.get("cell_id") != selector.S3_CELL
            or quote.get("shadow_cohort") == "opposite_protection"
        ):
            continue
        try:
            quote_phase = int(quote.get("experimental_quote_phase") or 120)
        except (TypeError, ValueError):
            continue
        if quote_phase not in S3_SHADOW_PHASES:
            continue
        key = (str(quote.get("title")), quote_phase)
        if key in seen:
            continue
        seen.add(key)
        item = dict(quote)
        item["_quote_phase"] = quote_phase
        item["_dt"] = parse_time(quote.get("time"))
        regime = str(quote.get("live_signal_regime") or "UNKNOWN").upper()
        item["_live_regime"] = regime if regime in selector.REGIMES else "UNKNOWN"
        item["_executable"] = selector.quote_is_live_equivalent(item)
        settlement = official_lookup.get((
            str(quote.get("title")), str(quote.get("rule")),
            str(quote.get("direction")), int(quote.get("phase", 0)),
        ))
        item["settled"] = settlement is not None
        if settlement is not None and item["_executable"]:
            try:
                stake = float(quote.get("amount_usdt", 0))
                net_shares = float(quote.get("net_shares", 0))
                quote_price = float(quote.get("quote_price", 0))
                fee_shares = float(quote.get("fee_share_qty", 0))
            except (TypeError, ValueError):
                stake = net_shares = quote_price = fee_shares = 0.0
            won = settlement.get("ok") is True
            item.update(
                won=won,
                stake=stake,
                estimated_net_pnl=(net_shares - stake if won and net_shares > 0 else -stake),
                estimated_fee_usdt=fee_shares * quote_price,
            )
        enriched.append(item)

    periods: dict[str, dict[int, dict[str, dict[str, Any]]]] = {}
    for period_label, delta in S3_SHADOW_PERIODS:
        period_rows = [
            row for row in enriched
            if delta is None or (
                row.get("_dt") is not None and row["_dt"] >= now - delta
            )
        ]
        phases: dict[int, dict[str, dict[str, Any]]] = {}
        for phase in S3_SHADOW_PHASES:
            phase_rows = [row for row in period_rows if row.get("_quote_phase") == phase]
            cohorts = {
                "ALL": phase_rows,
                "CHOP": [row for row in phase_rows if row.get("_live_regime") == "CHOP"],
                "NON_CHOP": [
                    row for row in phase_rows
                    if row.get("_live_regime") in S3_NON_CHOP_REGIMES
                ],
                **{
                    regime: [row for row in phase_rows if row.get("_live_regime") == regime]
                    for regime in S3_NON_CHOP_REGIMES
                },
                "UNKNOWN": [row for row in phase_rows if row.get("_live_regime") == "UNKNOWN"],
            }
            phases[phase] = {
                cohort: summarize_s3_shadow_rows(cohort_rows)
                for cohort, cohort_rows in cohorts.items()
            }
        periods[period_label] = phases
    return {
        "rows": len(enriched),
        "periods": periods,
        "primary_regime_source": "live_signal_regime",
        "comparison": "CHOP_vs_NON_CHOP_mutually_exclusive",
        "initial_review_min_settled": selector.QUOTE_PILOT_MIN_SETTLED,
        "deployment_evidence_min_markets": selector.MIN_INDEPENDENT_MARKETS,
        "minimum_execution_rate": selector.QUOTE_MIN_BAND_MATCH_RATE,
    }


def load_csv_rows(path: Path) -> list[dict[str, str]]:
    if not path.exists():
        return []
    with path.open(encoding="utf-8-sig", newline="") as handle:
        return list(csv.DictReader(handle))


def logger_metrics(now: datetime) -> dict[str, Any]:
    settled_path = DATA_DIR / "btc_5min_data.csv"
    snapshot_path = DATA_DIR / "btc_5min_snapshots.csv"
    settled = load_csv_rows(settled_path)
    snapshots = load_csv_rows(snapshot_path)
    cutoff = now - timedelta(hours=24)
    recent_settled = [row for row in settled if (parse_time(row.get("ts")) or datetime.min.replace(tzinfo=timezone.utc)) >= cutoff]
    recent_snapshots = [row for row in snapshots if (parse_time(row.get("ts")) or datetime.min.replace(tzinfo=timezone.utc)) >= cutoff]
    settled_windows = {str(row.get("window")) for row in recent_settled}
    key_counts = Counter((str(row.get("window")), str(row.get("phase"))) for row in recent_snapshots)
    phase_counts = Counter(phase for _, phase in key_counts)
    complete = sum(all((window, phase) in key_counts for phase in ("30", "60", "120")) for window in settled_windows)
    times = sorted(filter(None, (parse_time(row.get("ts")) for row in recent_settled)))
    gaps = [(right - left).total_seconds() for left, right in zip(times, times[1:])]
    longest_gap = max(gaps, default=0.0)
    gap_pair: tuple[datetime, datetime] | None = None
    for left, right in zip(times, times[1:]):
        if (right - left).total_seconds() == longest_gap:
            gap_pair = left, right
            break
    missing_fields = {
        key: sum(not str(row.get(key, "")).strip() for row in recent_settled)
        for key in (
            "btc_start", "btc_end", "mkt_up_price", "mkt_down_price",
            "orderbook_imbalance", "regime",
        )
    }
    return {
        "settled_path": settled_path,
        "snapshot_path": snapshot_path,
        "settled_total": len(settled),
        "snapshots_total": len(snapshots),
        "last_settle": settled[-1].get("ts") if settled else None,
        "last_snapshot": snapshots[-1].get("ts") if snapshots else None,
        "recent_settled": len(recent_settled),
        "recent_windows": len(settled_windows),
        "recent_snapshots": len(recent_snapshots),
        "phase_counts": dict(phase_counts),
        "duplicates": sum(value - 1 for value in key_counts.values() if value > 1),
        "complete_windows": complete,
        "coverage": complete / len(settled_windows) if settled_windows else 0.0,
        "longest_gap_seconds": longest_gap,
        "gap_pair": gap_pair,
        "directions": dict(Counter(row.get("direction", "UNKNOWN") for row in recent_settled)),
        "regimes": dict(Counter(row.get("regime", "UNKNOWN") for row in recent_settled)),
        "missing_fields": missing_fields,
    }


def load_latest_jsonl(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    latest: dict[str, dict[str, Any]] = {}
    unkeyed: list[dict[str, Any]] = []
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            try:
                row = json.loads(line)
            except json.JSONDecodeError:
                continue
            trade_id = str(row.get("trade_id", ""))
            if trade_id:
                latest[trade_id] = row
            else:
                unkeyed.append(row)
    return [*latest.values(), *unkeyed]


def trade_summary(rows: Iterable[dict[str, Any]]) -> dict[str, Any]:
    items = list(rows)
    wins = sum(row.get("ok") is True for row in items)
    aligned = [row for row in items if row.get("live_net_pnl_usdt") is not None]
    aligned_wins = sum(row.get("ok") is True for row in aligned)
    stake = sum(float(row.get("paper_stake_usdt", 0) or 0) for row in aligned)
    net = sum(float(row.get("live_net_pnl_usdt", 0) or 0) for row in aligned)
    return {
        "samples": len(items),
        "wins": wins,
        "losses": len(items) - wins,
        "markets": len({str(row.get("title")) for row in items}),
        "signal_pnl": sum(float(row.get("pnl", 0) or 0) for row in items),
        "aligned_samples": len(aligned),
        "aligned_wins": aligned_wins,
        "aligned_losses": len(aligned) - aligned_wins,
        "stake": stake,
        "net_pnl": net,
        "net_roi": net / stake if stake else None,
    }


def summarize_research_directions(
    rows: Iterable[dict[str, Any]],
) -> dict[str, dict[str, Any]]:
    """Split official research rows by the bought outcome direction."""
    items = list(rows)
    return {
        direction: trade_summary([
            row for row in items
            if str(row.get("dir") or row.get("direction") or "").upper() == direction
        ])
        for direction in ("UP", "DOWN")
    }


def window_metrics(rows: Iterable[dict[str, Any]]) -> dict[str, Any]:
    by_window: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        by_window[str(row.get("title", "UNKNOWN"))].append(row)
    ordered = sorted(
        by_window.values(),
        key=lambda group: min((parse_time(row.get("ts")) or datetime.min.replace(tzinfo=timezone.utc)) for row in group),
    )
    pnls = [sum(float(row.get("pnl", 0) or 0) for row in group) for group in ordered]
    equity = peak = drawdown = 0.0
    for value in pnls:
        equity += value
        peak = max(peak, equity)
        drawdown = max(drawdown, peak - equity)
    return {
        "windows": len(ordered),
        "positive": sum(value > 0 for value in pnls),
        "negative": sum(value < 0 for value in pnls),
        "signal_pnl": sum(pnls),
        "max_drawdown": drawdown,
        "last50": sum(pnls[-50:]),
        "last100": sum(pnls[-100:]),
        "last200": sum(pnls[-200:]),
    }


def ledger_metrics(path: Path, now: datetime, group_mode: str) -> dict[str, Any]:
    rows = load_latest_jsonl(path)
    settled = [row for row in rows if row.get("status") == "SETTLED"]
    official = [row for row in settled if row.get("settlement_source") == "binance_resolved"]
    official_7d = [
        row for row in official
        if (parse_time(row.get("ts")) or datetime.min.replace(tzinfo=timezone.utc))
        >= now - timedelta(days=7)
    ]
    recent = [
        row for row in official
        if (parse_time(row.get("ts")) or datetime.min.replace(tzinfo=timezone.utc))
        >= now - timedelta(hours=24)
    ]
    versions = [str(row.get("paper_accounting_version")) for row in settled if row.get("paper_accounting_version")]
    latest_settled_version = versions[-1] if versions else None
    current_version = PAPER_ACCOUNTING_VERSION
    current_aligned = [row for row in settled if row.get("paper_accounting_version") == current_version and row.get("live_net_pnl_usdt") is not None]
    latest_settled_aligned = [
        row for row in settled
        if row.get("paper_accounting_version") == latest_settled_version
        and row.get("live_net_pnl_usdt") is not None
    ]
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in recent:
        if group_mode == "version":
            key = str(row.get("strategy_version", "UNKNOWN"))
        else:
            key = f"{row.get('rule', 'UNKNOWN')}:{row.get('phase', '?')}s"
        grouped[key].append(row)
    return {
        "path": path,
        "exists": path.exists(),
        "official": trade_summary(official),
        "recent": trade_summary(recent),
        "current_version": current_version,
        "current_aligned": trade_summary(current_aligned),
        "latest_settled_version": latest_settled_version,
        "latest_settled_aligned": trade_summary(latest_settled_aligned),
        "directions": {
            "全部历史": summarize_research_directions(official),
            "最近7天": summarize_research_directions(official_7d),
            "最近24小时": summarize_research_directions(recent),
        },
        "open": sum(row.get("status") == "OPEN" for row in rows),
        "groups": {key: trade_summary(value) for key, value in sorted(grouped.items())},
        "windows": window_metrics(official),
    }


def read_literal_assignment(path: Path, name: str, default: Any = None) -> Any:
    if not path.exists():
        return default
    try:
        # utf-8-sig also accepts plain UTF-8 and strips a BOM when older
        # operational scripts carry one.
        tree = ast.parse(path.read_text(encoding="utf-8-sig"))
    except (OSError, SyntaxError):
        return default
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(isinstance(target, ast.Name) and target.id == name for target in node.targets):
            try:
                return ast.literal_eval(node.value)
            except (ValueError, TypeError):
                return default
    return default


def python_command_lines() -> list[str]:
    command = (
        "Get-CimInstance Win32_Process | "
        "Where-Object { $_.Name -match '^python(w)?\\.exe$' } | "
        "Select-Object -ExpandProperty CommandLine | ConvertTo-Json -Compress"
    )
    try:
        result = subprocess.run(
            ["powershell.exe", "-NoLogo", "-NoProfile", "-NonInteractive", "-Command", command],
            check=True, capture_output=True, text=True, timeout=15,
        )
        payload = json.loads(result.stdout.strip() or "[]")
        return [payload] if isinstance(payload, str) else list(payload or [])
    except (OSError, subprocess.SubprocessError, json.JSONDecodeError):
        return []


def running_components(command_lines: Iterable[str] | None = None) -> dict[str, bool]:
    lines = list(command_lines) if command_lines is not None else python_command_lines()
    return {
        name: any(script.casefold() in str(line).casefold() for line in lines)
        for name, script in COMPONENTS.items()
    }


def live_runtime_health(
    command_lines: Iterable[str] | None = None,
    *,
    arm_file: Path = ARM_FILE,
    kill_file: Path = KILL_FILE,
) -> dict[str, Any]:
    """Report whether the local live-order gate is actually open.

    Process presence alone is insufficient: the runner also needs ``--live``,
    the exact confirmation phrase, and no technical kill switch. Multiple
    matching command lines are deliberately treated as one execution chain
    because a Windows venv launcher can appear beside its child interpreter.
    """
    lines = list(command_lines) if command_lines is not None else python_command_lines()
    runner_lines = [
        str(line) for line in lines
        if COMPONENTS["实盘执行器"].casefold() in str(line).casefold()
    ]
    process_running = bool(runner_lines)
    explicit_live = any(
        "--live" in line.casefold().split()
        for line in runner_lines
    )
    arm_exists = arm_file.exists()
    arm_error: str | None = None
    arm_valid = False
    if arm_exists:
        try:
            arm_valid = arm_file.read_text(encoding="utf-8-sig").strip() == ARM_PHRASE
        except OSError as exc:
            arm_error = f"{type(exc).__name__}: {exc}"
    kill_switch_active = kill_file.exists()
    blockers: list[str] = []
    if not process_running:
        blockers.append("未检测到实盘执行器进程")
    if process_running and not explicit_live:
        blockers.append("执行器未使用--live启动")
    if not arm_exists:
        blockers.append("LIVE_ARMED.confirm缺失")
    elif arm_error is not None:
        blockers.append("LIVE_ARMED.confirm不可读")
    elif not arm_valid:
        blockers.append("LIVE_ARMED.confirm内容无效")
    if kill_switch_active:
        blockers.append("LIVE_KILL_SWITCH已触发")
    return {
        "process_running": process_running,
        "explicit_live": explicit_live,
        "arm_exists": arm_exists,
        "arm_valid": arm_valid,
        "arm_error": arm_error,
        "kill_switch_active": kill_switch_active,
        "order_gate_open": not blockers,
        "blockers": blockers,
    }


def query_official_account() -> dict[str, Any]:
    client, env = build_client()
    wallets = client.wallets()
    entries = wallets.get("wallets") or wallets.get("data", {}).get("wallets", [])
    wallet = select_wallet(entries, env)
    address = str(wallet.get("walletAddress", ""))

    def count_items(payload: Any) -> int | None:
        if isinstance(payload, list):
            return len(payload)
        if isinstance(payload, dict):
            for key in ("items", "data", "rows", "list", "orders", "positions"):
                if isinstance(payload.get(key), list):
                    return len(payload[key])
        return None

    payment = client.payment_options(address)
    return {
        "available": True,
        "balances": {
            str(item.get("accountType", "UNKNOWN")): str(item.get("availableBalanceDisplay", "0"))
            for item in payment.get("items", [])
        },
        "active_orders": count_items(client.active_orders(address)),
        "ongoing_positions": count_items(client.positions(address, "ONGOING")),
        "pending_claim": count_items(client.positions(address, "PENDING_CLAIM")),
    }


def live_metrics(now: datetime) -> dict[str, Any]:
    gate = LiveGate()
    state = gate.load_state()
    intents = [row for row in state.get("intents", {}).values() if isinstance(row, dict)]
    recent_7d = [
        row for row in intents
        if (live_intent_time(row) or datetime.min.replace(tzinfo=timezone.utc))
        >= now - timedelta(days=7)
    ]
    recent_3d = [
        row for row in intents
        if (live_intent_time(row) or datetime.min.replace(tzinfo=timezone.utc))
        >= now - timedelta(days=3)
    ]
    recent_24h = [
        row for row in intents
        if (live_intent_time(row) or datetime.min.replace(tzinfo=timezone.utc))
        >= now - timedelta(hours=24)
    ]
    current = [row for row in intents if row.get("config_version") == LIVE_CONFIG_VERSION]
    current_stats = summarize_live_performance(current)
    previous = [
        row for row in intents
        if row.get("config_version") == PREVIOUS_LIVE_BASELINE_VERSION
    ]
    historical = [
        row for row in intents
        if row.get("config_version") == HISTORICAL_LIVE_BASELINE_VERSION
    ]
    by_policy: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in current:
        by_policy[str(row.get("policy_id") or "UNKNOWN")].append(row)
    by_config: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in intents:
        by_config[str(row.get("config_version") or "LEGACY_UNVERSIONED")].append(row)
    live_directions = configured_live_directions()
    return {
        "state": state,
        "current": current_stats,
        "previous": summarize_live_performance(previous),
        "historical": summarize_live_performance(historical),
        "lifetime": summarize_live_performance(intents),
        "last7d": summarize_live_performance(recent_7d),
        "last3d": summarize_live_performance(recent_3d),
        "last24": summarize_live_performance(recent_24h),
        "configured_directions": live_directions,
        "up_enabled": "UP" in live_directions,
        "by_direction": summarize_live_directions(intents),
        "by_direction_7d": summarize_live_directions(recent_7d),
        "by_direction_24h": summarize_live_directions(recent_24h),
        "by_config": {
            key: summarize_live_performance(value)
            for key, value in sorted(by_config.items())
        },
        "by_strategy": summarize_live_strategies(intents),
        "by_strategy_7d": summarize_live_strategies(recent_7d),
        "by_strategy_3d": summarize_live_strategies(recent_3d),
        "by_strategy_24h": summarize_live_strategies(recent_24h),
        "by_regime_7d": summarize_live_regimes(recent_7d),
        "by_policy": {key: summarize_live_performance(value) for key, value in sorted(by_policy.items())},
        "nonterminal": [
            row for row in intents
            if str(row.get("status")) not in {
                "CLOSED_WIN", "CLOSED_LOSS", "REDEEMED", "REJECTED",
                "ORDER_TERMINAL", "CANCELLED", "EXPIRED", "FAILED",
            }
        ],
    }


def stable_strategy_metrics(now: datetime) -> dict[str, Any]:
    quality = selector.load_records()
    official = selector.ranking_records(quality)
    training = [row for row in official if now - timedelta(days=selector.LOOKBACK_DAYS) <= row["_dt"] <= now]
    lifetime_cells = selector.compute_cells(official)
    training_cells = selector.compute_cells(training)
    quote_stats = selector.summarize_quote_shadow(
        quality, regime_field="live_signal_regime"
    )
    direction_quote_stats = selector.summarize_quote_shadow(
        quality, regime_field="direction"
    )
    positive_up_quote_stats = selector.summarize_quote_shadow(
        quality,
        regime_field="live_signal_regime",
        required_up_shadow_policy=selector.UP_POSITIVE_SHADOW_POLICY,
    )
    up_recent_7d_groups: dict[tuple[str, int], list[dict[str, Any]]] = defaultdict(list)
    for row in official:
        if (
            row.get("dir") == "UP"
            and now - timedelta(days=7) <= row["_dt"] <= now
        ):
            up_recent_7d_groups[(str(row.get("rule")), int(row.get("phase", 0)))].append(row)
    s3_raw_simulation = {
        regime: selector.summarize(
            row for row in official
            if row.get("_cell_id") == selector.S3_CELL
            and row.get("regime") == regime
        )
        for regime in selector.REGIMES
    }
    s3_adaptive_simulation = {
        regime: next(
            (row for row in lifetime_cells.get(regime, [])
             if row.get("cell_id") == selector.S3_CELL),
            selector.summarize([]),
        )
        for regime in selector.REGIMES
    }
    result: dict[str, Any] = {}
    for label, cell_id in STABLE_CELLS.items():
        simulation = next(
            (row for row in lifetime_cells.get("CHOP", []) if row.get("cell_id") == cell_id),
            {},
        )
        simulation_14d = next(
            (row for row in training_cells.get("CHOP", []) if row.get("cell_id") == cell_id),
            {},
        )
        quote = selector.combine_quote_shadow_cell(quote_stats, cell_id)
        result[label] = {
            "cell_id": cell_id,
            "simulation": simulation,
            "simulation_14d": simulation_14d,
            "quote": quote,
            "quote_by_regime": {
                regime: {
                    "configured": True,
                    **combine_quote_shadow_cells(
                        quote_stats, regime, (cell_id,),
                    ),
                }
                for regime in UP_SHADOW_REPORT_REGIMES
            },
        }
    market_sets = {
        label: {
            str(row.get("title") or row.get("market_id") or "")
            for row in official
            if row.get("_cell_id") == cell_id
            and str(row.get("title") or row.get("market_id") or "")
        }
        for label, cell_id in STABLE_CELLS.items()
    }
    overlaps: dict[str, dict[str, Any]] = {}
    for left, right in (("S4", "S5"), ("S5", "S6"), ("S6", "S7")):
        shared = market_sets[left] & market_sets[right]
        smaller = min(len(market_sets[left]), len(market_sets[right]))
        overlaps[f"{left}-{right}"] = {
            "markets": len(shared),
            "share_of_smaller": len(shared) / smaller if smaller else 0.0,
        }
    return {
        "official_records": len(official),
        "training_records": len(training),
        "stable": result,
        "overlaps": overlaps,
        "experiments": selector.summarize_quote_experiments(quality),
        "up_quote_shadow": {
            label: {
                "cell_id": cell_id,
                **direction_quote_stats.get(("UP", cell_id), {}),
            }
            for label, cell_id in UP_QUOTE_SHADOW_CELLS
        },
        "up_positive_regime_shadow": {
            label: {
                regime: {
                    "configured": regime in selector.UP_POSITIVE_SHADOW_RULE_REGIMES[
                        (rule, phase)
                    ],
                    **combine_quote_shadow_cells(
                        positive_up_quote_stats,
                        regime,
                        tuple(
                            f"{rule}:UP:{phase}:{band}"
                            for band in selector.UP_POSITIVE_SHADOW_PRICE_BANDS
                        ),
                    ),
                }
                for regime in UP_SHADOW_REPORT_REGIMES
            }
            for label, rule, phase in selector.UP_POSITIVE_SHADOW_RULES
        },
        "up_recent_7d_catalog": [
            {
                "rule": rule,
                "phase": phase,
                "selected": (rule, phase) in selector.UP_POSITIVE_SHADOW_RULE_REGIMES,
                **selector.summarize(rows),
            }
            for (rule, phase), rows in sorted(
                up_recent_7d_groups.items(),
                key=lambda item: (
                    -selector.summarize(item[1])["net_roi"], item[0][0], item[0][1]
                ),
            )
        ],
        "s3_regime_shadow": s3_shadow_metrics(now, quality),
        "s3_raw_simulation": s3_raw_simulation,
        "s3_adaptive_simulation": s3_adaptive_simulation,
        "adaptive_live_path": selector.summarize_live_path_adaptive_shadow(quality),
        "adaptive_state": selector.load_state(),
    }


def quote_metrics() -> dict[str, Any]:
    all_rows = quote_shadow.read_output()
    rows = [row for row in all_rows if row.get("quote_protocol_version") == quote_shadow.QUOTE_PROTOCOL_VERSION]
    quoted = [row for row in rows if row.get("status") == "QUOTED"]
    raw_executable = [
        row for row in quoted
        if row.get("shadow_live_equivalent_executable") is True
    ]
    live_executable = [row for row in quoted if row.get("live_executable") is True]
    alignment = quote_shadow.summarize_direction_alignment(rows)
    return {
        "attempts": len(rows),
        "quoted": len(quoted),
        "raw_executable": len(raw_executable),
        "live_executable": len(live_executable),
        "reused": sum(row.get("live_quote_reused") is True for row in rows),
        "over_ceiling": sum(row.get("quote_within_execution_ceiling") is False for row in quoted),
        "policy_rejected": sum(row.get("signal_policy_approved") is False for row in quoted),
        "dedup_rejected": sum(row.get("live_entry_role_approved") is False for row in quoted),
        "average_drift": sum(float(row.get("price_drift", 0)) for row in quoted) / len(quoted) if quoted else 0.0,
        "alignment": alignment,
    }


def reversal_metrics() -> dict[str, Any]:
    latest = reversal_shadow.load_latest_rows()
    state = reversal_shadow.read_json(reversal_shadow.OUTPUT_STATE)
    return {
        **reversal_shadow.summary(latest),
        "state": state,
        "last_sample": max(
            (row.get("time") for row in latest.values() if row.get("time")),
            default=None,
        ),
    }


def format_trade_summary(label: str, stats: dict[str, Any]) -> str:
    return (
        f"- {label}：{stats['samples']}笔，{stats['wins']}胜/{stats['losses']}负，"
        f"独立市场{stats['markets']}，信号价PnL {number(stats['signal_pnl'], 2)}；"
        f"按记录仓位手续费后净收益 {number(stats['net_pnl'])}U，ROI {pct(stats['net_roi'])}"
    )


def format_v73_direction_summary(
    period_label: str, direction: str, stats: dict[str, Any],
) -> list[str]:
    """Render signal-price and live-aligned simulations on separate lines."""
    return [
        f"- {period_label} {direction}（官方结算标签/信号价模拟）："
        f"{stats['samples']}笔，{stats['wins']}胜/{stats['losses']}负，"
        f"独立市场{stats['markets']}，信号价PnL {number(stats['signal_pnl'], 2)}",
        f"  - {period_label} {direction}（live-aligned手续费模型模拟）："
        f"{stats['aligned_samples']}笔，{stats['aligned_wins']}胜/{stats['aligned_losses']}负，"
        f"投入{float(stats['stake']):.2f}U，净{number(stats['net_pnl'])}U，"
        f"ROI {pct(stats['net_roi'])}",
    ]


def format_up_quote_shadow_summary(label: str, stats: dict[str, Any]) -> str:
    samples = int(stats.get("samples", 0))
    quoted = int(stats.get("quoted", 0))
    executable = int(stats.get("band_matches", 0))
    execution_rate = executable / quoted if quoted else 0.0
    conservative_roi = pct(stats.get("conservative_roi")) if samples else "N/A"
    return (
        f"- {label}真实2U报价影子：尝试{stats.get('attempts', 0)}，"
        f"报价{quoted}，实盘等价可执行{executable}，报价后可执行率{execution_rate * 100:.2f}%，"
        f"结算{samples}笔，{stats.get('wins', 0)}胜/{stats.get('losses', 0)}负，"
        f"净{number(stats.get('net_pnl'))}U，ROI {pct(stats.get('net_roi'))}，"
        f"保守ROI {conservative_roi}"
    )


def combine_quote_shadow_cells(
    quote_stats: dict[tuple[str, str], dict[str, Any]],
    regime: str,
    cell_ids: tuple[str, ...],
) -> dict[str, Any]:
    """Combine price-band rows for one fixed UP rule and signal regime."""
    items = [quote_stats.get((regime, cell_id), {}) for cell_id in cell_ids]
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
    }


def format_up_regime_shadow_summary(regime: str, stats: dict[str, Any]) -> str:
    status = "采集" if stats.get("configured") else "未入选"
    return (
        f"  - {regime}（{status}）：尝试{stats.get('attempts', 0)}，"
        f"报价{stats.get('quoted', 0)}，实盘等价可执行{stats.get('band_matches', 0)}，"
        f"结算{stats.get('samples', 0)}笔，"
        f"{stats.get('wins', 0)}胜/{stats.get('losses', 0)}负，"
        f"净{number(stats.get('net_pnl'))}U，ROI {pct(stats.get('net_roi'))}"
    )


def render_report(now: datetime, *, include_account: bool = True) -> str:
    command_lines = python_command_lines()
    process = running_components(command_lines)
    live_runtime = live_runtime_health(command_lines)
    try:
        proxy_status = json.loads(DEDICATED_PROXY_STATUS.read_text(encoding="utf-8-sig"))
    except (OSError, json.JSONDecodeError):
        proxy_status = {}
    logger = logger_metrics(now)
    research = ledger_metrics(DATA_DIR / "rule_research_trades.jsonl", now, "rule_phase")
    v74 = ledger_metrics(DATA_DIR / "v74_precision_trades.jsonl", now, "version")
    v75 = ledger_metrics(DATA_DIR / "v75_candidate_trades.jsonl", now, "rule_phase")
    strategies = stable_strategy_metrics(now)
    quotes = quote_metrics()
    reversal = reversal_metrics()
    live = live_metrics(now)
    account: dict[str, Any]
    if include_account:
        try:
            account = query_official_account()
        except Exception as exc:  # the report must expose, never hide, account failure
            account = {"available": False, "error": f"{type(exc).__name__}: {exc}"}
    else:
        account = {"available": False, "error": "按参数跳过官方账户查询"}

    generic_research_only = read_literal_assignment(APP_DIR / "btc_prediction_bot.py", "RESEARCH_ONLY", None)
    v74_enabled = read_literal_assignment(APP_DIR / "btc_prediction_bot.py", "ENABLE_V74", None)
    v75_enabled = read_literal_assignment(APP_DIR / "btc_prediction_bot.py", "ENABLE_V75", None)
    generic_path = DATA_DIR / "paper_trades.jsonl"
    generic_rows = load_latest_jsonl(generic_path)
    current = live["current"]
    lines = [
        "BTC 5分钟交易系统完整复盘",
        "==========================",
        f"生成时间（北京时间）：{local_time(now)}",
        f"程序根目录：{ROOT}",
        "固定口径：Logger、通用模拟、v7.3、v7.4、v7.5、S1-S7、报价影子、价格反转影子、自适应、实盘、账户、重叠、建议。",
        "统计纪律：所有策略的主结果均为全部历史累计；最近24小时、近14天和当前配置只作为辅助拆分，不代替总成绩。",
        "",
        "一、运行健康",
        "------------",
    ]
    for name, running in process.items():
        qualifier = "（仅表示进程链存活）" if name == "实盘执行器" and running else ""
        lines.append(f"- {name}：{'运行中' if running else '未检测到'}{qualifier}")
    proxy_updated = parse_time(proxy_status.get("updated_at"))
    proxy_age = (now - proxy_updated).total_seconds() if proxy_updated else None
    proxy_fresh = proxy_age is not None and -5 <= proxy_age <= 20
    proxy_operational = proxy_status.get("operational") is True and proxy_fresh
    lines.extend([
        f"- Binance专用代理健康：{'正常' if proxy_operational else '异常或状态过期'}；"
        f"线路={proxy_status.get('selected_route') or 'UNKNOWN'}；"
        f"最近探测={proxy_status.get('health_latency_ms', 'N/A')}ms；"
        f"连续失败={proxy_status.get('consecutive_failures', 'N/A')}；"
        f"核心重启={proxy_status.get('restarts', 'N/A')}次",
        f"- 专线本次运行探测：{proxy_status.get('health_checks_ok', 'N/A')}/"
        f"{proxy_status.get('health_checks', 'N/A')}成功；"
        f"成功率={pct(proxy_status.get('health_success_rate'))}；"
        f"自动换线={proxy_status.get('route_switches', 'N/A')}次",
        f"- 代理隔离：系统代理未改={proxy_status.get('system_proxy_changed') is False}；"
        f"TUN关闭={proxy_status.get('tun_enabled') is False}；"
        f"夜煞云未改={proxy_status.get('nightcloud_changed') is False}",
        f"- Binance阶段校时：偏差={proxy_status.get('binance_server_time_offset_ms', 'N/A')}ms；"
        f"中点不确定度≤{proxy_status.get('clock_midpoint_uncertainty_ms', 'N/A')}ms；"
        f"Logger/固定策略在校时不可用时停止生成阶段信号",
    ])
    if live_runtime["arm_error"] is not None:
        arm_status = "不可读"
    elif live_runtime["arm_valid"]:
        arm_status = "有效"
    elif live_runtime["arm_exists"]:
        arm_status = "存在但内容无效"
    else:
        arm_status = "缺失"
    live_gate_detail = (
        "满足进程、--live、确认文件和技术停机四项本地条件"
        if live_runtime["order_gate_open"]
        else "；".join(live_runtime["blockers"])
    )
    lines.extend([
        f"- 实盘启动参数 --live：{'已检测' if live_runtime['explicit_live'] else '未检测'}",
        f"- 实盘确认文件 LIVE_ARMED.confirm：{arm_status}",
        f"- 技术停机开关 LIVE_KILL_SWITCH：{'已触发（下单被阻止）' if live_runtime['kill_switch_active'] else '未触发'}",
        f"- 实盘本地下单门控：{'已武装并开放' if live_runtime['order_gate_open'] else '未开放'}（{live_gate_detail}）",
        f"- 当前实盘本地未终结意图：{len(live['nonterminal'])}",
        f"- 影子源文件偏移：{(CONTROL_DIR / 'logs' / 'adaptive_quote_shadow_state.json')}",
        "",
        "二、Logger 数据层",
        "----------------",
        f"- 累计结算窗口：{logger['settled_total']}；累计快照：{logger['snapshots_total']}",
        f"- 最新结算：{local_time(logger['last_settle'])}；最新快照：{local_time(logger['last_snapshot'])}",
        f"- 最近24小时：{logger['recent_windows']}个结算窗口、{logger['recent_snapshots']}条快照",
        f"- 阶段：30秒 {logger['phase_counts'].get('30', 0)}；60秒 {logger['phase_counts'].get('60', 0)}；120秒 {logger['phase_counts'].get('120', 0)}；SETTLE {logger['phase_counts'].get('SETTLE', 0)}",
        f"- 30/60/120完整窗口：{logger['complete_windows']}/{logger['recent_windows']}（{logger['coverage'] * 100:.2f}%）；重复：{logger['duplicates']}",
        f"- 方向分布：{json.dumps(logger['directions'], ensure_ascii=False, sort_keys=True)}",
        f"- 行情分布：{json.dumps(logger['regimes'], ensure_ascii=False, sort_keys=True)}",
        f"- 关键字段缺失：{json.dumps(logger['missing_fields'], ensure_ascii=False, sort_keys=True)}",
    ])
    if logger["gap_pair"]:
        left, right = logger["gap_pair"]
        lines.append(f"- 最近24小时最长数据间隔：{logger['longest_gap_seconds'] / 60:.1f}分钟（{local_time(left)} → {local_time(right)}）")
    lines.extend([
        "",
        "三、通用模拟盘",
        "--------------",
        f"- RESEARCH_ONLY：{generic_research_only}",
        f"- 通用paper账本：{'存在' if generic_path.exists() else '不存在'}；当前记录 {len(generic_rows)}",
        "- RESEARCH_ONLY=True时，无通用v7.1交易是设计行为，不代表研究模拟进程停止。",
        "",
        "四、v7.3 固定研究盘",
        "------------------",
        "- 口径隔离：信号价PnL是按记录信号价计算；live-aligned是按记录仓位与手续费模型重算的模拟值；两者都不是真实报价或真实下单。",
        format_trade_summary("官方结算标签模拟累计", research["official"]),
        format_trade_summary("最近24小时", research["recent"]),
        format_trade_summary(f"当前前向口径 {research['current_version']}", research["current_aligned"]),
        *(
            [format_trade_summary(
                f"最近已结算历史口径 {research['latest_settled_version']}",
                research["latest_settled_aligned"],
            )]
            if research["latest_settled_version"] != research["current_version"] else []
        ),
    ])
    for period_label in ("全部历史", "最近7天", "最近24小时"):
        for direction in ("UP", "DOWN"):
            lines.extend(format_v73_direction_summary(
                period_label,
                direction,
                research["directions"][period_label][direction],
            ))
    lines.append("- 最近24小时按规则/阶段：")
    lines.extend(format_trade_summary(key, value) for key, value in research["groups"].items())
    lines.extend([
        "",
        "五、v7.4 精度研究盘",
        "------------------",
        f"- 新增状态：{'运行中' if v74_enabled else '已冻结归档'}；以下为历史累计，不再写入独立账本。",
        format_trade_summary("官方结算标签模拟累计", v74["official"]),
        format_trade_summary("最近24小时", v74["recent"]),
        format_trade_summary(f"当前前向口径 {v74['current_version']}", v74["current_aligned"]),
        *(
            [format_trade_summary(
                f"最近已结算历史口径 {v74['latest_settled_version']}",
                v74["latest_settled_aligned"],
            )]
            if v74["latest_settled_version"] != v74["current_version"] else []
        ),
        "- 最近24小时各实验组：",
    ])
    lines.extend(format_trade_summary(key, value) for key, value in v74["groups"].items())
    lines.extend([
        "",
        "六、v7.5 去重候选盘",
        "------------------",
        f"- 新增状态：{'运行中' if v75_enabled else '已冻结归档'}；以下为旧版历史累计，不再写入独立账本。",
        format_trade_summary("官方结算标签模拟累计", v75["official"]),
        format_trade_summary("最近24小时", v75["recent"]),
        format_trade_summary(f"当前前向口径 {v75['current_version']}", v75["current_aligned"]),
        *(
            [format_trade_summary(
                f"最近已结算历史口径 {v75['latest_settled_version']}",
                v75["latest_settled_aligned"],
            )]
            if v75["latest_settled_version"] != v75["current_version"] else []
        ),
        f"- 窗口级：{v75['windows']['windows']}窗，正{v75['windows']['positive']}/负{v75['windows']['negative']}，PnL {number(v75['windows']['signal_pnl'], 2)}，最大回撤 {v75['windows']['max_drawdown']:.2f}",
        f"- 最近50/100/200窗口PnL：{v75['windows']['last50']:+.2f} / {v75['windows']['last100']:+.2f} / {v75['windows']['last200']:+.2f}",
        "- 最近24小时按规则/阶段：",
    ])
    lines.extend(format_trade_summary(key, value) for key, value in v75["groups"].items())
    lines.extend([
        "",
        "七、固定 S1-S7 对比",
        "-------------------",
        f"- 全部官方固定记录：{strategies['official_records']}；近14天辅助记录：{strategies['training_records']}",
        "- 定义声明：S1-S7七个固定组全部是买DOWN；UP_TREND若出现只是行情分类，不代表该固定组买UP。",
        "- 口径：CHOP累计信号价模拟（主）/ 近14天模拟（辅）/ 累计真实报价影子 / 跨全部日期与配置的同单元历史实盘。",
        "- DOWN真实报价影子固定按UNCERTAIN / UP_TREND / DOWN_TREND / CHOP四行展示；零样本不省略，实盘另列且不混算。",
    ])
    for label, value in strategies["stable"].items():
        simulation = value["simulation"]
        recent_simulation = value["simulation_14d"]
        quote, real = value["quote"], live["by_strategy"][label]
        real_7d = live["by_strategy_7d"][label]
        real_3d = live["by_strategy_3d"][label]
        real_24h = live["by_strategy_24h"][label]
        lines.append(
            f"- {label} {value['cell_id']}：累计模拟 {simulation.get('samples', 0)}笔 ROI {pct(simulation.get('net_roi'))} 保守 {pct(simulation.get('conservative_roi'))}；"
            f"近14天模拟 {recent_simulation.get('samples', 0)}笔 ROI {pct(recent_simulation.get('net_roi'))}；"
            f"累计报价结算 {quote.get('samples', 0)}笔 {quote.get('wins', 0)}胜/{quote.get('losses', 0)}负 净 {number(quote.get('net_pnl'))}U ROI {pct(quote.get('net_roi'))}"
        )
        for regime in UP_SHADOW_REPORT_REGIMES:
            regime_quote = value["quote_by_regime"][regime]
            lines.append(
                f"  - DOWN影子 {regime}：尝试{regime_quote.get('attempts', 0)}，"
                f"报价{regime_quote.get('quoted', 0)}，"
                f"实盘等价可执行{regime_quote.get('band_matches', 0)}，"
                f"结算{regime_quote.get('samples', 0)}笔，"
                f"{regime_quote.get('wins', 0)}胜/{regime_quote.get('losses', 0)}负，"
                f"净{number(regime_quote.get('net_pnl'))}U，"
                f"ROI {pct(regime_quote.get('net_roi'))}"
            )
        lines.append(
            f"  - 实盘全部历史：结算{real.get('settled', 0)}笔，{real.get('wins', 0)}胜/{real.get('losses', 0)}负，"
            f"投入{float(real.get('stake', 0)):.2f}U，费用{float(real.get('fees', 0)):.4f}U，"
            f"净{number(real.get('net_pnl'))}U，ROI {pct(real.get('roi'))}"
        )
        lines.append(
            f"  - 实盘最近7天：结算{real_7d.get('settled', 0)}笔，{real_7d.get('wins', 0)}胜/{real_7d.get('losses', 0)}负，"
            f"投入{float(real_7d.get('stake', 0)):.2f}U，费用{float(real_7d.get('fees', 0)):.4f}U，"
            f"净{number(real_7d.get('net_pnl'))}U，ROI {pct(real_7d.get('roi'))}"
        )
        lines.append(
            f"  - 实盘最近3天：结算{real_3d.get('settled', 0)}笔，{real_3d.get('wins', 0)}胜/{real_3d.get('losses', 0)}负，"
            f"投入{float(real_3d.get('stake', 0)):.2f}U，费用{float(real_3d.get('fees', 0)):.4f}U，"
            f"净{number(real_3d.get('net_pnl'))}U，ROI {pct(real_3d.get('roi'))}"
        )
        lines.append(
            f"  - 实盘最近24小时：结算{real_24h.get('settled', 0)}笔，{real_24h.get('wins', 0)}胜/{real_24h.get('losses', 0)}负，"
            f"投入{float(real_24h.get('stake', 0)):.2f}U，费用{float(real_24h.get('fees', 0)):.4f}U，"
            f"净{number(real_24h.get('net_pnl'))}U，ROI {pct(real_24h.get('roi'))}"
        )
    lines.extend([
        "",
        "八、真实报价影子与优化实验",
        "--------------------------",
        f"- 尝试/报价/影子实盘等价可执行/当前实盘白名单可执行：{quotes['attempts']}/{quotes['quoted']}/{quotes['raw_executable']}/{quotes['live_executable']}",
        f"- 复用实盘原报价：{quotes['reused']}；超执行上限：{quotes['over_ceiling']}；行情门控拒绝：{quotes['policy_rejected']}；同市场去重：{quotes['dedup_rejected']}",
        "- 手续费口径：直接采用币安真实报价返回的feeAmount与扣费后净份额；缺字段的报价不进入收益统计。",
        f"- 平均报价减信号价：{quotes['average_drift']:+.6f}",
    ])
    for key, value in strategies["experiments"].items():
        lines.append(
            f"- {key}：尝试{value.get('attempts', 0)}，可执行{value.get('executable', 0)}，结算{value.get('samples', 0)}，"
            f"净{number(value.get('net_pnl'))}U，ROI {pct(value.get('net_roi'))}，保守ROI {pct(value.get('conservative_roi'))}"
        )
    for label, value in quotes["alignment"].items():
        lines.append(f"- 方向{label}：{value['settled']}笔，{value['wins']}胜/{value['losses']}负，净{number(value['net_pnl'])}U，ROI {pct(value['net_roi'])}")
    s3_shadow = strategies["s3_regime_shadow"]
    lines.extend([
        "- S3历史信号价背景：原始行情分类更接近实时门控，自适应分类只用于敏感性对照；两者都不是可成交报价证据。",
    ])
    for regime in selector.REGIMES:
        raw = strategies["s3_raw_simulation"][regime]
        adaptive_regime = strategies["s3_adaptive_simulation"][regime]
        lines.append(
            f"- S3 {regime}信号价模拟：原始分类{raw['samples']}笔 "
            f"{raw['wins']}胜/{raw['losses']}负 ROI {pct(raw['net_roi'])} "
            f"保守{pct(raw['conservative_roi'])}；自适应分类{adaptive_regime['samples']}笔 "
            f"{adaptive_regime['wins']}胜/{adaptive_regime['losses']}负 "
            f"ROI {pct(adaptive_regime['net_roi'])} 保守{pct(adaptive_regime['conservative_roi'])}"
        )
    lines.extend([
        "- S3行情细分：复用同一条S3真实报价影子，不新开行情或报价请求；实时行情分类为唯一主口径。",
        "- S3主比较：CHOP与NON_CHOP互斥；NON_CHOP再拆DOWN_TREND/UNCERTAIN/UP_TREND，UNKNOWN始终单列。",
        "- S3择时纪律：120秒主组、110秒和105秒实验组共享部分市场，三组只能分别比较，禁止相加。",
    ])
    for period_label, _ in S3_SHADOW_PERIODS:
        lines.append(f"- S3 {period_label}：")
        for phase in S3_SHADOW_PHASES:
            phase_stats = s3_shadow["periods"][period_label][phase]
            lines.append(format_s3_shadow_summary(
                f"  {phase}秒 CHOP", phase_stats["CHOP"],
            ))
            lines.append(format_s3_shadow_summary(
                f"  {phase}秒 NON_CHOP", phase_stats["NON_CHOP"],
            ))
            if phase_stats["UNKNOWN"]["attempts"]:
                lines.append(format_s3_shadow_summary(
                    f"  {phase}秒 UNKNOWN（不进入主比较）", phase_stats["UNKNOWN"],
                ))
    lines.append("- S3全部历史NON_CHOP诊断拆分（属于NON_CHOP子集，不能再次相加）：")
    for phase in S3_SHADOW_PHASES:
        phase_stats = s3_shadow["periods"]["全部历史"][phase]
        for regime in S3_NON_CHOP_REGIMES:
            lines.append(format_s3_shadow_summary(
                f"  {phase}秒 {regime}", phase_stats[regime],
            ))
    lines.extend([
        f"- S3证据门槛：满{s3_shadow['initial_review_min_settled']}个已结算样本只做首次复核；"
        f"至少{s3_shadow['deployment_evidence_min_markets']}个独立市场、报价后可执行率≥"
        f"{s3_shadow['minimum_execution_rate'] * 100:.0f}%、净收益>0且95%保守ROI>0，"
        "才有资格讨论服务实盘；达到门槛也不自动修改实盘。",
    ])
    reversal_section_start = len(lines)
    lines.extend([
        "",
        "八（二）、价格反转真实报价影子",
        "------------------------------",
        "- 规则：最后60秒和30秒分别观察；现价高于开盘影子买DOWN，低于开盘影子买UP；每次2U。",
        "- 三套阈值<=20U、<=30U、<=50U独立统计；同一节点复用同一份真实报价，不能把重叠样本相加。",
        "- 新增R30三维研究：互斥距离区间 × R60到R30轨迹 × 穿越次数；历史发现期与前向验证期严格分开。",
        "- 报价审计：同时保存信号时距离和真实2U报价返回时距离；R15/R5只观察后续路径，不产生额外模拟订单。",
        "- 手续费与收益：采用真实报价feeAmount、扣费后净份额及Binance RESOLVED官方结果。",
        f"- 状态：{reversal['state'].get('status', '尚无状态')}；只读={reversal['state'].get('read_only_shadow') is True}；最新样本={local_time(reversal['last_sample'])}",
        f"- 节点记录{reversal['total_nodes']}；错过时机{reversal['missed_timing']}；超50U跳过{reversal['threshold_skips']}；报价失败{reversal['quote_failures']}",
        f"- 后续路径观察：R15={reversal['post_entry_observations']['R15']}，"
        f"R5={reversal['post_entry_observations']['R5']}，"
        f"错过={reversal['post_entry_observations']['missed']}",
    ])
    for key in ("T20", "T30", "T50"):
        value = reversal["cohorts"][key]
        lines.append(
            f"- {key}全部节点：尝试{value['attempts']}，报价{value['quoted']}，结算{value['settled']}，"
            f"{value['wins']}胜/{value['losses']}负，胜率{pct(value['win_rate'])}，"
            f"净{number(value['net_pnl'])}U，ROI {pct(value['roi'])}，最大回撤{value['max_drawdown']:.4f}U，"
            f"均价差{number(value['average_distance'], 2)}U，"
            f"报价/含费有效价{number(value['average_quote_price'], 4)}/{number(value['average_effective_price'], 4)}"
        )
    for key in ("R60_T20", "R60_T30", "R60_T50", "R30_T20", "R30_T30", "R30_T50"):
        value = reversal["cohorts"][key]
        lines.append(
            f"- {key}：结算{value['settled']}，{value['wins']}胜/{value['losses']}负，"
            f"净{number(value['net_pnl'])}U，ROI {pct(value['roi'])}"
        )
    for key in ("R_FIRST_T20", "R_FIRST_T30", "R_FIRST_T50"):
        value = reversal["cohorts"][key]
        lines.append(
            f"- {key}每市场首单口径：结算{value['settled']}，{value['wins']}胜/{value['losses']}负，"
            f"净{number(value['net_pnl'])}U，ROI {pct(value['roi'])}"
        )
    trajectory = reversal["trajectory_analysis"]
    lines.append("- R30细分样本单位：每市场一个R30观察；标签可以重叠，但总收益不重复相加。")
    for phase, label in (
        (reversal_shadow.DISCOVERY_ANALYSIS_PHASE, "历史发现期"),
        (reversal_shadow.FORWARD_ANALYSIS_PHASE, "前向验证期"),
    ):
        value = trajectory["phases"][phase]
        lines.append(
            f"- {label}：结算{value['settled']}，{value['wins']}胜/{value['losses']}负，"
            f"净{number(value['net_pnl'])}U，ROI {pct(value['roi'])}"
        )
    distance_labels = {"D20_25": "20-25U", "D25_30": "25-30U"}
    trajectory_labels = {
        "APPROACH_GE5": "靠近≥5U",
        "FLAT_LT5": "基本不变(<5U)",
        "WIDEN_5_15": "远离5-15U",
        "WIDEN_GE15": "远离≥15U",
    }
    for distance_name, distance_label in distance_labels.items():
        for trajectory_name, trajectory_label in trajectory_labels.items():
            value = trajectory["distance_trajectory_cells"][
                f"{distance_name}|{trajectory_name}"
            ]
            lines.append(
                f"- R30 {distance_label}/{trajectory_label}：结算{value['settled']}，"
                f"{value['wins']}胜/{value['losses']}负，净{number(value['net_pnl'])}U，"
                f"ROI {pct(value['roi'])}"
            )
        value = trajectory["crossed_cells"][distance_name]
        lines.append(
            f"- R30 {distance_label}/期间穿越开盘价：结算{value['settled']}，"
            f"{value['wins']}胜/{value['losses']}负，净{number(value['net_pnl'])}U，"
            f"ROI {pct(value['roi'])}"
        )
    lines.append(
        "- 穿越口径：历史样本只能由R60/R30两端异号推断至少1次；"
        "v2前向样本使用本地depth20@100ms来源并约200ms轮询，按采样统计0/1/2+次。"
    )
    for name, label in (
        ("CROSS_NOT_OBSERVED", "历史两端未观察到穿越"),
        ("CROSS_AT_LEAST_1", "历史至少穿越1次"),
        ("CROSS_0_SAMPLED", "前向采样0次"),
        ("CROSS_1_SAMPLED", "前向采样1次"),
        ("CROSS_2_PLUS_SAMPLED", "前向采样2次以上"),
    ):
        value = trajectory["crossing_count_buckets"][name]
        if value["attempts"]:
            lines.append(
                f"  - {label}：结算{value['settled']}，{value['wins']}胜/"
                f"{value['losses']}负，净{number(value['net_pnl'])}U，ROI {pct(value['roi'])}"
            )
    candidate_labels = {
        "D20_25_APPROACH": "20-25U/靠近≥5U",
        "D20_25_CROSSED": "20-25U/穿越",
        "D25_30_APPROACH": "25-30U/靠近≥5U",
        "D25_30_CROSSED": "25-30U/穿越",
        "D20_30_FLAT_CONTROL": "20-30U/不变对照",
        "D20_30_WIDEN_5_15_FAILURE_CONTROL": "20-30U/远离5-15U失败对照",
    }
    lines.append("- 前向候选口径：仅v2启动后、报价返回仍在原距离区间的R30真实2U报价。")
    for name, label in candidate_labels.items():
        gate = trajectory["candidate_validation"][name]["forward_execution_aligned"]
        value = gate["metrics"]
        lines.append(
            f"- 前向 {label}：结算{value['settled']}，{value['wins']}胜/{value['losses']}负，"
            f"净{number(value['net_pnl'])}U，ROI {pct(value['roi'])}，"
            f"实盘讨论门槛={'通过' if gate['ready_for_live_discussion'] else '未通过'}"
        )
    quote_audit = trajectory["quote_return_audit"]
    lines.append(
        f"- 报价返回距离审计：有效{quote_audit['valid']}，仍在原区间"
        f"{quote_audit['same_signal_distance_interval']}，跨区间"
        f"{quote_audit['changed_signal_distance_interval']}。"
    )
    for count in (0, 1, 3, 5):
        value = trajectory["outlier_sensitivity"][f"remove_top_{count}"]
        lines.append(
            f"- 全部R30去掉最大盈利{count}笔：结算{value['settled']}，"
            f"净{number(value['net_pnl'])}U，ROI {pct(value['roi'])}"
        )
    for size in (50, 100, 200):
        value = trajectory["rolling_settled"][str(size)]
        lines.append(
            f"- 最近{size}个R30已结算样本（实际{value['settled']}）："
            f"净{number(value['net_pnl'])}U，ROI {pct(value['roi'])}"
        )
    quote_band_text = []
    for name, label in (
        ("Q00_02", "≤0.02"), ("Q02_04", "0.02-0.04"),
        ("Q04_06", "0.04-0.06"), ("Q06_10", "0.06-0.10"),
        ("Q10_15", "0.10-0.15"), ("QGT15", ">0.15"),
    ):
        value = trajectory["quote_price_bands"][name]
        quote_band_text.append(
            f"{label}:{value['settled']}笔/{number(value['net_pnl'])}U/{pct(value['roi'])}"
        )
    lines.append("- R30真实报价价格带（观察项，不是过滤条件）：" + "；".join(quote_band_text))
    if reversal_shadow.OUTPUT_REPORT.exists():
        reversal_report_text = reversal_shadow.OUTPUT_REPORT.read_text(
            encoding="utf-8-sig"
        ).strip()
        if reversal_report_text:
            lines[reversal_section_start:] = [
                "",
                "八（二）、价格反转真实报价影子",
                "------------------------------",
                *reversal_report_text.splitlines(),
            ]
    lines.extend([
        "",
        "八（三）、UP方向专项审计",
        "------------------------",
        f"- 当前UP实盘：{'已启用' if live['up_enabled'] else '未启用'}；"
        f"当前权威白名单方向={','.join(live['configured_directions']) or '无'}，配置={LIVE_CONFIG_VERSION}。",
        "- S1-S7定义说明：七个固定组全部买DOWN；U1是历史ob UP60，U2是strict_up UP30/信号0.55-0.69/真实报价0.55-0.59/CHOP，U3是历史ob UP30，U4是当前market_ob_taker UP60/信号0.55-0.69/真实报价0.55-0.59/成交硬上限0.60/UP_TREND/2U，U5是strict_up UP60/信号与真实报价0.55-0.69/成交硬上限0.70/UP_TREND/2U；均单列统计。",
        "- 口径隔离：历史实盘=真实下单；v7.3 signal-price/live-aligned=模拟；真实报价影子=所有当前策略与研究候选均按2U报价且不下单。三类数据禁止相加。",
    ])
    for period_label, direction_key in (
        ("全部历史", "by_direction"),
        ("最近7天", "by_direction_7d"),
        ("最近24小时", "by_direction_24h"),
    ):
        for direction in ("UP", "DOWN"):
            lines.append(format_live_direction_summary(
                period_label, direction, live[direction_key][direction],
            ))
    lines.extend([
        "- v7.3官方结算的UP/DOWN及signal-price/live-aligned独立摘要见第四节；它们都不等于真实报价。",
        "- 以下两档均为market_ob_taker UP 30秒真实2U报价影子；可执行表示满足实盘等价报价条件，不表示已下单。",
        "- UP报价影子收益采用真实报价返回的feeAmount与扣费后净份额；缺少含费字段的记录不进入结算收益。",
        "- 最近7天全部UP规则目录（完整列出，不只展示赢家）：",
    ])
    for item in strategies["up_recent_7d_catalog"]:
        lines.append(
            f"  - {item['rule']} UP {item['phase']}秒：{item['samples']}笔，"
            f"{item['wins']}胜/{item['losses']}负，净ROI {pct(item['net_roi'])}，"
            f"新增报价组={'是' if item['selected'] else '否'}"
        )
    for label, value in strategies["up_quote_shadow"].items():
        lines.append(format_up_quote_shadow_summary(label, value))
    lines.extend([
        "- 正收益UP前向组：按2026-09-04最近7天模拟净ROI>0固定入组；当前U2白名单组合复用2U实盘报价，U1、U3及其余规则×行情×价格带仍请求真实2U报价且只观察。",
        "- 下列每个规则固定显示UNCERTAIN、UP_TREND、DOWN_TREND、CHOP四行；未入选或尚无样本也显示0。",
    ])
    for label, regime_rows in strategies["up_positive_regime_shadow"].items():
        lines.append(f"- {label}")
        for regime in UP_SHADOW_REPORT_REGIMES:
            lines.append(format_up_regime_shadow_summary(regime, regime_rows[regime]))
    adaptive = strategies["adaptive_live_path"]
    plan = strategies["adaptive_state"].get("plan", {})
    lines.extend([
        "",
        "九、自适应策略",
        "--------------",
        f"- 当前计划：{json.dumps(plan, ensure_ascii=False, sort_keys=True)}",
        f"- 当前真实报价链路：尝试{adaptive.get('attempts', 0)}，报价{adaptive.get('quoted', 0)}，可执行{adaptive.get('executable', 0)}，结算{adaptive.get('settled', 0)}，"
        f"{adaptive.get('wins', 0)}胜/{adaptive.get('losses', 0)}负，净{number(adaptive.get('net_pnl'))}U，ROI {pct(adaptive.get('net_roi'))}",
        "- 旧信号价未来影子与当前真实报价链路分开，不能相加或互相替代。",
        "",
        "十、官方实盘与账户",
        "------------------",
        "- 主口径：以下历史总计合并全部真实配置与全部日期，不使用每日重置统计代替。",
        f"- 历史实盘总计：尝试/提交/成交/FOK零成交/报价拒绝：{live['lifetime']['attempts']}/{live['lifetime']['submitted']}/{live['lifetime']['filled']}/{live['lifetime']['fok_zero']}/{live['lifetime']['quote_rejected']}",
        f"- 历史实盘总计：{live['lifetime']['settled']}笔，{live['lifetime']['wins']}胜/{live['lifetime']['losses']}负，胜率{float(live['lifetime']['win_rate']) * 100:.2f}%，累计投入{float(live['lifetime']['stake']):.2f}U，净{number(live['lifetime']['net_pnl'])}U，费用{float(live['lifetime']['fees']):.4f}U，ROI {pct(live['lifetime']['roi'])}",
        f"- 历史独立市场：{live['lifetime']['settled_markets']}个，{live['lifetime']['market_wins']}胜/{live['lifetime']['market_losses']}负，市场胜率{float(live['lifetime']['market_win_rate']) * 100:.2f}%；重叠市场{live['lifetime']['overlap_markets']}个",
        f"- 历史风险：最大回撤{float(live['lifetime']['max_drawdown']):.4f}U；最长连亏{live['lifetime']['max_loss_streak']}；总成交率{float(live['lifetime']['fill_rate']) * 100:.2f}%",
        f"- 最近7天实盘：尝试{live['last7d']['attempts']}，成交{live['last7d']['filled']}，结算{live['last7d']['settled']}笔，"
        f"{live['last7d']['wins']}胜/{live['last7d']['losses']}负，胜率{float(live['last7d']['win_rate']) * 100:.2f}%，"
        f"投入{float(live['last7d']['stake']):.2f}U，费用{float(live['last7d']['fees']):.4f}U，"
        f"净{number(live['last7d']['net_pnl'])}U，ROI {pct(live['last7d']['roi'])}，最大回撤{float(live['last7d']['max_drawdown']):.4f}U",
        f"- 最近3天实盘：尝试{live['last3d']['attempts']}，成交{live['last3d']['filled']}，结算{live['last3d']['settled']}笔，"
        f"{live['last3d']['wins']}胜/{live['last3d']['losses']}负，胜率{float(live['last3d']['win_rate']) * 100:.2f}%，"
        f"投入{float(live['last3d']['stake']):.2f}U，费用{float(live['last3d']['fees']):.4f}U，"
        f"净{number(live['last3d']['net_pnl'])}U，ROI {pct(live['last3d']['roi'])}，最大回撤{float(live['last3d']['max_drawdown']):.4f}U",
        f"- 最近24小时实盘：尝试{live['last24']['attempts']}，成交{live['last24']['filled']}，结算{live['last24']['settled']}笔，"
        f"{live['last24']['wins']}胜/{live['last24']['losses']}负，胜率{float(live['last24']['win_rate']) * 100:.2f}%，"
        f"投入{float(live['last24']['stake']):.2f}U，费用{float(live['last24']['fees']):.4f}U，"
        f"净{number(live['last24']['net_pnl'])}U，ROI {pct(live['last24']['roi'])}，最大回撤{float(live['last24']['max_drawdown']):.4f}U",
        f"- 最近24小时执行延迟：信号到程序发现平均{live['last24']['average_source_to_runner_detect_ms']:.1f}ms"
        f"（n={live['last24']['source_to_runner_detect_samples']}）；报价API平均{live['last24']['average_quote_api_latency_ms']:.1f}ms"
        f"（n={live['last24']['quote_latency_samples']}）；下单API平均{live['last24']['average_order_api_latency_ms']:.1f}ms"
        f"（n={live['last24']['order_latency_samples']}）。三段分开统计，不把网络等待误算成本地读取。",
        "- 最近7天、3天和24小时均按实盘意图首次创建时间归属，跨日结算不重复计算。",
        "- 最近7天按入场时记录的行情分类拆分（只算真实实盘；不使用当前规则追溯重算）：",
    ])
    current_live_labels = tuple(
        label for label, cell_id in STABLE_CELLS.items()
        if cell_id in selector.CURRENT_LIVE_CELLS
    ) + (
        (U1_LIVE_LABEL,) if selector.U1_CELLS & selector.CURRENT_LIVE_CELLS else ()
    ) + (
        (U2_LIVE_LABEL,) if selector.U2_LIVE_CELLS & selector.CURRENT_LIVE_CELLS else ()
    ) + (
        (U3_LIVE_LABEL,)
        if selector.OB_UP_30_LIVE_CELLS & selector.CURRENT_LIVE_CELLS else ()
    ) + (
        (U4_LIVE_LABEL,)
        if selector.MARKET_OB_TAKER_UP_60_LIVE_CELL in selector.CURRENT_LIVE_CELLS else ()
    )
    for regime in UP_SHADOW_REPORT_REGIMES:
        regime_data = live["by_regime_7d"][regime]
        total = regime_data["total"]
        lines.append(
            f"- {regime}：尝试{total['attempts']}，成交{total['filled']}，结算{total['settled']}笔，"
            f"{total['wins']}胜/{total['losses']}负，净{number(total['net_pnl'])}U，ROI {pct(total['roi'])}"
        )
        for label, value in regime_data["by_strategy"].items():
            if label not in current_live_labels and int(value["attempts"]) == 0:
                continue
            lines.append(
                f"  - {label}：尝试{value['attempts']}，成交{value['filled']}，结算{value['settled']}笔，"
                f"{value['wins']}胜/{value['losses']}负，净{number(value['net_pnl'])}U，ROI {pct(value['roi'])}"
            )
    unknown_regime = live["by_regime_7d"]["UNKNOWN"]
    if int(unknown_regime["total"]["attempts"]) > 0:
        total = unknown_regime["total"]
        lines.append(
            f"- UNKNOWN（缺少有效入场行情标签）：尝试{total['attempts']}，成交{total['filled']}，"
            f"结算{total['settled']}笔，{total['wins']}胜/{total['losses']}负，"
            f"净{number(total['net_pnl'])}U，ROI {pct(total['roi'])}"
        )
        for label, value in unknown_regime["by_strategy"].items():
            if int(value["attempts"]) == 0:
                continue
            lines.append(
                f"  - {label}：尝试{value['attempts']}，成交{value['filled']}，结算{value['settled']}笔，"
                f"{value['wins']}胜/{value['losses']}负，净{number(value['net_pnl'])}U，ROI {pct(value['roi'])}"
            )
    for period_label, strategy_key in (
        ("全部历史", "by_strategy"),
        ("最近7天", "by_strategy_7d"),
        ("最近3天", "by_strategy_3d"),
        ("最近24小时", "by_strategy_24h"),
    ):
        lines.append(f"- {period_label}按策略组分别统计（S1-S7及U1-U3）：")
        for label, value in live[strategy_key].items():
            lines.append(format_live_strategy_summary(label, value))
    lines.extend([
        "- 最近周期与历史配置仅作审计辅助，不替代上面的策略累计。",
        f"- 当前配置：{LIVE_CONFIG_VERSION}",
        f"- 尝试/提交/成交/FOK零成交/报价拒绝：{current['attempts']}/{current['submitted']}/{current['filled']}/{current['fok_zero']}/{current['quote_rejected']}",
        f"- 结算：{current['settled']}笔，{current['wins']}胜/{current['losses']}负，净{number(current['net_pnl'])}U，费用{float(current['fees']):.4f}U，ROI {pct(current['roi'])}",
        f"- 最大回撤：{float(current['max_drawdown']):.4f}U；最长连亏：{current['max_loss_streak']}；成交率：{float(current['fill_rate']) * 100:.2f}%",
        "- 按历史配置拆分（审计辅助）：",
    ])
    for key, value in live["by_config"].items():
        lines.append(
            f"- {key}：{value['settled']}笔，{value['wins']}胜/{value['losses']}负，"
            f"净{number(value['net_pnl'])}U，ROI {pct(value['roi'])}"
        )
    lines.append("- 当前配置按策略拆分（审计辅助）：")
    for key, value in live["by_policy"].items():
        lines.append(f"- {key}：{value['settled']}笔，{value['wins']}胜/{value['losses']}负，净{number(value['net_pnl'])}U，ROI {pct(value['roi'])}")
    if account.get("available"):
        lines.extend([
            f"- 官方余额：{json.dumps(account['balances'], ensure_ascii=False, sort_keys=True)}",
            f"- 官方挂单/未结束仓位/待领取：{account['active_orders']}/{account['ongoing_positions']}/{account['pending_claim']}",
        ])
    else:
        lines.append(f"- 官方账户查询失败或跳过：{account.get('error', 'UNKNOWN')}（不使用旧余额替代）")
    lines.extend([
        "",
        "十一、重叠审计",
        "----------------",
        "- 当前全部实盘策略均复用提交前的同一次4U报价；S1、strict_up UP30、S6及未获批准组合继续2U真实报价影子。",
        "- S3主体与105/110秒重报价实验属于相关样本。",
        f"- S5与S4/S6是不同时间点的相关加仓，不是独立分散；历史同市场重叠："
        f"S4-S5 {strategies['overlaps']['S4-S5']['markets']}个/较小组{pct(strategies['overlaps']['S4-S5']['share_of_smaller'])}，"
        f"S5-S6 {strategies['overlaps']['S5-S6']['markets']}个/较小组{pct(strategies['overlaps']['S5-S6']['share_of_smaller'])}。",
        f"- S6与S7历史同市场重叠：{strategies['overlaps']['S6-S7']['markets']}个/较小组"
        f"{pct(strategies['overlaps']['S6-S7']['share_of_smaller'])}；二者不能作为两份独立证据。",
        "- S1/S4/S6与strict_up UP30不在实盘；S3仅CHOP为4U实盘。当前不同实盘策略仍保持同场互斥，全部受48U硬上限保护；S5继续禁止BTC高于本轮开盘。",
        "- v7.3每个市场包含多个规则和阶段；v7.4/v7.5与v7.3也会共享市场，交易笔数不能相加成独立样本。",
        "- 旧v15/v16/v17实盘、当前v18实盘、自适应旧信号价影子和当前v18真实报价链路必须分开。",
        "",
        "十二、结论与建议",
        "----------------",
    ])
    s1 = live["by_strategy"]["S1"]
    s3 = strategies["stable"]["S3"]["quote"]
    s4 = live["by_strategy"]["S4"]
    s5 = live["by_strategy"]["S5"]
    s6 = live["by_strategy"]["S6"]
    u1 = live["by_strategy"][U1_LIVE_LABEL]
    u2 = live["by_strategy"][U2_LIVE_LABEL]
    u3 = live["by_strategy"][U3_LIVE_LABEL]
    u4 = live["by_strategy"][U4_LIVE_LABEL]
    all_processes_running = all(process.values())
    if all_processes_running and live_runtime["order_gate_open"]:
        current_health = "全部核心进程均运行，实盘本地下单门控已武装并开放"
    elif all_processes_running:
        current_health = (
            "核心进程均存活，但实盘本地下单门控未开放："
            + "；".join(live_runtime["blockers"])
        )
    else:
        current_health = "存在未检测到的核心进程，请先处理运行状态"
    lines.extend([
        f"- 当前是否正常：{current_health}。",
        f"- 历史实盘总计{live['lifetime']['settled']}笔，累计净{number(live['lifetime']['net_pnl'])}U，ROI {pct(live['lifetime']['roi'])}；这是实盘主结论。",
        f"- S1历史实盘累计{s1.get('settled', 0)}笔，{s1.get('wins', 0)}胜/{s1.get('losses', 0)}负，"
        f"净{number(s1.get('net_pnl'))}U，ROI {pct(s1.get('roi'))}；"
        f"S5历史实盘累计{s5.get('settled', 0)}笔，{s5.get('wins', 0)}胜/{s5.get('losses', 0)}负，"
        f"净{number(s5.get('net_pnl'))}U，ROI {pct(s5.get('roi'))}。",
        f"- S4历史实盘累计{s4.get('settled', 0)}笔，净{number(s4.get('net_pnl'))}U，ROI {pct(s4.get('roi'))}；"
        f"S6历史实盘累计{s6.get('settled', 0)}笔，净{number(s6.get('net_pnl'))}U，ROI {pct(s6.get('roi'))}。",
        f"- U1（ob UP 60秒、0.40-0.54）历史实盘累计{u1.get('settled', 0)}笔，"
        f"净{number(u1.get('net_pnl'))}U，ROI {pct(u1.get('roi'))}；当前已退出实盘，继续影子观察。",
        f"- U2（strict_up UP 30秒）历史实盘累计{u2.get('settled', 0)}笔，"
        f"净{number(u2.get('net_pnl'))}U，ROI {pct(u2.get('roi'))}；已退出实盘，保留2U真实报价影子。",
        f"- U3（历史ob UP 30秒、0.40-0.69、UP_TREND/DOWN_TREND）实盘累计{u3.get('settled', 0)}笔，"
        f"净{number(u3.get('net_pnl'))}U，ROI {pct(u3.get('roi'))}；现已退出实盘，全部恢复为2U真实报价影子。",
        f"- U4（当前market_ob_taker UP 60秒、信号0.55-0.69、真实报价0.55-0.59、成交硬上限0.60、UP_TREND、2U）实盘累计{u4.get('settled', 0)}笔，"
        f"净{number(u4.get('net_pnl'))}U，ROI {pct(u4.get('roi'))}；其他行情和价格带继续真实报价影子。",
        f"- S3真实报价影子累计净{number(s3.get('net_pnl'))}U；S3 CHOP为4U实盘，其他行情与S2/S4、非UNCERTAIN的S7及其他非白名单策略继续2U影子。",
        "- 自适应只有在真实报价样本、执行率、净收益和保守ROI全部通过时才具备实盘依据。",
        "- 当前按授权启用：S5（原门控再加5分钟动量>0）、S7原样、S3 CHOP、ob UP120且OB≥90，均为4U；S7冲突否决及其他对照保留2U真实报价影子；单窗口最大真实暴露48U。",
        "",
        "报告完整性",
        "----------",
    ])
    rendered = "\n".join(lines) + "\n"
    missing = [section for section in REQUIRED_SECTIONS if section not in rendered]
    lines.extend([
        f"- 固定章节：{len(REQUIRED_SECTIONS)}项",
        f"- 缺失章节：{json.dumps(missing, ensure_ascii=False)}",
        f"- 结果：{'完整' if not missing else '不完整'}",
    ])
    lines.extend([
        "",
        "固定附录：Binance vs Polymarket BTC 5分钟差价",
        "---------------------------------------------",
    ])
    if SPREAD_TRACKER_REPORT.exists():
        try:
            tracker_text = SPREAD_TRACKER_REPORT.read_text(encoding="utf-8-sig").strip()
        except OSError as exc:
            lines.append(f"- 差价跟踪报告读取失败：{type(exc).__name__}")
        else:
            lines.extend(tracker_text.splitlines())
    else:
        lines.append("- 差价跟踪器尚未生成报告；本附录保留，启动后自动填充。")
    if SPREAD_TRACKER_STATE.exists():
        try:
            tracker_state = json.loads(SPREAD_TRACKER_STATE.read_text(encoding="utf-8-sig"))
        except (OSError, json.JSONDecodeError):
            lines.append("- 跟踪器状态文件当前不可读。")
        else:
            lines.append(
                f"- 跟踪器运行核验：状态={tracker_state.get('status', 'UNKNOWN')}，"
                f"阶段={tracker_state.get('mode', 'VALIDATION')}，"
                f"完整窗口={tracker_state.get('complete_windows', 0)}/300，"
                f"只读={tracker_state.get('read_only') is True}。"
            )
    return "\n".join(lines) + "\n"


def atomic_write(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    temp.write_text(content, encoding="utf-8-sig")
    os.replace(temp, path)


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate the fixed-scope complete BTC 5-minute review")
    parser.add_argument("--skip-account", action="store_true", help="skip the read-only official account query")
    parser.add_argument("--output", type=Path, default=OUTPUT_FILE)
    args = parser.parse_args()
    now = datetime.now(timezone.utc)
    content = render_report(now, include_account=not args.skip_account)
    atomic_write(args.output, content)
    print(f"[COMPLETE REVIEW] {args.output}")
    print(f"[COMPLETE REVIEW] sections={len(REQUIRED_SECTIONS)} root={ROOT}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
