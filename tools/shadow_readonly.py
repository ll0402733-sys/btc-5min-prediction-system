"""Forward S4/S6 quotes using an API-key-only client; no live worker or wallet."""
from __future__ import annotations
import argparse
import json
import msvcrt
import time
from datetime import datetime, timezone
from decimal import Decimal

from runtime import DATA_DIR, CONTROL_LOGS_DIR, append_row, atomic_json, initialize
from btc_exchange_clock import exchange_clock_status
from btc_quote_shadow import AdaptiveRegimeTracker, prepare_record, annotate_batch, snapshot_key
from btc_strategy_selector import S4_CELL, S6_CELL
from predict_execution import PredictReadOnlyClient

CELLS = {S4_CELL: "S4", S6_CELL: "S6"}
SOURCE = DATA_DIR / "rule_research_trades.jsonl"
OUTPUT = CONTROL_LOGS_DIR / "predict_quote_shadow.jsonl"

def fresh(record, now):
    try:
        age = now - record["_dt"].timestamp()
        return 0 <= age <= 20 and record.get("_cell_id") in CELLS and record.get("status") == "OPEN"
    except (KeyError, TypeError, AttributeError):
        return False

def quote(client, record):
    base = {"schema": "public_s4_s6_v1", "source": "forward_readonly_quote", "status": "QUOTE_FAILED",
            "logged_at": datetime.now(timezone.utc).isoformat(), "title": record.get("title"),
            "rule": record.get("rule"), "direction": record.get("dir"), "phase": record.get("phase"),
            "regime": record.get("regime"), "adaptive_regime": record.get("_adaptive_regime"),
            "cell_id": record["_cell_id"], "strategy": CELLS[record["_cell_id"]],
            "signal_price": record.get("mp"), "btc_move_pct": record.get("btc_move_pct"),
            "amount_usdt": "2", "full_fill_assumption": True, "synthetic": False}
    before = time.monotonic()
    if not fresh(record, time.time()):
        return dict(base, reason="signal_stale_or_not_open", quote_latency_ms=0)
    try:
        market = client.resolve_market(record)
        prepared = client.quote_market_buy(market=market, direction=str(record["dir"]), stake_usdt=Decimal("2"))
        # A quote older than the signal window is retained as a failed observation.
        if not fresh(record, time.time()):
            base["reason"] = "signal_expired_during_quote"
        elif not 0 <= time.time() * 1000 - prepared.orderbook_update_timestamp_ms <= 5000:
            base["reason"] = "orderbook_stale_or_timestamp_missing"
        else:
            base.update(status="QUOTED", predict_market_id=market.market_id,
                        quote_average_price=str(prepared.average_price),
                        quote_worst_price=str(prepared.worst_book_price),
                        signed_max_price=str(prepared.signed_max_price),
                        planned_spend_usdt=str(prepared.planned_spend_usdt),
                        planned_shares=str(prepared.gross_shares),
                        estimated_fee_shares=str(prepared.estimated_fee_shares),
                        estimated_net_shares=str(prepared.estimated_net_shares),
                        fee_rate_bps=market.fee_rate_bps,
                        orderbook_update_timestamp_ms=prepared.orderbook_update_timestamp_ms)
    except Exception as exc:
        # Exception text may contain provider URLs or credentials; keep only its type.
        base["reason"] = type(exc).__name__
    base["quote_latency_ms"] = round((time.monotonic() - before) * 1000, 3)
    return base

def warm_and_seek(handle, tracker):
    handle.seek(0, 2)
    end = handle.tell()
    handle.seek(max(0, end - 2_000_000))
    if handle.tell():
        handle.readline()
    seen = set()
    while handle.tell() < end:
        line = handle.readline()
        if not line.endswith(b"\n"):
            break
        try:
            value = prepare_record(json.loads(line))
            if value is not None and snapshot_key(value) not in seen:
                seen.add(snapshot_key(value))
                tracker.classify(value)
        except (ValueError, TypeError, KeyError):
            continue
    handle.seek(end)

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true", help="initialize and verify read-only config; no historical quotes")
    args = parser.parse_args()
    initialize()
    with (CONTROL_LOGS_DIR / "public_s4_s6.lock").open("a+b") as lock:
        lock.seek(0); lock.write(b"1"); lock.flush(); lock.seek(0)
        msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        client = PredictReadOnlyClient()
        try:
            tracker = AdaptiveRegimeTracker()
            # Keep only recent dedupe keys; all attempts, including failures, are recorded.
            seen = {}
            with SOURCE.open("rb") as handle:
                warm_and_seek(handle, tracker)
                while True:
                    if SOURCE.stat().st_size < handle.tell():
                        handle.seek(0)
                    position = handle.tell()
                    line = handle.readline()
                    if not line.endswith(b"\n"):
                        handle.seek(position)
                        atomic_json(CONTROL_LOGS_DIR / "public_s4_s6_state.json", {
                            "mode": "READ_ONLY", "updated_at": datetime.now(timezone.utc).isoformat(),
                            "clock_synced": exchange_clock_status()["synced"], "offset": position,
                            "recent_attempts": len(seen)})
                        if args.once:
                            break
                        time.sleep(.2)
                        continue
                    try:
                        record = prepare_record(json.loads(line))
                    except (ValueError, TypeError, KeyError):
                        continue
                    if record is None:
                        continue
                    annotate_batch([record], tracker)
                    now = time.time()
                    if not fresh(record, now) or not exchange_clock_status()["synced"]:
                        continue
                    key = (record.get("title"), record["_cell_id"])
                    seen = {k: t for k, t in seen.items() if now - t < 600}
                    if key in seen:
                        continue
                    seen[key] = now
                    append_row(OUTPUT, quote(client, record))
        finally:
            client.session.close()
            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)

if __name__ == "__main__":
    main()
