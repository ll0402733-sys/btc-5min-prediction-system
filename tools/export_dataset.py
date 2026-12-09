"""Schema allowlist export; never forwards arbitrary fields, free text or exceptions."""
from __future__ import annotations
import argparse
import glob
import hashlib
import json
import re
import sqlite3
import tempfile
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from contextlib import closing
from runtime import configure_console

def number(value, *, positive=False):
    if isinstance(value, bool):
        raise ValueError("boolean amount")
    text = str(value)
    if len(text) > 40 or not re.fullmatch(r"-?\d{1,16}(?:\.\d{1,20})?", text):
        raise ValueError("invalid numeric value")
    parsed = Decimal(text)
    if not parsed.is_finite() or (positive and parsed <= 0):
        raise ValueError("invalid amount")
    return text

def integer(value):
    text = number(value)
    if not re.fullmatch(r"\d{1,16}", text):
        raise ValueError("invalid integer")
    return int(text)

def iso(value):
    if not isinstance(value, str) or len(value) > 40:
        raise ValueError("invalid timestamp")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("timezone required")
    return parsed.astimezone(timezone.utc).isoformat()

def enum(value, choices):
    if value not in choices:
        raise ValueError("unknown enum")
    return value

def public_row(row):
    source = enum(row.get("source"), {"binance_spot_ws", "binance_spot_rest_backfill", "synthetic_demo"})
    kind = enum(row.get("kind"), {"trade", "depth20", "kline_1m"})
    if type(row.get("synthetic")) is not bool or row["synthetic"] != (source == "synthetic_demo"):
        raise ValueError("synthetic label mismatch")
    out = {"schema": "btc_public_v1", "source": source, "kind": kind, "synthetic": row["synthetic"],
           "symbol": enum(row.get("symbol"), {"BTCUSDT"}), "received_at_ms": integer(row["received_at_ms"]),
           "event_time_ms": integer(row["event_time_ms"]) if row.get("event_time_ms") is not None else None}
    if kind == "trade":
        out.update(trade_id=integer(row["trade_id"]), trade_time_ms=integer(row["trade_time_ms"]),
                   price=number(row["price"], positive=True), quantity=number(row["quantity"], positive=True))
        if type(row["buyer_is_maker"]) is not bool:
            raise ValueError("invalid trade side")
        out["buyer_is_maker"] = row["buyer_is_maker"]
    elif kind == "depth20":
        out["last_update_id"] = integer(row["last_update_id"])
        for side in ("bids", "asks"):
            if not isinstance(row[side], list) or not 1 <= len(row[side]) <= 20:
                raise ValueError("invalid depth")
            out[side] = [[number(p, positive=True), number(q)] for p, q in row[side]]
    else:
        out.update(open_time_ms=integer(row["open_time_ms"]), close_time_ms=integer(row["close_time_ms"]))
        for field in ("open", "high", "low", "close", "volume"):
            out[field] = number(row[field])
        if type(row["closed"]) is not bool:
            raise ValueError("invalid candle state")
        out["closed"] = row["closed"]
    return out

def shadow_row(row):
    public = row.get("schema") == "btc_shadow_public_v1"
    reversal = row.get("node") == "R30" or (public and row.get("cell_id") == "R30")
    if row.get("status") not in {"QUOTED", "SETTLED", "QUOTE_FAILED"}:
        raise ValueError("not a quote observation")
    cell = row.get("cell_id", "R30" if reversal else "")
    if cell != "R30" and not re.fullmatch(r"(?:ob|strict_up|strict_down|market_ob_taker):(UP|DOWN):(30|60|120):0\.\d{2}-0\.\d{2}", str(cell)):
        raise ValueError("invalid cell")
    out = {"schema": "btc_shadow_public_v1", "kind": "shadow", "synthetic": False,
           "cell_id": cell, "status": row["status"], "full_fill_assumption": True,
           "time": iso(row.get("time") or row.get("capture_time") or row.get("logged_at")),
           "direction": enum(row.get("direction"), {"UP", "DOWN"})}
    if row.get("synthetic") is True:
        out["synthetic"] = True
    if row.get("predict_market_id") is not None:
        out["predict_market_id"] = integer(row["predict_market_id"])
    mapping = {"quote_price": "quote_price" if reversal or public else "quote_average_price",
               "gross_shares": "gross_shares" if reversal or public else "planned_shares",
               "planned_spend_usdt": "planned_spend_usdt", "quote_latency_ms": "quote_latency_ms",
               "btc_move_pct": "btc_move_pct", "net_pnl_usdt": "net_pnl_usdt"}
    for target, source in mapping.items():
        if row.get(source) is not None:
            out[target] = number(row[source])
    if row.get("settled") is True and row.get("settlement_source") == "predict_resolved":
        out.update(settled=True, settlement_source="predict_resolved",
                   result_direction=enum(row.get("result_direction"), {"UP", "DOWN", "FLAT"}))
    else:
        out["settled"] = False
        out.pop("net_pnl_usdt", None)
    return out

def sanitize(row):
    if not isinstance(row, dict):
        raise ValueError("not an object")
    if row.get("schema") == "btc_public_v1":
        return public_row(row)
    return shadow_row(row)

def identity(row):
    if row["kind"] == "trade":
        key = (row["source"], row["kind"], row["trade_id"])
    elif row["kind"] == "depth20":
        key = (row["source"], row["kind"], row["last_update_id"])
    elif row["kind"] == "kline_1m":
        key = (row["source"], row["kind"], row["open_time_ms"], row["closed"], row.get("event_time_ms"))
    else:
        key = (row["schema"], row["cell_id"], row.get("predict_market_id"), row["time"], row["direction"])
    return hashlib.sha256(json.dumps(key).encode()).hexdigest()

def export(paths, destination):
    destination = Path(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    counts = {"written": 0, "rejected": 0, "duplicates": 0}
    # Disk-backed dedupe keeps memory bounded for multi-day high-frequency input.
    with tempfile.TemporaryDirectory(prefix="btc-export-") as temporary:
        with closing(sqlite3.connect(str(Path(temporary) / "seen.sqlite"))) as db, db:
            db.execute("CREATE TABLE seen (id TEXT PRIMARY KEY)")
            with destination.open("x", encoding="utf-8", newline="\n") as output:
                for path in paths:
                    with Path(path).open("r", encoding="utf-8-sig") as source:
                        while True:
                            line = source.readline(1_000_001)
                            if not line:
                                break
                            if len(line) > 1_000_000 or not line.endswith("\n"):
                                while line and not line.endswith("\n"):
                                    line = source.readline(1_000_001)
                                counts["rejected"] += 1
                                continue
                            try:
                                row = sanitize(json.loads(line))
                                key = identity(row)
                            except (ValueError, KeyError, TypeError, InvalidOperation):
                                counts["rejected"] += 1
                                continue
                            if not db.execute("INSERT OR IGNORE INTO seen VALUES (?)", (key,)).rowcount:
                                counts["duplicates"] += 1
                                continue
                            output.write(json.dumps(row, ensure_ascii=False, allow_nan=False) + "\n")
                            counts["written"] += 1
    return counts

def main():
    configure_console()
    parser = argparse.ArgumentParser()
    parser.add_argument("inputs", nargs="+")
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    paths = sorted({Path(p).resolve() for pattern in args.inputs for p in glob.glob(pattern)})
    if not paths:
        parser.error("no input files matched")
    print(json.dumps(export(paths, args.output), ensure_ascii=False))
    print("只导出结构化白名单字段；请检查输出后再分享。")

if __name__ == "__main__":
    main()
