"""Shared setup for the public, non-trading entry points."""
from __future__ import annotations
import json
import os
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "app"))
from btc_paths import ROOT, DATA_DIR, LIVE_DIR, CONTROL_LOGS_DIR, CONTROL_DIR, ensure_output_directories

def configure_console():
    # Redirected output on English Windows defaults to cp1252, which cannot
    # encode Chinese diagnostics even when all data files use UTF-8.
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if callable(reconfigure):
            reconfigure(encoding="utf-8", errors="backslashreplace")

def initialize():
    configure_console()
    ensure_output_directories()
    (CONTROL_DIR / "proxy").mkdir(parents=True, exist_ok=True)
    (DATA_DIR / "public").mkdir(parents=True, exist_ok=True)
    for name in ("predict_quote_shadow.jsonl", "price_reversal_predict_shadow.jsonl"):
        (CONTROL_LOGS_DIR / name).touch(exist_ok=True)
    (DATA_DIR / "rule_research_trades.jsonl").touch(exist_ok=True)
    pause = LIVE_DIR / "PREDICT_LIVE_ENTRY_PAUSED"
    if not pause.exists():
        pause.write_text("Public release defaults to research only.\n", encoding="utf-8")

def append_row(path, row):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8", newline="\n") as handle:
        handle.write(json.dumps(row, ensure_ascii=False, allow_nan=False) + "\n")

def atomic_json(path, value):
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    text = json.dumps(value, ensure_ascii=False, allow_nan=False)
    for delay in (0, .02, .05, .1, .2, .4):
        if delay:
            time.sleep(delay)
        try:
            temporary.write_text(text, encoding="utf-8")
            os.replace(temporary, path)
            return
        except PermissionError:
            if delay == .4:
                raise

def initialize_examples():
    initialize()
    for source, target in (("binance.env.example", "live_credentials.env"),
                           ("predict.env.example", "predict_credentials.env")):
        dest = LIVE_DIR / target
        if not dest.exists():
            dest.write_bytes((REPO / "config" / source).read_bytes())

if __name__ == "__main__":
    initialize_examples()
    print("已创建本地目录和空白配置，实盘新增订单默认暂停。")
    print(f"运行目录: {ROOT}")
