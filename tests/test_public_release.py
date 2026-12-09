import ast
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
import export_dataset as dataset
import shadow_readonly as shadows
import run_research
import audit_release
from collect_public import normalize
from runtime import REPO

def record(**overrides):
    value = dict(status="OPEN", _dt=datetime.now(timezone.utc), _cell_id=shadows.S4_CELL,
                 dir="DOWN", phase=60, rule="ob", mp=.5, title="BTC synthetic test", regime="CHOP")
    value.update(overrides)
    return value

class ReadOnlyFake:
    def __init__(self, age_ms=0):
        self.calls = []
        self.age_ms = age_ms
    def resolve_market(self, row):
        self.calls.append("resolve")
        return SimpleNamespace(market_id=123, fee_rate_bps=200)
    def quote_market_buy(self, **kwargs):
        self.calls.append("quote")
        assert kwargs["stake_usdt"] == Decimal("2")
        return SimpleNamespace(average_price=Decimal(".5"), worst_book_price=Decimal(".51"),
            signed_max_price=Decimal(".52"), planned_spend_usdt=Decimal("2"), gross_shares=Decimal("4"),
            estimated_fee_shares=Decimal(".08"), estimated_net_shares=Decimal("3.92"),
            orderbook_update_timestamp_ms=int(time.time()*1000)-self.age_ms)

def test_standalone_shadow_quotes_without_a_signer_or_order_method():
    client = ReadOnlyFake()
    result = shadows.quote(client, record())
    assert result["status"] == "QUOTED"
    assert result["planned_shares"] == "4"
    assert client.calls == ["resolve", "quote"]
    assert result["full_fill_assumption"] is True

@pytest.mark.parametrize("changes", [dict(status="SETTLED"),
    dict(_dt=datetime.now(timezone.utc)-timedelta(seconds=30)),
    dict(_dt=datetime.now(timezone.utc)+timedelta(seconds=30))])
def test_stale_settled_or_future_signal_never_requests_quote(changes):
    client = ReadOnlyFake()
    assert shadows.quote(client, record(**changes))["status"] == "QUOTE_FAILED"
    assert not client.calls

def test_stale_book_is_not_counted_as_executable_quote():
    assert shadows.quote(ReadOnlyFake(age_ms=6000), record())["status"] == "QUOTE_FAILED"

def test_exception_message_cannot_leak_in_shadow_record():
    class FailingClient(ReadOnlyFake):
        def resolve_market(self, row):
            raise RuntimeError("credential-value-never-export-this")
    result = shadows.quote(FailingClient(), record())
    assert result["reason"] == "RuntimeError"
    assert "credential-value" not in json.dumps(result)

def trade():
    return normalize({"stream":"btcusdt@aggTrade", "data":{
        "E":1700000000000,"a":1,"p":"30000","q":".1","T":1700000000000000,"m":False}}, 1700000000000001)

def test_export_strips_credentials_addresses_nested_objects_and_free_text():
    row = trade(); row["quantity"] = "0.1"
    row.update(private_key="private-fixture", wallet="wallet-fixture", reason="token-fixture",
               raw={"Authorization":"bearer-fixture"})
    output = dataset.sanitize(row)
    assert not {"private_key", "wallet", "reason", "raw"} & output.keys()
    assert "fixture" not in json.dumps(output)

@pytest.mark.parametrize("field,value", [("price", "credential-fixture"),
    ("symbol", "wallet-fixture"), ("trade_id", "0x" + "1"*64), ("quantity", "NaN")])
def test_export_rejects_secrets_hidden_inside_allowed_fields(field,value):
    row = trade(); row["quantity"] = "0.1"; row[field] = value
    with pytest.raises(ValueError):
        dataset.sanitize(row)

def test_streaming_export_deduplicates_and_never_overwrites(tmp_path):
    row = trade(); row["quantity"] = "0.1"
    source, target = tmp_path/"input.jsonl", tmp_path/"out.jsonl"
    source.write_text(json.dumps(row)+"\n"+json.dumps(row)+"\n"+'{"wallet":"private"}\n', encoding="utf-8")
    assert dataset.export([source], target) == dict(written=1,rejected=1,duplicates=1)
    with pytest.raises(FileExistsError):
        dataset.export([source], target)

def test_export_keeps_official_shadow_settlement_on_second_export():
    row = dict(status="SETTLED", cell_id=shadows.S4_CELL, logged_at="2026-01-01T00:00:00Z",
               direction="DOWN", predict_market_id=123, quote_average_price="0.5", planned_shares="4",
               planned_spend_usdt="2", settled=True, settlement_source="predict_resolved",
               result_direction="DOWN", net_pnl_usdt="1.92")
    output = dataset.sanitize(row)
    assert dataset.sanitize(output) == output
    assert output["full_fill_assumption"] is True

def test_supervisor_has_no_live_entry_or_arming_step():
    assert all("live_runner" not in entry for entry in run_research.ENTRIES)
    assert "tools/shadow_readonly.py" in run_research.ENTRIES
    tree = ast.parse((REPO/"tools/shadow_readonly.py").read_text(encoding="utf-8"))
    imports = [n.module for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)]
    assert "predict_live_runner" not in imports
    for n in ast.walk(tree):
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute):
            assert n.func.attr not in {"post", "submit_order", "place_market_order", "prepare_market_buy"}

def test_portable_root_has_no_production_location():
    text = (REPO/"app/btc_paths.py").read_text(encoding="utf-8")
    assert "Path(__file__).resolve().parents[1]" in text
    assert "D:" not in text

def test_release_audit_detects_secrets_without_returning_values():
    value = "0x" + "a" * 64
    hits = audit_release.scan_text("PRIVATE_KEY=" + value)
    assert hits
    assert value not in repr(hits)
    assert not audit_release.allowed_path("live/predict_credentials.env")
    assert not audit_release.allowed_path("control/logs/trace.jsonl")

def test_documented_demo_and_export_work_on_english_windows(tmp_path):
    env = dict(os.environ, BTC_5MIN_ROOT=str(tmp_path), PYTHONIOENCODING="cp1252",
               PYTHONDONTWRITEBYTECODE="1")
    demo = subprocess.run([sys.executable, "-B", str(REPO/"tools/collect_public.py"), "--demo"],
                          env=env, capture_output=True, text=True, encoding="utf-8", timeout=20)
    assert demo.returncode == 0, demo.stderr
    assert "合成示例" in demo.stdout
    result = subprocess.run([sys.executable, "-B", str(REPO/"tools/export_dataset.py"),
                             str(tmp_path/"data/public/demo.jsonl"), "--output", str(tmp_path/"export.jsonl")],
                            env=env, capture_output=True, text=True, encoding="utf-8", timeout=20)
    assert result.returncode == 0, result.stderr
    assert len((tmp_path/"export.jsonl").read_text(encoding="utf-8").splitlines()) == 10
