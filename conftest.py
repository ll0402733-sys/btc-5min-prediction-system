"""Isolate every test from real credentials, state and network."""
import atexit
import os
import tempfile
from pathlib import Path

import pytest

_runtime = tempfile.TemporaryDirectory(prefix="btc5min-tests-")
atexit.register(_runtime.cleanup)
os.environ["BTC_5MIN_ROOT"] = _runtime.name
# Existing regression fixtures model this proxy; tests never connect to it.
os.environ["BTC_BINANCE_PROXY"] = "http://127.0.0.1:17897"
os.environ["PREDICT_PROXY"] = "http://127.0.0.1:17897"
root = Path(_runtime.name)
for folder in ("data", "live", "control/logs", "control/reports", "control/proxy", "docs"):
    (root / folder).mkdir(parents=True, exist_ok=True)
(root / "live/live_credentials.env").write_text(
    "BINANCE_API_KEY=test-only\nBINANCE_SECRET_KEY=test-only\n", encoding="utf-8"
)

@pytest.fixture(autouse=True)
def block_external_network(monkeypatch):
    import socket
    def blocked(*args, **kwargs):
        raise AssertionError("Unit tests must mock network access")
    monkeypatch.setattr(socket.socket, "connect", blocked)
    monkeypatch.setattr(socket.socket, "connect_ex", blocked)
