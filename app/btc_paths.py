#!/usr/bin/env python3
"""Shared filesystem layout for the BTC 5-minute trading system."""

from __future__ import annotations

import os
from pathlib import Path


DEFAULT_ROOT = Path(__file__).resolve().parents[1]
ROOT = Path(os.environ.get("BTC_5MIN_ROOT", str(DEFAULT_ROOT))).expanduser().resolve()
APP_DIR = ROOT / "app"
DATA_DIR = ROOT / "data"
CONTROL_DIR = ROOT / "control"
REPORTS_DIR = CONTROL_DIR / "reports"
CONTROL_LOGS_DIR = CONTROL_DIR / "logs"
LIVE_DIR = ROOT / "live"
DOCS_DIR = ROOT / "docs"
VENV_DIR = ROOT / "venv"

CREDENTIALS_FILE = LIVE_DIR / "live_credentials.env"
LIVE_ARM_FILE = LIVE_DIR / "LIVE_ARMED.confirm"


def ensure_output_directories() -> None:
    """Create only the known output directories under the configured root."""
    for path in (DATA_DIR, REPORTS_DIR, CONTROL_LOGS_DIR, LIVE_DIR, DOCS_DIR):
        path.mkdir(parents=True, exist_ok=True)
