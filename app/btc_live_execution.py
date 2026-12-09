#!/usr/bin/env python3
"""Fail-closed Binance Prediction execution primitives.

This module does not arm itself and is not imported by the paper bot. A caller
must explicitly enable live mode and provide the separate confirmation file.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import msvcrt
import os
import time
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Iterable, Mapping
from urllib.parse import urlencode

import requests
from requests.adapters import HTTPAdapter
from btc_paths import LIVE_DIR

BASE_URL = "https://api.binance.com"
CREDENTIALS_FILE = LIVE_DIR / "live_credentials.env"
ARM_FILE = LIVE_DIR / "LIVE_ARMED.confirm"
KILL_FILE = LIVE_DIR / "LIVE_KILL_SWITCH"
STATE_FILE = LIVE_DIR / "live_state.json"
STATE_LOCK_FILE = LIVE_DIR / "live_state.lock"
PRESUBMIT_GUARD_FILE = LIVE_DIR / "live_presubmit_guard.json"
JOURNAL_FILE = LIVE_DIR / "live_orders.jsonl"
ARM_PHRASE = "I UNDERSTAND THIS PLACES REAL ORDERS"


@dataclass(frozen=True)
class LiveStrategyPolicy:
    policy_id: str
    strategy: tuple[str, str, int]
    signal_min: Decimal
    signal_max: Decimal
    execution_min: Decimal
    execution_max: Decimal
    allowed_regimes: frozenset[str]
    stake_usdt: Decimal
    taker_max: Decimal | None = None
    quote_min: Decimal | None = None
    quote_max: Decimal | None = None
    regime_chg_5m_min_exclusive: Decimal | None = None
    orderbook_min: Decimal | None = None

    @property
    def approved_quote_min(self) -> Decimal:
        return self.execution_min if self.quote_min is None else self.quote_min

    @property
    def approved_quote_max(self) -> Decimal:
        return self.execution_max if self.quote_max is None else self.quote_max


# Price tiers are explicit policies so adjacent bands for one rule can never be
# silently merged into one amount or regime gate. Paused tiers stay in research.
# V62: user-approved S3/UP30 3U trial; other policies 2U, S5 shadow-only.
LIVE_STRATEGY_POLICIES = (
    LiveStrategyPolicy(
        "strict_down_down_60_signal055_069_quote060_069_uncertain_primary_2u",
        ("strict_down", "DOWN", 60),
        Decimal("0.55"), Decimal("0.69"), Decimal("0.60"), Decimal("0.69"),
        frozenset({"UNCERTAIN"}), Decimal("2.0"),
    ),
    LiveStrategyPolicy(
        "strict_down_down_120_055_069_chop_primary_3u",
        ("strict_down", "DOWN", 120),
        Decimal("0.55"), Decimal("0.69"), Decimal("0.55"), Decimal("0.69"),
        frozenset({"CHOP"}), Decimal("3.0"),
    ),
    LiveStrategyPolicy(
        "ob_up_120_040_054_chop_uncertain_ob90_primary_2u",
        ("ob", "UP", 120),
        Decimal("0.40"), Decimal("0.54"), Decimal("0.40"), Decimal("0.54"),
        frozenset({"CHOP", "UNCERTAIN"}), Decimal("2.0"),
        orderbook_min=Decimal("90"),
    ),
    LiveStrategyPolicy(
        "market_ob_taker_up_30_055_069_chop_trial_3u",
        ("market_ob_taker", "UP", 30),
        Decimal("0.55"), Decimal("0.69"), Decimal("0.55"), Decimal("0.69"),
        frozenset({"CHOP"}), Decimal("3.0"),
    ),
    LiveStrategyPolicy(
        "ob_up_120_055_069_chop_trial_2u",
        ("ob", "UP", 120),
        Decimal("0.55"), Decimal("0.69"), Decimal("0.55"), Decimal("0.69"),
        frozenset({"CHOP"}), Decimal("2.0"),
    ),
)
LIVE_POLICIES_BY_STRATEGY = {
    strategy: tuple(policy for policy in LIVE_STRATEGY_POLICIES if policy.strategy == strategy)
    for strategy in {policy.strategy for policy in LIVE_STRATEGY_POLICIES}
}

# Compatibility views retain the original primary tier. Live execution must use
# LIVE_STRATEGY_POLICIES and the resolved policy stored on each intent.
LIVE_STRATEGY_PRICE_BANDS = {
    ("strict_down", "DOWN", 60): (Decimal("0.55"), Decimal("0.69")),
    ("strict_down", "DOWN", 120): (Decimal("0.55"), Decimal("0.69")),
    ("ob", "UP", 120): (Decimal("0.40"), Decimal("0.54")),
    ("market_ob_taker", "UP", 30): (Decimal("0.55"), Decimal("0.69")),
}
LIVE_STRATEGY_EXECUTION_CEILINGS = {
    ("strict_down", "DOWN", 60): Decimal("0.69"),
    ("strict_down", "DOWN", 120): Decimal("0.69"),
    ("ob", "UP", 120): Decimal("0.54"),
    ("market_ob_taker", "UP", 30): Decimal("0.69"),
}
LIVE_STRATEGY_REGIME_ALLOWLIST = {
    ("strict_down", "DOWN", 60): frozenset({"UNCERTAIN"}),
    ("strict_down", "DOWN", 120): frozenset({"CHOP"}),
    ("ob", "UP", 120): frozenset({"CHOP", "UNCERTAIN"}),
    ("market_ob_taker", "UP", 30): frozenset({"CHOP"}),
}
LIVE_STRATEGY_TAKER_MAX: dict[tuple[str, str, int], Decimal] = {}
LIVE_STRATEGIES = frozenset(LIVE_POLICIES_BY_STRATEGY)
LIVE_STRATEGY_STAKES = {
    strategy: policies[0].stake_usdt
    for strategy, policies in LIVE_POLICIES_BY_STRATEGY.items()
}
LIVE_CONFIG_VERSION = "up30_s3_3u_loss12_review20_20261017_v62"
PREDICTION_HTTP_TRANSPORT_VERSION = "requests_session_keepalive_v1"
LIVE_EXECUTION_PATH_VERSION = "binance_clock_worker_recovery_keepalive_v5"
# Live policies are mutually exclusive with one another. The 48U cap remains
# a final hard backstop.
MAX_MARKET_EXPOSURE_USDT = Decimal("48.0")
TERMINAL_RELEASE_STATUSES = frozenset({"REJECTED", "ORDER_TERMINAL"})
LIVE_SAME_MARKET_POLICY_PAIRS = frozenset()


def same_market_policy_pair_allowed(first_policy_id: Any,
                                    second_policy_id: Any) -> bool:
    """Allow only explicitly reviewed distinct-policy combinations."""
    first = str(first_policy_id or "")
    second = str(second_policy_id or "")
    return bool(
        first and second and first != second
        and frozenset({first, second}) in LIVE_SAME_MARKET_POLICY_PAIRS
    )


class LiveSafetyError(RuntimeError):
    pass


class SubmissionUnknown(LiveSafetyError):
    """A state-changing request may have reached Binance; never retry blindly."""


@contextmanager
def exclusive_file_lock(path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    handle = path.open("a+b")
    try:
        handle.seek(0, os.SEEK_END)
        if handle.tell() == 0:
            handle.write(b"\0")
            handle.flush()
        handle.seek(0)
        msvcrt.locking(handle.fileno(), msvcrt.LK_LOCK, 1)
        yield
    finally:
        try:
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        finally:
            handle.close()


def load_env(path: Path = CREDENTIALS_FILE) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        raise LiveSafetyError(f"Credential file not found: {path}")
    for raw in path.read_text(encoding="utf-8-sig").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip()
    for key in ("BINANCE_API_KEY", "BINANCE_SECRET_KEY"):
        value = values.get(key, "")
        if not value or value.startswith("PASTE_"):
            raise LiveSafetyError(f"Missing {key} in {path}")
    return values


def atomic_json(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    # This state is machine-owned and rewritten on every safety transition.
    # Compact encoding reduces critical-path disk I/O without changing data.
    temp.write_text(
        json.dumps(value, ensure_ascii=True, separators=(",", ":")),
        encoding="utf-8",
    )
    os.replace(temp, path)


def append_event(event: dict[str, Any]) -> None:
    JOURNAL_FILE.parent.mkdir(parents=True, exist_ok=True)
    record = {"time": datetime.now(timezone.utc).isoformat(), **event}
    with JOURNAL_FILE.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, ensure_ascii=True) + "\n")


class PredictionClient:
    def __init__(self, api_key: str, secret: str, proxy: str = "", timeout: int = 15):
        self.api_key = api_key
        self.secret = secret.encode("utf-8")
        self.timeout = timeout
        self.proxies = {"http": proxy, "https": proxy} if proxy else None
        # A Session keeps the proxy tunnel, TCP socket and TLS connection warm.
        # The previous module-level requests.get/post calls established a fresh
        # proxied HTTPS connection for every quote and order request.
        self.session = requests.Session()
        self.session.trust_env = False
        self.session.headers.update({"X-MBX-APIKEY": self.api_key})
        if self.proxies:
            self.session.proxies.update(self.proxies)
        adapter = HTTPAdapter(
            pool_connections=2,
            pool_maxsize=4,
            max_retries=0,
            pool_block=True,
        )
        self.session.mount("https://", adapter)
        self.session.mount("http://", adapter)

    def _signed(self, params: Mapping[str, Any] | Iterable[tuple[str, Any]]) -> list[tuple[str, Any]]:
        items = list(params.items()) if isinstance(params, Mapping) else list(params)
        clean = [(k, v) for k, v in items if v is not None and v != ""]
        clean.append(("timestamp", int(time.time() * 1000)))
        if not any(k == "recvWindow" for k, _ in clean):
            clean.append(("recvWindow", 5000))
        clean.sort(key=lambda item: item[0])
        query = urlencode(clean)
        clean.append(("signature", hmac.new(self.secret, query.encode(), hashlib.sha256).hexdigest()))
        return clean

    def request(self, method: str, endpoint: str,
                params: Mapping[str, Any] | Iterable[tuple[str, Any]] | None = None,
                *, state_changing: bool = False) -> Any:
        signed = self._signed(params or {})
        kwargs = {"timeout": self.timeout}
        try:
            if method == "GET":
                response = self.session.get(BASE_URL + endpoint, params=signed, **kwargs)
            elif method == "POST":
                response = self.session.post(BASE_URL + endpoint, data=signed, **kwargs)
            else:
                raise ValueError("Only GET and POST are supported")
        except requests.RequestException as exc:
            if state_changing:
                raise SubmissionUnknown(f"Network failure after {endpoint}: {type(exc).__name__}") from exc
            raise LiveSafetyError(f"Network failure calling {endpoint}: {type(exc).__name__}") from exc
        try:
            payload = response.json()
        except ValueError as exc:
            error = f"Binance returned HTTP {response.status_code} without JSON"
            if state_changing:
                raise SubmissionUnknown(error) from exc
            raise LiveSafetyError(error) from exc
        if response.status_code != 200:
            code = payload.get("code") if isinstance(payload, dict) else None
            message = payload.get("msg") if isinstance(payload, dict) else "request failed"
            error = f"Binance HTTP {response.status_code}, code={code}: {message}"
            if state_changing and response.status_code >= 500:
                raise SubmissionUnknown(error)
            raise LiveSafetyError(error)
        return payload

    def prediction_markets(self) -> Any:
        return self.request("GET", "/sapi/v1/w3w/wallet/prediction/market/list", {"l1Category": "crypto"})

    def prediction_market_detail(self, market_topic_id: str) -> Any:
        """Read one Prediction topic, including its official resolved outcome."""
        return self.request(
            "GET",
            "/sapi/v1/w3w/wallet/prediction/market/detail",
            {"marketTopicId": market_topic_id},
        )

    def wallets(self) -> Any:
        return self.request("GET", "/sapi/v1/w3w/wallet/prediction/wallet/list")

    def payment_options(self, wallet_address: str) -> Any:
        return self.request("GET", "/sapi/v1/w3w/wallet/prediction/balance/payment-options", {"walletAddress": wallet_address})

    def quota(self, wallet_address: str) -> Any:
        return self.request("GET", "/sapi/v1/w3w/wallet/prediction/quota/limit/status", {"walletAddress": wallet_address})

    def quote(self, *, wallet_address: str, token_id: str, amount_usdt: Decimal,
              side: str = "BUY", slippage_bps: int = 100) -> Any:
        amount_wei = int(amount_usdt * Decimal(10) ** 18)
        return self.request("POST", "/sapi/v1/w3w/wallet/prediction/trade/get-quote", {
            "walletAddress": wallet_address, "tokenId": token_id, "side": side,
            "amountIn": str(amount_wei), "orderType": "MARKET",
            "slippageBps": slippage_bps, "chainId": 56, "fundingSource": "MPC",
        })

    def place_market_order(self, *, wallet_address: str, wallet_id: str,
                           quote_id: str, slippage_bps: int = 100,
                           account_type: str = "FUNDING") -> Any:
        if account_type not in {"SPOT", "FUNDING"}:
            raise LiveSafetyError("account_type must be SPOT or FUNDING")
        return self.request("POST", "/sapi/v1/w3w/wallet/prediction/trade/place-order-bundle", {
            "walletAddress": wallet_address, "walletId": wallet_id, "quoteId": quote_id,
            "timeInForce": "FOK", "accountType": account_type, "orderType": "MARKET",
            "slippageBps": slippage_bps, "fundingSource": "MPC",
        }, state_changing=True)

    def active_orders(self, wallet_address: str, market_id: str | None = None) -> Any:
        return self.request("GET", "/sapi/v1/w3w/wallet/prediction/order/list", {
            "walletAddress": wallet_address, "marketId": market_id,
        })

    def order_history(self, wallet_address: str) -> Any:
        return self.request("GET", "/sapi/v1/w3w/wallet/prediction/order/history", {
            "walletAddress": wallet_address, "limit": 100,
        })

    def positions(self, wallet_address: str, tab: str = "ONGOING") -> Any:
        if tab not in {"ONGOING", "PENDING_CLAIM", "ENDED"}:
            raise LiveSafetyError("Unsupported prediction position tab")
        return self.request("GET", "/sapi/v1/w3w/wallet/prediction/position/list", {
            "walletAddress": wallet_address, "tab": tab, "offset": 0, "limit": 100,
        })

    def settled_positions(self, wallet_address: str) -> Any:
        return self.request("GET", "/sapi/v1/w3w/wallet/prediction/position/settled-history", {
            "walletAddress": wallet_address, "limit": 100,
        })

    def pnl(self, wallet_address: str, token_id: str | None = None) -> Any:
        return self.request("GET", "/sapi/v1/w3w/wallet/prediction/pnl/query", {
            "walletAddress": wallet_address, "tokenId": token_id,
        })

    def batch_redeem(self, *, wallet_address: str, wallet_id: str,
                     token_ids: list[str], chain_id: str = "56") -> Any:
        if not token_ids or len(set(token_ids)) != len(token_ids):
            raise LiveSafetyError("Redeem token IDs must be non-empty and unique")
        params: list[tuple[str, Any]] = [
            ("walletAddress", wallet_address), ("walletId", wallet_id),
            *(("tokenIds", token_id) for token_id in token_ids),
            ("chainId", chain_id),
        ]
        return self.request("POST", "/sapi/v1/w3w/wallet/prediction/batch-redeem",
                            params, state_changing=True)

    def redeem_status(self, wallet_address: str, tx_hash: str) -> Any:
        return self.request("GET", "/sapi/v1/w3w/wallet/prediction/redeem/status", {
            "walletAddress": wallet_address, "txHash": tx_hash,
        })


class BinanceOfficialResultClient:
    """Narrow signed-GET client used only to read official settlements.

    Deliberately exposes no quote, order, transfer, claim, or POST method. It
    lets read-only research obtain Binance's official resolved outcome without
    handing the broad live-execution client to a shadow process.
    """

    def __init__(self, api_key: str, secret: str, proxy: str = "", timeout: int = 15):
        self.api_key = api_key
        self.secret = secret.encode("utf-8")
        self.timeout = timeout
        self.session = requests.Session()
        self.session.trust_env = False
        self.session.headers.update({"X-MBX-APIKEY": self.api_key})
        if proxy:
            self.session.proxies.update({"http": proxy, "https": proxy})
        adapter = HTTPAdapter(
            pool_connections=1,
            pool_maxsize=2,
            max_retries=0,
            pool_block=True,
        )
        self.session.mount("https://", adapter)
        self.session.mount("http://", adapter)
        self.attempts = 0
        self.successful_responses = 0
        self.errors = 0
        self.last_success_at: str | None = None
        self.last_error: str | None = None
        self.probe_health: dict[str, Any] = {"errors": 0, "last_error": None}

    @classmethod
    def from_credentials(
        cls,
        *,
        credentials_file: Path = CREDENTIALS_FILE,
        proxy: str = "",
        timeout: int = 15,
    ) -> "BinanceOfficialResultClient":
        env = load_env(credentials_file)
        return cls(
            env["BINANCE_API_KEY"],
            env["BINANCE_SECRET_KEY"],
            proxy=proxy,
            timeout=timeout,
        )

    def _signed_params(self, params: Mapping[str, Any]) -> list[tuple[str, Any]]:
        clean = [(key, value) for key, value in params.items() if value not in (None, "")]
        clean.extend((
            ("timestamp", int(time.time() * 1000)),
            ("recvWindow", 5000),
        ))
        clean.sort(key=lambda item: item[0])
        query = urlencode(clean)
        clean.append((
            "signature",
            hmac.new(self.secret, query.encode(), hashlib.sha256).hexdigest(),
        ))
        return clean

    def request_get(self, endpoint: str, params: Mapping[str, Any]) -> Any:
        self.attempts += 1
        try:
            response = self.session.get(
                BASE_URL + endpoint,
                params=self._signed_params(params),
                timeout=self.timeout,
            )
            response.raise_for_status()
            payload = response.json()
        except (requests.RequestException, ValueError) as exc:
            self.errors += 1
            self.last_error = f"{type(exc).__name__}: {exc}"[:240]
            raise LiveSafetyError(
                f"Binance official settlement read failed: {type(exc).__name__}"
            ) from exc
        self.successful_responses += 1
        self.last_success_at = datetime.now(timezone.utc).isoformat()
        self.last_error = None
        return payload

    def prediction_market_detail(self, market_topic_id: str) -> Any:
        return self.request_get(
            "/sapi/v1/w3w/wallet/prediction/market/detail",
            {"marketTopicId": market_topic_id},
        )

    def health_snapshot(self) -> dict[str, Any]:
        probe_errors = int(self.probe_health.get("errors", 0))
        return {
            "client": "binance_official_result_read_only",
            "get_only": True,
            "attempts": self.attempts,
            "successful_responses": self.successful_responses,
            "errors": self.errors + probe_errors,
            "transport_errors": self.errors,
            "probe_errors": probe_errors,
            "last_success_at": self.last_success_at,
            "last_error": self.last_error or self.probe_health.get("last_error"),
        }


@dataclass(frozen=True)
class PilotRisk:
    amount_usdt: Decimal = Decimal("2.0")
    max_market_exposure_usdt: Decimal = MAX_MARKET_EXPOSURE_USDT

    def policy_for_signal(self, *, rule: str, direction: str, phase: int,
                          signal_price: Any) -> LiveStrategyPolicy:
        strategy = (rule, direction, phase)
        policies = LIVE_POLICIES_BY_STRATEGY.get(strategy)
        if not policies:
            raise LiveSafetyError("Signal price is outside the approved live strategy allowlist")
        try:
            price = Decimal(str(signal_price))
        except (InvalidOperation, TypeError, ValueError) as exc:
            raise LiveSafetyError("Signal price is missing or invalid") from exc
        if not price.is_finite():
            raise LiveSafetyError("Signal price is missing or invalid")
        matches = [
            policy for policy in policies
            if policy.signal_min <= price <= policy.signal_max
        ]
        if len(matches) != 1:
            bands = ", ".join(
                f"{policy.signal_min:.2f}-{policy.signal_max:.2f}" for policy in policies
            )
            raise LiveSafetyError(f"Signal price is outside approved tier(s): {bands}")
        return matches[0]

    def approve_signal(self, *, rule: str, direction: str, phase: int,
                       signal_price: Any, regime: Any, taker: Any) -> LiveStrategyPolicy:
        policy = self.policy_for_signal(
            rule=rule, direction=direction, phase=phase, signal_price=signal_price)
        normalized_regime = str(regime or "").strip().upper()
        if normalized_regime not in policy.allowed_regimes:
            allowed = "/".join(sorted(policy.allowed_regimes))
            raise LiveSafetyError(
                f"Signal regime {normalized_regime or 'MISSING'} is outside approved {allowed} "
                f"for tier {policy.signal_min:.2f}-{policy.signal_max:.2f}"
            )
        if policy.taker_max is not None:
            try:
                taker_value = Decimal(str(taker))
            except (InvalidOperation, TypeError, ValueError) as exc:
                raise LiveSafetyError("Signal taker value is missing or invalid") from exc
            if not taker_value.is_finite():
                raise LiveSafetyError("Signal taker value is missing or invalid")
            if taker_value > policy.taker_max:
                raise LiveSafetyError(
                    f"Signal taker {taker_value} exceeds approved maximum {policy.taker_max}"
                )
        return policy

    def stake_for(self, *, rule: str, direction: str, phase: int,
                  signal_price: Any, regime: Any, taker: Any) -> Decimal:
        return self.approve_signal(
            rule=rule, direction=direction, phase=phase,
            signal_price=signal_price, regime=regime, taker=taker,
        ).stake_usdt

    @property
    def maximum_order_amount_usdt(self) -> Decimal:
        return max(
            (policy.stake_usdt for policy in LIVE_STRATEGY_POLICIES),
            default=self.amount_usdt,
        )

    def validate_candidate(self, *, policy: LiveStrategyPolicy,
                           effective_price: Decimal, feed_age: float) -> None:
        if not policy.signal_min <= effective_price <= policy.signal_max:
            raise LiveSafetyError(
                f"Effective market price is outside {policy.signal_min:.2f}-"
                f"{policy.signal_max:.2f} for {policy.policy_id}"
            )
        if feed_age > 5:
            raise LiveSafetyError("Market feed is stale")

    def validate_execution_quote(self, *, policy: LiveStrategyPolicy,
                                 quote_price: Decimal) -> None:
        if not policy.approved_quote_min <= quote_price <= policy.approved_quote_max:
            raise LiveSafetyError(
                f"Effective quote price is outside the approved quote range "
                f"{policy.approved_quote_min:.2f}-{policy.approved_quote_max:.2f}"
            )

    def validate_signal_price(self, *, rule: str, direction: str, phase: int,
                              signal_price: Any) -> LiveStrategyPolicy:
        return self.policy_for_signal(
            rule=rule, direction=direction, phase=phase, signal_price=signal_price)

    def validate_contextual_move(self, *, policy: LiveStrategyPolicy,
                                 btc_move_pct: Any) -> None:
        """Apply forward-only BTC price-confirmation gates to S1 and S5.

        ``btc_move_pct`` is expressed in percentage points by the source logger,
        so -0.007 means BTC is down 0.007% from the market open.
        """
        if policy.strategy not in {
            ("ob", "DOWN", 30),
            ("ob", "DOWN", 120),
        }:
            return
        try:
            move = Decimal(str(btc_move_pct))
        except (InvalidOperation, TypeError, ValueError) as exc:
            raise LiveSafetyError("BTC move is missing or invalid for the live policy") from exc
        if not move.is_finite():
            raise LiveSafetyError("BTC move is missing or invalid for the live policy")
        if policy.strategy == ("ob", "DOWN", 30) and move > Decimal("-0.007"):
            raise LiveSafetyError("S1 requires BTC to be down at least 0.007%")
        if policy.strategy == ("ob", "DOWN", 120) and move > 0:
            raise LiveSafetyError("S5 blocks DOWN entries while BTC is above the market open")

    @staticmethod
    def _finite_decimal(value: Any, field: str) -> Decimal:
        try:
            parsed = Decimal(str(value))
        except (InvalidOperation, TypeError, ValueError) as exc:
            raise LiveSafetyError(f"{field} is missing or invalid for the live policy") from exc
        if not parsed.is_finite():
            raise LiveSafetyError(f"{field} is missing or invalid for the live policy")
        return parsed

    def validate_contextual_features(
        self, *, policy: LiveStrategyPolicy, regime_chg_5m: Any,
        orderbook_strength: Any,
    ) -> None:
        """Apply forward-only live confirmation gates configured per policy."""
        if policy.regime_chg_5m_min_exclusive is not None:
            chg5 = self._finite_decimal(regime_chg_5m, "5-minute momentum")
            if chg5 <= policy.regime_chg_5m_min_exclusive:
                raise LiveSafetyError(
                    "S5 requires 5-minute momentum to be greater than 0"
                )
        if policy.orderbook_min is not None:
            orderbook = self._finite_decimal(orderbook_strength, "Order-book strength")
            if orderbook < policy.orderbook_min:
                raise LiveSafetyError(
                    f"ob UP120 requires order-book strength >= {policy.orderbook_min}"
                )

    def validate_signal_context(self, *, rule: str, direction: str, phase: int,
                                signal_price: Any, regime: Any,
                                taker: Any, btc_move_pct: Any = None,
                                regime_chg_5m: Any = None,
                                orderbook_strength: Any = None) -> LiveStrategyPolicy:
        policy = self.approve_signal(
            rule=rule, direction=direction, phase=phase,
            signal_price=signal_price, regime=regime, taker=taker,
        )
        self.validate_contextual_move(policy=policy, btc_move_pct=btc_move_pct)
        self.validate_contextual_features(
            policy=policy,
            regime_chg_5m=regime_chg_5m,
            orderbook_strength=orderbook_strength,
        )
        return policy


class LiveGate:
    """Independent arming, technical kill switch, and idempotency checks."""

    def __init__(self, risk: PilotRisk | None = None):
        self.risk = risk or PilotRisk()

    def require_armed(self, explicit_live: bool) -> None:
        if not explicit_live:
            raise LiveSafetyError("Live mode was not explicitly requested")
        if KILL_FILE.exists():
            raise LiveSafetyError("LIVE_KILL_SWITCH is present")
        if not ARM_FILE.exists() or ARM_FILE.read_text(encoding="utf-8-sig").strip() != ARM_PHRASE:
            raise LiveSafetyError("Live confirmation file is absent or invalid")

    def activate_technical_stop(self, reason: str) -> None:
        KILL_FILE.touch(exist_ok=True)
        append_event({"event": "TECHNICAL_STOP", "detail": reason[:300]})

    def load_state(self) -> dict[str, Any]:
        today = datetime.now(timezone.utc).date().isoformat()
        default = {"utc_date": today, "daily_orders": 0, "daily_realized_pnl": "0",
                   "consecutive_losses": 0, "intents": {}}
        if not STATE_FILE.exists():
            return default
        state = json.loads(STATE_FILE.read_text(encoding="utf-8"))
        state.setdefault("intents", {})
        state.setdefault("consecutive_losses", 0)
        if state.get("utc_date") != today:
            state.update({"utc_date": today, "daily_orders": 0, "daily_realized_pnl": "0"})
        return state

    def save_state(self, state: dict[str, Any]) -> None:
        atomic_json(STATE_FILE, state)

    def cleanup_safe_stale_state_temp(self) -> bool:
        """Remove only a provably pre-submit stale atomic-write artifact.

        A compact pre-submit guard is authoritative for any request that may
        have reached Binance.  Without that guard, a newer temp file is safe to
        discard only when its differences are unsubmitted INTENT/QUOTING/QUOTED
        reservations and all daily counters still match the committed state.
        Anything else fails closed for manual reconciliation.
        """
        temp = STATE_FILE.with_suffix(STATE_FILE.suffix + ".tmp")
        if not temp.exists():
            return False
        if PRESUBMIT_GUARD_FILE.exists():
            return False
        if not STATE_FILE.exists():
            raise LiveSafetyError("State temp exists without committed live state")
        try:
            committed = json.loads(STATE_FILE.read_text(encoding="utf-8"))
            candidate = json.loads(temp.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise LiveSafetyError("Stale live-state temp is unreadable") from exc
        for key in ("utc_date", "daily_orders", "daily_realized_pnl", "consecutive_losses"):
            if candidate.get(key) != committed.get(key):
                raise LiveSafetyError(
                    f"Stale live-state temp changes protected counter {key}"
                )
        committed_intents = committed.get("intents", {})
        candidate_intents = candidate.get("intents", {})
        safe_statuses = {"INTENT", "QUOTING", "QUOTED"}
        safe_extra = []
        for intent_id, intent in candidate_intents.items():
            if committed_intents.get(intent_id) == intent:
                continue
            if (
                intent_id not in committed_intents
                and intent.get("status") in safe_statuses
                and not intent.get("order_id")
            ):
                safe_extra.append(str(intent_id))
                continue
            raise LiveSafetyError(
                f"Stale live-state temp contains an uncertain transition: {intent_id}"
            )
        temp.unlink()
        append_event({
            "event": "STALE_STATE_TEMP_CLEANED",
            "safe_presubmit_intents": len(safe_extra),
        })
        return True

    def update_intent(self, intent_id: str, status: str, **fields: Any) -> dict[str, Any]:
        with exclusive_file_lock(STATE_LOCK_FILE):
            state = self.load_state()
            intent = state["intents"].setdefault(intent_id, {})
            intent.update(fields)
            intent["status"] = status
            intent["updated_at"] = time.time()
            self.save_state(state)
        append_event({"event": status, "intent_id": intent_id, **fields})
        return state

    def record_quote_event(self, intent_id: str, **fields: Any) -> None:
        """Journal a validated quote without a redundant full-state rewrite."""
        append_event({"event": "QUOTED", "intent_id": intent_id, **fields})

    def load_presubmit_guard(self) -> dict[str, Any] | None:
        if not PRESUBMIT_GUARD_FILE.exists():
            return None
        try:
            value = json.loads(PRESUBMIT_GUARD_FILE.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise LiveSafetyError("Pre-submit safety guard is unreadable") from exc
        if not isinstance(value, dict) or not value.get("intent_id"):
            raise LiveSafetyError("Pre-submit safety guard is invalid")
        return value

    def record_presubmit_guard(self, intent_id: str, **fields: Any) -> None:
        """Persist a small crash guard immediately before the order request.

        Rewriting the full historical live state on this latency-critical edge
        took roughly 15-20ms.  This compact guard preserves the same fail-closed
        restart semantics while leaving the large state update until the order
        response is known.
        """
        if PRESUBMIT_GUARD_FILE.exists():
            raise LiveSafetyError("An unresolved pre-submit safety guard already exists")
        atomic_json(PRESUBMIT_GUARD_FILE, {
            "intent_id": str(intent_id),
            "created_at": time.time(),
            "status": "SUBMITTING",
            **fields,
        })
        append_event({"event": "SUBMITTING", "intent_id": intent_id, **fields})

    def clear_presubmit_guard(self, intent_id: str) -> None:
        guard = self.load_presubmit_guard()
        if guard is None:
            return
        if str(guard.get("intent_id")) != str(intent_id):
            raise LiveSafetyError("Pre-submit safety guard belongs to another intent")
        PRESUBMIT_GUARD_FILE.unlink(missing_ok=True)

    def reserve_intent(self, intent_id: str, *, market_id: str | None = None,
                       amount_usdt: Decimal | None = None,
                       rule: str | None = None, direction: str | None = None,
                       phase: int | None = None, signal_price: Any = None,
                       signal_regime: Any = None, signal_taker: Any = None,
                       signal_btc_move_pct: Any = None) -> dict[str, Any]:
        with exclusive_file_lock(STATE_LOCK_FILE):
            state = self.load_state()
            if intent_id in state["intents"]:
                raise LiveSafetyError("This market-window intent already exists")
            intent = {"status": "INTENT", "created_at": time.time()}
            reserved_amount = amount_usdt
            if market_id is not None or amount_usdt is not None:
                if market_id is None:
                    raise LiveSafetyError("Market exposure reservation is incomplete")
                if rule is None or direction is None or phase is None:
                    raise LiveSafetyError("Live strategy metadata is required for market reservation")
                strategy = (str(rule), str(direction), int(phase))
                policy = self.risk.approve_signal(
                    rule=strategy[0], direction=strategy[1], phase=strategy[2],
                    signal_price=signal_price, regime=signal_regime, taker=signal_taker,
                )
                # The production runner always supplies this field after its
                # own fail-closed contextual checks. Keep legacy state/test
                # reconstruction compatible when no source record is present.
                if signal_btc_move_pct is not None:
                    self.risk.validate_contextual_move(
                        policy=policy, btc_move_pct=signal_btc_move_pct,
                    )
                primary_amount = policy.stake_usdt
                active = [
                    existing for existing in state["intents"].values()
                    if str(existing.get("market_id", "")) == str(market_id)
                    and existing.get("status") not in TERMINAL_RELEASE_STATUSES
                ]
                for existing in active:
                    if not same_market_policy_pair_allowed(
                        existing.get("policy_id"), policy.policy_id):
                        raise LiveSafetyError(
                            "Same-market order is not an approved distinct-policy combination"
                        )
                entry_role = (
                    "APPROVED_DISTINCT_POLICY_ADDITION" if active else "PRIMARY"
                )
                expected_amount = primary_amount
                if reserved_amount is not None and reserved_amount != expected_amount:
                    raise LiveSafetyError("Market reservation amount differs from configured stake")
                reserved_amount = expected_amount
                active_exposure = sum(
                    Decimal(str(existing.get("amount_usdt", "0"))) for existing in active
                )
                if active_exposure + reserved_amount > self.risk.max_market_exposure_usdt:
                    raise LiveSafetyError(
                        f"Market exposure would exceed {self.risk.max_market_exposure_usdt} USDT"
                    )
                intent.update({
                    "market_id": str(market_id),
                    "amount_usdt": str(reserved_amount),
                    "rule": strategy[0],
                    "direction": strategy[1],
                    "phase": strategy[2],
                    "entry_role": entry_role,
                    "policy_id": policy.policy_id,
                    "approved_signal_min": str(policy.signal_min),
                    "approved_signal_max": str(policy.signal_max),
                    "approved_execution_min": str(policy.execution_min),
                    "approved_execution_max": str(policy.execution_max),
                    "approved_quote_min": str(policy.approved_quote_min),
                    "approved_quote_max": str(policy.approved_quote_max),
                    "approved_primary_stake_usdt": str(primary_amount),
                    "signal_price": str(signal_price),
                    "signal_regime": str(signal_regime or "").strip().upper(),
                    "signal_taker": str(signal_taker),
                    "signal_btc_move_pct": str(signal_btc_move_pct),
                })
            state["intents"][intent_id] = intent
            self.save_state(state)
        append_event({"event": "INTENT", "intent_id": intent_id,
                      **({"market_id": str(market_id), "amount_usdt": str(reserved_amount),
                          "rule": str(rule), "direction": str(direction),
                          "phase": int(phase), "entry_role": intent.get("entry_role"),
                          "policy_id": intent.get("policy_id"),
                          "approved_signal_min": intent.get("approved_signal_min"),
                          "approved_signal_max": intent.get("approved_signal_max"),
                          "approved_execution_min": intent.get("approved_execution_min"),
                          "approved_execution_max": intent.get("approved_execution_max"),
                          "approved_quote_min": intent.get("approved_quote_min"),
                          "approved_quote_max": intent.get("approved_quote_max")}
                         if market_id is not None else {})})
        return state

    def record_order_accepted(self, intent_id: str, order_id: str, **fields: Any) -> None:
        with exclusive_file_lock(STATE_LOCK_FILE):
            state = self.load_state()
            intent = state["intents"].get(intent_id)
            if not intent:
                raise LiveSafetyError("Cannot accept an order without a reserved intent")
            if not intent.get("order_counted"):
                state["daily_orders"] += 1
                intent["order_counted"] = True
            intent.update(fields)
            intent.update({"status": "SUBMITTED", "order_id": str(order_id), "updated_at": time.time()})
            self.save_state(state)
        append_event({"event": "SUBMITTED", "intent_id": intent_id, "order_id": str(order_id), **fields})

    def record_settlement(self, intent_id: str, pnl: Decimal, won: bool, **fields: Any) -> None:
        with exclusive_file_lock(STATE_LOCK_FILE):
            state = self.load_state()
            intent = state["intents"].get(intent_id)
            if not intent:
                raise LiveSafetyError("Cannot settle an unknown intent")
            if not intent.get("settlement_counted"):
                state["daily_realized_pnl"] = str(Decimal(state["daily_realized_pnl"]) + pnl)
                state["consecutive_losses"] = 0 if won else state["consecutive_losses"] + 1
                intent["settlement_counted"] = True
            intent.update(fields)
            intent.update({"status": "SETTLED", "realized_pnl": str(pnl), "won": won,
                           "updated_at": time.time()})
            self.save_state(state)
        append_event({"event": "SETTLED", "intent_id": intent_id,
                      "realized_pnl": str(pnl), "won": won, **fields})

    def record_submission_unknown(self, intent_id: str, detail: str) -> None:
        with exclusive_file_lock(STATE_LOCK_FILE):
            state = self.load_state()
            state["intents"].setdefault(intent_id, {})["status"] = "SUBMISSION_UNKNOWN"
            self.save_state(state)
        append_event({"event": "SUBMISSION_UNKNOWN", "intent_id": intent_id, "detail": detail[:300]})
        self.activate_technical_stop(f"Uncertain order submission: {intent_id}")

    def record_redeem_unknown(self, intent_id: str, detail: str) -> None:
        self.update_intent(intent_id, "REDEEM_UNKNOWN", detail=detail[:300])
        self.activate_technical_stop(f"Uncertain redemption: {intent_id}")


def build_client() -> tuple[PredictionClient, dict[str, str]]:
    env = load_env()
    proxy = os.environ.get("BTC_BINANCE_PROXY", env.get("BINANCE_PROXY", ""))
    env["BINANCE_PROXY_EFFECTIVE"] = proxy
    return PredictionClient(env["BINANCE_API_KEY"], env["BINANCE_SECRET_KEY"], proxy), env


def select_wallet(wallets: list[dict[str, Any]], env: Mapping[str, str]) -> dict[str, Any]:
    if not wallets:
        raise LiveSafetyError("No Binance Prediction wallet is available")
    configured_id = env.get("BINANCE_PREDICTION_WALLET_ID", "").strip()
    configured_address = env.get("BINANCE_PREDICTION_WALLET_ADDRESS", "").strip().lower()
    if not configured_id and not configured_address:
        if len(wallets) != 1:
            raise LiveSafetyError("Multiple Prediction wallets found; configure wallet ID and address")
        return wallets[0]
    matches = [
        wallet for wallet in wallets
        if (not configured_id or str(wallet.get("walletId", "")) == configured_id)
        and (not configured_address
             or str(wallet.get("walletAddress", "")).lower() == configured_address)
    ]
    if len(matches) != 1:
        raise LiveSafetyError("Configured Prediction wallet ID/address was not returned by Binance")
    return matches[0]


def validate_payment_options(payload: Any, account_type: str, minimum_mpc: Decimal) -> None:
    items = payload.get("items", []) if isinstance(payload, dict) else []
    by_type = {str(item.get("accountType", "")).upper(): item for item in items}
    cex = by_type.get(account_type.upper())
    if not cex or cex.get("enabled") is not True:
        raise LiveSafetyError(f"Binance payment account {account_type} is not enabled")
    mpc = by_type.get("CEDEFI") or by_type.get("PREDICTION") or by_type.get("MPC")
    try:
        mpc_balance = Decimal(str(mpc.get("availableBalanceDisplay", "0"))) if mpc else Decimal("0")
    except (ArithmeticError, ValueError) as exc:
        raise LiveSafetyError("Prediction wallet balance is invalid") from exc
    if not mpc or mpc.get("enabled") is not True or mpc_balance < minimum_mpc:
        raise LiveSafetyError(
            f"Pre-funded Prediction balance is below the {minimum_mpc} USDT order size"
        )
