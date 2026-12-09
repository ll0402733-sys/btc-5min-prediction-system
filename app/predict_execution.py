#!/usr/bin/env python3
"""Fail-closed Predict.fun execution primitives for the BTC five-minute bot.

Binance remains the source of market data and strategy signals.  This module
only resolves the matching Predict market, validates its executable book, and
submits a signed Predict order.  Secrets are read locally and are never written
to journals, state files, reports, or exception bodies.
"""

from __future__ import annotations

import json
import msvcrt
import os
import time
from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_CEILING, ROUND_FLOOR
from pathlib import Path
from typing import Any, Iterable

import requests
from requests.adapters import HTTPAdapter

from btc_live_execution import (
    LIVE_CONFIG_VERSION,
    LiveSafetyError,
    LiveStrategyPolicy,
    PilotRisk,
    same_market_policy_pair_allowed,
)
from btc_paths import CONTROL_LOGS_DIR, LIVE_DIR, REPORTS_DIR
from predict_budget_trial import (
    TRIAL_ID, effective_trial_policy, is_trial_policy,
    refresh_budget_trial, require_trial_budget,
)

try:
    from predict_sdk import (
        ApprovalScope,
        Book,
        BuildOrderInput,
        ChainId,
        MarketHelperValueInput,
        OrderBuilder,
        OrderBuilderOptions,
        Side,
    )
except ImportError as exc:  # pragma: no cover - exercised by deployment preflight
    raise RuntimeError("predict-sdk is required in the Predict runtime") from exc


BASE_URL = "https://api.predict.fun"
PROXY_URL = os.environ.get("PREDICT_PROXY", os.environ.get("BTC_BINANCE_PROXY", ""))
CREDENTIALS_FILE = LIVE_DIR / "predict_credentials.env"
ARM_FILE = LIVE_DIR / "PREDICT_LIVE_ARMED.confirm"
KILL_FILE = LIVE_DIR / "PREDICT_LIVE_KILL_SWITCH"
ENTRY_PAUSE_FILE = LIVE_DIR / "PREDICT_LIVE_ENTRY_PAUSED"
STATE_FILE = LIVE_DIR / "predict_live_state.json"
STATE_LOCK_FILE = LIVE_DIR / "predict_live_state.lock"
PRESUBMIT_GUARD_FILE = LIVE_DIR / "predict_live_presubmit_guard.json"
JOURNAL_FILE = LIVE_DIR / "predict_live_orders.jsonl"
REPORT_FILE = LIVE_DIR / "predict_live_report.txt"
RUNNER_LOCK_FILE = LIVE_DIR / "predict_live_runner.lock"
SHADOW_LOG_FILE = CONTROL_LOGS_DIR / "predict_quote_shadow.jsonl"
SHADOW_STATE_FILE = CONTROL_LOGS_DIR / "predict_quote_shadow_state.json"
SHADOW_REPORT_FILE = REPORTS_DIR / "predict_quote_shadow_report.txt"
ARM_PHRASE = "I UNDERSTAND THIS PLACES REAL PREDICT ORDERS"
EXECUTION_VERSION = "predict_market_partial_fill_mihomo_v1"
MIN_SLIPPAGE_BPS = 100
MAX_SLIPPAGE_BPS = 200
JWT_REFRESH_SECONDS = 9 * 60
REQUEST_TIMEOUT = (4.0, 8.0)
ORDER_TIMEOUT = (3.0, 8.0)
TERMINAL_INTENT_STATES = frozenset({"REJECTED", "CANCELLED", "CLOSED", "SETTLED"})


class PredictSubmissionUnknown(LiveSafetyError):
    """The order request may have reached Predict and must not be retried."""


def new_entries_paused() -> bool:
    """A persistent entry-only stop; unreadable status also blocks orders."""
    try:
        ENTRY_PAUSE_FILE.stat()
    except FileNotFoundError:
        return False
    except OSError:
        return True
    return True


def require_new_entries_enabled() -> None:
    if new_entries_paused():
        raise LiveSafetyError(
            "Predict new entries are paused; shadows and settlement remain enabled"
        )


def load_env_file(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.is_file():
        raise LiveSafetyError("Predict credential file is missing")
    for raw_line in path.read_text(encoding="utf-8-sig").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def validate_credentials(values: dict[str, str]) -> tuple[str, str, str]:
    api_key = values.get("PREDICT_API_KEY", "")
    account = values.get("PREDICT_ACCOUNT_ADDRESS", "")
    private_key = values.get("PREDICT_SIGNER_PRIVATE_KEY", "")
    if not api_key.startswith("pred_sk_"):
        raise LiveSafetyError("Predict API key is missing or invalid")
    if not (account.startswith("0x") and len(account) == 42):
        raise LiveSafetyError("Predict account address is missing or invalid")
    key_hex = private_key[2:] if private_key.startswith("0x") else private_key
    if len(key_hex) != 64 or any(char not in "0123456789abcdefABCDEF" for char in key_hex):
        raise LiveSafetyError("Predict signer private key is missing or invalid")
    return api_key, account, f"0x{key_hex}"


def atomic_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(value, ensure_ascii=False, sort_keys=True), encoding="utf-8")
    os.replace(temp, path)


def append_json(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    row = {"logged_at": datetime.now(timezone.utc).isoformat(), **value}
    with path.open("a", encoding="utf-8", newline="") as handle:
        handle.write(json.dumps(row, ensure_ascii=False, sort_keys=True) + "\n")
        handle.flush()
        os.fsync(handle.fileno())


def append_event(value: dict[str, Any]) -> None:
    append_json(JOURNAL_FILE, {"execution_version": EXECUTION_VERSION, **value})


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


def decimal_value(value: Any, default: str = "0") -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return Decimal(default)
    return result if result.is_finite() else Decimal(default)


def unwrap_data(payload: Any) -> Any:
    if not isinstance(payload, dict):
        raise LiveSafetyError("Predict returned an unexpected response")
    if payload.get("success") is False:
        raise LiveSafetyError("Predict rejected the request")
    return payload.get("data", payload)


def signal_timestamp(signal: dict[str, Any]) -> float:
    raw = signal.get("ts")
    try:
        return datetime.fromisoformat(str(raw).replace("Z", "+00:00")).timestamp()
    except (TypeError, ValueError):
        raise LiveSafetyError("Signal timestamp is missing or invalid")


def category_slug_for_timestamp(timestamp: float) -> str:
    if timestamp <= 0:
        raise LiveSafetyError("Signal timestamp is missing or invalid")
    return f"btc-updown-5m-{int(timestamp // 300) * 300}"


def category_slug_for_signal(signal: dict[str, Any]) -> str:
    return category_slug_for_timestamp(signal_timestamp(signal))


def _levels(raw_levels: Any) -> list[tuple[Decimal, Decimal]]:
    result: list[tuple[Decimal, Decimal]] = []
    for level in raw_levels or []:
        if isinstance(level, dict):
            price = decimal_value(level.get("price"), "-1")
            quantity = decimal_value(
                level.get("quantity", level.get("size", level.get("amount"))), "-1"
            )
        elif isinstance(level, (list, tuple)) and len(level) >= 2:
            price = decimal_value(level[0], "-1")
            quantity = decimal_value(level[1], "-1")
        else:
            continue
        if Decimal("0") < price < Decimal("1") and quantity > 0:
            result.append((price, quantity))
    return result


def executable_asks(orderbook: dict[str, Any], direction: str,
                    decimal_precision: int) -> list[tuple[Decimal, Decimal]]:
    """Return ascending asks for the requested outcome.

    Predict exposes the binary book in Up/YES terms.  Buying Down/NO consumes
    Up bids at the complementary price, preserving each level's quantity.
    """
    data = unwrap_data(orderbook)
    if not isinstance(data, dict):
        raise LiveSafetyError("Predict orderbook is malformed")
    direction = str(direction).upper()
    if direction == "UP":
        levels = _levels(data.get("asks"))
    elif direction == "DOWN":
        quantum = Decimal(1).scaleb(-max(0, int(decimal_precision)))
        levels = [
            # Round a complementary Down ask upward if an upstream value ever
            # carries more precision than the market tick.  Underestimating a
            # buy price would weaken the execution-ceiling guard.
            ((Decimal("1") - price).quantize(quantum, rounding=ROUND_CEILING), quantity)
            for price, quantity in _levels(data.get("bids"))
        ]
    else:
        raise LiveSafetyError("Signal direction is not UP or DOWN")
    levels = [(price, quantity) for price, quantity in levels if price > 0]
    levels.sort(key=lambda item: item[0])
    if not levels:
        raise LiveSafetyError("Predict has no executable depth for this outcome")
    return levels


def _market_from_category(category: dict[str, Any], signal: dict[str, Any]) -> dict[str, Any]:
    markets = category.get("markets") or []
    title = str(signal.get("title", "")).strip()
    exact = [market for market in markets if str(market.get("question", "")).strip() == title]
    if len(exact) != 1:
        raise LiveSafetyError("Predict market title does not exactly match the Binance signal")
    market = exact[0]
    if str(market.get("tradingStatus", "")).upper() != "OPEN":
        raise LiveSafetyError("Matching Predict market is not open")
    return market


def _outcome_for_direction(market: dict[str, Any], direction: str) -> dict[str, Any]:
    expected = "up" if str(direction).upper() == "UP" else "down"
    matches = [
        outcome for outcome in market.get("outcomes", [])
        if str(outcome.get("name", outcome.get("title", ""))).strip().casefold() == expected
    ]
    if len(matches) != 1:
        raise LiveSafetyError("Predict outcome mapping is missing or ambiguous")
    token_id = matches[0].get("onChainId", matches[0].get("tokenId"))
    if token_id in (None, ""):
        raise LiveSafetyError("Predict outcome has no on-chain token ID")
    return matches[0]


@dataclass(frozen=True)
class PredictMarket:
    category_id: str
    category_slug: str
    market_id: int
    question: str
    outcome_name: str
    token_id: str
    fee_rate_bps: int
    decimal_precision: int
    is_neg_risk: bool
    is_yield_bearing: bool


@dataclass(frozen=True)
class PreparedOrder:
    body: dict[str, Any]
    average_price: Decimal
    worst_book_price: Decimal
    signed_max_price: Decimal
    planned_spend_usdt: Decimal
    planned_shares: Decimal
    slippage_bps: int
    depth_levels: int
    market: PredictMarket


@dataclass(frozen=True)
class ReadOnlyPreparedQuote:
    """Executable-book estimate that cannot be submitted or signed."""

    average_price: Decimal
    best_book_price: Decimal
    worst_book_price: Decimal
    signed_max_price: Decimal
    planned_spend_usdt: Decimal
    gross_shares: Decimal
    estimated_fee_shares: Decimal
    estimated_net_shares: Decimal
    slippage_bps: int
    depth_levels: int
    orderbook_update_timestamp_ms: int
    market: PredictMarket


class PredictReadOnlyClient:
    """API-key-only Predict client for genuine orderbook quote shadows.

    This client deliberately does not read the account address or private key,
    does not authenticate a wallet, and exposes no POST/order method.
    """

    def __init__(self, *, credentials_file: Path = CREDENTIALS_FILE,
                 proxy_url: str = PROXY_URL):
        values = load_env_file(credentials_file)
        api_key = values.get("PREDICT_API_KEY", "")
        if not api_key.startswith("pred_sk_"):
            raise LiveSafetyError("Predict API key is missing or invalid")
        self._category_cache: dict[str, dict[str, Any]] = {}
        self.session = requests.Session()
        self.session.trust_env = False
        self.session.proxies.update({"http": proxy_url, "https": proxy_url})
        self.session.mount(
            "https://", HTTPAdapter(pool_connections=4, pool_maxsize=8, max_retries=0)
        )
        self.session.headers.update({
            "x-api-key": api_key,
            "accept": "application/json",
            "user-agent": "btc5m-predict-read-only-shadow/1.0",
        })
        # The official SDK explicitly supports a signer-free builder for
        # read-only amount calculation.  No key, account, Web3, or contracts
        # are initialized in this mode.
        self.builder = OrderBuilder.make(ChainId.BNB_MAINNET)

    @staticmethod
    def _response_json(response: requests.Response, *, stage: str) -> dict[str, Any]:
        try:
            payload = response.json()
        except ValueError as exc:
            raise LiveSafetyError(f"Predict {stage} returned non-JSON data") from exc
        if not isinstance(payload, dict):
            raise LiveSafetyError(f"Predict {stage} returned an unexpected response")
        return payload

    def _get(self, path: str) -> dict[str, Any]:
        try:
            response = self.session.get(f"{BASE_URL}{path}", timeout=REQUEST_TIMEOUT)
            response.raise_for_status()
            return self._response_json(response, stage="read-only read")
        except requests.RequestException as exc:
            raise LiveSafetyError("Predict read-only read failed") from exc

    def category(self, slug: str, *, refresh: bool = False) -> dict[str, Any]:
        if not refresh and slug in self._category_cache:
            return self._category_cache[slug]
        value = unwrap_data(self._get(f"/v1/categories/{slug}"))
        if not isinstance(value, dict):
            raise LiveSafetyError("Predict category response is malformed")
        self._category_cache[slug] = value
        if len(self._category_cache) > 4:
            oldest = next(iter(self._category_cache))
            self._category_cache.pop(oldest, None)
        return value

    def orderbook(self, market_id: int) -> dict[str, Any]:
        return self._get(f"/v1/markets/{market_id}/orderbook")

    def resolve_market(self, signal: dict[str, Any]) -> PredictMarket:
        slug = category_slug_for_signal(signal)
        category = self.category(slug)
        market = _market_from_category(category, signal)
        outcome = _outcome_for_direction(market, str(signal.get("dir", "")))
        return PredictMarket(
            category_id=str(category.get("id", "")),
            category_slug=slug,
            market_id=int(market["id"]),
            question=str(market.get("question", "")),
            outcome_name=str(outcome.get("name", outcome.get("title", ""))),
            token_id=str(outcome.get("onChainId", outcome.get("tokenId"))),
            fee_rate_bps=int(market.get("feeRateBps", 0)),
            decimal_precision=int(market.get("decimalPrecision", 2)),
            is_neg_risk=bool(category.get("isNegRisk", market.get("isNegRisk", False))),
            is_yield_bearing=bool(
                category.get("isYieldBearing", market.get("isYieldBearing", False))
            ),
        )

    def quote_market_buy(self, *, market: PredictMarket, direction: str,
                         stake_usdt: Decimal,
                         slippage_bps: int = MAX_SLIPPAGE_BPS) -> ReadOnlyPreparedQuote:
        if not MIN_SLIPPAGE_BPS <= int(slippage_bps) <= MAX_SLIPPAGE_BPS:
            raise LiveSafetyError("Predict read-only slippage is outside the approved range")
        raw_book = self.orderbook(market.market_id)
        data = unwrap_data(raw_book)
        if not isinstance(data, dict):
            raise LiveSafetyError("Predict orderbook is malformed")
        asks = executable_asks(raw_book, direction, market.decimal_precision)
        sdk_book = Book(
            market_id=market.market_id,
            update_timestamp_ms=int(data.get("updateTimestampMs") or 0),
            asks=[(float(price), float(quantity)) for price, quantity in asks],
            bids=[],
        )
        try:
            amounts = self.builder.get_market_order_amounts(
                MarketHelperValueInput(
                    side=Side.BUY,
                    value_wei=int(stake_usdt * Decimal(10) ** 18),
                    slippage_bps=int(slippage_bps),
                    is_min_amount_out=True,
                ),
                sdk_book,
            )
        except Exception as exc:
            raise LiveSafetyError(
                f"Predict executable depth is insufficient: {type(exc).__name__}"
            ) from exc
        if int(amounts.maker_amount) <= 0 or int(amounts.taker_amount) <= 0:
            raise LiveSafetyError("Predict read-only quote returned invalid amounts")
        average = Decimal(int(amounts.price_per_share)) / Decimal(10) ** 18
        worst = Decimal(int(amounts.last_price)) / Decimal(10) ** 18
        planned_spend = Decimal(int(amounts.maker_amount)) / Decimal(10) ** 18
        gross_shares = Decimal(int(amounts.amount)) / Decimal(10) ** 18
        signed_max = Decimal(int(amounts.maker_amount)) / Decimal(int(amounts.taker_amount))
        if not Decimal("0") < average < Decimal("1") or gross_shares <= 0:
            raise LiveSafetyError("Predict read-only quote has invalid price or shares")

        # Predict's exchange applies symmetric BUY fees in outcome shares.
        # This documented formula is deliberately conservative for a shadow:
        # the eventual official match event remains authoritative for live PnL.
        base_rate = Decimal(market.fee_rate_bps) / Decimal(10_000)
        estimated_fee_shares = (
            base_rate * min(average, Decimal("1") - average) * gross_shares / average
        )
        estimated_net_shares = gross_shares - estimated_fee_shares
        if estimated_net_shares <= 0:
            raise LiveSafetyError("Predict estimated fee consumes the read-only quote")
        return ReadOnlyPreparedQuote(
            average_price=average,
            best_book_price=asks[0][0],
            worst_book_price=worst,
            signed_max_price=signed_max,
            planned_spend_usdt=planned_spend,
            gross_shares=gross_shares,
            estimated_fee_shares=estimated_fee_shares,
            estimated_net_shares=estimated_net_shares,
            slippage_bps=int(slippage_bps),
            depth_levels=len(asks),
            orderbook_update_timestamp_ms=int(data.get("updateTimestampMs") or 0),
            market=market,
        )


class PredictClient:
    def __init__(self, *, credentials_file: Path = CREDENTIALS_FILE,
                 proxy_url: str = PROXY_URL):
        api_key, account, private_key = validate_credentials(load_env_file(credentials_file))
        self.account = account
        self._private_key = private_key
        self._jwt = ""
        self._jwt_created_at = 0.0
        self._category_cache: dict[str, dict[str, Any]] = {}
        self.session = requests.Session()
        self.session.trust_env = False
        self.session.proxies.update({"http": proxy_url, "https": proxy_url})
        self.session.mount("https://", HTTPAdapter(pool_connections=4, pool_maxsize=8, max_retries=0))
        self.session.headers.update({
            "x-api-key": api_key,
            "accept": "application/json",
            "content-type": "application/json",
            "user-agent": "btc5m-predict-live/1.0",
        })

        # The SDK performs BSC reads while constructing the Predict-account
        # builder.  Force those reads through the same independent Mihomo core.
        for key in ("HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy"):
            os.environ[key] = proxy_url
        os.environ["NO_PROXY"] = "127.0.0.1,localhost"
        os.environ["no_proxy"] = "127.0.0.1,localhost"
        try:
            self.builder = OrderBuilder.make(
                ChainId.BNB_MAINNET,
                private_key,
                OrderBuilderOptions(predict_account=account),
            )
        except Exception as exc:
            raise LiveSafetyError(
                f"Predict order builder initialization failed: {type(exc).__name__}"
            ) from exc

    def _response_json(self, response: requests.Response, *, stage: str) -> dict[str, Any]:
        try:
            payload = response.json()
        except ValueError as exc:
            raise LiveSafetyError(f"Predict {stage} returned non-JSON data") from exc
        if not isinstance(payload, dict):
            raise LiveSafetyError(f"Predict {stage} returned an unexpected response")
        return payload

    def authenticate(self) -> None:
        try:
            response = self.session.get(f"{BASE_URL}/v1/auth/message", timeout=REQUEST_TIMEOUT)
            response.raise_for_status()
            message = unwrap_data(self._response_json(response, stage="auth message"))["message"]
            signature = self.builder.sign_predict_account_message(message)
            response = self.session.post(
                f"{BASE_URL}/v1/auth",
                json={"signer": self.account, "signature": signature, "message": message},
                timeout=REQUEST_TIMEOUT,
            )
            response.raise_for_status()
            token = unwrap_data(self._response_json(response, stage="authentication"))["token"]
        except requests.RequestException as exc:
            raise LiveSafetyError("Predict authentication failed") from exc
        except (KeyError, TypeError, ValueError) as exc:
            raise LiveSafetyError("Predict authentication response is malformed") from exc
        self._jwt = str(token)
        self._jwt_created_at = time.monotonic()

    def ensure_authenticated(self, *, fresh_for_submission: bool = False) -> None:
        # Authentication is deliberately warmed outside the signal path.  A
        # still-fresh JWT is reused for submission; forcing a new challenge on
        # every order would add roughly one network round trip plus signing.
        max_age = JWT_REFRESH_SECONDS
        if not self._jwt or time.monotonic() - self._jwt_created_at >= max_age:
            self.authenticate()

    def _get(self, path: str, *, auth: bool = False) -> dict[str, Any]:
        headers: dict[str, str] = {}
        if auth:
            self.ensure_authenticated()
            headers["Authorization"] = f"Bearer {self._jwt}"
        try:
            response = self.session.get(f"{BASE_URL}{path}", headers=headers, timeout=REQUEST_TIMEOUT)
            if auth and response.status_code == 401:
                self.authenticate()
                headers["Authorization"] = f"Bearer {self._jwt}"
                response = self.session.get(
                    f"{BASE_URL}{path}", headers=headers, timeout=REQUEST_TIMEOUT
                )
            response.raise_for_status()
            return self._response_json(response, stage="read")
        except requests.RequestException as exc:
            raise LiveSafetyError("Predict read failed") from exc

    def account_info(self) -> dict[str, Any]:
        return unwrap_data(self._get("/v1/account", auth=True))

    def category(self, slug: str, *, refresh: bool = False) -> dict[str, Any]:
        if not refresh and slug in self._category_cache:
            return self._category_cache[slug]
        value = unwrap_data(self._get(f"/v1/categories/{slug}"))
        if not isinstance(value, dict):
            raise LiveSafetyError("Predict category response is malformed")
        self._category_cache[slug] = value
        if len(self._category_cache) > 4:
            oldest = next(iter(self._category_cache))
            self._category_cache.pop(oldest, None)
        return value

    def orderbook(self, market_id: int) -> dict[str, Any]:
        return self._get(f"/v1/markets/{market_id}/orderbook")

    def order_by_hash(self, order_hash: str) -> dict[str, Any]:
        if not str(order_hash).startswith("0x"):
            raise LiveSafetyError("Predict order hash is invalid")
        return unwrap_data(self._get(f"/v1/orders/{order_hash}", auth=True))

    def matches(self, *, market_id: int) -> list[dict[str, Any]]:
        path = (
            f"/v1/orders/matches?first=100&marketId={int(market_id)}"
            f"&signerAddress={self.account}"
        )
        payload = unwrap_data(self._get(path))
        if not isinstance(payload, list):
            raise LiveSafetyError("Predict match-events response is malformed")
        return [item for item in payload if isinstance(item, dict)]

    def positions(self, *, market_id: int | None = None) -> list[dict[str, Any]]:
        path = "/v1/positions?first=100&includeLost=true"
        if market_id is not None:
            path += f"&marketId={int(market_id)}"
        payload = unwrap_data(self._get(path, auth=True))
        if not isinstance(payload, list):
            raise LiveSafetyError("Predict positions response is malformed")
        return [item for item in payload if isinstance(item, dict)]

    def resolve_market(self, signal: dict[str, Any]) -> PredictMarket:
        slug = category_slug_for_signal(signal)
        category = self.category(slug)
        market = _market_from_category(category, signal)
        outcome = _outcome_for_direction(market, str(signal.get("dir", "")))
        return PredictMarket(
            category_id=str(category.get("id", "")),
            category_slug=slug,
            market_id=int(market["id"]),
            question=str(market.get("question", "")),
            outcome_name=str(outcome.get("name", outcome.get("title", ""))),
            token_id=str(outcome.get("onChainId", outcome.get("tokenId"))),
            fee_rate_bps=int(market.get("feeRateBps", 0)),
            decimal_precision=int(market.get("decimalPrecision", 2)),
            is_neg_risk=bool(category.get("isNegRisk", market.get("isNegRisk", False))),
            is_yield_bearing=bool(
                category.get("isYieldBearing", market.get("isYieldBearing", False))
            ),
        )

    def approvals_ready(self, market: PredictMarket) -> tuple[int, int]:
        scope = ApprovalScope(
            operation="TRADE",
            is_neg_risk=market.is_neg_risk,
            is_yield_bearing=market.is_yield_bearing,
            side=Side.BUY,
        )
        steps = self.builder.get_approval_steps(scope)
        checks = self.builder.check_approvals(steps)
        return sum(1 for check in checks if check.satisfied), len(checks)

    def prepare_market_buy(self, *, market: PredictMarket, direction: str,
                           stake_usdt: Decimal,
                           policy: LiveStrategyPolicy | None = None,
                           orderbook: dict[str, Any] | None = None) -> PreparedOrder:
        # The caller may supply a fresh, market-verified WS snapshot. All
        # execution-ceiling and depth checks below are identical for both routes.
        raw_book = orderbook if orderbook is not None else self.orderbook(market.market_id)
        asks = executable_asks(raw_book, direction, market.decimal_precision)
        sdk_book = Book(
            market_id=market.market_id,
            update_timestamp_ms=int(time.time() * 1000),
            asks=[(float(price), float(quantity)) for price, quantity in asks],
            bids=[],
        )
        selected: tuple[Any, int, Decimal] | None = None
        for slippage_bps in range(MAX_SLIPPAGE_BPS, MIN_SLIPPAGE_BPS - 1, -1):
            try:
                amounts = self.builder.get_market_order_amounts(
                    MarketHelperValueInput(
                        side=Side.BUY,
                        value_wei=int(stake_usdt * Decimal(10) ** 18),
                        slippage_bps=slippage_bps,
                        is_min_amount_out=True,
                    ),
                    sdk_book,
                )
            except Exception as exc:
                raise LiveSafetyError(
                    f"Predict executable depth is insufficient: {type(exc).__name__}"
                ) from exc
            if int(amounts.maker_amount) <= 0 or int(amounts.taker_amount) <= 0:
                continue
            signed_max = Decimal(int(amounts.maker_amount)) / Decimal(int(amounts.taker_amount))
            if policy is None or signed_max <= policy.execution_max:
                selected = (amounts, slippage_bps, signed_max)
                break
        if selected is None:
            raise LiveSafetyError("Predict signed order would cross the approved execution ceiling")
        amounts, slippage_bps, signed_max = selected
        average = Decimal(int(amounts.price_per_share)) / Decimal(10) ** 18
        worst = Decimal(int(amounts.last_price)) / Decimal(10) ** 18
        planned_spend = Decimal(int(amounts.maker_amount)) / Decimal(10) ** 18
        planned_shares = Decimal(int(amounts.amount)) / Decimal(10) ** 18
        if policy is not None:
            PilotRisk().validate_execution_quote(policy=policy, quote_price=average)
            if worst > policy.execution_max:
                raise LiveSafetyError("Predict worst executable tier exceeds the approved ceiling")

        order = self.builder.build_order(
            "MARKET",
            BuildOrderInput(
                side=Side.BUY,
                token_id=market.token_id,
                maker_amount=amounts.maker_amount,
                taker_amount=amounts.taker_amount,
                fee_rate_bps=market.fee_rate_bps,
            ),
        )
        typed = self.builder.build_typed_data(
            order,
            is_neg_risk=market.is_neg_risk,
            is_yield_bearing=market.is_yield_bearing,
        )
        signed = self.builder.sign_typed_data_order(typed)
        order_hash = self.builder.build_typed_data_hash(typed)
        order_json = {
            "hash": order_hash,
            "salt": signed.salt,
            "maker": signed.maker,
            "signer": signed.signer,
            "taker": signed.taker,
            "tokenId": signed.token_id,
            "makerAmount": signed.maker_amount,
            "takerAmount": signed.taker_amount,
            "expiration": int(signed.expiration),
            "nonce": signed.nonce,
            "feeRateBps": signed.fee_rate_bps,
            "side": int(signed.side),
            "signatureType": int(signed.signature_type),
            "signature": signed.signature,
        }
        body = {"data": {
            "pricePerShare": str(amounts.price_per_share),
            "strategy": "MARKET",
            "slippageBps": str(slippage_bps),
            "isFillOrKill": False,
            "isPostOnly": False,
            "isMinAmountOut": True,
            "selfTradePrevention": "CANCEL_TAKER",
            "order": order_json,
        }}
        return PreparedOrder(
            body=body,
            average_price=average,
            worst_book_price=worst,
            signed_max_price=signed_max,
            planned_spend_usdt=planned_spend,
            planned_shares=planned_shares,
            slippage_bps=slippage_bps,
            depth_levels=len(asks),
            market=market,
        )

    def submit_prepared_order(self, prepared: PreparedOrder) -> dict[str, Any]:
        require_new_entries_enabled()
        self.ensure_authenticated(fresh_for_submission=True)
        headers = {"Authorization": f"Bearer {self._jwt}"}
        # Authentication can take time; re-read the pause immediately before POST.
        require_new_entries_enabled()
        try:
            response = self.session.post(
                f"{BASE_URL}/v1/orders",
                headers=headers,
                json=prepared.body,
                timeout=ORDER_TIMEOUT,
            )
        except (requests.Timeout, requests.ConnectionError) as exc:
            raise PredictSubmissionUnknown(
                "Predict order response was not received; manual reconciliation required"
            ) from exc
        except requests.RequestException as exc:
            raise LiveSafetyError("Predict order request failed before acceptance") from exc
        if response.status_code >= 500:
            raise PredictSubmissionUnknown(
                f"Predict returned HTTP {response.status_code}; order acceptance is uncertain"
            )
        if response.status_code != 201:
            raise LiveSafetyError(f"Predict rejected the order with HTTP {response.status_code}")
        payload = self._response_json(response, stage="order submission")
        data = unwrap_data(payload)
        if not isinstance(data, dict) or not data.get("orderId") or not data.get("orderHash"):
            raise PredictSubmissionUnknown("Predict accepted an order without a complete identifier")
        return {
            "code": str(data.get("code", "")),
            "order_id": str(data["orderId"]),
            "order_hash": str(data["orderHash"]),
            "removal_locked_until": str(data.get("removalLockedUntil", "")),
        }


class PredictLiveGate:
    def __init__(self, risk: PilotRisk | None = None):
        self.risk = risk or PilotRisk()

    def require_armed(self, explicit_live: bool) -> None:
        if not explicit_live:
            raise LiveSafetyError("Predict live mode was not explicitly requested")
        if KILL_FILE.exists():
            raise LiveSafetyError("PREDICT_LIVE_KILL_SWITCH is present")
        if not ARM_FILE.is_file():
            raise LiveSafetyError("Predict live confirmation is absent")
        if ARM_FILE.read_text(encoding="utf-8-sig").strip() != ARM_PHRASE:
            raise LiveSafetyError("Predict live confirmation is invalid")

    def activate_technical_stop(self, reason: str) -> None:
        KILL_FILE.parent.mkdir(parents=True, exist_ok=True)
        KILL_FILE.touch(exist_ok=True)
        append_event({"event": "TECHNICAL_STOP", "detail": str(reason)[:300]})

    def load_state(self) -> dict[str, Any]:
        default = {
            "configuration": LIVE_CONFIG_VERSION,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "intents": {},
        }
        if not STATE_FILE.is_file():
            return default
        try:
            state = json.loads(STATE_FILE.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise LiveSafetyError("Predict live state is unreadable") from exc
        if not isinstance(state, dict) or not isinstance(state.get("intents", {}), dict):
            raise LiveSafetyError("Predict live state is malformed")
        state.setdefault("intents", {})
        return state

    def save_state(self, state: dict[str, Any]) -> None:
        previous = dict(state.get("budget_trial") or {})
        trial = refresh_budget_trial(state)
        state["configuration"] = LIVE_CONFIG_VERSION
        state["updated_at"] = datetime.now(timezone.utc).isoformat()
        atomic_json(STATE_FILE, state)
        for field, event in (("rollback_latched", "BUDGET_TRIAL_ROLLED_BACK"),
                             ("review_due", "BUDGET_TRIAL_REVIEW_DUE")):
            if trial.get(field) and not previous.get(field):
                append_event({"event": event, **trial})

    def effective_policy(self, policy: LiveStrategyPolicy) -> LiveStrategyPolicy:
        with exclusive_file_lock(STATE_LOCK_FILE):
            state = self.load_state()
            self.save_state(state)
            return effective_trial_policy(policy, state["budget_trial"])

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

    def reserve(self, *, intent_id: str, market: PredictMarket,
                policy: LiveStrategyPolicy, signal: dict[str, Any],
                runner_detected_at: float | None = None,
                source_to_runner_detect_ms: float | None = None) -> None:
        with exclusive_file_lock(STATE_LOCK_FILE):
            require_new_entries_enabled()
            state = self.load_state()
            self.save_state(state)
            require_trial_budget(policy, state["budget_trial"])
            intents = state["intents"]
            existing = intents.get(intent_id)
            if existing is not None:
                # One attempt per policy/window, including a quote/API reject.
                # A later duplicate signal must never turn into a retry.
                raise LiveSafetyError("This Predict policy was already attempted for the market")
            same_market = [
                value for key, value in intents.items()
                if key != intent_id
                and str(value.get("predict_market_id")) == str(market.market_id)
                and str(value.get("status")) not in TERMINAL_INTENT_STATES
            ]
            for other in same_market:
                if not same_market_policy_pair_allowed(other.get("policy_id"), policy.policy_id):
                    raise LiveSafetyError("Another non-compatible live policy already uses this market")
            exposure = sum(decimal_value(item.get("reserved_usdt")) for item in same_market)
            if exposure + policy.stake_usdt > self.risk.max_market_exposure_usdt:
                raise LiveSafetyError(
                    f"Predict market exposure would exceed {self.risk.max_market_exposure_usdt:g} USDT"
                )
            intents[intent_id] = {
                "status": "INTENT",
                "created_at": time.time(),
                "config_version": LIVE_CONFIG_VERSION,
                "policy_id": policy.policy_id,
                "rule": signal.get("rule"),
                "direction": signal.get("dir"),
                "phase": signal.get("phase"),
                "signal_price": signal.get("mp"),
                "signal_regime": signal.get("regime"),
                "signal_time": signal.get("ts"),
                "runner_detected_at": runner_detected_at,
                "source_to_runner_detect_ms": source_to_runner_detect_ms,
                "market_title": signal.get("title"),
                "source_trade_id": signal.get("trade_id"),
                "predict_market_id": market.market_id,
                "predict_category_slug": market.category_slug,
                "reserved_usdt": str(policy.stake_usdt),
            }
            if is_trial_policy(policy):
                intents[intent_id]["budget_trial_id"] = TRIAL_ID
            self.save_state(state)
        append_event({
            "event": "INTENT", "intent_id": intent_id,
            "policy_id": policy.policy_id, "predict_market_id": market.market_id,
            "amount_usdt": str(policy.stake_usdt),
        })

    def write_presubmit_guard(self, *, intent_id: str, prepared: PreparedOrder) -> None:
        guard = {
            "intent_id": intent_id,
            "created_at": datetime.now(timezone.utc).isoformat(),
            "predict_market_id": prepared.market.market_id,
            "order_hash": prepared.body["data"]["order"]["hash"],
            "planned_spend_usdt": str(prepared.planned_spend_usdt),
        }
        with exclusive_file_lock(STATE_LOCK_FILE):
            state = self.load_state()
            self.save_state(state)
            intent = state.get("intents", {}).get(intent_id, {})
            if (intent.get("budget_trial_id") == TRIAL_ID
                    and state["budget_trial"].get("rollback_latched")
                    and decimal_value(intent.get("reserved_usdt")) > Decimal("2")):
                raise LiveSafetyError("Predict budget trial rolled back to 2U before submission")
            atomic_json(PRESUBMIT_GUARD_FILE, guard)

    def clear_presubmit_guard(self, intent_id: str) -> None:
        if not PRESUBMIT_GUARD_FILE.is_file():
            return
        try:
            guard = json.loads(PRESUBMIT_GUARD_FILE.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise LiveSafetyError("Predict pre-submit guard is unreadable") from exc
        if str(guard.get("intent_id", "")) != str(intent_id):
            raise LiveSafetyError("Predict pre-submit guard belongs to another intent")
        PRESUBMIT_GUARD_FILE.unlink()

    def fail_closed_on_restart(self) -> None:
        if PRESUBMIT_GUARD_FILE.exists():
            self.activate_technical_stop(
                "Unresolved Predict pre-submit guard found during restart"
            )
            raise LiveSafetyError("Unresolved Predict order submission requires reconciliation")
        state = self.load_state()
        for intent_id, intent in state.get("intents", {}).items():
            if str(intent.get("status")) in {"SUBMITTING", "SUBMISSION_UNKNOWN"}:
                self.activate_technical_stop(
                    f"Unresolved Predict intent found during restart: {intent_id}"
                )
                raise LiveSafetyError("Unresolved Predict order submission requires reconciliation")
        # A clean restart is the configuration cutover point.  Persist the
        # active version even when every historical intent is already terminal.
        self.save_state(state)


def acquire_runner_lock():
    RUNNER_LOCK_FILE.parent.mkdir(parents=True, exist_ok=True)
    handle = RUNNER_LOCK_FILE.open("a+b")
    handle.seek(0, os.SEEK_END)
    if handle.tell() == 0:
        handle.write(b"\0")
        handle.flush()
    handle.seek(0)
    try:
        msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
    except OSError as exc:
        handle.close()
        raise LiveSafetyError("Another Predict live runner is already active") from exc
    return handle


def public_prepared_summary(prepared: PreparedOrder) -> dict[str, Any]:
    return {
        "market": asdict(prepared.market),
        "average_price": str(prepared.average_price),
        "worst_book_price": str(prepared.worst_book_price),
        "signed_max_price": str(prepared.signed_max_price),
        "planned_spend_usdt": str(prepared.planned_spend_usdt),
        "planned_shares": str(prepared.planned_shares),
        "slippage_bps": prepared.slippage_bps,
        "depth_levels": prepared.depth_levels,
        "is_fill_or_kill": prepared.body["data"]["isFillOrKill"],
        "is_min_amount_out": prepared.body["data"]["isMinAmountOut"],
    }
