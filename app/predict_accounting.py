"""Pure accounting for Predict taker BUY matches; no network or order calls."""
from __future__ import annotations

from datetime import datetime
from decimal import Decimal, InvalidOperation, localcontext
from typing import Any

from btc_live_execution import LiveSafetyError

ACCOUNTING_VERSION = "predict_buy_fee_units_v2"
WEI = Decimal(10) ** 18


def _amount(value: Any, field: str) -> Decimal:
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise LiveSafetyError(f"Predict accounting has invalid {field}") from exc
    if not parsed.is_finite() or parsed < 0:
        raise LiveSafetyError(f"Predict accounting has invalid {field}")
    return parsed


def matching_taker_events(
    rows: list[dict[str, Any]], *, account: str, direction: str,
    submitted_at: float, market_id: int, order_hash: str,
) -> list[dict[str, Any]]:
    """Preserve the existing signer/outcome/time attribution, plus market check."""
    matched = []
    for row in rows:
        taker = row.get("taker") or {}
        if str(taker.get("signer", "")).lower() != account.lower():
            continue
        if not order_hash or str(taker.get("hash", "")).lower() != order_hash.lower():
            continue
        if str(taker.get("quoteType", "")).upper() != "BID":
            continue
        if str((taker.get("outcome") or {}).get("name", "")).casefold() != direction.casefold():
            continue
        if str((row.get("market") or {}).get("id", "")) != str(market_id):
            continue
        try:
            executed_at = datetime.fromisoformat(
                str(row.get("executedAt", "")).replace("Z", "+00:00")
            ).timestamp()
        except (TypeError, ValueError):
            continue
        if submitted_at - 5 <= executed_at <= submitted_at + 60:
            matched.append(row)
    return matched


def buy_match_accounting(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """SHARES fees reduce payout shares, not cash cost; COLLATERAL fees are cash.

    Unknown positive fee units fail closed instead of overstating profit. The
    currency equivalent of a share fee is informational and never deducted a
    second time. Keep the raw matched_shares field gross for compatibility.
    """
    with localcontext() as context:
        context.prec = 78
        shares = gross_cost = fee_shares = fee_cash = share_fee_value = Decimal(0)
        resolutions: set[str] = set()
        fee_types: set[str] = set()
        for row in rows:
            row_shares = _amount(row.get("amountFilled"), "filled shares") / WEI
            price = _amount(row.get("priceExecuted"), "execution price") / WEI
            if row_shares <= 0 or not 0 < price <= 1:
                raise LiveSafetyError("Predict accounting has invalid BUY match")
            taker = row.get("taker") or {}
            fee = taker.get("fee") or {}
            amount = _amount(fee.get("amount"), "fee amount") / WEI
            unit = str(fee.get("type", "")).upper()
            if unit == "SHARES":
                if amount > row_shares:
                    raise LiveSafetyError("Predict share fee exceeds filled shares")
                fee_shares += amount
                share_fee_value += amount * price
            elif unit == "COLLATERAL":
                fee_cash += amount
            elif amount:
                raise LiveSafetyError("Predict accounting has unsupported fee units")
            if unit:
                fee_types.add(unit)
            shares += row_shares
            gross_cost += row_shares * price
            resolutions.add(str((taker.get("outcome") or {}).get("status", "")).upper())
        if "WON" in resolutions and "LOST" in resolutions:
            raise LiveSafetyError("Predict accounting has conflicting match outcomes")
        resolution = next(iter(resolutions)) if len(resolutions) == 1 else ""
        net_shares = shares - fee_shares
        cash_cost = gross_cost + fee_cash
        pnl = net_shares - cash_cost if resolution == "WON" else -cash_cost if resolution == "LOST" else None
        return {
            "accounting_version": ACCOUNTING_VERSION,
            "matched_shares": str(shares),
            "matched_net_shares": str(net_shares),
            "matched_gross_cost_usdt": str(gross_cost),
            "matched_cost_usdt": str(cash_cost),
            "official_fee_shares": str(fee_shares),
            "official_fee_usdt": str(fee_cash),
            "official_share_fee_value_usdt": str(share_fee_value),
            "official_fee_types": sorted(fee_types),
            "outcome_resolution": resolution,
            "realized_pnl_usdt": str(pnl) if pnl is not None and shares else None,
        }
