#!/usr/bin/env python3
"""Read-only credential and Prediction wallet preflight. Never places orders."""

import json

from btc_live_execution import LiveSafetyError, PilotRisk, build_client, select_wallet, validate_payment_options


def redact(value):
    if isinstance(value, dict):
        return {k: ("***" if any(x in k.lower() for x in ("key", "secret", "signature")) else redact(v)) for k, v in value.items()}
    if isinstance(value, list):
        return [redact(v) for v in value]
    return value


def main():
    client, env = build_client()
    print("[READ ONLY] Checking Binance Prediction wallet access. No orders can be placed.")
    payload = client.wallets()
    entries = payload.get("wallets") or payload.get("data", {}).get("wallets", [])
    wallet = select_wallet(entries, env)
    address = wallet["walletAddress"]
    account_type = env.get("BINANCE_ACCOUNT_TYPE", "SPOT").strip().upper()
    print("Prediction wallet discovery: OK (configured wallet matched)")
    print("[READ ONLY] Payment options:")
    payment_options = client.payment_options(address)
    validate_payment_options(
        payment_options, account_type, PilotRisk().maximum_order_amount_usdt
    )
    print(json.dumps(redact(payment_options), ensure_ascii=False, indent=2))
    print("[READ ONLY] Quota status:")
    print(json.dumps(redact(client.quota(address)), ensure_ascii=False, indent=2))


if __name__ == "__main__":
    try:
        main()
    except LiveSafetyError as exc:
        print(f"[BLOCKED] {exc}")
        raise SystemExit(2)
