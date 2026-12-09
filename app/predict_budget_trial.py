"""Persisted budget trial for Predict live orders; no network or file access."""
from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from typing import Any

from btc_live_execution import LiveSafetyError, LiveStrategyPolicy
from predict_accounting import ACCOUNTING_VERSION

TRIAL_ID = "up30_s3_3u_loss12_review20_20261017_v62"
LOSS_FLOOR = Decimal("-12")
REVIEW_SETTLED_TARGET = 20
FALLBACK_STAKE = Decimal("2.0")
TRIAL_POLICY_IDS = frozenset({
    "strict_down_down_120_055_069_chop_primary_3u",
    "market_ob_taker_up_30_055_069_chop_trial_3u",
})
FALLBACK_POLICY_IDS = frozenset(p[:-2] + "2u" for p in TRIAL_POLICY_IDS)


def is_trial_policy(policy: LiveStrategyPolicy) -> bool:
    return policy.policy_id in TRIAL_POLICY_IDS | FALLBACK_POLICY_IDS


def refresh_budget_trial(state: dict[str, Any]) -> dict[str, Any]:
    """Count only this trial's verified settlements, and never clear a latch."""
    trial = state.get("budget_trial")
    if trial is None:
        trial = {
            "trial_id": TRIAL_ID,
            "started_at_utc": datetime.now(timezone.utc).isoformat(),
            "rollback_latched": False,
            "review_due": False,
        }
        state["budget_trial"] = trial
    if not isinstance(trial, dict) or trial.get("trial_id") != TRIAL_ID:
        raise LiveSafetyError("Predict budget trial identity is invalid")
    settled = [row for row in state.get("intents", {}).values()
               if row.get("budget_trial_id") == TRIAL_ID
               and row.get("status") == "SETTLED"]
    net = Decimal("0")
    for row in settled:
        if row.get("accounting_version") != ACCOUNTING_VERSION:
            raise LiveSafetyError("Predict budget trial settlement is unverified")
        try:
            pnl = Decimal(str(row["realized_pnl_usdt"]))
        except (KeyError, InvalidOperation, ValueError, TypeError) as exc:
            raise LiveSafetyError("Predict budget trial PnL is invalid") from exc
        if not pnl.is_finite():
            raise LiveSafetyError("Predict budget trial PnL is invalid")
        net += pnl
    trial.update({
        "realized_pnl_usdt": str(net), "settled_count": len(settled),
        "loss_floor_usdt": str(LOSS_FLOOR),
        "review_settled_target": REVIEW_SETTLED_TARGET,
    })
    if net <= LOSS_FLOOR and not trial.get("rollback_latched"):
        trial.update({
            "rollback_latched": True,
            "rollback_at_utc": datetime.now(timezone.utc).isoformat(),
            "rollback_trigger_pnl_usdt": str(net),
        })
    if len(settled) >= REVIEW_SETTLED_TARGET and not trial.get("review_due"):
        trial.update({"review_due": True,
                      "review_due_at_utc": datetime.now(timezone.utc).isoformat()})
    trial["status"] = "ROLLED_BACK_2U" if trial.get("rollback_latched") else "ACTIVE_3U"
    return trial


def effective_trial_policy(policy: LiveStrategyPolicy,
                           trial: dict[str, Any]) -> LiveStrategyPolicy:
    if is_trial_policy(policy) and trial.get("rollback_latched"):
        return replace(policy, stake_usdt=FALLBACK_STAKE,
                       policy_id=policy.policy_id[:-2] + "2u")
    return policy


def require_trial_budget(policy: LiveStrategyPolicy, trial: dict[str, Any]) -> None:
    if is_trial_policy(policy) and trial.get("rollback_latched") and policy.stake_usdt > FALLBACK_STAKE:
        raise LiveSafetyError("Predict budget trial rolled back to 2U before submission")
