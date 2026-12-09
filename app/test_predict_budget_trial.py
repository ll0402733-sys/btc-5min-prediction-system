from __future__ import annotations

import json
import tempfile
import time
import unittest
from contextlib import ExitStack
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import btc_live_execution as live
import predict_budget_trial as budget
import predict_execution as execution
import predict_live_runner as runner
from predict_accounting import ACCOUNTING_VERSION


class PredictBudgetTrialTests(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        self.root = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        for name, filename in {
            "STATE_FILE": "state.json", "STATE_LOCK_FILE": "state.lock",
            "JOURNAL_FILE": "events.jsonl", "PRESUBMIT_GUARD_FILE": "guard.json",
            "ARM_FILE": "arm.txt", "KILL_FILE": "kill.txt",
        }.items():
            self.stack.enter_context(patch.object(execution, name, self.root / filename))
        execution.ARM_FILE.write_text(execution.ARM_PHRASE, encoding="utf-8")
        self.gate = execution.PredictLiveGate()
        self.gate.fail_closed_on_restart()
        self.s3 = live.PilotRisk().approve_signal(
            rule="strict_down", direction="DOWN", phase=120,
            signal_price="0.60", regime="CHOP", taker=0)
        self.up30 = live.PilotRisk().approve_signal(
            rule="market_ob_taker", direction="UP", phase=30,
            signal_price="0.60", regime="CHOP", taker=0)
        self.market = execution.PredictMarket("c", "slug", 123, "q", "Down", "token", 200, 2, False, False)
        self.signal = {"rule": "strict_down", "dir": "DOWN", "phase": 120,
                       "mp": "0.60", "regime": "CHOP", "tk": 0,
                       "ts": datetime.now(timezone.utc).isoformat()}

    def settle(self, name, pnl, *, trial_id=budget.TRIAL_ID, accounting=ACCOUNTING_VERSION):
        return self.gate.update_intent(
            name, "SETTLED", budget_trial_id=trial_id,
            accounting_version=accounting, realized_pnl_usdt=str(pnl),
            matched_shares="5", order_hash="0x" + name)

    def lose_12(self):
        for i in range(4):
            self.settle("loss" + str(i), "-3")

    def prepared(self):
        return SimpleNamespace(
            market=self.market, average_price=Decimal("0.60"),
            worst_book_price=Decimal("0.60"), signed_max_price=Decimal("0.61"),
            planned_spend_usdt=Decimal("2.99"), slippage_bps=100,
            body={"data": {"order": {"hash": "0xtest"}}})

    def client(self):
        client = SimpleNamespace(resolve_market=Mock(return_value=self.market),
                                 prepare_market_buy=Mock(return_value=self.prepared()),
                                 submit_prepared_order=Mock(return_value={
                                     "order_id": "test", "order_hash": "0xtest",
                                     "code": "SUCCESS", "removal_locked_until": None}))
        return client

    def test_old_profit_and_other_trial_do_not_offset_new_losses(self):
        self.settle("historical", "100", trial_id=None)
        self.settle("other_trial", "100", trial_id="older")
        self.lose_12()
        trial = self.gate.load_state()["budget_trial"]
        self.assertEqual(trial["settled_count"], 4)
        self.assertEqual(Decimal(trial["realized_pnl_usdt"]), Decimal("-12"))
        self.assertTrue(trial["rollback_latched"])

    def test_combined_net_exact_boundary_and_persistent_rollback(self):
        self.settle("s3", "-8.01")
        self.settle("up30", "-3.98")
        self.assertEqual(self.gate.effective_policy(self.s3).stake_usdt, Decimal("3"))
        self.settle("next", "-0.01")
        self.assertEqual(self.gate.effective_policy(self.s3).stake_usdt, Decimal("2"))
        self.assertEqual(self.gate.effective_policy(self.up30).stake_usdt, Decimal("2"))
        self.settle("late_winner", "20")
        restarted = execution.PredictLiveGate()
        restarted.fail_closed_on_restart()
        self.assertEqual(restarted.effective_policy(self.up30).stake_usdt, Decimal("2"))
        self.assertTrue(restarted.load_state()["budget_trial"]["rollback_latched"])
        events = [json.loads(line) for line in execution.JOURNAL_FILE.read_text().splitlines()]
        self.assertEqual(sum(e["event"] == "BUDGET_TRIAL_ROLLED_BACK" for e in events), 1)

    def test_non_trial_policies_stay_two_u_and_untagged(self):
        policy = live.PilotRisk().approve_signal(rule="ob", direction="UP", phase=120,
                                                signal_price="0.60", regime="CHOP", taker=0)
        self.lose_12()
        self.assertEqual(self.gate.effective_policy(policy), policy)
        self.gate.reserve(intent_id="other", market=self.market, policy=policy, signal={})
        self.assertNotIn("budget_trial_id", self.gate.load_state()["intents"]["other"])

    def test_twenty_verified_settlements_mark_review_once(self):
        self.gate.update_intent("unsettled", "FILLED", budget_trial_id=budget.TRIAL_ID)
        self.gate.update_intent("zero_fill", "CANCELLED", budget_trial_id=budget.TRIAL_ID)
        for i in range(19):
            self.settle(str(i), "0.10")
        self.assertFalse(self.gate.load_state()["budget_trial"]["review_due"])
        self.settle("20th", "0.10")
        trial = self.gate.load_state()["budget_trial"]
        self.assertEqual(trial["settled_count"], 20)
        self.assertTrue(trial["review_due"])
        self.gate.effective_policy(self.s3)
        events = [json.loads(line) for line in execution.JOURNAL_FILE.read_text().splitlines()]
        self.assertEqual(sum(e["event"] == "BUDGET_TRIAL_REVIEW_DUE" for e in events), 1)

    def test_unverified_settlement_cannot_fund_trial(self):
        with self.assertRaisesRegex(live.LiveSafetyError, "unverified"):
            self.settle("bad", "100", accounting="legacy")
        self.assertNotIn("bad", self.gate.load_state()["intents"])

    def test_reservation_race_rejects_stale_three_u_policy(self):
        selected = self.gate.effective_policy(self.s3)
        self.lose_12()
        with self.assertRaisesRegex(live.LiveSafetyError, "rolled back"):
            self.gate.reserve(intent_id="stale", market=self.market, policy=selected, signal={})
        self.assertNotIn("stale", self.gate.load_state()["intents"])

    def test_rollback_during_quote_prevents_order_post(self):
        client = self.client()
        def quote(**kwargs):
            self.assertEqual(kwargs["stake_usdt"], Decimal("3"))
            self.lose_12()
            return self.prepared()
        client.prepare_market_buy.side_effect = quote
        with patch.object(runner, "sanitized_quote", return_value={}), \
             self.assertRaisesRegex(live.LiveSafetyError, "rolled back"):
            runner.process_live_record(client, self.gate, self.signal, explicit_live=True)
        client.submit_prepared_order.assert_not_called()
        self.assertFalse(execution.PRESUBMIT_GUARD_FILE.exists())
        intent = self.gate.load_state()["intents"][f"123:{self.s3.policy_id}"]
        self.assertEqual(intent["status"], "REJECTED")

    def test_fallback_reaches_quote_and_reservation_at_two_u(self):
        self.lose_12()
        client = self.client()
        with patch.object(runner, "sanitized_quote", return_value={}), \
             patch.object(runner, "append_event"):
            runner.process_live_record(client, self.gate, self.signal, explicit_live=True)
        self.assertEqual(client.prepare_market_buy.call_args.kwargs["stake_usdt"], Decimal("2"))
        client.submit_prepared_order.assert_called_once()
        policy = self.gate.effective_policy(self.s3)
        intent = self.gate.load_state()["intents"][f"123:{policy.policy_id}"]
        self.assertEqual(Decimal(intent["reserved_usdt"]), Decimal("2"))
        self.assertEqual(intent["budget_trial_id"], budget.TRIAL_ID)
        self.assertEqual(intent["status"], "SUBMITTED")
        self.assertFalse(execution.PRESUBMIT_GUARD_FILE.exists())

    def test_restart_keeps_original_intents_and_trial_start(self):
        self.settle("sample", "1")
        before = self.gate.load_state()
        self.gate.fail_closed_on_restart()
        after = self.gate.load_state()
        self.assertEqual(before["intents"], after["intents"])
        self.assertEqual(before["budget_trial"], after["budget_trial"])


if __name__ == "__main__":
    unittest.main()
