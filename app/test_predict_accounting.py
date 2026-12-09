from __future__ import annotations

import copy
import tempfile
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import btc_live_execution as live
import predict_execution as execution
import predict_live_runner as runner
from predict_accounting import ACCOUNTING_VERSION, buy_match_accounting, matching_taker_events


def match(*, amount="10", price="0.6", fee="0.1", unit="SHARES", result="WON"):
    def wei(value):
        return str(int(Decimal(value) * 10**18))
    return {
        "amountFilled": wei(amount), "priceExecuted": wei(price),
        "market": {"id": 123}, "executedAt": "2026-10-12T00:00:00+00:00",
        "taker": {"signer": "account", "hash": "0xhash", "quoteType": "Bid",
                  "outcome": {"name": "Up", "status": result},
                  "fee": {"amount": wei(fee), "type": unit}},
    }


class BuyFeeAccountingTests(unittest.TestCase):
    def test_winner_uses_net_shares_not_gross(self):
        a = buy_match_accounting([match()])
        self.assertEqual(a["accounting_version"], ACCOUNTING_VERSION)
        self.assertEqual(Decimal(a["matched_shares"]), Decimal("10"))
        self.assertEqual(Decimal(a["matched_net_shares"]), Decimal("9.9"))
        self.assertEqual(Decimal(a["matched_cost_usdt"]), Decimal("6"))
        self.assertEqual(Decimal(a["realized_pnl_usdt"]), Decimal("3.9"))
        self.assertEqual(Decimal(a["official_fee_usdt"]), Decimal("0"))
        self.assertEqual(Decimal(a["official_share_fee_value_usdt"]), Decimal("0.06"))

    def test_loser_does_not_subtract_share_fee_again(self):
        a = buy_match_accounting([match(result="LOST")])
        self.assertEqual(Decimal(a["realized_pnl_usdt"]), Decimal("-6"))

    def test_partial_matches_use_each_fill_price_and_fee(self):
        a = buy_match_accounting([
            match(amount="2", price="0.5", fee="0.02"),
            match(amount="3", price="0.6", fee="0.03"),
        ])
        self.assertEqual(Decimal(a["matched_cost_usdt"]), Decimal("2.8"))
        self.assertEqual(Decimal(a["matched_net_shares"]), Decimal("4.95"))
        self.assertEqual(Decimal(a["realized_pnl_usdt"]), Decimal("2.15"))
        self.assertEqual(Decimal(a["official_share_fee_value_usdt"]), Decimal("0.028"))

    def test_collateral_fee_is_cash_not_shares(self):
        a = buy_match_accounting([match(unit="COLLATERAL")])
        self.assertEqual(Decimal(a["matched_net_shares"]), Decimal("10"))
        self.assertEqual(Decimal(a["matched_cost_usdt"]), Decimal("6.1"))
        self.assertEqual(Decimal(a["realized_pnl_usdt"]), Decimal("3.9"))

    def test_losing_collateral_fee_is_in_cash_cost(self):
        a = buy_match_accounting([match(unit="COLLATERAL", result="LOST")])
        self.assertEqual(Decimal(a["realized_pnl_usdt"]), Decimal("-6.1"))

    def test_no_fill_has_no_realized_pnl(self):
        a = buy_match_accounting([])
        self.assertIsNone(a["realized_pnl_usdt"])
        self.assertEqual(Decimal(a["matched_cost_usdt"]), Decimal(0))

    def test_unresolved_match_has_no_realized_pnl(self):
        self.assertIsNone(buy_match_accounting([match(result="PENDING")])["realized_pnl_usdt"])

    def test_conflicting_final_results_fail_closed(self):
        with self.assertRaises(live.LiveSafetyError):
            buy_match_accounting([match(result="WON"), match(result="LOST")])

    def test_unknown_positive_fee_units_fail_closed(self):
        with self.assertRaises(live.LiveSafetyError):
            buy_match_accounting([match(unit="UNKNOWN")])

    def test_missing_or_nonfinite_fee_is_not_silently_zero(self):
        for amount in [None, "NaN", "Infinity", "-1"]:
            row = match()
            row["taker"]["fee"]["amount"] = amount
            with self.subTest(amount=amount), self.assertRaises(live.LiveSafetyError):
                buy_match_accounting([row])

    def test_share_fee_cannot_exceed_shares(self):
        with self.assertRaises(live.LiveSafetyError):
            buy_match_accounting([match(amount="1", fee="2")])

    def test_exact_order_hash_prevents_cross_order_attribution(self):
        row = match()
        other = copy.deepcopy(row)
        other["taker"]["hash"] = "0xother"
        timestamp = datetime(2026, 10, 12, tzinfo=timezone.utc).timestamp()
        matched = matching_taker_events(
            [row, other], account="account", direction="UP",
            submitted_at=timestamp, market_id=123, order_hash="0xhash",
        )
        self.assertEqual(matched, [row])

    def test_wrong_account_market_direction_or_sell_are_excluded(self):
        timestamp = datetime(2026, 10, 12, tzinfo=timezone.utc).timestamp()
        for field, value in [("signer", "other"), ("quoteType", "Ask")]:
            row = match()
            row["taker"][field] = value
            self.assertEqual(matching_taker_events(
                [row], account="account", direction="UP", submitted_at=timestamp,
                market_id=123, order_hash="0xhash",
            ), [])
        for market_id, direction in [(124, "UP"), (123, "DOWN")]:
            self.assertEqual(matching_taker_events(
                [match()], account="account", direction=direction, submitted_at=timestamp,
                market_id=market_id, order_hash="0xhash",
            ), [])


class NewChopTrialPolicyTests(unittest.TestCase):
    def test_v62_two_three_u_trials_and_s5_shadow_only(self):
        policies = live.LIVE_STRATEGY_POLICIES
        self.assertEqual(len(policies), 5)
        self.assertEqual([p.stake_usdt for p in policies],
                         [Decimal(n) for n in ("2", "3", "2", "3", "2")])
        self.assertNotIn(("ob", "DOWN", 120), live.LIVE_STRATEGIES)
        self.assertEqual(live.MAX_MARKET_EXPOSURE_USDT, Decimal("48"))
        self.assertEqual(live.LIVE_SAME_MARKET_POLICY_PAIRS, frozenset())

    def test_new_trials_accept_only_chop_and_055_069(self):
        risk = live.PilotRisk()
        for rule, phase in [("market_ob_taker", 30), ("ob", 120)]:
            for price in ["0.55", "0.60", "0.69"]:
                p = risk.validate_signal_context(
                    rule=rule, direction="UP", phase=phase, signal_price=price,
                    regime="CHOP", taker=0, btc_move_pct=-1,
                    regime_chg_5m=-1, orderbook_strength=-100,
                )
                self.assertEqual(p.stake_usdt, Decimal("3") if rule == "market_ob_taker" else Decimal("2"))
                self.assertIsNone(p.orderbook_min)
                self.assertIsNone(p.regime_chg_5m_min_exclusive)
            for regime in ["UNCERTAIN", "UP_TREND", "DOWN_TREND", "", None]:
                with self.assertRaises(live.LiveSafetyError):
                    risk.approve_signal(rule=rule, direction="UP", phase=phase,
                                        signal_price="0.60", regime=regime, taker=0)

    def test_low_ob90_and_mid_trial_are_never_merged(self):
        risk = live.PilotRisk()
        low = risk.policy_for_signal(rule="ob", direction="UP", phase=120, signal_price="0.54")
        mid = risk.policy_for_signal(rule="ob", direction="UP", phase=120, signal_price="0.55")
        self.assertEqual(low.stake_usdt, Decimal("2"))
        self.assertEqual(low.orderbook_min, Decimal("90"))
        self.assertEqual(mid.stake_usdt, Decimal("2"))
        self.assertIsNone(mid.orderbook_min)
        for price in ["0.545", "0.70", "0.80", None, "NaN"]:
            with self.assertRaises(live.LiveSafetyError):
                risk.policy_for_signal(rule="ob", direction="UP", phase=120, signal_price=price)

    def test_quote_price_bounds_are_separate_from_signal_bounds(self):
        risk = live.PilotRisk()
        for rule, phase in [("market_ob_taker", 30), ("ob", 120)]:
            p = risk.policy_for_signal(rule=rule, direction="UP", phase=phase, signal_price="0.60")
            for price in ["0.55", "0.69"]:
                risk.validate_execution_quote(policy=p, quote_price=Decimal(price))
            for price in ["0.54", "0.70"]:
                with self.assertRaises(live.LiveSafetyError):
                    risk.validate_execution_quote(policy=p, quote_price=Decimal(price))

    def test_trials_cannot_add_a_second_order_on_same_market(self):
        risk = live.PilotRisk()
        for first_rule, first_direction, first_phase, first_price in [
            ("market_ob_taker", "UP", 30, "0.60"),
            ("strict_down", "DOWN", 120, "0.60"),
            ("ob", "UP", 120, "0.50"),
        ]:
            with self.subTest(first_rule=first_rule), tempfile.TemporaryDirectory() as folder:
                root = Path(folder)
                with patch.object(execution, "STATE_FILE", root/"state.json"), \
                     patch.object(execution, "STATE_LOCK_FILE", root/"state.lock"), \
                     patch.object(execution, "JOURNAL_FILE", root/"events.jsonl"):
                    gate = execution.PredictLiveGate()
                    market = execution.PredictMarket("cat", "slug", 123, "q", "Up", "token", 200, 2, False, False)
                    first = risk.approve_signal(rule=first_rule, direction=first_direction,
                                                phase=first_phase, signal_price=first_price,
                                                regime="CHOP", taker=0)
                    gate.reserve(intent_id="first", market=market, policy=first,
                                 signal={"rule":first_rule,"dir":first_direction,"phase":first_phase})
                    gate.update_intent("first", "FILLED", matched_shares="3")
                    second = risk.approve_signal(rule="ob", direction="UP", phase=120,
                                                 signal_price="0.60", regime="CHOP", taker=0)
                    with self.assertRaisesRegex(live.LiveSafetyError, "non-compatible"):
                        gate.reserve(intent_id="second", market=market, policy=second,
                                     signal={"rule":"ob","dir":"UP","phase":120})

    def test_runner_accepts_new_shape_but_does_not_reenable_strict_up(self):
        timestamp = datetime.now(timezone.utc).isoformat()
        now = datetime.now(timezone.utc).timestamp()
        for rule, phase in [("market_ob_taker",30),("ob",120)]:
            self.assertTrue(runner.is_live_candidate_shape({
                "status":"OPEN","rule":rule,"dir":"UP","phase":phase,
                "elapsed_sec":phase,"ts":timestamp,
            }, now))
        self.assertFalse(runner.is_live_candidate_shape({
            "status":"OPEN","rule":"strict_up","dir":"UP","phase":30,
            "elapsed_sec":30,"ts":timestamp,
        }, now))


class ReconcileIntegrationTests(unittest.TestCase):
    def run_once(self, rows, previous_shares="0"):
        gate = SimpleNamespace(
            load_state=Mock(return_value={"intents":{"test":{
                "status":"FILLED","order_hash":"0xhash","predict_market_id":123,
                "direction":"UP", "submitted_at":datetime(2026,10,12,tzinfo=timezone.utc).timestamp(),
                "matched_shares":previous_shares,
            }}}), update_intent=Mock(),
        )
        client = SimpleNamespace(account="account", matches=Mock(return_value=rows),
                                 order_by_hash=Mock(return_value={"status":"FILLED","amount":"10","amountFilled":"10"}))
        worker = runner.ReconcileWorker(gate)
        worker.stop = Mock()
        worker.stop.wait.side_effect = [False,True]
        with patch.object(runner,"PredictClient",return_value=client), \
             patch.object(runner,"append_event") as events:
            worker._run()
        return gate, events

    def test_real_reconcile_path_persists_net_share_pnl(self):
        gate, events = self.run_once([match()])
        self.assertEqual(gate.update_intent.call_args.args, ("test","SETTLED"))
        self.assertEqual(Decimal(gate.update_intent.call_args.kwargs['realized_pnl_usdt']), Decimal("3.9"))
        self.assertEqual(gate.update_intent.call_args.kwargs['accounting_version'], ACCOUNTING_VERSION)
        events.assert_not_called()

    def test_missing_matches_do_not_erase_verified_fills(self):
        gate, events = self.run_once([], previous_shares="10")
        gate.update_intent.assert_not_called()
        self.assertEqual(events.call_args.args[0]['event'], "RECONCILE_READ_ERROR")

    def test_incomplete_matches_do_not_reduce_verified_fills(self):
        gate, events = self.run_once([match(amount="5")], previous_shares="10")
        gate.update_intent.assert_not_called()
        self.assertEqual(events.call_args.args[0]['event'], "RECONCILE_READ_ERROR")

    def test_unknown_fee_unit_keeps_existing_projection(self):
        gate, events = self.run_once([match(unit="UNKNOWN")])
        gate.update_intent.assert_not_called()
        self.assertEqual(events.call_args.args[0]['event'], "RECONCILE_READ_ERROR")

    def test_report_excludes_unverified_legacy_pnl_and_names_active_stakes(self):
        verified = {'status':'SETTLED','order_hash':'hash','policy_id':'test',
                    **buy_match_accounting([match()])}
        legacy = {'status':'SETTLED','order_hash':'old','matched_shares':'10',
                  'matched_cost_usdt':'6','realized_pnl_usdt':'100'}
        gate = SimpleNamespace(risk=live.PilotRisk(),load_state=lambda:{'intents':{'a':verified,'b':legacy}})
        with tempfile.TemporaryDirectory() as folder:
            report = Path(folder)/'live.txt'
            with patch.object(runner,'REPORT_FILE',report), \
                 patch.object(runner,'SHADOW_REPORT_FILE',Path(folder)/'shadow.txt'), \
                 patch.object(runner,'read_shadow_rows',return_value=[]):
                runner.write_reports(gate,explicit_live=False,source_offset=0)
            content = report.read_text(encoding='utf-8-sig')
            self.assertIn('verified settlements 1/2',content)
            self.assertIn('realized PnL: +3.900000U',content)
            self.assertIn('live policy sizes=2.0U/3.0U',content)
            self.assertNotIn('official match fees:',content)


if __name__ == "__main__":
    unittest.main()
