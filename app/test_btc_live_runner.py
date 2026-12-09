import copy
import json
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import btc_live_runner as runner
import btc_live_execution as live
from btc_live_execution import PilotRisk


class FakeGate:
    def __init__(self, intents):
        self.risk = PilotRisk()
        self.state = {
            "utc_date": "2026-08-07",
            "daily_orders": 0,
            "daily_realized_pnl": "0",
            "consecutive_losses": 0,
            "intents": copy.deepcopy(intents),
        }
        self.armed_checks = 0

    def load_state(self):
        return self.state

    def update_intent(self, intent_id, status, **fields):
        intent = self.state["intents"][intent_id]
        intent.update(fields)
        intent["status"] = status

    def record_settlement(self, intent_id, pnl, won, **fields):
        intent = self.state["intents"][intent_id]
        if not intent.get("settlement_counted"):
            intent["settlement_counted"] = True
            self.state["daily_realized_pnl"] = str(
                runner.as_decimal(self.state["daily_realized_pnl"]) + pnl
            )
        intent.update(fields)
        intent.update(status="SETTLED", realized_pnl=str(pnl), won=won)

    def require_armed(self, live):
        self.armed_checks += 1
        if not live:
            raise AssertionError("test redemption was not explicitly live")


class FakeClient:
    def __init__(self, *, pending=None, settled=None, history=None,
                 redeem_status="PENDING", pnl_by_token=None):
        self.pending = pending or []
        self.settled = settled or []
        self.history = history or []
        self.redeem_result = redeem_status
        self.redeem_calls = []
        self.pnl_by_token = pnl_by_token or {}

    def positions(self, wallet_address, tab="ONGOING"):
        self.last_position_tab = tab
        return {"positions": copy.deepcopy(self.pending)}

    def settled_positions(self, wallet_address):
        return {"positions": copy.deepcopy(self.settled)}

    def order_history(self, wallet_address):
        return {"orders": copy.deepcopy(self.history)}

    def batch_redeem(self, **kwargs):
        self.redeem_calls.append(kwargs)
        return {
            "batchId": "batch-1",
            "results": [{"status": "PENDING", "txHash": "0xabc"}],
        }

    def redeem_status(self, wallet_address, tx_hash):
        return {"status": self.redeem_result}

    def pnl(self, wallet_address, token_id=None):
        return {"pnl": copy.deepcopy(self.pnl_by_token.get(token_id))}


class RestartCleanupTests(unittest.TestCase):
    def test_safe_stale_temp_with_unsubmitted_intent_is_cleaned(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            with patch.object(live, "STATE_FILE", root / "state.json"), \
                    patch.object(live, "STATE_LOCK_FILE", root / "state.lock"), \
                    patch.object(live, "JOURNAL_FILE", root / "journal.jsonl"), \
                    patch.object(live, "PRESUBMIT_GUARD_FILE", root / "guard.json"):
                gate = live.LiveGate()
                committed = gate.load_state()
                gate.save_state(committed)
                candidate = copy.deepcopy(committed)
                candidate["intents"]["new"] = {
                    "status": "INTENT", "created_at": time.time(),
                }
                temp = live.STATE_FILE.with_suffix(live.STATE_FILE.suffix + ".tmp")
                temp.write_text(json.dumps(candidate), encoding="utf-8")
                self.assertTrue(gate.cleanup_safe_stale_state_temp())
                self.assertFalse(temp.exists())
                self.assertNotIn("new", gate.load_state()["intents"])

    def test_stale_temp_with_order_id_fails_closed(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            with patch.object(live, "STATE_FILE", root / "state.json"), \
                    patch.object(live, "STATE_LOCK_FILE", root / "state.lock"), \
                    patch.object(live, "JOURNAL_FILE", root / "journal.jsonl"), \
                    patch.object(live, "PRESUBMIT_GUARD_FILE", root / "guard.json"):
                gate = live.LiveGate()
                committed = gate.load_state()
                gate.save_state(committed)
                candidate = copy.deepcopy(committed)
                candidate["intents"]["unsafe"] = {
                    "status": "SUBMITTED", "order_id": "order-1",
                }
                temp = live.STATE_FILE.with_suffix(live.STATE_FILE.suffix + ".tmp")
                temp.write_text(json.dumps(candidate), encoding="utf-8")
                with self.assertRaises(live.LiveSafetyError):
                    gate.cleanup_safe_stale_state_temp()
                self.assertTrue(temp.exists())

    def test_presubmit_intents_are_released_after_restart(self):
        gate = FakeGate({
            "intent": {"status": "INTENT"},
            "quoting": {"status": "QUOTING"},
            "quoted": {"status": "QUOTED"},
            "submitting": {"status": "SUBMITTING"},
            "filled": {"status": "FILLED"},
        })

        released = runner.release_presubmit_intents_on_restart(gate)

        self.assertEqual(set(released), {"intent", "quoting", "quoted"})
        for intent_id in released:
            self.assertEqual(gate.state["intents"][intent_id]["status"], "REJECTED")
            self.assertIn("no order request", gate.state["intents"][intent_id]["reason"])
        self.assertEqual(gate.state["intents"]["submitting"]["status"], "SUBMITTING")
        self.assertEqual(gate.state["intents"]["filled"]["status"], "FILLED")

    def test_unresolved_compact_presubmit_guard_stops_restart(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            with patch.object(live, "STATE_FILE", root / "state.json"), \
                    patch.object(live, "STATE_LOCK_FILE", root / "state.lock"), \
                    patch.object(live, "JOURNAL_FILE", root / "journal.jsonl"), \
                    patch.object(live, "PRESUBMIT_GUARD_FILE", root / "guard.json"), \
                    patch.object(live, "KILL_FILE", root / "kill"):
                gate = live.LiveGate()
                gate.update_intent("guarded", "QUOTING", market_id="market")
                gate.record_presubmit_guard(
                    "guarded", market_id="market", quote_id="quote-1",
                )
                uncertain = runner.stop_on_uncertain_restart(gate)
                self.assertIn("guarded", uncertain)
                self.assertEqual(
                    gate.load_state()["intents"]["guarded"]["status"],
                    "SUBMISSION_UNKNOWN",
                )
                self.assertTrue((root / "kill").exists())


class FastSourceWakeupTests(unittest.TestCase):
    def test_local_file_change_wakes_runner_without_network(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            source = Path(temp_dir) / "source.jsonl"
            source.write_text("", encoding="utf-8")
            wakeup = runner.SourceLogWakeup(source, scan_seconds=0.01)
            try:
                time.sleep(0.03)
                with source.open("a", encoding="utf-8") as handle:
                    handle.write("{}\n")
                self.assertTrue(wakeup.wait(timeout=0.5))
            finally:
                wakeup.close()

    def test_reconcile_guard_covers_all_live_signal_phases(self):
        self.assertTrue(runner.reconcile_is_outside_execution_window(10.0))
        self.assertFalse(runner.reconcile_is_outside_execution_window(170.0))
        self.assertAlmostEqual(runner.seconds_until_5m_close(270.0), 30.0)


class MarketDirectoryTests(unittest.TestCase):
    @staticmethod
    def payload():
        return {
            "marketTopics": [{
                "title": "BTC Up or Down 5m",
                "markets": [{
                    "marketId": 123,
                    "title": "BTC current",
                    "tradingStatus": "OPEN",
                    "outcomes": [
                        {"name": "Up", "tokenId": "up-token", "price": "0.40"},
                        {"name": "Down", "tokenId": "down-token", "price": "0.60"},
                    ],
                }],
            }],
        }

    def test_prefetched_identity_avoids_critical_path_market_request(self):
        client = Mock()
        directory = runner.LiveMarketDirectory()
        directory.payload = self.payload()
        market, outcome = runner.current_market_for_signal(
            client,
            {"title": "BTC current", "market_id": 123, "dir": "UP", "mp": 0.57},
            directory,
        )
        self.assertEqual(market["marketId"], 123)
        self.assertEqual(outcome["tokenId"], "up-token")
        self.assertEqual(outcome["price"], 0.57)
        self.assertTrue(directory.last_lookup_cache_hit)
        client.prediction_markets.assert_not_called()

    def test_cache_miss_refreshes_and_validates_market_identity(self):
        client = Mock()
        client.prediction_markets.return_value = self.payload()
        directory = runner.LiveMarketDirectory()
        market, outcome = runner.current_market_for_signal(
            client,
            {"title": "BTC current", "market_id": 123, "dir": "DOWN", "mp": 0.58},
            directory,
        )
        self.assertEqual(market["marketId"], 123)
        self.assertEqual(outcome["tokenId"], "down-token")
        self.assertFalse(directory.last_lookup_cache_hit)
        client.prediction_markets.assert_called_once_with()


def filled_intent(rule, created_at, *, market_id="market-1", token_id="token-1"):
    execution_ceiling = "0.74" if rule == "market_ob_taker" else "0.69"
    return {
        "status": "FILLED",
        "created_at": created_at,
        "market_id": market_id,
        "token_id": token_id,
        "outcome_index": 1,
        "outcome_name": "Down",
        "filled_usdt": "2",
        "approved_execution_max": execution_ceiling,
    }


def filled_order(order_id, *, market_id="market-1"):
    return {
        "orderId": order_id,
        "marketId": market_id,
        "outcomeIndex": 1,
        "side": "BUY",
        "status": "FILLED",
        "filledUsdtAmount": "2",
        "filledShareQty": "3",
    }


class ReconcileTests(unittest.TestCase):
    def run_reconcile(self, client, gate, *, allow_redeem=True):
        with tempfile.TemporaryDirectory() as temp_dir:
            with patch.object(runner, "REPORT_FILE", Path(temp_dir) / "report.txt"):
                runner.reconcile(
                    client,
                    gate,
                    {"walletAddress": "wallet", "walletId": "wallet-id"},
                    allow_redeem=allow_redeem,
                    live=True,
                )

    def test_pending_claim_winner_is_settled_and_redeemed_once_per_token(self):
        intents = {
            "market-1:strict_down:60": filled_intent("strict_down", 1),
            "market-1:market_ob_taker:60": filled_intent("market_ob_taker", 2),
        }
        pending = [{
            "positionId": 10,
            "marketId": "market-1",
            "tokenId": "token-1",
            "positionStatus": "PENDING_CLAIM",
            "isWinner": True,
            "canClaim": True,
            "finalOutcome": "Down",
            "unrealizedPnl": "2",
            "totalCost": "4",
            "value": "6",
        }]
        client = FakeClient(
            pending=pending,
            history=[filled_order("order-1"), filled_order("order-2")],
        )
        gate = FakeGate(intents)

        self.run_reconcile(client, gate)

        statuses = [item["status"] for item in gate.state["intents"].values()]
        self.assertEqual(statuses.count("REDEEM_SUBMITTED"), 1)
        self.assertEqual(statuses.count("SETTLED_WAIT_CLAIM"), 1)
        self.assertEqual(len(client.redeem_calls), 1)
        self.assertEqual(client.redeem_calls[0]["token_ids"], ["token-1"])
        self.assertEqual(
            sum(runner.as_decimal(item["realized_pnl"])
                for item in gate.state["intents"].values()),
            runner.as_decimal("2"),
        )

        self.run_reconcile(client, gate)
        self.assertEqual(len(client.redeem_calls), 1)

        client.redeem_result = "CONFIRMED"
        self.run_reconcile(client, gate)
        self.assertEqual(len(client.redeem_calls), 1)
        self.assertTrue(all(item["status"] == "REDEEMED"
                            for item in gate.state["intents"].values()))

    def test_pending_claim_without_can_claim_does_not_redeem(self):
        pending = [{
            "tokenId": "token-1",
            "positionStatus": "PENDING_CLAIM",
            "isWinner": True,
            "canClaim": False,
            "unrealizedPnl": "1",
        }]
        client = FakeClient(pending=pending, history=[filled_order("order-1")])
        gate = FakeGate({"market-1:strict_down:60": filled_intent("strict_down", 1)})

        self.run_reconcile(client, gate)

        self.assertEqual(client.redeem_calls, [])
        self.assertEqual(gate.state["intents"]["market-1:strict_down:60"]["status"], "FILLED")

    def test_claimable_split_payout_is_economic_loss_but_still_redeemed(self):
        pending = [{
            "positionId": 15,
            "marketId": "market-1",
            "tokenId": "token-1",
            "positionStatus": "PENDING_CLAIM",
            "isWinner": True,
            "canClaim": True,
            "finalOutcome": "Up",
            "unrealizedPnl": "-0.6",
            "totalCost": "2",
            "value": "1.4",
        }]
        client = FakeClient(pending=pending, history=[filled_order("order-1")])
        gate = FakeGate({"market-1:market_ob_taker:30": filled_intent(
            "market_ob_taker", 1
        )})

        self.run_reconcile(client, gate)

        intent = gate.state["intents"]["market-1:market_ob_taker:30"]
        self.assertEqual(intent["status"], "REDEEM_SUBMITTED")
        self.assertFalse(intent["won"])
        self.assertTrue(intent["official_is_winner"])
        self.assertEqual(intent["economic_result"], "LOSS")
        self.assertEqual(intent["realized_pnl"], "-0.6")
        self.assertEqual(len(client.redeem_calls), 1)

    def test_redeems_are_serialized_across_tokens(self):
        intents = {
            "market-1:strict_down:60": filled_intent(
                "strict_down", 1, market_id="market-1", token_id="token-1"
            ),
            "market-2:strict_down:60": filled_intent(
                "strict_down", 2, market_id="market-2", token_id="token-2"
            ),
        }
        pending = [
            {
                "positionId": 11,
                "marketId": "market-1",
                "tokenId": "token-1",
                "positionStatus": "PENDING_CLAIM",
                "isWinner": True,
                "canClaim": True,
                "finalOutcome": "Down",
                "unrealizedPnl": "1",
                "totalCost": "2",
                "value": "3",
            },
            {
                "positionId": 12,
                "marketId": "market-2",
                "tokenId": "token-2",
                "positionStatus": "PENDING_CLAIM",
                "isWinner": True,
                "canClaim": True,
                "finalOutcome": "Down",
                "unrealizedPnl": "1",
                "totalCost": "2",
                "value": "3",
            },
        ]
        client = FakeClient(
            pending=pending,
            history=[
                filled_order("order-1", market_id="market-1"),
                filled_order("order-2", market_id="market-2"),
            ],
        )
        gate = FakeGate(intents)

        self.run_reconcile(client, gate)
        self.assertEqual([call["token_ids"] for call in client.redeem_calls], [["token-1"]])

        self.run_reconcile(client, gate)
        self.assertEqual(len(client.redeem_calls), 1)

        client.redeem_result = "CONFIRMED"
        self.run_reconcile(client, gate)
        self.assertEqual(
            [call["token_ids"] for call in client.redeem_calls],
            [["token-1"], ["token-2"]],
        )

    def test_settled_loss_closes_without_redemption(self):
        settled = [{
            "positionId": 20,
            "marketId": "market-1",
            "tokenId": "token-1",
            "positionStatus": "SETTLED",
            "isWinner": False,
            "canClaim": False,
            "finalOutcome": "Up",
            "realizedPnl": "-2",
        }]
        client = FakeClient(settled=settled, history=[filled_order("order-1")])
        gate = FakeGate({"market-1:strict_down:60": filled_intent("strict_down", 1)})

        self.run_reconcile(client, gate, allow_redeem=False)

        intent = gate.state["intents"]["market-1:strict_down:60"]
        self.assertEqual(intent["status"], "CLOSED_LOSS")
        self.assertEqual(intent["realized_pnl"], "-2")
        self.assertEqual(client.redeem_calls, [])

    def test_settled_position_prefers_exact_official_pnl_and_fee(self):
        settled = [{
            "positionId": 20,
            "marketId": "market-1",
            "tokenId": "token-1",
            "positionStatus": "SETTLED",
            "isWinner": False,
            "canClaim": False,
            "finalOutcome": "Up",
            "realizedPnl": "-1.99",
        }]
        client = FakeClient(
            settled=settled,
            history=[filled_order("order-1")],
            pnl_by_token={
                "token-1": {
                    "tokenId": "token-1",
                    "marketId": "market-1",
                    "buyAmtUsd": "2",
                    "totalFeeUsd": "0.02",
                    "totalPnl": "-2",
                    "isResolved": True,
                    "isWinner": False,
                    "redeemCount": 0,
                    "currentShares": "3",
                }
            },
        )
        intent = filled_intent("strict_down", 1)
        intent["order_id"] = "order-1"
        gate = FakeGate({"market-1:strict_down:60": intent})

        self.run_reconcile(client, gate, allow_redeem=False)

        result = gate.state["intents"]["market-1:strict_down:60"]
        self.assertEqual(result["status"], "CLOSED_LOSS")
        self.assertEqual(result["realized_pnl"], "-2")
        self.assertEqual(result["settlement_source"], "official_pnl")
        self.assertEqual(result["official_fee_usdt"], "0.02")

    def test_filled_sell_order_is_used_as_official_settlement_fallback(self):
        buy = filled_order("order-1")
        sell = {
            "orderId": "settlement-1",
            "marketId": "market-1",
            "outcomeIndex": 1,
            "outcome": "Down",
            "side": "SELL",
            "status": "FILLED",
            "filledUsdtAmount": "2.97",
            "filledShareQty": "3",
            "price": "0.99",
            "realizedPnl": "0.97",
            "terminalTime": 2_000,
        }
        intent = filled_intent("market_ob_taker", 1)
        intent["order_id"] = "order-1"
        client = FakeClient(history=[buy, sell])
        gate = FakeGate({"market-1:market_ob_taker:30": intent})

        self.run_reconcile(client, gate, allow_redeem=False)

        result = gate.state["intents"]["market-1:market_ob_taker:30"]
        self.assertEqual(result["status"], "REDEEMED")
        self.assertEqual(result["realized_pnl"], "0.97")
        self.assertEqual(result["settlement_source"], "official_order_history")
        self.assertEqual(result["settlement_order_id"], "settlement-1")
        self.assertEqual(result["redeem_status"], "NOT_REQUIRED")
        self.assertEqual(client.redeem_calls, [])

    def test_partial_sell_does_not_close_local_intent(self):
        buy = filled_order("order-1")
        sell = {
            "orderId": "sell-1",
            "marketId": "market-1",
            "outcomeIndex": 1,
            "side": "SELL",
            "status": "FILLED",
            "filledShareQty": "1",
            "realizedPnl": "0.1",
        }
        intent = filled_intent("market_ob_taker", 1)
        intent["order_id"] = "order-1"
        client = FakeClient(history=[buy, sell])
        gate = FakeGate({"market-1:market_ob_taker:30": intent})

        self.run_reconcile(client, gate, allow_redeem=False)

        self.assertEqual(
            gate.state["intents"]["market-1:market_ob_taker:30"]["status"],
            "FILLED",
        )

    def test_position_pnl_allocation_ignores_sell_notional(self):
        intent = filled_intent("market_ob_taker", 1)
        history = [
            filled_order("order-1"),
            {
                "marketId": "market-1",
                "outcomeIndex": 1,
                "side": "SELL",
                "filledUsdtAmount": "3",
            },
        ]
        position = {"realizedPnl": "1", "positionStatus": "SETTLED"}

        self.assertEqual(runner.allocated_order_pnl(position, intent, history),
                         runner.as_decimal("1"))

    def test_resolved_pnl_closes_loss_when_position_history_omits_token(self):
        intent = filled_intent("market_ob_taker", 1)
        intent["order_id"] = "order-1"
        client = FakeClient(
            history=[filled_order("order-1")],
            pnl_by_token={
                "token-1": {
                    "tokenId": "token-1",
                    "marketId": "market-1",
                    "buyAmtUsd": "2",
                    "totalFeeUsd": "0.02",
                    "totalPnl": "-2",
                    "isResolved": True,
                    "isWinner": False,
                    "redeemCount": 0,
                    "currentShares": "3",
                }
            },
        )
        gate = FakeGate({"market-1:market_ob_taker:30": intent})

        self.run_reconcile(client, gate, allow_redeem=False)

        result = gate.state["intents"]["market-1:market_ob_taker:30"]
        self.assertEqual(result["status"], "CLOSED_LOSS")
        self.assertEqual(result["realized_pnl"], "-2")
        self.assertEqual(result["settlement_source"], "official_pnl")
        self.assertEqual(result["official_fee_usdt"], "0.02")

    def test_resolved_pnl_uses_realized_value_after_single_buy_was_claimed(self):
        intent = filled_intent("market_ob_taker", 1)
        intent["order_id"] = "order-1"
        client = FakeClient(
            pnl_by_token={
                "token-1": {
                    "tokenId": "token-1",
                    "marketId": "market-1",
                    "buyAmtUsd": "1.99",
                    "buyCount": 1,
                    "totalFeeUsd": "0.02",
                    "realizedPnl": "0.80",
                    "isResolved": True,
                    "isWinner": True,
                    "redeemCount": 1,
                    "currentShares": "0",
                }
            }
        )

        result = runner.resolved_pnl_settlement(client, "wallet", intent)

        self.assertIsNotNone(result)
        self.assertEqual(result["pnl"], runner.as_decimal("0.80"))
        self.assertEqual(result["fee"], runner.as_decimal("0.02"))

    def test_known_settled_position_skips_fallback_wait(self):
        intent = filled_intent("strict_down", 1)
        intent["created_at"] = runner.time.time()
        client = FakeClient(
            pnl_by_token={
                "token-1": {
                    "tokenId": "token-1",
                    "marketId": "market-1",
                    "buyAmtUsd": "2",
                    "buyCount": 1,
                    "totalFeeUsd": "0.02",
                    "totalPnl": "-2",
                    "isResolved": True,
                    "isWinner": False,
                }
            }
        )

        self.assertIsNone(runner.resolved_pnl_settlement(client, "wallet", intent))
        result = runner.resolved_pnl_settlement(
            client, "wallet", intent, wait_for_final=False
        )
        self.assertEqual(result["pnl"], runner.as_decimal("-2"))
        self.assertEqual(result["fee"], runner.as_decimal("0.02"))

    def test_unresolved_pnl_does_not_close_local_intent(self):
        intent = filled_intent("market_ob_taker", 1)
        intent["order_id"] = "order-1"
        client = FakeClient(
            history=[filled_order("order-1")],
            pnl_by_token={
                "token-1": {
                    "tokenId": "token-1",
                    "marketId": "market-1",
                    "buyAmtUsd": "2",
                    "totalPnl": "0",
                    "isResolved": False,
                }
            },
        )
        gate = FakeGate({"market-1:market_ob_taker:30": intent})

        self.run_reconcile(client, gate, allow_redeem=False)

        self.assertEqual(
            gate.state["intents"]["market-1:market_ob_taker:30"]["status"],
            "FILLED",
        )


class LiveCandidateTests(unittest.TestCase):
    def candidate(self, *, rule="market_ob_taker", direction="UP", phase=30,
                  regime="UP_TREND", taker=0, price=None, btc_move_pct=-0.01,
                  regime_chg_5m=0.01, orderbook_strength=90):
        if price is None:
            price = {
                ("market_ob_taker", "UP", 30): 0.75,
                ("ob", "DOWN", 60): 0.50,
                ("ob", "DOWN", 120): 0.50,
                ("market_ob_taker", "UP", 60): 0.60,
                ("strict_down", "DOWN", 60): 0.60,
                ("strict_down", "DOWN", 120): 0.60,
                ("strict_up", "UP", 30): 0.60,
                ("strict_up", "UP", 60): 0.60,
            }.get((rule, direction, phase), 0.50)
        return {
            "status": "OPEN",
            "rule": rule,
            "dir": direction,
            "phase": phase,
            "elapsed_sec": phase + 2,
            "ts": "test-time",
            "regime": regime,
            "tk": taker,
            "mp": price,
            "btc_move_pct": btc_move_pct,
            "regime_chg_5m": regime_chg_5m,
            "ob": orderbook_strength,
        }

    def test_selected_up_candidates_and_removed_rules_are_distinguished(self):
        now = 1_000.0
        with patch.object(runner, "utc_timestamp", return_value=now - 1):
            self.assertFalse(runner.is_live_candidate(
                self.candidate(rule="ob", direction="UP", phase=60,
                               regime="UNCERTAIN", price=0.50), now
            ))
            self.assertTrue(runner.is_live_candidate(
                self.candidate(rule="ob", direction="UP", phase=120,
                               regime="CHOP", price=0.50), now
            ))
            self.assertFalse(runner.is_live_candidate(
                self.candidate(rule="market_ob_taker", direction="DOWN", phase=30), now
            ))
            self.assertFalse(runner.is_live_candidate(
                self.candidate(rule="ob", direction="DOWN", phase=30,
                               regime="UP_TREND", price=0.50), now
            ))

    def test_s1_ob_down_30s_is_shadow_only_in_every_regime(self):
        now = 1_000.0
        with patch.object(runner, "utc_timestamp", return_value=now - 1):
            for regime in ("CHOP", "DOWN_TREND", "UP_TREND", "UNCERTAIN"):
                self.assertFalse(runner.is_live_candidate(
                    self.candidate(rule="ob", direction="DOWN", phase=30,
                                   regime=regime, price=0.50), now,
                ))

    def test_s5_ob_down_120s_remains_paused_in_all_regimes(self):
        now = 1_000.0
        with patch.object(runner, "utc_timestamp", return_value=now - 1):
            self.assertFalse(runner.is_live_candidate(
                self.candidate(
                    rule="ob", direction="DOWN", phase=120,
                    regime="UNCERTAIN", price=0.50,
                ), now,
            ))
            for regime in ("CHOP", "UP_TREND", "DOWN_TREND"):
                self.assertFalse(runner.is_live_candidate(
                    self.candidate(
                        rule="ob", direction="DOWN", phase=120,
                        regime=regime, price=0.50,
                    ), now,
                ))

    def test_market_ob_taker_up60_mid_tier_is_shadow_only(self):
        now = 1_000.0
        with patch.object(runner, "utc_timestamp", return_value=now - 1):
            self.assertFalse(runner.is_live_candidate(
                self.candidate(rule="market_ob_taker", direction="UP", phase=60,
                               regime="UP_TREND", price=0.60), now,
            ))
            for regime in ("UNCERTAIN", "DOWN_TREND", "CHOP"):
                self.assertFalse(runner.is_live_candidate(
                    self.candidate(rule="market_ob_taker", direction="UP", phase=60,
                                   regime=regime, price=0.60), now,
                ))
            for price in (0.54, 0.70):
                self.assertFalse(runner.is_live_candidate(
                    self.candidate(rule="market_ob_taker", direction="UP", phase=60,
                                   regime="UP_TREND", price=price), now,
                ))

    def test_low_price_market_ob_taker_up_is_live_only_in_chop(self):
        now = 1_000.0
        with patch.object(runner, "utc_timestamp", return_value=now - 1):
            self.assertTrue(runner.is_live_candidate(
                self.candidate(regime="CHOP", price=0.60), now,
            ))
            for regime in ("UP_TREND", "DOWN_TREND", "UNCERTAIN"):
                self.assertFalse(runner.is_live_candidate(
                    self.candidate(regime=regime, price=0.60), now,
                ))

    def test_s4_ob_down_60s_low_tier_is_shadow_only(self):
        now = 1_000.0
        signal = self.candidate(
            rule="ob", direction="DOWN", phase=60, regime="CHOP", taker=50,
        )
        with patch.object(runner, "utc_timestamp", return_value=now - 1):
            self.assertFalse(runner.is_live_candidate(signal, now))
            for regime in ("UP_TREND", "DOWN_TREND", "UNCERTAIN"):
                self.assertFalse(runner.is_live_candidate(
                    self.candidate(
                        rule="ob", direction="DOWN", phase=60,
                        regime=regime, taker=50, price=0.50,
                    ), now,
                ))

    def test_s3_strict_down_120s_is_live_only_in_chop(self):
        now = 1_000.0
        with patch.object(runner, "utc_timestamp", return_value=now - 1):
            self.assertTrue(runner.is_live_candidate(
                self.candidate(
                    rule="strict_down", direction="DOWN", phase=120,
                    regime="CHOP", price=0.60,
                ), now,
            ))
            self.assertFalse(runner.is_live_candidate(
                self.candidate(
                    rule="strict_down", direction="DOWN", phase=120,
                    regime="UNCERTAIN", price=0.60,
                ), now,
            ))

    def test_s7_strict_down_60s_is_live_only_in_uncertain(self):
        now = 1_000.0
        with patch.object(runner, "utc_timestamp", return_value=now - 1):
            self.assertTrue(runner.is_live_candidate(
                self.candidate(
                    rule="strict_down", direction="DOWN", phase=60,
                    regime="UNCERTAIN", price=0.60,
                ), now,
            ))
            for regime in ("CHOP", "UP_TREND", "DOWN_TREND"):
                self.assertFalse(runner.is_live_candidate(
                    self.candidate(
                        rule="strict_down", direction="DOWN", phase=60,
                        regime=regime, price=0.60,
                    ), now,
                ))
            for price in (0.54, 0.70):
                self.assertFalse(runner.is_live_candidate(
                    self.candidate(
                        rule="strict_down", direction="DOWN", phase=60,
                        regime="UNCERTAIN", price=price,
                    ), now,
                ))
    def test_s6_ob_down_60s_mid_tier_is_shadow_only(self):
        now = 1_000.0
        with patch.object(runner, "utc_timestamp", return_value=now - 1):
            for regime in ("CHOP", "UP_TREND", "UNCERTAIN"):
                self.assertFalse(runner.is_live_candidate(
                    self.candidate(
                        rule="ob", direction="DOWN", phase=60,
                        regime=regime, taker=50, price=0.60,
                    ), now,
                ))

            self.assertFalse(runner.is_live_candidate(
                self.candidate(
                    rule="ob", direction="DOWN", phase=60, regime="DOWN_TREND",
                    price=0.60, btc_move_pct=-0.0069,
                ), now,
            ))
            self.assertFalse(runner.is_live_candidate(
                self.candidate(
                    rule="ob", direction="DOWN", phase=60, regime="DOWN_TREND",
                    price=0.60, btc_move_pct=-0.007,
                ), now,
            ))

    def test_s1_and_ob_up60_are_shadow_only(self):
        now = 1_000.0
        with patch.object(runner, "utc_timestamp", return_value=now - 1):
            self.assertFalse(runner.is_live_candidate(
                self.candidate(
                    rule="ob", direction="DOWN", phase=30, regime="CHOP",
                    price=0.50, btc_move_pct=-0.0069,
                ), now,
            ))
            self.assertFalse(runner.is_live_candidate(
                self.candidate(
                    rule="ob", direction="UP", phase=60, regime="UNCERTAIN",
                    price=0.50, btc_move_pct=0.01,
                ), now,
            ))

    def test_s1_is_demoted_and_s5_positive_move_gate_remains(self):
        now = 1_000.0
        with patch.object(runner, "utc_timestamp", return_value=now - 1):
            self.assertFalse(runner.is_live_candidate(
                self.candidate(
                    rule="ob", direction="DOWN", phase=30, regime="CHOP",
                    price=0.50, btc_move_pct=-0.007,
                ), now,
            ))
            self.assertFalse(runner.is_live_candidate(
                self.candidate(
                    rule="ob", direction="DOWN", phase=120,
                    regime="UNCERTAIN", price=0.50, btc_move_pct=0.0001,
                ), now,
            ))

    def test_strict_up_30_mid_tier_is_shadow_only(self):
        now = 1_000.0
        with patch.object(runner, "utc_timestamp", return_value=now - 1):
            for regime in ("CHOP", "UNCERTAIN", "UP_TREND", "DOWN_TREND"):
                self.assertFalse(runner.is_live_candidate(
                    self.candidate(
                        rule="strict_up", direction="UP", phase=30,
                        regime=regime, price=0.60,
                    ), now,
                ))
            for price in (0.54, 0.70):
                self.assertFalse(runner.is_live_candidate(
                    self.candidate(
                        rule="strict_up", direction="UP", phase=30,
                        regime="CHOP", price=price,
                    ), now,
                ))

    def test_strict_up_60_mid_tier_is_shadow_only(self):
        now = 1_000.0
        with patch.object(runner, "utc_timestamp", return_value=now - 1):
            self.assertFalse(runner.is_live_candidate(
                self.candidate(
                    rule="strict_up", direction="UP", phase=60,
                    regime="UP_TREND", price=0.60,
                ), now,
            ))
            for regime in ("UNCERTAIN", "DOWN_TREND", "CHOP"):
                self.assertFalse(runner.is_live_candidate(
                    self.candidate(
                        rule="strict_up", direction="UP", phase=60,
                        regime=regime, price=0.60,
                    ), now,
                ))
            for price in (0.54, 0.70):
                self.assertFalse(runner.is_live_candidate(
                    self.candidate(
                        rule="strict_up", direction="UP", phase=60,
                        regime="UP_TREND", price=price,
                    ), now,
                ))

    def test_regime_and_taker_filters_block_live_execution(self):
        now = 1_000.0
        blocked = (
            self.candidate(regime="CHOP", taker=75),
            self.candidate(regime="UNCERTAIN", price=0.60),
            self.candidate(rule="strict_down", direction="DOWN", phase=120,
                           regime="DOWN_TREND", taker=-20),
            self.candidate(rule="strict_down", direction="DOWN", phase=120,
                           regime="", taker=-20),
        )
        with patch.object(runner, "utc_timestamp", return_value=now - 1):
            for signal in blocked:
                self.assertFalse(runner.is_live_candidate(signal, now))

    def test_filtered_signal_is_journaled_without_network_or_reservation(self):
        now = 1_000.0
        client = Mock()
        gate = Mock()
        gate.risk = PilotRisk()
        signal = self.candidate(
            rule="strict_down", direction="DOWN", phase=60,
            regime="CHOP", taker=-25, price=0.60,
        )
        events = []

        with patch.object(runner.time, "time", return_value=now), \
                patch.object(runner, "utc_timestamp", return_value=now - 1), \
                patch.object(runner, "append_event", side_effect=events.append):
            runner.submit_signal(
                client, gate, {"walletAddress": "wallet", "walletId": "id"},
                signal, live=True, account_type="SPOT",
            )

        self.assertEqual(events[0]["event"], "SIGNAL_FILTERED")
        self.assertEqual(events[0]["config_version"], runner.LIVE_CONFIG_VERSION)
        gate.require_armed.assert_not_called()
        gate.reserve_intent.assert_not_called()
        client.quote.assert_not_called()
        client.place_market_order.assert_not_called()

    def test_out_of_band_source_signal_never_reaches_market_or_quote(self):
        now = 1_000.0
        client = Mock()
        gate = Mock()
        gate.risk = PilotRisk()
        signal = self.candidate(
            rule="strict_down", direction="DOWN", phase=60,
            regime="UNCERTAIN", taker=-18.5, price=0.33,
        )
        events = []

        with patch.object(runner.time, "time", return_value=now), \
                patch.object(runner, "utc_timestamp", return_value=now - 1), \
                patch.object(runner, "append_event", side_effect=events.append), \
                patch.object(runner, "current_market_for_signal") as market_lookup:
            runner.submit_signal(
                client, gate, {"walletAddress": "wallet", "walletId": "id"},
                signal, live=True, account_type="SPOT",
            )

        self.assertEqual(events[0]["event"], "SIGNAL_FILTERED")
        self.assertIn("Signal price", events[0]["reason"])
        market_lookup.assert_not_called()
        gate.reserve_intent.assert_not_called()
        client.quote.assert_not_called()
        client.place_market_order.assert_not_called()


class InlineAdaptiveShadowTests(unittest.TestCase):
    def test_selector_consumes_the_same_raw_batch_as_live_runner(self):
        raw = {
            "ts": runner.datetime.now(runner.timezone.utc).isoformat(),
            "strategy_version": "research_v73_ob_30s",
            "status": "OPEN",
            "title": "market-one",
            "rule": "ob",
            "dir": "DOWN",
            "phase": 30,
            "elapsed_sec": 31,
            "mp": 0.50,
            "paper_stake_usdt": 2.0,
            "regime": "CHOP",
            "regime_chg_3m": 0.0,
            "regime_chg_5m": 0.0,
            "regime_up_steps": 2,
            "regime_down_steps": 2,
            "btc_move_pct": -0.01,
            "tk": -25,
        }
        prepared = runner.adaptive_shadow.prepare_record(raw)
        self.assertIsNotNone(prepared)
        cell_id = prepared["_cell_id"]
        selector = {
            "effective_at": "2026-08-23T00:00:00+00:00",
            "plan": {regime: [cell_id] for regime in runner.adaptive_shadow.REGIMES},
            "quote_watchlist": [],
        }
        seen = set()

        selected = runner.select_inline_shadow_candidates(
            [raw], runner.adaptive_shadow.AdaptiveRegimeTracker(), seen, {}, selector,
        )

        self.assertEqual(len(selected), 1)
        self.assertEqual(
            runner.adaptive_shadow.candidate_key(selected[0]),
            runner.adaptive_shadow.candidate_key(raw),
        )
        self.assertIn("selector_plan", selected[0]["_quote_sources"])

    def test_shadow_persistence_failure_cannot_block_live_path(self):
        raw = {
            "ts": runner.datetime.now(runner.timezone.utc).isoformat(),
            "strategy_version": "research_v73_strict_down_120s",
            "status": "OPEN", "title": "market-one",
            "rule": "strict_down", "dir": "DOWN", "phase": 120,
            "mp": 0.60, "paper_stake_usdt": 2.0, "regime": "CHOP",
        }
        candidate = runner.adaptive_shadow.prepare_record(raw)
        self.assertIsNotNone(candidate)
        candidate.update(
            _adaptive_regime="CHOP", _raw_regime="CHOP", _regime_score=0.0,
            _regime_trend_threshold=0.03, _regime_confirmed=True,
            _quote_sources=["selector_plan"], _shadow_amount_usdt=8.0,
            _live_entry_role="PRIMARY", _live_entry_role_approved=True,
        )
        market = {"marketId": "market-1", "title": "market-one"}
        outcome = {"tokenId": "token-1", "name": "Down", "price": 0.60}
        quote = {
            "quoteId": "quote-1", "tokenId": "token-1", "side": "BUY",
            "amountIn": str(8 * 10**18), "amountOut": str(12 * 10**18),
            "feeAmount": "0", "averagePrice": "0.60",
        }
        events = []

        with patch.object(runner, "append_inline_shadow_result", side_effect=OSError("disk")), \
                patch.object(runner, "append_event", side_effect=events.append):
            runner.capture_live_quote_for_shadow(
                Mock(), "wallet", candidate, market, outcome, quote,
            )

        self.assertTrue(candidate["_inline_captured"])
        self.assertEqual(events[0]["event"], "ADAPTIVE_SHADOW_CAPTURE_ERROR")


class ExecutionSlippageTests(unittest.TestCase):
    def test_mid_band_quotes_receive_two_percent_slippage(self):
        self.assertEqual(
            runner.execution_slippage_bps(
                execution_ceiling=runner.as_decimal("0.69"),
                quote_price=runner.as_decimal("0.62"),
            ),
            200,
        )
        self.assertEqual(
            runner.execution_slippage_bps(
                execution_ceiling=runner.as_decimal("0.54"),
                quote_price=runner.as_decimal("0.50"),
            ),
            200,
        )
        self.assertEqual(
            runner.execution_slippage_bps(
                execution_ceiling=runner.as_decimal("0.74"),
                quote_price=runner.as_decimal("0.72"),
            ),
            200,
        )

    def test_slippage_tightens_near_price_ceiling(self):
        self.assertEqual(
            runner.execution_slippage_bps(
                execution_ceiling=runner.as_decimal("0.74"),
                quote_price=runner.as_decimal("0.73"),
            ),
            136,
        )

    def test_quote_at_price_ceiling_is_rejected(self):
        with self.assertRaisesRegex(runner.LiveSafetyError, "price ceiling"):
            runner.execution_slippage_bps(
                execution_ceiling=runner.as_decimal("0.74"),
                quote_price=runner.as_decimal("0.74"),
            )

    def test_active_ob_up_quote_has_no_relative_drift_cap(self):
        risk = PilotRisk()
        policy = risk.approve_signal(
            rule="ob", direction="UP", phase=120,
            signal_price="0.50", regime="UNCERTAIN", taker=0,
        )
        quote = {
            "quoteId": "quote-1",
            "tokenId": "token-1",
            "side": "BUY",
            "amountIn": str(2 * 10**18),
            "expireAt": int(runner.time.time() * 1000) + 5_000,
            "averagePrice": "0.53",
        }
        self.assertEqual(
            runner.validate_quote(
                quote, token_id="token-1", risk=risk,
                amount_usdt=runner.as_decimal("2"), policy=policy,
                feed_age=1,
            ),
            runner.as_decimal("0.53"),
        )

    def test_submit_signal_uses_dynamic_slippage_for_quote_and_order(self):
        now = 1_000.0
        client = Mock()
        client.quote.return_value = {
            "quoteId": "quote-1",
            "tokenId": "token-1",
            "side": "BUY",
            "amountIn": str(2 * 10**18),
            "amountOut": str(4 * 10**18),
            "feeAmount": "0",
            "expireAt": int(now * 1000) + 5_000,
            "averagePrice": "0.50",
        }
        client.place_market_order.return_value = {"orderId": "order-1"}
        gate = Mock()
        gate.risk = PilotRisk()
        gate.reserve_intent.return_value = {
            "intents": {"market-1:ob:120": {
                "amount_usdt": "2.0",
                "policy_id": "ob_up_120_040_054_chop_uncertain_ob90_primary_2u",
            }}
        }
        signal = {
            "status": "OPEN",
            "rule": "ob",
            "dir": "UP",
            "phase": 120,
            "elapsed_sec": 121,
            "ts": runner.datetime.now(runner.timezone.utc).isoformat(),
            "regime": "UNCERTAIN",
            "tk": -25,
            "mp": 0.50,
            "btc_move_pct": -0.01,
            "regime_chg_5m": 0.01,
            "ob": 90,
        }
        shadow_candidate = runner.adaptive_shadow.prepare_record({
            **signal,
            "strategy_version": "research_v73_ob_120s",
            "title": "BTC test",
            "paper_stake_usdt": 2.0,
        })
        self.assertIsNotNone(shadow_candidate)
        shadow_candidate.update(
            _adaptive_regime="CHOP",
            _raw_regime="CHOP",
            _regime_score=0.0,
            _regime_trend_threshold=0.03,
            _regime_confirmed=True,
            _quote_sources=["selector_plan", "candidate_watchlist"],
            _shadow_amount_usdt=2.0,
            _live_entry_role="PRIMARY",
            _live_entry_role_approved=True,
        )
        market = {"marketId": "market-1", "title": "BTC test"}
        outcome = {"tokenId": "token-1", "name": "Up", "index": 1, "price": "0.50"}

        captured = []
        with patch.object(runner.time, "time", return_value=now), \
                patch.object(runner, "utc_timestamp", return_value=now - 1), \
                patch.object(runner, "current_market_for_signal", return_value=(market, outcome)), \
                patch.object(runner, "append_inline_shadow_result", side_effect=captured.append):
            runner.submit_signal(client, gate, {"walletAddress": "wallet", "walletId": "id"},
                                 signal, live=True, account_type="SPOT",
                                 _shadow_candidate=shadow_candidate)

        self.assertEqual(client.quote.call_args.kwargs["slippage_bps"], 200)
        self.assertEqual(client.quote.call_args.kwargs["amount_usdt"], runner.as_decimal("2"))
        self.assertEqual(client.place_market_order.call_args.kwargs["slippage_bps"], 200)
        self.assertEqual(gate.record_order_accepted.call_args.kwargs["amount_usdt"], "2.0")
        self.assertEqual(client.quote.call_count, 1)
        self.assertEqual(client.place_market_order.call_count, 1)
        self.assertEqual(len(captured), 1)
        self.assertEqual(captured[0]["capture_source"], "live_runner")
        self.assertTrue(captured[0]["live_quote_reused"])
        self.assertEqual(captured[0]["quote_price"], 0.50)
        self.assertEqual(captured[0]["live_path_stage"], "PRE_SUBMIT_QUOTE")
        self.assertTrue(shadow_candidate["_inline_captured"])
        self.assertEqual(
            gate.record_order_accepted.call_args.kwargs["config_version"],
            runner.LIVE_CONFIG_VERSION,
        )
        accepted = gate.record_order_accepted.call_args.kwargs
        self.assertGreaterEqual(accepted["quote_api_latency_ms"], 0)
        self.assertGreaterEqual(accepted["market_lookup_latency_ms"], 0)
        self.assertGreaterEqual(accepted["source_to_order_request_ms"], 0)
        self.assertGreaterEqual(accepted["quote_to_order_request_ms"], 0)
        self.assertGreaterEqual(accepted["presubmit_state_latency_ms"], 0)
        self.assertGreaterEqual(accepted["order_api_latency_ms"], 0)
        self.assertGreaterEqual(accepted["quote_to_order_id_ms"], 0)
        self.assertGreaterEqual(accepted["quote_remaining_ms_at_submit"], 750)
        self.assertEqual(
            accepted["http_transport_version"],
            runner.PREDICTION_HTTP_TRANSPORT_VERSION,
        )
        self.assertEqual(
            accepted["execution_path_version"],
            runner.LIVE_EXECUTION_PATH_VERSION,
        )
        gate.record_quote_event.assert_called_once()
        quote_event = gate.record_quote_event.call_args.kwargs
        self.assertEqual(quote_event["quote_id"], "quote-1")
        self.assertEqual(quote_event["quote_price"], "0.50")
        statuses = [
            call.args[1] for call in gate.update_intent.call_args_list
            if len(call.args) >= 2
        ]
        self.assertNotIn("QUOTED", statuses)
        self.assertNotIn("SUBMITTING", statuses)
        gate.record_presubmit_guard.assert_called_once()
        gate.clear_presubmit_guard.assert_called_once_with("market-1:ob:120")
        quoting_call = next(
            call for call in gate.update_intent.call_args_list
            if len(call.args) >= 2 and call.args[1] == "QUOTING"
        )
        self.assertEqual(quoting_call.kwargs["config_version"], runner.LIVE_CONFIG_VERSION)


class RetryDisabledTests(unittest.TestCase):
    def test_explicit_retry_is_rejected_before_network_access(self):
        client = Mock()
        gate = Mock()
        signal = {
            "status": "OPEN", "rule": "strict_down", "dir": "DOWN",
            "phase": 120, "elapsed_sec": 121,
            "ts": runner.datetime.now(runner.timezone.utc).isoformat(),
            "regime": "CHOP", "tk": 0, "mp": 0.60,
        }
        with self.assertRaisesRegex(runner.LiveSafetyError, "retries are disabled"):
            runner.submit_signal(
                client, gate, {"walletAddress": "wallet", "walletId": "id"},
                signal, live=True, account_type="SPOT", _retry_index=1,
            )
        client.quote.assert_not_called()
        client.place_market_order.assert_not_called()


@unittest.skip("Legacy v12 L3 retry tests; S4 and all retries are disabled in v15")
class L3RetryTests(unittest.TestCase):
    def signal(self):
        return {
            "status": "OPEN",
            "rule": "ob",
            "dir": "DOWN",
            "phase": 60,
            "elapsed_sec": 61,
            "ts": runner.datetime.now(runner.timezone.utc).isoformat(),
            "regime": "CHOP",
            "tk": 0,
            "mp": 0.50,
        }

    def quote(self, quote_id, price):
        return {
            "quoteId": quote_id,
            "tokenId": "token-1",
            "side": "BUY",
            "amountIn": str(2 * 10**18),
            "expireAt": int(runner.time.time() * 1000) + 5_000,
            "averagePrice": price,
        }

    def run_with_gate(self, official_order):
        temporary = tempfile.TemporaryDirectory()
        folder = Path(temporary.name)
        patches = (
            patch.object(live, "STATE_FILE", folder / "state.json"),
            patch.object(live, "STATE_LOCK_FILE", folder / "state.lock"),
            patch.object(live, "JOURNAL_FILE", folder / "journal.jsonl"),
        )
        for item in patches:
            item.start()
            self.addCleanup(item.stop)
        self.addCleanup(temporary.cleanup)
        gate = live.LiveGate()
        arm = patch.object(gate, "require_armed", return_value=None)
        arm.start()
        self.addCleanup(arm.stop)
        client = Mock()
        client.quote.side_effect = [
            self.quote("quote-1", "0.50"),
            self.quote("quote-2", "0.51"),
        ]
        client.place_market_order.side_effect = [
            {"orderId": "order-1"},
            {"orderId": "order-2"},
        ]
        market = {"marketId": "market-1", "title": "BTC test"}
        outcome = {
            "tokenId": "token-1", "name": "Down", "index": 1, "price": "0.50",
        }
        terminal = patch.object(
            runner, "wait_for_official_order_terminal", return_value=official_order,
        )
        market_lookup = patch.object(
            runner, "current_market_for_signal", return_value=(market, outcome),
        )
        terminal_mock = terminal.start()
        market_mock = market_lookup.start()
        self.addCleanup(terminal.stop)
        self.addCleanup(market_lookup.stop)
        return client, gate, terminal_mock, market_mock

    def test_failed_zero_fill_gets_one_fresh_quote_retry(self):
        official = {
            "orderId": "order-1", "status": "FAILED",
            "filledUsdtAmount": "0", "filledShareQty": "0",
            "errorMessage": "FOK not filled",
        }
        client, gate, terminal, market_lookup = self.run_with_gate(official)

        runner.submit_signal(
            client, gate, {"walletAddress": "wallet", "walletId": "id"},
            self.signal(), live=True, account_type="SPOT",
        )

        state = gate.load_state()
        first = state["intents"]["market-1:ob:60"]
        retry = state["intents"]["market-1:ob:60:retry1"]
        self.assertEqual(first["status"], "ORDER_TERMINAL")
        self.assertEqual(first["order_status"], "FAILED")
        self.assertEqual(retry["status"], "SUBMITTED")
        self.assertEqual(retry["entry_role"], "PRIMARY")
        self.assertEqual(retry["retry_index"], 1)
        self.assertEqual(retry["amount_usdt"], "2.0")
        self.assertEqual(retry["approved_execution_max"], "0.54")
        self.assertEqual(client.quote.call_count, 2)
        self.assertEqual(
            [call.kwargs["quote_id"] for call in client.place_market_order.call_args_list],
            ["quote-1", "quote-2"],
        )
        self.assertEqual(terminal.call_count, 1)
        self.assertEqual(market_lookup.call_count, 2)

    def test_failed_nonzero_fill_never_retries(self):
        official = {
            "orderId": "order-1", "status": "FAILED", "price": "0.50",
            "filledUsdtAmount": "0.1", "filledShareQty": "0.2",
        }
        client, gate, terminal, _ = self.run_with_gate(official)
        with patch.object(gate, "activate_technical_stop") as stop:
            runner.submit_signal(
                client, gate, {"walletAddress": "wallet", "walletId": "id"},
                self.signal(), live=True, account_type="SPOT",
            )

        intent = gate.load_state()["intents"]["market-1:ob:60"]
        self.assertEqual(intent["status"], "FILLED")
        self.assertEqual(intent["order_status"], "FAILED_WITH_NONZERO_FILL")
        self.assertEqual(client.quote.call_count, 1)
        self.assertEqual(client.place_market_order.call_count, 1)
        self.assertEqual(terminal.call_count, 1)
        stop.assert_called_once()

    def test_blocked_retry_does_not_rewrite_official_first_failure(self):
        official = {
            "orderId": "order-1", "status": "FAILED",
            "filledUsdtAmount": "0", "filledShareQty": "0",
        }
        client, gate, _, market_lookup = self.run_with_gate(official)
        first_market = market_lookup.return_value
        market_lookup.side_effect = [
            first_market,
            runner.LiveSafetyError("retry market is no longer open"),
        ]

        runner.submit_signal(
            client, gate, {"walletAddress": "wallet", "walletId": "id"},
            self.signal(), live=True, account_type="SPOT",
        )

        intents = gate.load_state()["intents"]
        self.assertEqual(intents["market-1:ob:60"]["status"], "ORDER_TERMINAL")
        self.assertEqual(intents["market-1:ob:60"]["order_status"], "FAILED")
        self.assertNotIn("market-1:ob:60:retry1", intents)
        self.assertEqual(client.quote.call_count, 1)
        self.assertEqual(client.place_market_order.call_count, 1)

    def test_unconfirmed_terminal_state_never_retries(self):
        client, gate, terminal, _ = self.run_with_gate(None)

        runner.submit_signal(
            client, gate, {"walletAddress": "wallet", "walletId": "id"},
            self.signal(), live=True, account_type="SPOT",
        )

        intent = gate.load_state()["intents"]["market-1:ob:60"]
        self.assertEqual(intent["status"], "SUBMITTED")
        self.assertEqual(client.quote.call_count, 1)
        self.assertEqual(client.place_market_order.call_count, 1)
        self.assertEqual(terminal.call_count, 1)


class FillPriceSafetyTests(unittest.TestCase):
    def test_favorable_buy_fill_below_minimum_is_allowed(self):
        runner.validate_fill_price(
            execution_ceiling=runner.as_decimal("0.74"),
            fill_price=runner.as_decimal("0.69"),
        )

    def test_buy_fill_above_ceiling_is_rejected(self):
        with self.assertRaisesRegex(runner.LiveSafetyError, "above the approved"):
            runner.validate_fill_price(
                execution_ceiling=runner.as_decimal("0.74"),
                fill_price=runner.as_decimal("0.75"),
            )

    def test_non_positive_fill_is_rejected(self):
        with self.assertRaisesRegex(runner.LiveSafetyError, "invalid"):
            runner.validate_fill_price(
                execution_ceiling=runner.as_decimal("0.74"),
                fill_price=runner.as_decimal("0"),
            )


class PerformanceReportTests(unittest.TestCase):
    def test_performance_merges_overlapping_orders_by_market(self):
        intents = [
            {
                "order_counted": True, "status": "REDEEMED", "market_id": "m1",
                "amount_usdt": "4", "filled_usdt": "4", "quote_price": "0.50",
                "fill_price": "0.51", "settlement_counted": True,
                "realized_pnl": "2", "official_fee_usdt": "0.04", "created_at": 1,
            },
            {
                "order_counted": True, "status": "CLOSED_LOSS", "market_id": "m1",
                "amount_usdt": "2", "filled_usdt": "2", "quote_price": "0.60",
                "fill_price": "0.60", "settlement_counted": True,
                "realized_pnl": "-2", "official_fee_usdt": "0.02", "created_at": 2,
            },
            {
                "order_counted": True, "status": "CLOSED_LOSS", "market_id": "m2",
                "amount_usdt": "4", "filled_usdt": "4", "quote_price": "0.70",
                "fill_price": "0.71", "settlement_counted": True,
                "realized_pnl": "-4", "official_fee_usdt": "0.03", "created_at": 3,
            },
            {
                "order_counted": True, "status": "ORDER_TERMINAL", "market_id": "m3",
                "amount_usdt": "4", "filled_usdt": "0", "created_at": 4,
            },
            {"status": "REJECTED", "market_id": "m4", "created_at": 5},
        ]
        stats = runner.summarize_live_performance(intents)
        self.assertEqual((stats["submitted"], stats["filled"], stats["fok_zero"]), (4, 3, 1))
        self.assertEqual((stats["wins"], stats["losses"]), (1, 2))
        self.assertEqual(stats["settled_markets"], 2)
        self.assertEqual((stats["market_wins"], stats["market_losses"]), (0, 1))
        self.assertEqual(stats["overlap_markets"], 1)
        self.assertEqual(stats["max_committed_market_usdt"], runner.as_decimal("6"))
        self.assertEqual(stats["max_drawdown"], runner.as_decimal("6"))
        self.assertEqual(stats["max_loss_streak"], 2)
        self.assertEqual(stats["quote_rejected"], 1)

    def test_empty_performance_is_safe(self):
        stats = runner.summarize_live_performance([])
        self.assertEqual(stats["submitted"], 0)
        self.assertEqual(stats["max_drawdown"], runner.as_decimal("0"))
        self.assertEqual(stats["market_win_rate"], 0.0)


class LiveCapabilityReportTests(unittest.TestCase):
    def write_status_report(self, temp_dir, *, live_requested, kill_active=False):
        root = Path(temp_dir)
        arm_file = root / "LIVE_ARMED.confirm"
        kill_file = root / "LIVE_KILL_SWITCH"
        report_file = root / "live_report.txt"
        journal_file = root / "live_orders.jsonl"
        arm_file.write_text(runner.ARM_PHRASE, encoding="utf-8")
        if kill_active:
            kill_file.touch()
        with (
            patch.object(runner, "ARM_FILE", arm_file),
            patch.object(runner, "KILL_FILE", kill_file),
            patch.object(runner, "REPORT_FILE", report_file),
            patch.object(runner, "JOURNAL_FILE", journal_file),
        ):
            runner.write_report(FakeGate({}), live_requested=live_requested)
        return report_file.read_text(encoding="utf-8")

    def test_report_distinguishes_armed_order_path_from_process_health(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            report = self.write_status_report(temp_dir, live_requested=True)

        self.assertIn(
            "LIVE ORDER CAPABILITY: ARMED - runtime gates permit real-order submission",
            report,
        )
        self.assertIn("Live runtime mode (--live): REQUESTED", report)
        self.assertIn("Live confirmation: VALID", report)
        self.assertIn("Technical kill switch: CLEAR", report)
        self.assertIn(
            "Runner process health and live order capability are separate states.", report,
        )

    def test_report_prominently_marks_kill_switch_as_blocked(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            report = self.write_status_report(
                temp_dir, live_requested=True, kill_active=True,
            )

        self.assertIn(
            "LIVE ORDER CAPABILITY: BLOCKED - LIVE_KILL_SWITCH is present", report,
        )
        self.assertIn(
            "Technical kill switch: ACTIVE - ALL LIVE ORDERS BLOCKED", report,
        )

    def test_third_reconcile_failure_immediately_refreshes_blocked_report(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            arm_file = root / "LIVE_ARMED.confirm"
            kill_file = root / "LIVE_KILL_SWITCH"
            report_file = root / "live_report.txt"
            journal_file = root / "live_orders.jsonl"
            arm_file.write_text(runner.ARM_PHRASE, encoding="utf-8")
            gate = FakeGate({})

            def activate_technical_stop(reason):
                kill_file.touch()

            gate.activate_technical_stop = activate_technical_stop
            with (
                patch.object(runner, "ARM_FILE", arm_file),
                patch.object(runner, "KILL_FILE", kill_file),
                patch.object(runner, "REPORT_FILE", report_file),
                patch.object(runner, "JOURNAL_FILE", journal_file),
                patch.object(runner, "append_event"),
            ):
                runner.handle_reconcile_failure(
                    gate,
                    live_requested=True,
                    failure_count=3,
                    error=ConnectionError("proxy unavailable"),
                )

            report = report_file.read_text(encoding="utf-8")
            self.assertTrue(kill_file.exists())
            self.assertIn(
                "LIVE ORDER CAPABILITY: BLOCKED - LIVE_KILL_SWITCH is present",
                report,
            )

    def test_report_write_error_cannot_escape_into_runner(self):
        gate = FakeGate({})
        with (
            patch.object(runner, "write_report", side_effect=OSError("disk full")),
            patch.object(runner, "append_event", side_effect=OSError("journal full")),
        ):
            written = runner.write_report_safely(
                gate, live_requested=True, trigger="test",
            )

        self.assertFalse(written)

    def test_journal_failure_cannot_prevent_third_failure_kill_and_report(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            arm_file = root / "LIVE_ARMED.confirm"
            kill_file = root / "LIVE_KILL_SWITCH"
            report_file = root / "live_report.txt"
            journal_file = root / "live_orders.jsonl"
            arm_file.write_text(runner.ARM_PHRASE, encoding="utf-8")
            gate = FakeGate({})

            def activate_then_fail_to_journal(reason):
                kill_file.touch()
                runner.append_event({"event": "TECHNICAL_STOP", "detail": reason})

            gate.activate_technical_stop = activate_then_fail_to_journal
            with (
                patch.object(runner, "ARM_FILE", arm_file),
                patch.object(runner, "KILL_FILE", kill_file),
                patch.object(runner, "REPORT_FILE", report_file),
                patch.object(runner, "JOURNAL_FILE", journal_file),
                patch.object(
                    runner, "append_event", side_effect=OSError("journal full"),
                ),
            ):
                runner.handle_reconcile_failure(
                    gate,
                    live_requested=True,
                    failure_count=3,
                    error=ConnectionError("proxy unavailable"),
                )

            self.assertTrue(kill_file.exists())
            report = report_file.read_text(encoding="utf-8")
            self.assertIn(
                "LIVE ORDER CAPABILITY: BLOCKED - LIVE_KILL_SWITCH is present",
                report,
            )


class SignalBlockedAuditTests(unittest.TestCase):
    def test_blocked_signal_event_contains_strategy_context(self):
        record = {
            "title": "BTC Up or Down - test",
            "rule": "ob",
            "dir": "DOWN",
            "phase": 60,
            "mp": 0.61,
            "regime": "CHOP",
        }
        with patch.object(runner, "append_event") as append_event:
            runner.append_signal_blocked_event(
                record, runner.LiveSafetyError("LIVE_KILL_SWITCH is present"),
            )

        event = append_event.call_args.args[0]
        self.assertEqual(event["event"], "SIGNAL_BLOCKED")
        self.assertEqual(event["config_version"], runner.LIVE_CONFIG_VERSION)
        self.assertEqual(event["market_title"], record["title"])
        self.assertEqual(event["rule"], "ob")
        self.assertEqual(event["direction"], "DOWN")
        self.assertEqual(event["phase"], 60)
        self.assertEqual(event["signal_price"], 0.61)
        self.assertEqual(event["regime"], "CHOP")
        self.assertEqual(event["detail"], "LIVE_KILL_SWITCH is present")


if __name__ == "__main__":
    unittest.main()
