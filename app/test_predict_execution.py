from __future__ import annotations

import time
import unittest
import inspect
import tempfile
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import Mock, patch
from decimal import Decimal
from types import SimpleNamespace

from btc_live_execution import LiveSafetyError, PilotRisk
import predict_live_runner as runner
from predict_execution import (
    PredictClient,
    PredictLiveGate,
    PredictMarket,
    PredictReadOnlyClient,
    PredictSubmissionUnknown,
    category_slug_for_timestamp,
    executable_asks,
    new_entries_paused,
    require_new_entries_enabled,
)
from predict_live_runner import (
    add_direction_conflict_shadow_candidates,
    add_unconfirmed_comparison_candidates,
    direction_conflict_shadow_base_executable,
    direction_conflict_shadow_decision,
    is_live_candidate_shape,
    unconfirmed_comparison_cohorts,
)
from predict_orderbook_ws import PredictOrderbookWS, valid_book


class PredictWsBookTests(unittest.TestCase):
    def setUp(self):
        self.stream = PredictOrderbookWS("test-only")
        self.stream.set_market(123)
        self.book = {
            "marketId": 123, "updateTimestampMs": int(time.time() * 1000),
            "asks": [[0.6, 10]], "bids": [[0.4, 10]],
        }

    def test_accepts_only_matching_valid_orderbook(self):
        self.assertTrue(valid_book(self.book, 123))
        self.assertFalse(valid_book(self.book, 124))
        self.assertFalse(valid_book({**self.book, "asks": [[float("nan"), 10]]}, 123))
        self.stream._accept({"type": "M", "topic": "predictOrderbook/123", "data": self.book}, 123)
        with patch("predict_orderbook_ws.exchange_clock_status", return_value={
            "synced": True, "offset_ms": 0,
        }):
            snapshot, age, reason = self.stream.snapshot(123)
        self.assertEqual(reason, "ok")
        self.assertEqual(snapshot["data"]["marketId"], 123)
        self.assertLess(age, 750)

    def test_wrong_market_and_stale_book_use_rest_fallback(self):
        self.stream._accept({"type": "M", "topic": "predictOrderbook/123", "data": self.book}, 123)
        self.assertEqual(self.stream.snapshot(124)[2], "market_mismatch")
        self.stream._received_at = time.monotonic() - 2
        self.assertEqual(self.stream.snapshot(123)[2], "stale_receive")
        self.stream.set_market(124)
        self.assertEqual(self.stream.snapshot(124)[2], "not_ready")

    def test_old_server_timestamp_never_used_as_ws_quote(self):
        self.book["updateTimestampMs"] -= 5000
        self.stream._accept({"type": "M", "topic": "predictOrderbook/123", "data": self.book}, 123)
        with patch("predict_orderbook_ws.exchange_clock_status", return_value={
            "synced": True, "offset_ms": 0,
        }):
            self.assertEqual(self.stream.snapshot(123)[2], "stale_server")

    def test_injected_book_does_not_call_rest(self):
        client = object.__new__(PredictClient)
        client.orderbook = Mock(side_effect=AssertionError("REST was called"))
        market = PredictMarket("cat", "slug", 123, "question", "Up", "token", 0, 2, False, False)
        with self.assertRaisesRegex(Exception, "no executable depth"):
            client.prepare_market_buy(
                market=market, direction="UP", stake_usdt=Decimal("8"),
                orderbook={"success": True, "data": {"asks": [], "bids": []}},
            )
        client.orderbook.assert_not_called()


class PredictMappingTests(unittest.TestCase):
    def test_category_slug_uses_signal_window(self):
        self.assertEqual(
            category_slug_for_timestamp(1_790_537_499.999),
            "btc-updown-5m-1790537400",
        )

    def test_up_asks_use_yes_asks(self):
        book = {"success": True, "data": {
            "asks": [["0.61", "3"], ["0.60", "2"]],
            "bids": [["0.42", "7"]],
        }}
        self.assertEqual(
            executable_asks(book, "UP", 2),
            [(Decimal("0.60"), Decimal("2")), (Decimal("0.61"), Decimal("3"))],
        )

    def test_down_asks_are_complements_of_yes_bids(self):
        book = {"success": True, "data": {
            "asks": [["0.61", "3"]],
            "bids": [["0.42", "7"], ["0.40", "5"]],
        }}
        self.assertEqual(
            executable_asks(book, "DOWN", 2),
            [(Decimal("0.58"), Decimal("7")), (Decimal("0.60"), Decimal("5"))],
        )


class PreservedPolicyTests(unittest.TestCase):
    def test_existing_policy_and_stake_are_reused(self):
        policy = PilotRisk().validate_signal_context(
            rule="ob", direction="UP", phase=120,
            signal_price="0.50", regime="UNCERTAIN", taker="50",
            btc_move_pct="0", orderbook_strength="90",
        )
        self.assertEqual(policy.stake_usdt, Decimal("2.0"))
        self.assertEqual(policy.execution_max, Decimal("0.54"))

    def test_live_candidate_shape_matches_old_runner_window(self):
        now = time.time()
        record = {
            "status": "OPEN", "rule": "strict_down", "dir": "DOWN", "phase": 120,
            "elapsed_sec": 120.0,
            "ts": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime(now)),
        }
        self.assertTrue(is_live_candidate_shape(record, now))


class PausedS5PolicyTests(unittest.TestCase):
    def test_s5_cannot_enter_live_but_retains_quote_and_filter_shadows(self):
        now = time.time()
        record = {
            "status": "OPEN", "title": "s5", "rule": "ob", "dir": "DOWN",
            "phase": 120, "elapsed_sec": 120, "mp": 0.50,
            "_cell_id": "ob:DOWN:120:0.40-0.54", "regime": "UNCERTAIN",
            "btc_move_pct": -0.01, "regime_chg_5m": 0.001,
            "ts": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime(now)),
        }
        self.assertFalse(is_live_candidate_shape(record, now))
        with self.assertRaisesRegex(Exception, "allowlist"):
            PilotRisk().validate_signal_context(
                rule="ob", direction="DOWN", phase=120, signal_price=0.50,
                regime="UNCERTAIN", taker=0, btc_move_pct=-0.01,
                regime_chg_5m=0.001,
            )
        self.assertTrue(direction_conflict_shadow_decision(record)[
            "direction_conflict_shadow_would_allow"])
        self.assertEqual(add_direction_conflict_shadow_candidates([record], []), [record])
        self.assertEqual(add_unconfirmed_comparison_candidates([record], []), [record])


class RegimeOnlyComparisonShadowTests(unittest.TestCase):
    def test_s1_ignores_new_btc_drop_confirmation(self):
        record = {
            "status": "OPEN", "_cell_id": "ob:DOWN:30:0.40-0.54",
            "regime": "CHOP", "btc_move_pct": "0.020",
        }
        self.assertEqual(
            unconfirmed_comparison_cohorts(record),
            ["S1_REGIME_ONLY_NO_BTC_DROP_CONFIRMATION"],
        )

    def test_s5_ignores_new_opening_confirmation(self):
        record = {
            "status": "OPEN", "_cell_id": "ob:DOWN:120:0.40-0.54",
            "regime": "UNCERTAIN", "btc_move_pct": "0.050",
        }
        self.assertEqual(
            unconfirmed_comparison_cohorts(record),
            ["S5_UNCERTAIN_NO_BTC_OPEN_CONFIRMATION"],
        )

    def test_s7_uses_signal_cell_without_predict_quote_floor(self):
        record = {
            "status": "OPEN",
            "_cell_id": "strict_down:DOWN:60:0.55-0.69",
            "regime": "UNCERTAIN",
        }
        self.assertEqual(
            unconfirmed_comparison_cohorts(record),
            ["S7_UNCERTAIN_NO_PREDICT_QUOTE_FLOOR"],
        )

    def test_wrong_regime_is_not_enrolled(self):
        record = {
            "status": "OPEN",
            "_cell_id": "strict_down:DOWN:60:0.55-0.69",
            "regime": "CHOP",
        }
        self.assertEqual(unconfirmed_comparison_cohorts(record), [])

    def test_missing_selector_candidate_is_added_once(self):
        record = {
            "status": "OPEN", "title": "market", "rule": "ob",
            "dir": "DOWN", "phase": 120, "regime": "UNCERTAIN",
            "mp": 0.50, "_cell_id": "ob:DOWN:120:0.40-0.54",
        }
        selected = add_unconfirmed_comparison_candidates([record], [])
        self.assertEqual(selected, [record])
        self.assertEqual(
            add_unconfirmed_comparison_candidates([record], selected), selected
        )


class DirectionConflictShadowTests(unittest.TestCase):
    def test_strict_up_30_requires_positive_five_minute_momentum(self):
        base = {
            "_cell_id": "strict_up:UP:30:0.55-0.69", "regime": "CHOP",
            "btc_move_pct": 0.0116, "regime_chg_3m": 0.0153, "tk": 88.3,
        }
        self.assertFalse(direction_conflict_shadow_decision({
            **base, "regime_chg_5m": -0.0176,
        })["direction_conflict_shadow_would_allow"])
        self.assertTrue(direction_conflict_shadow_decision({
            **base, "regime_chg_5m": 0.001,
        })["direction_conflict_shadow_would_allow"])

    def test_s1_requires_negative_five_minute_momentum(self):
        base = {
            "_cell_id": "ob:DOWN:30:0.40-0.54", "regime": "CHOP",
            "btc_move_pct": -0.0112, "regime_chg_3m": -0.0303,
            "tk": -35.9,
        }
        self.assertFalse(direction_conflict_shadow_decision({
            **base, "regime_chg_5m": 0.0259,
        })["direction_conflict_shadow_would_allow"])
        self.assertTrue(direction_conflict_shadow_decision({
            **base, "regime_chg_5m": -0.001,
        })["direction_conflict_shadow_would_allow"])

    def test_ob_up_60_vetoes_only_complete_strong_conflict(self):
        base = {
            "_cell_id": "ob:UP:60:0.40-0.54", "regime": "UNCERTAIN",
            "btc_move_pct": -0.0116, "regime_chg_3m": -0.0254,
            "regime_chg_5m": -0.011,
        }
        self.assertFalse(direction_conflict_shadow_decision({
            **base, "tk": -71.8,
        })["direction_conflict_shadow_would_allow"])
        self.assertTrue(direction_conflict_shadow_decision({
            **base, "tk": -39.9,
        })["direction_conflict_shadow_would_allow"])

    def test_s5_requires_positive_five_minute_momentum(self):
        base = {
            "_cell_id": "ob:DOWN:120:0.40-0.54", "regime": "UNCERTAIN",
            "btc_move_pct": -0.001, "regime_chg_3m": -0.002, "tk": -10,
        }
        self.assertFalse(direction_conflict_shadow_decision({
            **base, "regime_chg_5m": 0,
        })["direction_conflict_shadow_would_allow"])
        self.assertTrue(direction_conflict_shadow_decision({
            **base, "regime_chg_5m": 0.001,
        })["direction_conflict_shadow_would_allow"])

    def test_s7_shadow_veto_does_not_change_live_policy(self):
        base = {
            "_cell_id": "strict_down:DOWN:60:0.55-0.69",
            "regime": "UNCERTAIN", "regime_chg_5m": -0.01,
            "btc_move_pct": -0.01,
        }
        self.assertFalse(direction_conflict_shadow_decision({
            **base, "regime_chg_3m": 0.01, "tk": 1,
        })["direction_conflict_shadow_would_allow"])
        self.assertTrue(direction_conflict_shadow_decision({
            **base, "regime_chg_3m": 0.01, "tk": -1,
        })["direction_conflict_shadow_would_allow"])
        policy = PilotRisk().validate_signal_context(
            rule="strict_down", direction="DOWN", phase=60,
            signal_price="0.60", regime="UNCERTAIN", taker="1",
            btc_move_pct="-0.01", regime_chg_5m="-0.01",
            orderbook_strength="-80",
        )
        self.assertEqual(
            policy.policy_id,
            "strict_down_down_60_signal055_069_quote060_069_uncertain_primary_2u",
        )

    def test_ob_up_120_ob90_shadow_decision(self):
        base = {
            "_cell_id": "ob:UP:120:0.40-0.54", "regime": "CHOP",
            "btc_move_pct": -0.01, "regime_chg_3m": -0.01,
            "regime_chg_5m": 0.01, "tk": 1,
        }
        self.assertFalse(direction_conflict_shadow_decision({
            **base, "ob": 89.9,
        })["direction_conflict_shadow_would_allow"])
        self.assertTrue(direction_conflict_shadow_decision({
            **base, "ob": 90,
        })["direction_conflict_shadow_would_allow"])

    def test_target_candidate_is_added_once(self):
        record = {
            "status": "OPEN", "title": "market", "rule": "strict_up",
            "dir": "UP", "phase": 30, "regime": "CHOP", "mp": 0.59,
            "_cell_id": "strict_up:UP:30:0.55-0.69",
        }
        selected = add_direction_conflict_shadow_candidates([record], [])
        self.assertEqual(selected, [record])
        self.assertEqual(
            add_direction_conflict_shadow_candidates([record], selected), selected
        )

    def test_demoted_cells_keep_like_for_like_base_execution_filter(self):
        prepared = SimpleNamespace(
            average_price=Decimal("0.53"),
            worst_book_price=Decimal("0.54"),
            signed_max_price=Decimal("0.54"),
        )
        s1 = {
            "_cell_id": "ob:DOWN:30:0.40-0.54", "regime": "CHOP",
            "btc_move_pct": -0.007,
        }
        self.assertTrue(direction_conflict_shadow_base_executable(s1, prepared))
        self.assertFalse(direction_conflict_shadow_base_executable(
            {**s1, "btc_move_pct": -0.0069}, prepared,
        ))
        strict_up = {
            "_cell_id": "strict_up:UP:30:0.55-0.69", "regime": "CHOP",
        }
        prepared.average_price = Decimal("0.60")
        prepared.worst_book_price = Decimal("0.69")
        prepared.signed_max_price = Decimal("0.69")
        self.assertTrue(
            direction_conflict_shadow_base_executable(strict_up, prepared)
        )


class SubmissionSafetyTests(unittest.TestCase):
    def test_submission_unknown_is_distinct_fail_closed_error(self):
        self.assertTrue(issubclass(PredictSubmissionUnknown, Exception))

    def test_read_only_client_has_no_signing_or_submission_path(self):
        source = inspect.getsource(PredictReadOnlyClient)
        self.assertNotIn("PREDICT_SIGNER_PRIVATE_KEY", source)
        self.assertNotIn("submit_prepared_order", source)
        self.assertNotIn("session.post(", source)
        self.assertNotIn("account_address", source)


class EntryPauseTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.pause = self.root / "ENTRY_PAUSED"
        patcher = patch("predict_execution.ENTRY_PAUSE_FILE", self.pause)
        patcher.start()
        self.addCleanup(patcher.stop)

    def record(self):
        return {
            "status": "OPEN", "rule": "strict_down", "dir": "DOWN",
            "phase": 120, "elapsed_sec": 120, "mp": 0.60,
            "regime": "CHOP", "tk": 0,
            "ts": time.strftime("%Y-%m-%dT%H:%M:%S+00:00", time.gmtime()),
        }

    def test_pause_persists_across_gate_recreation_but_allows_startup(self):
        self.pause.touch()
        arm = self.root / "ARMED"
        arm.write_text("I UNDERSTAND THIS PLACES REAL PREDICT ORDERS")
        with patch("predict_execution.ARM_FILE", arm), patch(
            "predict_execution.KILL_FILE", self.root / "KILL"
        ):
            for _ in range(2):
                PredictLiveGate().require_armed(True)
                with self.assertRaisesRegex(LiveSafetyError, "entries are paused"):
                    require_new_entries_enabled()
        self.assertTrue(self.pause.exists())

    def test_unreadable_pause_status_fails_closed(self):
        with patch("predict_execution.ENTRY_PAUSE_FILE") as path:
            path.stat.side_effect = PermissionError("denied")
            self.assertTrue(new_entries_paused())

    def test_paused_signal_never_resolves_market_or_creates_intent(self):
        self.pause.touch()
        client, gate = Mock(), Mock()
        with self.assertRaisesRegex(LiveSafetyError, "entries are paused"):
            runner.process_live_record(client, gate, self.record(), explicit_live=True)
        self.assertEqual(client.mock_calls, [])
        self.assertEqual(gate.mock_calls, [])

    def test_direct_reservation_is_blocked_before_loading_state(self):
        self.pause.touch()
        gate = PredictLiveGate()
        gate.load_state = Mock()
        with patch("predict_execution.STATE_LOCK_FILE", self.root / "state.lock"):
            with self.assertRaisesRegex(LiveSafetyError, "entries are paused"):
                gate.reserve(intent_id="test", market=Mock(), policy=Mock(), signal={})
        gate.load_state.assert_not_called()

    def test_pause_during_quote_blocks_presubmit_guard_and_order(self):
        client, gate = Mock(), Mock()
        gate.risk = PilotRisk()
        gate.effective_policy.side_effect = lambda p: p
        client.resolve_market.return_value = SimpleNamespace(market_id=123)
        def quote(**kwargs):
            self.pause.touch()
            return SimpleNamespace(
                average_price=Decimal("0.60"), worst_book_price=Decimal("0.60"),
                signed_max_price=Decimal("0.62"), planned_spend_usdt=Decimal("3"),
                slippage_bps=100,
            )
        client.prepare_market_buy.side_effect = quote
        with patch.object(runner, "sanitized_quote", return_value={}):
            with self.assertRaisesRegex(LiveSafetyError, "entries are paused"):
                runner.process_live_record(client, gate, self.record(), explicit_live=True)
        client.submit_prepared_order.assert_not_called()
        gate.write_presubmit_guard.assert_not_called()
        self.assertEqual(gate.update_intent.call_args.args[1], "REJECTED")

    def test_paused_direct_submission_never_authenticates_or_posts(self):
        self.pause.touch()
        client = object.__new__(PredictClient)
        client.ensure_authenticated = Mock()
        client.session = Mock()
        with self.assertRaisesRegex(LiveSafetyError, "entries are paused"):
            client.submit_prepared_order(Mock())
        client.ensure_authenticated.assert_not_called()
        client.session.post.assert_not_called()

    def test_pause_during_authentication_blocks_final_post(self):
        client = object.__new__(PredictClient)
        client._jwt = "test-only"
        client.ensure_authenticated = Mock(side_effect=lambda **kw: self.pause.touch())
        client.session = Mock()
        with self.assertRaisesRegex(LiveSafetyError, "entries are paused"):
            client.submit_prepared_order(SimpleNamespace(body={}))
        client.session.post.assert_not_called()

    def test_unpaused_submission_keeps_existing_mocked_order_flow(self):
        client = object.__new__(PredictClient)
        client._jwt = "test-only"
        client.ensure_authenticated = Mock()
        client.session = Mock()
        client.session.post.return_value.status_code = 201
        client.session.post.return_value.json.return_value = {
            "success": True, "data": {"orderId": "test-id", "orderHash": "test-hash"},
        }
        value = client.submit_prepared_order(SimpleNamespace(body={"data": {}}))
        self.assertEqual(value["order_id"], "test-id")
        client.session.post.assert_called_once()

    def test_paused_runner_still_queues_shadows_and_reconciles_after_restart(self):
        self.pause.touch()
        source = self.root / "source.jsonl"
        source.touch()
        stop = Mock()
        stop.wait.side_effect = [False, True, False, True]
        gate, client, shadow, reconcile, ws, lock = [Mock() for _ in range(6)]
        client.account_info.return_value = {}
        client.account = "test-only"
        client.session.headers = {"x-api-key": "test-only"}
        client.category.return_value = {"markets": []}
        records = [self.record()]
        with ExitStack() as stack:
            replacements = {
                "SOURCE_LOG": source, "KILL_FILE": self.root / "KILL",
                "acquire_runner_lock": Mock(return_value=lock),
                "PredictLiveGate": Mock(return_value=gate),
                "PredictClient": Mock(return_value=client),
                "PredictShadowWorker": Mock(return_value=shadow),
                "ReconcileWorker": Mock(return_value=reconcile),
                "PredictOrderbookWS": Mock(return_value=ws),
                "read_appended_records": Mock(return_value=(records, 0)),
                "write_reports": Mock(), "append_event": Mock(),
                "process_live_record": Mock(),
            }
            for key, value in replacements.items():
                stack.enter_context(patch.object(runner, key, value))
            stack.enter_context(patch.object(runner.threading, "Event", return_value=stop))
            stack.enter_context(patch.object(runner.os_signal, "signal"))
            for _ in range(2):
                runner.run(explicit_live=True)
            runner.process_live_record.assert_not_called()
            self.assertEqual(shadow.enqueue.call_count, 2)
            shadow.enqueue.assert_called_with(records)
            self.assertEqual(reconcile.start.call_count, 2)
            self.assertEqual(shadow.start.call_count, 2)
            client.submit_prepared_order.assert_not_called()
        self.assertTrue(self.pause.exists())

    def test_report_clearly_distinguishes_pause_from_live(self):
        self.pause.touch()
        gate = Mock()
        gate.risk = PilotRisk()
        gate.load_state.return_value = {"intents": {}}
        report = self.root / "report.txt"
        with patch.object(runner, "REPORT_FILE", report), patch.object(
            runner, "SHADOW_REPORT_FILE", self.root / "shadow_report.txt"
        ), patch.object(runner, "read_shadow_rows", return_value=[]):
            runner.write_reports(gate, explicit_live=True, source_offset=0)
        text = report.read_text(encoding="utf-8-sig")
        self.assertIn("Runner mode: ENTRY_PAUSED", text)
        self.assertIn("New live entries: PAUSED (persistent)", text)


if __name__ == "__main__":
    unittest.main()
