import tempfile
import unittest
import hashlib
import hmac
import json
from decimal import Decimal
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.parse import urlencode

import btc_live_execution as live


class LiveExecutionTests(unittest.TestCase):
    def test_live_state_atomic_json_is_compact_and_round_trips(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "state.json"
            payload = {"intents": {"x": {"status": "SUBMITTING"}}, "daily_orders": 1}
            live.atomic_json(path, payload)
            encoded = path.read_text(encoding="utf-8")
            self.assertNotIn("\n", encoded)
            self.assertEqual(json.loads(encoded), payload)

    def test_quote_event_is_append_only_without_state_write(self):
        gate = live.LiveGate()
        with patch.object(live, "append_event") as append, \
                patch.object(gate, "save_state") as save:
            gate.record_quote_event("intent", quote_price="0.50")
        append.assert_called_once_with({
            "event": "QUOTED", "intent_id": "intent", "quote_price": "0.50",
        })
        save.assert_not_called()

    def test_compact_presubmit_guard_round_trips_and_clears(self):
        with tempfile.TemporaryDirectory() as folder:
            guard = Path(folder) / "presubmit.json"
            journal = Path(folder) / "journal.jsonl"
            with patch.object(live, "PRESUBMIT_GUARD_FILE", guard), \
                    patch.object(live, "JOURNAL_FILE", journal):
                gate = live.LiveGate()
                gate.record_presubmit_guard(
                    "market:ob:30", market_id="market", quote_id="quote-1",
                    amount_usdt="4.0",
                )
                loaded = gate.load_presubmit_guard()
                self.assertEqual(loaded["intent_id"], "market:ob:30")
                self.assertEqual(loaded["status"], "SUBMITTING")
                with self.assertRaises(live.LiveSafetyError):
                    gate.record_presubmit_guard("other", quote_id="quote-2")
                gate.clear_presubmit_guard("market:ob:30")
                self.assertFalse(guard.exists())

    def test_signature_matches_transmitted_parameter_order(self):
        client = live.PredictionClient("key", "secret")
        with patch.object(live.time, "time", return_value=1234.0):
            signed = client._signed({"walletAddress": "0x1", "marketId": "42"})
        signature = signed[-1][1]
        signed = signed[:-1]
        expected = hmac.new(b"secret", urlencode(signed).encode(), hashlib.sha256).hexdigest()
        self.assertEqual(signature, expected)

    def test_repeated_token_ids_are_preserved_in_signature_payload(self):
        client = live.PredictionClient("key", "secret")
        with patch.object(live.time, "time", return_value=1234.0):
            signed = client._signed([("walletAddress", "0x1"), ("tokenIds", "1"), ("tokenIds", "2")])
        self.assertEqual([value for key, value in signed if key == "tokenIds"], ["1", "2"])

    def test_credentials_placeholder_is_rejected(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "keys.env"
            path.write_text("BINANCE_API_KEY=PASTE_API_KEY_HERE\nBINANCE_SECRET_KEY=x\n", encoding="utf-8")
            with self.assertRaises(live.LiveSafetyError):
                live.load_env(path)

    def test_pilot_allows_reviewed_rule_direction_combinations(self):
        risk = live.PilotRisk()
        for policy in live.LIVE_STRATEGY_POLICIES:
            approved = risk.approve_signal(
                rule=policy.strategy[0], direction=policy.strategy[1],
                phase=policy.strategy[2],
                signal_price=(policy.signal_min + policy.signal_max) / 2,
                regime=next(iter(policy.allowed_regimes)), taker=0,
            )
            self.assertEqual(approved.policy_id, policy.policy_id)
            risk.validate_candidate(
                policy=policy,
                effective_price=(policy.signal_min + policy.signal_max) / 2,
                feed_age=1,
            )
        with self.assertRaises(live.LiveSafetyError):
            risk.approve_signal(
                rule="strict_up", direction="UP", phase=30,
                signal_price="0.75", regime="UP_TREND", taker=0,
            )
        for rule, direction, phase, price in (
            ("ob", "DOWN", 30, "0.50"),
            ("strict_up", "UP", 30, "0.60"),
        ):
            for regime in ("CHOP", "DOWN_TREND", "UP_TREND", "UNCERTAIN"):
                with self.assertRaisesRegex(live.LiveSafetyError, "allowlist"):
                    risk.approve_signal(
                        rule=rule, direction=direction, phase=phase,
                        signal_price=price, regime=regime, taker=0,
                    )

    def test_each_live_phase_uses_its_reviewed_price_band(self):
        risk = live.PilotRisk()
        cases = (
            ("strict_down", "DOWN", 60, "0.55", "UNCERTAIN", "2.0"),
            ("strict_down", "DOWN", 60, "0.69", "UNCERTAIN", "2.0"),
            ("strict_down", "DOWN", 120, "0.55", "CHOP", "3.0"),
            ("strict_down", "DOWN", 120, "0.69", "CHOP", "3.0"),
            ("ob", "UP", 120, "0.40", "CHOP", "2.0"),
            ("ob", "UP", 120, "0.54", "UNCERTAIN", "2.0"),
            ("market_ob_taker", "UP", 30, "0.55", "CHOP", "3.0"),
            ("market_ob_taker", "UP", 30, "0.69", "CHOP", "3.0"),
            ("ob", "UP", 120, "0.55", "CHOP", "2.0"),
            ("ob", "UP", 120, "0.69", "CHOP", "2.0"),
        )
        for rule, direction, phase, price, regime, stake in cases:
            policy = risk.approve_signal(
                rule=rule, direction=direction, phase=phase,
                signal_price=price, regime=regime, taker=0,
            )
            self.assertEqual(policy.stake_usdt, Decimal(stake))
            risk.validate_candidate(policy=policy, effective_price=Decimal(price), feed_age=1)
        for price in ("0.55", "0.69"):
            with self.assertRaisesRegex(live.LiveSafetyError, "allowlist"):
                risk.approve_signal(
                    rule="ob", direction="DOWN", phase=60,
                    signal_price=price, regime="DOWN_TREND", taker=0,
                )
        for rule, phase, regime in (
            ("market_ob_taker", 60, "UP_TREND"),
            ("strict_up", 60, "UP_TREND"),
        ):
            with self.assertRaisesRegex(live.LiveSafetyError, "allowlist"):
                risk.approve_signal(
                    rule=rule, direction="UP", phase=phase,
                    signal_price="0.60", regime=regime, taker=0,
                )
        s7_uncertain = risk.approve_signal(
            rule="strict_down", direction="DOWN", phase=60,
            signal_price="0.60", regime="UNCERTAIN", taker=0,
        )
        risk.validate_execution_quote(
            policy=s7_uncertain, quote_price=Decimal("0.60"),
        )
        risk.validate_execution_quote(
            policy=s7_uncertain, quote_price=Decimal("0.69"),
        )
        with self.assertRaises(live.LiveSafetyError):
            risk.validate_execution_quote(
                policy=s7_uncertain, quote_price=Decimal("0.59"),
            )
        with self.assertRaises(live.LiveSafetyError):
            risk.validate_execution_quote(
                policy=s7_uncertain, quote_price=Decimal("0.70"),
            )
        for rule, direction, phase, price in (
                ("market_ob_taker", "UP", 30, "0.75"),
                ("market_ob_taker", "UP", 30, "0.54"),
                ("ob", "DOWN", 30, "0.39"),
                ("ob", "DOWN", 30, "0.55"),
                ("ob", "DOWN", 60, "0.39"),
                ("ob", "DOWN", 60, "0.40"),
                ("ob", "DOWN", 60, "0.54"),
                 ("ob", "DOWN", 60, "0.70"),
                 ("ob", "DOWN", 120, "0.39"),
                 ("ob", "DOWN", 120, "0.55"),
                ("strict_up", "UP", 30, "0.54"),
                ("strict_up", "UP", 30, "0.70"),
                ("strict_up", "UP", 60, "0.54"),
                ("strict_up", "UP", 60, "0.70"),
                ("market_ob_taker", "DOWN", 30, "0.70"),
                ("market_ob_taker", "DOWN", 60, "0.60"),
                ("strict_down", "DOWN", 120, "0.54"),
                ("strict_down", "DOWN", 120, "0.70"),
                ("strict_down", "DOWN", 30, "0.75"),
                ("strict_down", "DOWN", 60, "0.75"),
                 ("market_ob_taker", "UP", 60, "0.54"),
                 ("market_ob_taker", "UP", 60, "0.70"),
                ("ob", "UP", 30, "0.39"),
                ("ob", "UP", 30, "0.70"),
                ("ob", "UP", 60, "0.19"),
                ("ob", "UP", 60, "0.20"),
                ("ob", "UP", 60, "0.39"),
                ("ob", "UP", 60, "0.55"),
                ("ob", "UP", 60, "0.69"),
                ("ob", "UP", 60, "0.70"),
                ("ob", "UP", 60, "0.80"),
                ("ob", "UP", 60, "0.81")):
            with self.assertRaises(live.LiveSafetyError):
                risk.policy_for_signal(
                    rule=rule, direction=direction, phase=phase, signal_price=price)

    def test_s3_is_live_only_in_chop(self):
        risk = live.PilotRisk()
        risk.approve_signal(
            rule="strict_down", direction="DOWN", phase=120,
            signal_price="0.60", regime="CHOP", taker=0,
        )
        for regime in ("UP_TREND", "DOWN_TREND", "UNCERTAIN", ""):
            with self.assertRaises(live.LiveSafetyError):
                risk.approve_signal(
                    rule="strict_down", direction="DOWN", phase=120,
                    signal_price="0.60", regime=regime, taker=0,
                )

    def test_signal_context_gates_are_fail_closed(self):
        risk = live.PilotRisk()
        for price in ("0.60", "0.75"):
            for regime in ("UP_TREND", "DOWN_TREND", "CHOP", "UNCERTAIN", ""):
                if price == "0.60" and regime == "CHOP":
                    self.assertEqual(risk.validate_signal_context(
                        rule="market_ob_taker", direction="UP", phase=30,
                        signal_price=price, regime=regime, taker=75, btc_move_pct=0,
                    ).stake_usdt, Decimal("3.0"))
                    continue
                with self.assertRaises(live.LiveSafetyError):
                    risk.validate_signal_context(
                        rule="market_ob_taker", direction="UP", phase=30,
                        signal_price=price, regime=regime, taker=75, btc_move_pct=0,
                    )

        for regime in ("CHOP", "DOWN_TREND", "UP_TREND", "UNCERTAIN", ""):
            with self.assertRaises(live.LiveSafetyError):
                risk.validate_signal_context(
                        rule="ob", direction="DOWN", phase=30,
                        signal_price="0.50", regime=regime, taker=0, btc_move_pct=-0.007,
                )

        for regime in ("CHOP", "UP_TREND", "DOWN_TREND", "UNCERTAIN", ""):
            with self.assertRaisesRegex(live.LiveSafetyError, "allowlist"):
                risk.validate_signal_context(
                    rule="ob", direction="DOWN", phase=120,
                    signal_price="0.50", regime=regime, taker=0,
                    btc_move_pct=0, regime_chg_5m=0.001,
                )

        risk.validate_signal_context(
            rule="strict_down", direction="DOWN", phase=120,
            signal_price="0.60", regime="CHOP", taker=-25, btc_move_pct=0,
        )
        for regime in ("UP_TREND", "DOWN_TREND", "UNCERTAIN", ""):
            with self.assertRaises(live.LiveSafetyError):
                risk.validate_signal_context(
                    rule="strict_down", direction="DOWN", phase=120,
                    signal_price="0.60", regime=regime, taker=-25, btc_move_pct=0,
                )

        risk.validate_signal_context(
            rule="strict_down", direction="DOWN", phase=60,
            signal_price="0.60", regime="UNCERTAIN", taker=-25, btc_move_pct=0,
        )
        for regime in ("CHOP", "UP_TREND", "DOWN_TREND", ""):
            with self.assertRaises(live.LiveSafetyError):
                risk.validate_signal_context(
                    rule="strict_down", direction="DOWN", phase=60,
                    signal_price="0.60", regime=regime, taker=-25, btc_move_pct=0,
                )

        for regime, taker in (("UP_TREND", 0), ("DOWN_TREND", 0),
                              ("UNCERTAIN", 0), ("", 0)):
            with self.assertRaises(live.LiveSafetyError):
                risk.validate_signal_context(
                    rule="ob", direction="DOWN", phase=60,
                    signal_price="0.50", regime=regime, taker=taker, btc_move_pct=-0.01,
                )
        with self.assertRaises(live.LiveSafetyError):
            risk.validate_signal_context(
                rule="ob", direction="DOWN", phase=60,
                signal_price="0.50", regime="CHOP", taker=50, btc_move_pct=-0.01,
            )

        for regime in ("", "CHOP", "UP_TREND", "DOWN_TREND", "UNCERTAIN"):
            with self.assertRaises(live.LiveSafetyError):
                risk.validate_signal_context(
                    rule="ob", direction="DOWN", phase=60,
                    signal_price="0.60", regime=regime, taker=50, btc_move_pct=-0.01,
                )

        for regime in ("CHOP", "UNCERTAIN", "UP_TREND", "DOWN_TREND", ""):
            with self.assertRaises(live.LiveSafetyError):
                risk.validate_signal_context(
                    rule="strict_up", direction="UP", phase=30,
                    signal_price="0.60", regime=regime, taker=0, btc_move_pct=0,
                )
        for regime in ("CHOP", "UNCERTAIN", "UP_TREND", "DOWN_TREND", ""):
            with self.assertRaises(live.LiveSafetyError):
                risk.validate_signal_context(
                    rule="ob", direction="UP", phase=60,
                    signal_price="0.50", regime=regime, taker=0, btc_move_pct=0,
                )
        for regime in ("CHOP", "UNCERTAIN"):
            policy = risk.validate_signal_context(
                rule="ob", direction="UP", phase=120,
                signal_price="0.50", regime=regime, taker=0, btc_move_pct=0,
                orderbook_strength=90,
            )
            self.assertEqual(policy.stake_usdt, live.Decimal("2.0"))
            self.assertEqual(policy.orderbook_min, live.Decimal("90"))
            for strength in (89.9, None, "nan", "inf"):
                with self.assertRaises(live.LiveSafetyError):
                    risk.validate_signal_context(
                        rule="ob", direction="UP", phase=120,
                        signal_price="0.50", regime=regime, taker=0,
                        btc_move_pct=0, orderbook_strength=strength,
                    )
        for regime in ("UP_TREND", "DOWN_TREND", ""):
            with self.assertRaises(live.LiveSafetyError):
                risk.validate_signal_context(
                    rule="ob", direction="UP", phase=120,
                    signal_price="0.50", regime=regime, taker=0, btc_move_pct=0,
                )

        with self.assertRaisesRegex(live.LiveSafetyError, "allowlist"):
            risk.validate_signal_context(
                rule="ob", direction="DOWN", phase=120,
                signal_price="0.50", regime="UNCERTAIN", taker=0,
                btc_move_pct=0, regime_chg_5m=0,
            )
        for regime in ("UP_TREND", "UNCERTAIN", "DOWN_TREND", "CHOP", ""):
            with self.assertRaises(live.LiveSafetyError):
                risk.validate_signal_context(
                    rule="market_ob_taker", direction="UP", phase=60,
                    signal_price="0.60", regime=regime, taker=0, btc_move_pct=0,
                )
        for regime in ("UP_TREND", "UNCERTAIN", "DOWN_TREND", "CHOP", ""):
            with self.assertRaises(live.LiveSafetyError):
                risk.validate_signal_context(
                    rule="strict_up", direction="UP", phase=60,
                    signal_price="0.60", regime=regime, taker=0, btc_move_pct=0,
                )
        for price in ("0.40", "0.54", "0.55", "0.69"):
            for regime in ("UP_TREND", "DOWN_TREND", "CHOP", "UNCERTAIN", ""):
                with self.assertRaises(live.LiveSafetyError):
                    risk.validate_signal_context(
                        rule="ob", direction="UP", phase=30,
                        signal_price=price, regime=regime, taker=0, btc_move_pct=0,
                    )

        for move in (-0.0069, -0.007):
            with self.assertRaisesRegex(live.LiveSafetyError, "allowlist"):
                risk.validate_signal_context(
                    rule="ob", direction="DOWN", phase=30, signal_price="0.50",
                    regime="CHOP", taker=0, btc_move_pct=move,
                )
        with self.assertRaisesRegex(live.LiveSafetyError, "allowlist"):
            risk.validate_signal_context(
                rule="ob", direction="DOWN", phase=60, signal_price="0.60",
                regime="DOWN_TREND", taker=0, btc_move_pct=-0.0069,
            )
        with self.assertRaisesRegex(live.LiveSafetyError, "allowlist"):
            risk.validate_signal_context(
                rule="ob", direction="DOWN", phase=60, signal_price="0.60",
                regime="DOWN_TREND", taker=0, btc_move_pct=-0.007,
            )


    def test_source_signal_price_must_match_the_approved_band(self):
        risk = live.PilotRisk()
        for price in ("0.55", "0.69"):
            self.assertEqual(risk.validate_signal_price(
                rule="market_ob_taker", direction="UP", phase=30, signal_price=price,
            ).stake_usdt, Decimal("3.0"))
        for price in ("0.54", "0.70", "0.75"):
            with self.assertRaises(live.LiveSafetyError):
                risk.validate_signal_price(
                    rule="market_ob_taker", direction="UP", phase=30, signal_price=price
                )
        for price in ("0.40", "0.54"):
            with self.assertRaises(live.LiveSafetyError):
                risk.validate_signal_price(
                    rule="ob", direction="DOWN", phase=30, signal_price=price
                )
        for price in ("0.40", "0.50", "0.54"):
            with self.assertRaisesRegex(live.LiveSafetyError, "allowlist"):
                risk.validate_signal_price(
                    rule="ob", direction="DOWN", phase=120, signal_price=price
                )
        for price in ("0.33", "0.54", "0.70", None, "NaN"):
            with self.assertRaises(live.LiveSafetyError):
                risk.validate_signal_price(
                    rule="strict_down", direction="DOWN", phase=120, signal_price=price
                )

    def test_strategy_specific_stakes_and_market_cap(self):
        risk = live.PilotRisk()
        self.assertEqual(risk.stake_for(
            rule="market_ob_taker", direction="UP", phase=30,
            signal_price="0.60", regime="CHOP", taker=0,
        ), Decimal("3.0"))
        self.assertEqual(risk.stake_for(
            rule="ob", direction="UP", phase=120,
            signal_price="0.60", regime="CHOP", taker=0,
        ), Decimal("2.0"))
        for price, regime in (("0.60", "UNCERTAIN"), ("0.75", "UP_TREND")):
            with self.assertRaises(live.LiveSafetyError):
                risk.stake_for(rule="market_ob_taker", direction="UP", phase=30,
                               signal_price=price, regime=regime, taker=0)
        with self.assertRaises(live.LiveSafetyError):
            risk.stake_for(rule="ob", direction="DOWN", phase=60,
                           signal_price="0.50", regime="CHOP", taker=0)
        with self.assertRaises(live.LiveSafetyError):
            risk.stake_for(rule="ob", direction="DOWN", phase=30,
                           signal_price="0.50", regime="CHOP", taker=0)
        with self.assertRaisesRegex(live.LiveSafetyError, "allowlist"):
            risk.stake_for(rule="ob", direction="DOWN", phase=120,
                           signal_price="0.50", regime="UNCERTAIN", taker=0)
        self.assertEqual(
            risk.stake_for(rule="strict_down", direction="DOWN", phase=60,
                           signal_price="0.60", regime="UNCERTAIN", taker=0),
            Decimal("2.0"),
        )
        with self.assertRaises(live.LiveSafetyError):
            risk.stake_for(rule="ob", direction="DOWN", phase=120,
                           signal_price="0.50", regime="CHOP", taker=0)
        with self.assertRaises(live.LiveSafetyError):
            risk.stake_for(rule="market_ob_taker", direction="UP", phase=60,
                           signal_price="0.60", regime="UP_TREND", taker=0)
        self.assertEqual(
            risk.stake_for(rule="strict_down", direction="DOWN", phase=120,
                           signal_price="0.60", regime="CHOP", taker=0),
            Decimal("3.0"),
        )
        for regime in ("UNCERTAIN", "DOWN_TREND", "UP_TREND"):
            with self.assertRaises(live.LiveSafetyError):
                risk.stake_for(rule="strict_down", direction="DOWN", phase=120,
                               signal_price="0.60", regime=regime, taker=0)
        with self.assertRaises(live.LiveSafetyError):
            risk.stake_for(rule="market_ob_taker", direction="DOWN", phase=30,
                           signal_price="0.75", regime="UP_TREND", taker=0)
        with self.assertRaises(live.LiveSafetyError):
            risk.stake_for(rule="strict_up", direction="UP", phase=30,
                           signal_price="0.75", regime="UP_TREND", taker=0)
        for regime in ("CHOP", "UNCERTAIN"):
            with self.assertRaises(live.LiveSafetyError):
                risk.stake_for(rule="strict_up", direction="UP", phase=30,
                               signal_price="0.60", regime=regime, taker=0)
        with self.assertRaises(live.LiveSafetyError):
            risk.stake_for(rule="strict_up", direction="UP", phase=60,
                           signal_price="0.60", regime="UP_TREND", taker=0)
        with self.assertRaises(live.LiveSafetyError):
            risk.stake_for(rule="ob", direction="UP", phase=30,
                           signal_price="0.50", regime="UP_TREND", taker=0)
        for regime in ("CHOP", "UNCERTAIN"):
            with self.assertRaises(live.LiveSafetyError):
                risk.stake_for(rule="ob", direction="UP", phase=60,
                               signal_price="0.50", regime=regime, taker=0)
            self.assertEqual(
                risk.stake_for(rule="ob", direction="UP", phase=120,
                               signal_price="0.50", regime=regime, taker=0),
                Decimal("2.0"),
            )
        self.assertEqual(risk.maximum_order_amount_usdt, Decimal("3.0"))
        self.assertEqual(risk.max_market_exposure_usdt, Decimal("48.0"))

    def test_gate_is_locked_without_explicit_live(self):
        with self.assertRaises(live.LiveSafetyError):
            live.LiveGate().require_armed(False)

    def test_gate_requires_exact_arm_phrase(self):
        with tempfile.TemporaryDirectory() as folder:
            arm = Path(folder) / "arm"
            kill = Path(folder) / "kill"
            with patch.object(live, "ARM_FILE", arm), patch.object(live, "KILL_FILE", kill):
                arm.write_text("wrong", encoding="utf-8")
                with self.assertRaises(live.LiveSafetyError):
                    live.LiveGate().require_armed(True)
                arm.write_text(live.ARM_PHRASE, encoding="utf-8")
                live.LiveGate().require_armed(True)
                kill.touch()
                with self.assertRaises(live.LiveSafetyError):
                    live.LiveGate().require_armed(True)

    def test_state_changing_network_timeout_is_unknown(self):
        client = live.PredictionClient("key", "secret")
        with patch.object(client.session, "post", side_effect=live.requests.Timeout("timeout")):
            with self.assertRaises(live.SubmissionUnknown):
                client.request("POST", "/danger", {}, state_changing=True)

    def test_state_changing_non_json_response_is_unknown(self):
        client = live.PredictionClient("key", "secret")
        response = Mock(status_code=200)
        response.json.side_effect = ValueError("not json")
        with patch.object(client.session, "post", return_value=response):
            with self.assertRaises(live.SubmissionUnknown):
                client.request("POST", "/danger", {}, state_changing=True)

    def test_prediction_client_reuses_explicit_proxy_session(self):
        proxy = "http://127.0.0.1:7897"
        client = live.PredictionClient("key", "secret", proxy=proxy)
        self.assertFalse(client.session.trust_env)
        self.assertEqual(client.session.proxies["http"], proxy)
        self.assertEqual(client.session.proxies["https"], proxy)
        self.assertEqual(client.session.headers["X-MBX-APIKEY"], "key")

        response = Mock(status_code=200)
        response.json.return_value = {"ok": True}
        with patch.object(client.session, "get", return_value=response) as request:
            self.assertEqual(client.request("GET", "/first"), {"ok": True})
            self.assertEqual(client.request("GET", "/second"), {"ok": True})
        self.assertEqual(request.call_count, 2)

    def test_configured_wallet_must_match_exactly(self):
        wallets = [
            {"walletId": "one", "walletAddress": "0xAAA"},
            {"walletId": "two", "walletAddress": "0xBBB"},
        ]
        selected = live.select_wallet(
            wallets,
            {"BINANCE_PREDICTION_WALLET_ID": "two",
             "BINANCE_PREDICTION_WALLET_ADDRESS": "0xbbb"},
        )
        self.assertEqual(selected["walletId"], "two")
        with self.assertRaises(live.LiveSafetyError):
            live.select_wallet(wallets, {})
        with self.assertRaises(live.LiveSafetyError):
            live.select_wallet(wallets, {"BINANCE_PREDICTION_WALLET_ID": "missing"})

    def test_payment_options_require_enabled_prefunded_balance(self):
        valid = {"items": [
            {"accountType": "CeDeFi", "availableBalanceDisplay": "100", "enabled": True},
            {"accountType": "SPOT", "availableBalanceDisplay": "10", "enabled": True},
        ]}
        live.validate_payment_options(valid, "SPOT", Decimal("2"))
        low = json.loads(json.dumps(valid))
        low["items"][0]["availableBalanceDisplay"] = "1"
        with self.assertRaises(live.LiveSafetyError):
            live.validate_payment_options(low, "SPOT", Decimal("2"))
        with self.assertRaises(live.LiveSafetyError):
            live.validate_payment_options(valid, "FUNDING", Decimal("2"))

    def test_duplicate_intent_is_blocked(self):
        with tempfile.TemporaryDirectory() as folder:
            state = Path(folder) / "state.json"
            journal = Path(folder) / "journal.jsonl"
            lock = Path(folder) / "state.lock"
            with patch.object(live, "STATE_FILE", state), patch.object(live, "STATE_LOCK_FILE", lock), patch.object(live, "JOURNAL_FILE", journal):
                gate = live.LiveGate()
                gate.reserve_intent("market:strict_down:60")
                with self.assertRaises(live.LiveSafetyError):
                    gate.reserve_intent("market:strict_down:60")

    def test_same_market_dedup_is_atomic_and_releases_terminal_orders(self):
        with tempfile.TemporaryDirectory() as folder:
            state = Path(folder) / "state.json"
            journal = Path(folder) / "journal.jsonl"
            lock = Path(folder) / "state.lock"
            with patch.object(live, "STATE_FILE", state), \
                    patch.object(live, "STATE_LOCK_FILE", lock), \
                    patch.object(live, "JOURNAL_FILE", journal):
                gate = live.LiveGate()
                gate.reserve_intent(
                    "m:s3:first", market_id="m", amount_usdt=Decimal("3"),
                    rule="strict_down", direction="DOWN", phase=120,
                    signal_price="0.60", signal_regime="CHOP", signal_taker=0,
                )
                gate.update_intent("m:s3:first", "FILLED", filled_usdt="2")
                with self.assertRaisesRegex(live.LiveSafetyError, "distinct-policy"):
                    gate.reserve_intent(
                        "m:s7:second", market_id="m", amount_usdt=Decimal("2"),
                        rule="strict_down", direction="DOWN", phase=60,
                        signal_price="0.60", signal_regime="UNCERTAIN", signal_taker=0,
                    )
                gate.update_intent("m:s3:first", "ORDER_TERMINAL")
                gate.reserve_intent(
                    "m:new:60", market_id="m", amount_usdt=Decimal("2"),
                    rule="strict_down", direction="DOWN", phase=60,
                    signal_price="0.60", signal_regime="UNCERTAIN", signal_taker=0,
                )
                intents = gate.load_state()["intents"]
                self.assertEqual(intents["m:new:60"]["entry_role"], "PRIMARY")


    def test_s3_reserves_only_in_chop(self):
        with tempfile.TemporaryDirectory() as folder:
            state = Path(folder) / "state.json"
            journal = Path(folder) / "journal.jsonl"
            lock = Path(folder) / "state.lock"
            with patch.object(live, "STATE_FILE", state), \
                    patch.object(live, "STATE_LOCK_FILE", lock), \
                    patch.object(live, "JOURNAL_FILE", journal):
                gate = live.LiveGate()
                gate.reserve_intent(
                    "m:strict:120:chop", market_id="m", amount_usdt=Decimal("3"),
                    rule="strict_down", direction="DOWN", phase=120,
                    signal_price="0.60", signal_regime="CHOP", signal_taker=0,
                )
                gate.update_intent("m:strict:120:chop", "REJECTED")
                with self.assertRaises(live.LiveSafetyError):
                    gate.reserve_intent(
                        "m:strict:120:uncertain", market_id="m", amount_usdt=Decimal("2"),
                        rule="strict_down", direction="DOWN", phase=120,
                        signal_price="0.60", signal_regime="UNCERTAIN", signal_taker=0,
                    )
                self.assertEqual(
                    gate.load_state()["intents"]["m:strict:120:chop"]["status"],
                    "REJECTED",
                )


    def test_paused_s5_never_reserves_live_capital(self):
        with tempfile.TemporaryDirectory() as folder:
            state = Path(folder) / "state.json"
            with patch.object(live, "STATE_FILE", state), \
                    patch.object(live, "STATE_LOCK_FILE", Path(folder) / "state.lock"), \
                    patch.object(live, "JOURNAL_FILE", Path(folder) / "journal.jsonl"):
                gate = live.LiveGate()
                for regime in ("CHOP", "UNCERTAIN", "UP_TREND", "DOWN_TREND", ""):
                    with self.assertRaisesRegex(live.LiveSafetyError, "allowlist"):
                        gate.reserve_intent(
                            "m:s5:"+regime, market_id="m", amount_usdt=Decimal("2"),
                            rule="ob", direction="DOWN", phase=120,
                            signal_price="0.50", signal_regime=regime,
                            signal_taker=0,
                        )
                self.assertEqual(gate.load_state()["intents"], {})

    def test_single_policy_still_obeys_total_market_exposure_cap(self):
        with tempfile.TemporaryDirectory() as folder:
            state = Path(folder) / "state.json"
            journal = Path(folder) / "journal.jsonl"
            lock = Path(folder) / "state.lock"
            with patch.object(live, "STATE_FILE", state), \
                    patch.object(live, "STATE_LOCK_FILE", lock), \
                    patch.object(live, "JOURNAL_FILE", journal):
                gate = live.LiveGate(live.PilotRisk(
                    max_market_exposure_usdt=Decimal("1")
                ))
                with self.assertRaisesRegex(live.LiveSafetyError, "exceed 1"):
                    gate.reserve_intent(
                        "m:ob:120", market_id="m", rule="strict_down", direction="DOWN",
                        phase=120, signal_price="0.60", signal_regime="CHOP",
                        signal_taker=0,
                    )


    def test_no_second_live_order_is_allowed(self):
        with tempfile.TemporaryDirectory() as folder:
            state = Path(folder) / "state.json"
            journal = Path(folder) / "journal.jsonl"
            lock = Path(folder) / "state.lock"
            with patch.object(live, "STATE_FILE", state), \
                    patch.object(live, "STATE_LOCK_FILE", lock), \
                    patch.object(live, "JOURNAL_FILE", journal):
                gate = live.LiveGate()
                gate.reserve_intent(
                    "m:s3:first", market_id="m", amount_usdt=Decimal("3"),
                    rule="strict_down", direction="DOWN", phase=120,
                    signal_price="0.60", signal_regime="CHOP", signal_taker=0,
                )
                gate.update_intent("m:s3:first", "FILLED", filled_usdt="2")
                with self.assertRaisesRegex(live.LiveSafetyError, "distinct-policy"):
                    gate.reserve_intent(
                        "m:s7:second", market_id="m", amount_usdt=Decimal("2"),
                        rule="strict_down", direction="DOWN", phase=60,
                        signal_price="0.60", signal_regime="UNCERTAIN", signal_taker=0,
                    )


    def test_s4_and_s6_are_shadow_only(self):
        with tempfile.TemporaryDirectory() as folder:
            state = Path(folder) / "state.json"
            journal = Path(folder) / "journal.jsonl"
            lock = Path(folder) / "state.lock"
            with patch.object(live, "STATE_FILE", state), \
                    patch.object(live, "STATE_LOCK_FILE", lock), \
                    patch.object(live, "JOURNAL_FILE", journal):
                gate = live.LiveGate()
                with self.assertRaisesRegex(live.LiveSafetyError, "allowlist"):
                    gate.reserve_intent(
                        "m1:ob:60", market_id="m1", amount_usdt=Decimal("2"),
                        rule="ob", direction="DOWN", phase=60,
                        signal_price="0.50", signal_regime="CHOP", signal_taker=0,
                    )
                for regime in ("CHOP", "UP_TREND", "DOWN_TREND", "UNCERTAIN"):
                    with self.assertRaises(live.LiveSafetyError):
                        gate.reserve_intent(
                            f"m3:ob:60:{regime}", market_id="m3", amount_usdt=Decimal("2"),
                            rule="ob", direction="DOWN", phase=60,
                            signal_price="0.60", signal_regime=regime, signal_taker=0,
                        )
                intents = gate.load_state()["intents"]
                self.assertNotIn("m1:ob:60", intents)
                self.assertEqual(intents, {})

    def test_s3_is_live_only_for_chop(self):
        with tempfile.TemporaryDirectory() as folder:
            state = Path(folder) / "state.json"
            journal = Path(folder) / "journal.jsonl"
            lock = Path(folder) / "state.lock"
            with patch.object(live, "STATE_FILE", state), \
                    patch.object(live, "STATE_LOCK_FILE", lock), \
                    patch.object(live, "JOURNAL_FILE", journal):
                gate = live.LiveGate()
                gate.reserve_intent(
                    "m:strict_down:120:CHOP", market_id="m",
                    amount_usdt=Decimal("3"), rule="strict_down",
                    direction="DOWN", phase=120, signal_price="0.60",
                    signal_regime="CHOP", signal_taker=0,
                )
                gate.update_intent("m:strict_down:120:CHOP", "REJECTED")
                for regime in ("UP_TREND", "DOWN_TREND", "UNCERTAIN", ""):
                    with self.assertRaises(live.LiveSafetyError):
                        gate.reserve_intent(
                            f"m:strict_down:120:{regime}", market_id="m",
                            amount_usdt=Decimal("2"), rule="strict_down",
                            direction="DOWN", phase=120, signal_price="0.60",
                            signal_regime=regime, signal_taker=0,
                        )


    def test_same_market_rejects_distinct_live_policies(self):
        with tempfile.TemporaryDirectory() as folder:
            state = Path(folder) / "state.json"
            journal = Path(folder) / "journal.jsonl"
            lock = Path(folder) / "state.lock"
            with patch.object(live, "STATE_FILE", state), \
                    patch.object(live, "STATE_LOCK_FILE", lock), \
                    patch.object(live, "JOURNAL_FILE", journal):
                gate = live.LiveGate()
                gate.reserve_intent(
                    "m:s3", market_id="m", rule="strict_down", direction="DOWN",
                    phase=120, signal_price="0.60", signal_regime="CHOP",
                    signal_taker=0,
                )
                gate.update_intent("m:s3", "FILLED", filled_usdt="2")
                with self.assertRaisesRegex(live.LiveSafetyError, "distinct-policy"):
                    gate.reserve_intent(
                        "m:s7", market_id="m", rule="strict_down", direction="DOWN",
                        phase=60, signal_price="0.60", signal_regime="UNCERTAIN",
                        signal_taker=0,
                    )


    def test_s1_is_rejected_even_below_the_hard_cap(self):
        with tempfile.TemporaryDirectory() as folder:
            state = Path(folder) / "state.json"
            journal = Path(folder) / "journal.jsonl"
            lock = Path(folder) / "state.lock"
            with patch.object(live, "STATE_FILE", state), \
                    patch.object(live, "STATE_LOCK_FILE", lock), \
                    patch.object(live, "JOURNAL_FILE", journal):
                gate = live.LiveGate()
                gate.reserve_intent(
                    "m:s3", market_id="m", amount_usdt=Decimal("3"),
                    rule="strict_down", direction="DOWN", phase=120,
                    signal_price="0.60", signal_regime="CHOP", signal_taker=0,
                )
                gate.update_intent("m:s3", "FILLED", filled_usdt="2")
                with self.assertRaisesRegex(live.LiveSafetyError, "allowlist"):
                    gate.reserve_intent(
                        "m:s1", market_id="other", amount_usdt=Decimal("2"),
                        rule="ob", direction="DOWN", phase=30,
                        signal_price="0.50", signal_regime="DOWN_TREND", signal_taker=0,
                        signal_btc_move_pct="-0.01",
                    )


    def test_s7_is_exclusive_with_s3_on_the_same_market(self):
        for existing_phase, existing_regime in ((120, "CHOP"),):
            with self.subTest(existing_phase=existing_phase), tempfile.TemporaryDirectory() as folder:
                state = Path(folder) / "state.json"
                journal = Path(folder) / "journal.jsonl"
                lock = Path(folder) / "state.lock"
                with patch.object(live, "STATE_FILE", state), \
                        patch.object(live, "STATE_LOCK_FILE", lock), \
                        patch.object(live, "JOURNAL_FILE", journal):
                    gate = live.LiveGate()
                    gate.reserve_intent(
                        "m:existing", market_id="m", rule="strict_down", direction="DOWN",
                        phase=existing_phase, signal_price="0.60",
                        signal_regime=existing_regime, signal_taker=0,
                        signal_btc_move_pct="-0.01",
                    )
                    gate.update_intent("m:existing", "FILLED", filled_usdt="2")
                    with self.assertRaisesRegex(live.LiveSafetyError, "distinct-policy"):
                        gate.reserve_intent(
                            "m:s7", market_id="m", rule="strict_down",
                            direction="DOWN", phase=60, signal_price="0.60",
                            signal_regime="UNCERTAIN", signal_taker=0,
                        )


    def test_market_ob_taker_up60_is_shadow_only(self):
        with self.assertRaisesRegex(live.LiveSafetyError, "allowlist"):
            live.PilotRisk().stake_for(
                rule="market_ob_taker", direction="UP", phase=60,
                signal_price="0.60", regime="UP_TREND", taker=0,
            )

    def test_strict_up_60_is_shadow_only(self):
        with self.assertRaisesRegex(live.LiveSafetyError, "allowlist"):
            live.PilotRisk().stake_for(
                rule="strict_up", direction="UP", phase=60,
                signal_price="0.60", regime="UP_TREND", taker=0,
            )

    def test_demoted_up_direction_is_shadow_only(self):
        with tempfile.TemporaryDirectory() as folder:
            state = Path(folder) / "state.json"
            journal = Path(folder) / "journal.jsonl"
            lock = Path(folder) / "state.lock"
            with patch.object(live, "STATE_FILE", state), \
                    patch.object(live, "STATE_LOCK_FILE", lock), \
                    patch.object(live, "JOURNAL_FILE", journal):
                gate = live.LiveGate()
                with self.assertRaisesRegex(live.LiveSafetyError, "allowlist|tier"):
                    gate.reserve_intent(
                        "m:up:30", market_id="m", amount_usdt=Decimal("2"),
                        rule="market_ob_taker", direction="UP", phase=30,
                        signal_price="0.72", signal_regime="UP_TREND", signal_taker=75,
                    )

    def test_strict_up_30_is_shadow_only(self):
        risk = live.PilotRisk()
        for regime in ("CHOP", "UNCERTAIN", "UP_TREND", "DOWN_TREND"):
            with self.assertRaisesRegex(live.LiveSafetyError, "allowlist"):
                risk.stake_for(
                    rule="strict_up", direction="UP", phase=30,
                    signal_price="0.60", regime=regime, taker=0,
                )

    def test_ob_up_30_is_not_in_live_allowlist(self):
        risk = live.PilotRisk()
        for price in ("0.40", "0.54", "0.55", "0.69"):
            with self.assertRaisesRegex(live.LiveSafetyError, "allowlist"):
                risk.stake_for(
                    rule="ob", direction="UP", phase=30,
                    signal_price=price, regime="UP_TREND", taker=0,
                )

    def test_unreviewed_same_direction_second_order_is_blocked(self):
        with tempfile.TemporaryDirectory() as folder:
            state = Path(folder) / "state.json"
            journal = Path(folder) / "journal.jsonl"
            lock = Path(folder) / "state.lock"
            with patch.object(live, "STATE_FILE", state), \
                    patch.object(live, "STATE_LOCK_FILE", lock), \
                    patch.object(live, "JOURNAL_FILE", journal):
                gate = live.LiveGate()
                gate.reserve_intent(
                    "m:s3:first", market_id="m", amount_usdt=Decimal("3"),
                    rule="strict_down", direction="DOWN", phase=120,
                    signal_price="0.60", signal_regime="CHOP", signal_taker=0,
                )
                with self.assertRaisesRegex(live.LiveSafetyError, "distinct-policy"):
                    gate.reserve_intent(
                        "m:s7:second", market_id="m", amount_usdt=Decimal("2"),
                        rule="strict_down", direction="DOWN", phase=60,
                        signal_price="0.60", signal_regime="UNCERTAIN", signal_taker=0,
                    )


    def test_order_and_settlement_counters_are_idempotent(self):
        with tempfile.TemporaryDirectory() as folder:
            state = Path(folder) / "state.json"
            lock = Path(folder) / "state.lock"
            journal = Path(folder) / "journal.jsonl"
            with patch.object(live, "STATE_FILE", state), patch.object(live, "STATE_LOCK_FILE", lock), patch.object(live, "JOURNAL_FILE", journal):
                gate = live.LiveGate()
                gate.reserve_intent("x")
                gate.record_order_accepted("x", "123")
                gate.record_order_accepted("x", "123")
                gate.record_settlement("x", Decimal("-2"), False)
                gate.record_settlement("x", Decimal("-2"), False)
                result = gate.load_state()
                self.assertEqual(result["daily_orders"], 1)
                self.assertEqual(result["daily_realized_pnl"], "-2")
                self.assertEqual(result["consecutive_losses"], 1)

    def test_account_statistics_do_not_block_new_intents(self):
        with tempfile.TemporaryDirectory() as folder:
            state = Path(folder) / "state.json"
            lock = Path(folder) / "state.lock"
            journal = Path(folder) / "journal.jsonl"
            state.write_text(json.dumps({"utc_date": "2000-01-01", "daily_orders": 999,
                                         "daily_realized_pnl": "-999", "consecutive_losses": 999,
                                         "intents": {}}), encoding="utf-8")
            with patch.object(live, "STATE_FILE", state), patch.object(live, "STATE_LOCK_FILE", lock), patch.object(live, "JOURNAL_FILE", journal):
                gate = live.LiveGate()
                gate.reserve_intent("new-market:strict_down:60")
                self.assertIn("new-market:strict_down:60", gate.load_state()["intents"])

    def test_daily_rollover_preserves_unfinished_intents(self):
        with tempfile.TemporaryDirectory() as folder:
            state = Path(folder) / "state.json"
            state.write_text(json.dumps({"utc_date": "2000-01-01", "daily_orders": 9,
                                         "daily_realized_pnl": "-1", "consecutive_losses": 2,
                                         "intents": {"x": {"status": "FILLED"}}}), encoding="utf-8")
            with patch.object(live, "STATE_FILE", state):
                result = live.LiveGate().load_state()
                self.assertIn("x", result["intents"])
                self.assertEqual(result["daily_orders"], 0)
                self.assertEqual(result["consecutive_losses"], 2)

    def test_uncertain_submission_activates_kill_switch(self):
        with tempfile.TemporaryDirectory() as folder:
            state = Path(folder) / "state.json"
            lock = Path(folder) / "state.lock"
            journal = Path(folder) / "journal.jsonl"
            kill = Path(folder) / "kill"
            with patch.object(live, "STATE_FILE", state), patch.object(live, "STATE_LOCK_FILE", lock), patch.object(live, "JOURNAL_FILE", journal), patch.object(live, "KILL_FILE", kill):
                gate = live.LiveGate()
                gate.reserve_intent("x")
                gate.record_submission_unknown("x", "timeout")
                self.assertTrue(kill.exists())


if __name__ == "__main__":
    unittest.main()
