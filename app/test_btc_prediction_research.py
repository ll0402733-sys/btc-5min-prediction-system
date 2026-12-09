import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import btc_live_execution as live
import btc_5min_logger as logger
import btc_prediction_bot as bot


class ResearchCandidateTests(unittest.TestCase):
    def test_market_poll_accelerates_only_near_signal_nodes(self):
        original=bot.st.mkt
        try:
            bot.st.mkt={"start_ts":1000.0}
            self.assertEqual(bot.market_poll_delay(1010.0),10.0)
            self.assertEqual(bot.market_poll_delay(1025.1),1.0)
            self.assertEqual(bot.market_poll_delay(1029.2),1.0)
            self.assertEqual(bot.market_poll_delay(1031.5),1.0)
            self.assertEqual(bot.market_poll_delay(1040.0),10.0)
            self.assertEqual(bot.market_poll_delay(1059.5),1.0)
            self.assertEqual(bot.market_poll_delay(1300.1),1.0)
        finally:
            bot.st.mkt=original

    def test_phase_selection_uses_cached_binance_time_despite_host_offset(self):
        with patch.object(bot,"cached_exchange_time",return_value=1030.05):
            elapsed,entry,research=bot.synchronized_phase_selection(
                1000.0,set(),set(),
            )
        self.assertAlmostEqual(elapsed,30.05)
        self.assertIsNone(entry)
        self.assertEqual(research,30)

    def test_market_poll_fails_to_fast_mode_when_clock_is_unavailable(self):
        original=bot.st.mkt
        try:
            bot.st.mkt={"start_ts":1000.0}
            with patch.object(bot,"cached_exchange_time",return_value=None):
                self.assertEqual(bot.market_poll_delay(),1.0)
        finally:
            bot.st.mkt=original

    def test_redundant_v74_and_legacy_v75_ledgers_are_frozen(self):
        self.assertFalse(bot.ENABLE_V74)
        self.assertFalse(bot.ENABLE_V75)

    def signal(self, **changes):
        value = {"mkt": 0, "ob": 0, "tk": 0, "regime": "CHOP"}
        value.update(changes)
        return value

    def test_orderbook_signal_is_logged_independently(self):
        self.assertEqual(bot.research_candidates(self.signal(ob=-60)), [("ob", "DOWN")])
        self.assertEqual(bot.research_candidates(self.signal(ob=60)), [("ob", "UP")])

    def test_triple_down_keeps_all_independent_research_labels(self):
        candidates = bot.research_candidates(self.signal(mkt=20, ob=-60, tk=-20))
        self.assertEqual(candidates, [
            ("ob", "DOWN"),
            ("strict_down", "DOWN"),
            ("market_ob_taker", "DOWN"),
        ])

    def test_triple_up_keeps_ob_and_market_ob_taker(self):
        candidates = bot.research_candidates(self.signal(mkt=-20, ob=60, tk=20))
        self.assertEqual(candidates, [
            ("ob", "UP"),
            ("strict_up", "UP"),
            ("market_ob_taker", "UP"),
        ])

    def test_settlement_quality_keeps_sources_separate(self):
        self.assertEqual(
            bot.settlement_quality({"settlement_source": "binance_resolved"}),
            "OFFICIAL",
        )
        self.assertEqual(
            bot.settlement_quality({"settlement_source": "next_window_reference", "ch": 0.01}),
            "FALLBACK",
        )
        self.assertEqual(
            bot.settlement_quality({"settlement_source": "next_window_reference", "ch": 0.0}),
            "FALLBACK_ZERO",
        )
        self.assertEqual(bot.settlement_quality({}), "LEGACY")

    def test_quality_report_states_ranking_policy(self):
        lines = []
        bot.append_settlement_quality_section(lines, [
            {"settlement_source": "binance_resolved", "ok": True, "pnl": 0.3},
            {"settlement_source": "next_window_reference", "ch": 0.0,
             "ok": False, "pnl": -0.6},
            {"ok": True, "pnl": 0.2},
        ])
        report = "\n".join(lines)
        self.assertIn("Official Binance", report)
        self.assertIn("Fallback near-zero", report)
        self.assertIn("Official Binance is primary", report)

    def test_live_paper_fee_curve_matches_observed_price_point(self):
        order = bot.live_paper_order_fields(0.75)
        self.assertEqual(order["paper_stake_usdt"], 2.0)
        self.assertEqual(
            order["paper_execution_model"],
            "full_fill_at_signal_price_no_slippage",
        )
        self.assertAlmostEqual(order["estimated_fee_usdt"], 0.012, places=8)
        self.assertAlmostEqual(
            order["estimated_win_pnl_fee_impact_usdt"], 0.016, places=8
        )
        self.assertAlmostEqual(order["estimated_effective_price"], 0.75452716, places=8)

    def test_live_eligible_rules_mirror_strategy_specific_stakes(self):
        low_up = bot.live_paper_order_fields(
            0.60, rule="market_ob_taker", direction="UP", phase=30,
            regime="CHOP",
        )
        low_up_wrong_regime = bot.live_paper_order_fields(
            0.60, rule="market_ob_taker", direction="UP", phase=30,
            regime="UP_TREND",
        )
        strong_up = bot.live_paper_order_fields(
            0.75, rule="market_ob_taker", direction="UP", phase=30,
            regime="UP_TREND",
        )
        strong_down = bot.live_paper_order_fields(
            0.60, rule="strict_down", direction="DOWN", phase=120,
            regime="CHOP",
        )
        s3_uncertain = bot.live_paper_order_fields(
            0.60, rule="strict_down", direction="DOWN", phase=120,
            regime="UNCERTAIN",
        )
        s1 = bot.live_paper_order_fields(
            0.50, rule="ob", direction="DOWN", phase=30, regime="CHOP",
            btc_move_pct=-0.01,
        )
        s1_up_trend_shadow = bot.live_paper_order_fields(
            0.50, rule="ob", direction="DOWN", phase=30, regime="UP_TREND",
            btc_move_pct=-0.01,
        )
        s5 = bot.live_paper_order_fields(
            0.50, rule="ob", direction="DOWN", phase=120, regime="CHOP",
        )
        s5_uncertain = bot.live_paper_order_fields(
            0.50, rule="ob", direction="DOWN", phase=120, regime="UNCERTAIN",
            btc_move_pct=0, regime_chg_5m=0.001,
        )
        s5_positive_move = bot.live_paper_order_fields(
            0.50, rule="ob", direction="DOWN", phase=120, regime="UNCERTAIN",
            btc_move_pct=0.0001,
        )
        ob_down_60 = bot.live_paper_order_fields(
            0.50, rule="ob", direction="DOWN", phase=60, regime="CHOP",
        )
        ob_down_mid = bot.live_paper_order_fields(
            0.60, rule="ob", direction="DOWN", phase=60, regime="DOWN_TREND",
            btc_move_pct=-0.01,
        )
        ob_down_mid_uncertain = bot.live_paper_order_fields(
            0.60, rule="ob", direction="DOWN", phase=60, regime="UNCERTAIN",
            btc_move_pct=-0.01,
        )
        ob_down_mid_weak = bot.live_paper_order_fields(
            0.60, rule="ob", direction="DOWN", phase=60, regime="CHOP",
            btc_move_pct=-0.0069,
        )
        s7_uncertain = bot.live_paper_order_fields(
            0.60, rule="strict_down", direction="DOWN", phase=60,
            regime="UNCERTAIN", btc_move_pct=0,
        )
        s7_chop = bot.live_paper_order_fields(
            0.60, rule="strict_down", direction="DOWN", phase=60,
            regime="CHOP", btc_move_pct=0,
        )
        u1 = bot.live_paper_order_fields(
            0.50, rule="ob", direction="UP", phase=60, regime="UNCERTAIN",
            btc_move_pct=0.01,
        )
        u1_low_shadow = bot.live_paper_order_fields(
            0.30, rule="ob", direction="UP", phase=60, regime="UNCERTAIN",
            btc_move_pct=0.01,
        )
        u1_high_shadow = bot.live_paper_order_fields(
            0.75, rule="ob", direction="UP", phase=60, regime="UNCERTAIN",
            btc_move_pct=0.01,
        )
        u2 = bot.live_paper_order_fields(
            0.60, rule="strict_up", direction="UP", phase=30, regime="CHOP",
            btc_move_pct=0.01,
        )
        u2_wrong_regime = bot.live_paper_order_fields(
            0.60, rule="strict_up", direction="UP", phase=30,
            regime="UP_TREND", btc_move_pct=0.01,
        )
        u5 = bot.live_paper_order_fields(
            0.60, rule="strict_up", direction="UP", phase=60,
            regime="UP_TREND", btc_move_pct=0.01,
        )
        u5_wrong_regime = bot.live_paper_order_fields(
            0.60, rule="strict_up", direction="UP", phase=60,
            regime="CHOP", btc_move_pct=0.01,
        )
        u3_low = bot.live_paper_order_fields(
            0.50, rule="ob", direction="UP", phase=30,
            regime="UP_TREND", btc_move_pct=0.01,
        )
        u3_mid = bot.live_paper_order_fields(
            0.60, rule="ob", direction="UP", phase=30,
            regime="DOWN_TREND", btc_move_pct=-0.01,
        )
        u3_wrong_regime = bot.live_paper_order_fields(
            0.50, rule="ob", direction="UP", phase=30,
            regime="CHOP", btc_move_pct=0.01,
        )
        developing = bot.live_paper_order_fields(
            0.60, rule="market_ob_taker", direction="DOWN", phase=30
        )
        outside_live_band = bot.live_paper_order_fields(
            0.75, rule="strict_down", direction="DOWN", phase=120
        )
        self.assertEqual(low_up["paper_stake_usdt"], 2.0)
        self.assertFalse(low_up["paper_live_policy_match"])
        self.assertIsNone(low_up["paper_live_policy_id"])
        self.assertFalse(low_up_wrong_regime["paper_live_policy_match"])
        self.assertEqual(strong_up["paper_stake_usdt"], 2.0)
        self.assertFalse(strong_up["paper_live_policy_match"])
        self.assertEqual(strong_down["paper_stake_usdt"], 8.0)
        self.assertFalse(strong_down["paper_live_confirmation_only"])
        self.assertTrue(strong_down["paper_live_primary_eligible"])
        self.assertEqual(
            strong_down["paper_live_policy_id"],
            "strict_down_down_120_055_069_chop_primary_8u",
        )
        self.assertFalse(s3_uncertain["paper_live_policy_match"])
        self.assertFalse(s3_uncertain["paper_live_primary_eligible"])
        self.assertEqual(s3_uncertain["paper_stake_usdt"], 2.0)
        self.assertIsNone(s3_uncertain["paper_live_policy_id"])
        self.assertFalse(s1["paper_live_policy_match"])
        self.assertEqual(s1["paper_stake_usdt"], 2.0)
        self.assertIsNone(s1["paper_live_policy_id"])
        self.assertFalse(s1["paper_live_primary_eligible"])
        self.assertFalse(s1_up_trend_shadow["paper_live_policy_match"])
        self.assertFalse(s1_up_trend_shadow["paper_live_primary_eligible"])
        self.assertEqual(s5["paper_stake_usdt"], 2.0)
        self.assertFalse(s5["paper_live_policy_match"])
        self.assertIsNone(s5["paper_live_policy_id"])
        self.assertFalse(s5["paper_live_primary_eligible"])
        self.assertEqual(s5_uncertain["paper_stake_usdt"], 8.0)
        self.assertTrue(s5_uncertain["paper_live_policy_match"])
        self.assertEqual(
            s5_uncertain["paper_live_policy_id"],
            "ob_down_120_040_054_uncertain_5mup_primary_8u",
        )
        self.assertTrue(s5_uncertain["paper_live_primary_eligible"])
        self.assertFalse(s5_positive_move["paper_live_policy_match"])
        self.assertFalse(s5_positive_move["paper_live_primary_eligible"])
        self.assertFalse(low_up["paper_live_confirmation_only"])
        self.assertFalse(low_up["paper_live_primary_eligible"])
        self.assertEqual(ob_down_60["paper_stake_usdt"], 2.0)
        self.assertFalse(ob_down_60["paper_live_policy_match"])
        self.assertIsNone(ob_down_60["paper_live_policy_id"])
        self.assertEqual(ob_down_mid["paper_stake_usdt"], 2.0)
        self.assertFalse(ob_down_mid["paper_live_policy_match"])
        self.assertIsNone(ob_down_mid["paper_live_policy_id"])
        self.assertFalse(ob_down_mid_uncertain["paper_live_policy_match"])
        self.assertIsNone(ob_down_mid_uncertain["paper_live_policy_id"])
        self.assertFalse(ob_down_mid_weak["paper_live_policy_match"])
        self.assertTrue(s7_uncertain["paper_live_policy_match"])
        self.assertTrue(s7_uncertain["paper_live_primary_eligible"])
        self.assertEqual(s7_uncertain["paper_stake_usdt"], 8.0)
        self.assertEqual(
            s7_uncertain["paper_live_policy_id"],
            "strict_down_down_60_signal055_069_quote060_069_uncertain_primary_8u",
        )
        self.assertFalse(s7_chop["paper_live_policy_match"])
        self.assertIsNone(s7_chop["paper_live_policy_id"])
        self.assertFalse(u1["paper_live_policy_match"])
        self.assertEqual(u1["paper_stake_usdt"], 2.0)
        self.assertIsNone(u1["paper_live_policy_id"])
        self.assertFalse(u1_low_shadow["paper_live_policy_match"])
        self.assertFalse(u1_high_shadow["paper_live_policy_match"])
        self.assertFalse(u2["paper_live_policy_match"])
        self.assertIsNone(u2["paper_live_policy_id"])
        self.assertFalse(u2_wrong_regime["paper_live_policy_match"])
        self.assertEqual(u2["paper_stake_usdt"], 2.0)
        self.assertFalse(u5["paper_live_policy_match"])
        self.assertIsNone(u5["paper_live_policy_id"])
        self.assertEqual(u5["paper_stake_usdt"], 2.0)
        self.assertFalse(u5_wrong_regime["paper_live_policy_match"])
        self.assertFalse(u3_low["paper_live_policy_match"])
        self.assertEqual(u3_low["paper_stake_usdt"], 2.0)
        self.assertIsNone(u3_low["paper_live_policy_id"])
        self.assertFalse(u3_mid["paper_live_policy_match"])
        self.assertEqual(u3_mid["paper_stake_usdt"], 2.0)
        self.assertIsNone(u3_mid["paper_live_policy_id"])
        self.assertFalse(u3_wrong_regime["paper_live_policy_match"])
        self.assertEqual(developing["paper_stake_usdt"], 2.0)
        self.assertEqual(outside_live_band["paper_stake_usdt"], 2.0)
        self.assertAlmostEqual(strong_up["estimated_fee_usdt"], 0.012, places=8)

    def test_live_execution_is_a_subset_of_paper_research(self):
        # Research benchmark stakes remain independent from the current live tiers.
        trials = {("market_ob_taker", "UP", 30), ("ob", "UP", 120)}
        for policy in live.LIVE_STRATEGY_POLICIES:
            self.assertIn(policy.strategy[2], bot.RESEARCH_PHASES)
            self.assertGreaterEqual(float(policy.signal_min), bot.RESEARCH_PRICE_MIN)
            self.assertLessEqual(float(policy.signal_max), bot.RESEARCH_PRICE_MAX)
            configs = bot.PAPER_LIVE_STAKE_CONFIG.get(policy.strategy, ())
            matching = [config for config in configs
                        if (live.Decimal(str(config[0])), live.Decimal(str(config[1])))
                        == (policy.signal_min, policy.signal_max)]
            if matching:
                self.assertTrue(any(policy.allowed_regimes <= config[3] for config in matching))
                self.assertTrue(all(config[2] == 8.0 for config in matching))
            else:
                self.assertIn(policy.strategy, trials)
                self.assertEqual(bot.paper_stake_for(float(policy.signal_min),
                    rule=policy.strategy[0], direction=policy.strategy[1],
                    phase=policy.strategy[2], regime="CHOP"), 2.0)
            self.assertIn(policy.stake_usdt, {live.Decimal("2"), live.Decimal("3")})
        self.assertNotIn(("ob", "DOWN", 120), live.LIVE_STRATEGIES)

    def test_ob_up120_paper_alignment_requires_finite_ob90(self):
        common = dict(rule="ob", direction="UP", phase=120, regime="CHOP")
        for strength in (None, 89.9, "nan", "inf", "-inf"):
            order = bot.live_paper_order_fields(
                0.50, orderbook_strength=strength, **common,
            )
            self.assertFalse(order["paper_live_policy_match"])
            self.assertEqual(order["paper_stake_usdt"], 2.0)
        for strength in (90, 95):
            order = bot.live_paper_order_fields(
                0.50, orderbook_strength=strength, **common,
            )
            self.assertTrue(order["paper_live_policy_match"])
            self.assertEqual(order["paper_stake_usdt"], 8.0)
            self.assertEqual(
                order["paper_live_policy_id"],
                "ob_up_120_040_054_chop_uncertain_ob90_primary_8u",
            )

    def test_research_paper_settlement_preserves_two_usdt_max_loss(self):
        win = {"mp": 0.75, **bot.live_paper_order_fields(0.75)}
        win.pop("paper_execution_model")
        loss = {"mp": 0.75, **bot.live_paper_order_fields(0.75)}
        bot.apply_live_paper_settlement(win, True)
        bot.apply_live_paper_settlement(loss, False)
        self.assertEqual(win["paper_execution_model"], bot.PAPER_EXECUTION_MODEL)
        self.assertAlmostEqual(win["live_net_pnl_usdt"], 0.65066667, places=8)
        self.assertAlmostEqual(win["live_pnl_fee_impact_usdt"], 0.016, places=8)
        self.assertEqual(loss["live_net_pnl_usdt"], -2.0)
        self.assertEqual(loss["live_pnl_fee_impact_usdt"], 0.0)

    def test_live_paper_flat_settlement_matches_half_value_payout(self):
        trade = {
            "mp": 0.66,
            **bot.live_paper_order_fields(
                0.66, rule="strict_down", direction="DOWN", phase=120,
                regime="CHOP",
            ),
        }
        pnl = bot.apply_live_paper_flat_settlement(trade)
        self.assertAlmostEqual(pnl, -1.99559229, places=7)
        self.assertAlmostEqual(trade["live_net_pnl_usdt"], -1.99559229, places=7)
        self.assertEqual(trade["live_settlement_type"], "FLAT_HALF_PAYOUT")

    def test_open_record_from_previous_live_aligned_version_still_settles(self):
        trade = {
            "mp": 0.50,
            "paper_accounting_version": "live_aligned_4u_primary_v3",
            "paper_stake_usdt": 4.0,
            "estimated_fee_usdt": 0.072,
        }
        bot.apply_live_paper_settlement(trade, True)
        self.assertAlmostEqual(trade["live_net_pnl_usdt"], 3.856, places=8)

    def test_price_feed_health_accepts_unchanged_mid_when_sources_are_fresh(self):
        with patch.object(bot.st, "bids", {"100": "1"}), \
             patch.object(bot.st, "asks", {"102": "1"}), \
             patch.object(bot.st, "_depth_last", 995), \
             patch.object(bot.st, "_trade_last", 995), \
             patch.object(bot.st, "_trade_price", 101.0):
            self.assertEqual(bot.price_feed_health(now=1000), (True, "ok"))

    def test_price_feed_health_accepts_fresh_moving_depth_and_trade(self):
        with patch.object(bot.st, "bids", {"100": "1"}), \
             patch.object(bot.st, "asks", {"102": "1"}), \
             patch.object(bot.st, "_depth_last", 995), \
             patch.object(bot.st, "_trade_last", 995), \
             patch.object(bot.st, "_trade_price", 101.0):
            self.assertEqual(bot.price_feed_health(now=1000), (True, "ok"))

    def test_price_feed_health_still_rejects_stale_exchange_events(self):
        with patch.object(bot.st, "bids", {"100": "1"}), \
             patch.object(bot.st, "asks", {"102": "1"}), \
             patch.object(bot.st, "_depth_last", 980), \
             patch.object(bot.st, "_trade_last", 995), \
             patch.object(bot.st, "_trade_price", 101.0):
            self.assertEqual(bot.price_feed_health(now=1000), (False, "stale_depth"))

    def test_stream_sequence_rejects_duplicates_and_replays(self):
        for module in (bot, logger):
            self.assertTrue(module.stream_sequence_advanced(None, 100))
            self.assertTrue(module.stream_sequence_advanced(100, 101))
            self.assertFalse(module.stream_sequence_advanced(100, 100))
            self.assertFalse(module.stream_sequence_advanced(101, 100))

    def test_logger_public_feed_retries_transient_windows_reader_lock(self):
        with tempfile.TemporaryDirectory() as folder:
            target = Path(folder) / "feed.json"
            original_replace = logger.os.replace
            calls = 0

            def transient_replace(source, destination):
                nonlocal calls
                calls += 1
                if calls == 1:
                    raise PermissionError("reader briefly holds destination")
                return original_replace(source, destination)

            with patch.object(logger.os, "replace", side_effect=transient_replace), \
                 patch.object(logger.time, "sleep") as sleeper:
                logger.atomic_json(target, {"healthy": True})
            self.assertEqual(calls, 2)
            sleeper.assert_called_once_with(0.01)
            self.assertEqual(json.loads(target.read_text(encoding="utf-8")), {"healthy": True})


if __name__ == "__main__":
    unittest.main()
