import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

import btc_strategy_selector as selector


def sample(*, title, regime="CHOP", rule="strict_down", direction="DOWN",
           phase=60, price=0.60, won=True, ts="2026-08-01T00:00:00+00:00"):
    return {
        "trade_id": title,
        "strategy_version": f"research_v73_{rule}_{phase}s",
        "status": "SETTLED",
        "ts": ts,
        "title": title,
        "regime": regime,
        "rule": rule,
        "dir": direction,
        "phase": phase,
        "mp": price,
        "ok": won,
        "pnl": 1 - price if won else -price,
    }


class SelectorTests(unittest.TestCase):
    def test_quality_appendix_keeps_all_versioned_live_aligned_cohorts(self):
        now = datetime.now(timezone.utc)
        rows = [
            {
                "paper_accounting_version": "live_aligned_2u_v2",
                "live_net_pnl_usdt": 0.5,
                "paper_stake_usdt": 2.0,
                "estimated_fee_usdt": 0.01,
                "ok": True,
                "settlement_source": "binance_resolved",
                "_price": 0.75,
                "_pnl": 0.25,
                "_dt": now,
                "_cell_id": "market_ob_taker:UP:30:0.70-0.80",
                "regime": "CHOP",
                "rule": "market_ob_taker",
                "dir": "UP",
                "phase": 30,
                "title": "two-usdt",
            },
            {
                "paper_accounting_version": "live_aligned_4u_primary_v3",
                "live_net_pnl_usdt": -4.0,
                "paper_stake_usdt": 4.0,
                "estimated_fee_usdt": 0.02,
                "ok": False,
                "settlement_source": "binance_resolved",
                "_price": 0.75,
                "_pnl": -0.75,
                "_dt": now,
                "_cell_id": "strict_down:DOWN:120:0.55-0.69",
                "regime": "CHOP",
                "rule": "strict_down",
                "dir": "DOWN",
                "phase": 120,
                "title": "four-usdt",
            },
        ]
        lines = selector.render_quality_appendix(now, rows)
        report = "\n".join(lines)
        self.assertIn("2 trades", report)
        self.assertIn("stake 6.00 USDT", report)

    def test_price_band_boundaries(self):
        self.assertEqual(selector.price_band(0.20), "0.20-0.39")
        self.assertEqual(selector.price_band(0.40), "0.40-0.54")
        self.assertEqual(selector.price_band(0.55), "0.55-0.69")
        self.assertEqual(selector.price_band(0.70), "0.70-0.80")
        self.assertEqual(selector.price_band(0.80), "0.70-0.80")
        self.assertIsNone(selector.price_band(0.81))

    def test_loader_keeps_only_settled_fixed_research_and_deduplicates(self):
        rows = [sample(title="one"), sample(title="one"), sample(title="two")]
        rows.append({**sample(title="open"), "status": "OPEN"})
        rows.append({**sample(title="legacy"), "strategy_version": "v7.1"})
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "research.jsonl"
            path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
            loaded = selector.load_records(path)
        self.assertEqual([row["title"] for row in loaded], ["one", "two"])

    def test_cell_requires_independent_market_minimum_and_positive_lower_bound(self):
        rows = []
        for index in range(selector.MIN_INDEPENDENT_MARKETS):
            row = sample(title=f"m{index}", won=True)
            row.update(_dt=datetime.now(timezone.utc), _price=0.60, _phase=60, _pnl=0.40,
                       _cell_id="strict_down:DOWN:60:0.55-0.69")
            rows.append(row)
        cells = selector.compute_cells(rows)
        self.assertTrue(cells["CHOP"][0]["eligible"])
        self.assertEqual(cells["CHOP"][0]["unique_markets"], selector.MIN_INDEPENDENT_MARKETS)

    def test_fee_model_matches_live_aligned_price_point(self):
        self.assertAlmostEqual(selector.normalized_fee_impact(0.75), 0.006, places=8)
        self.assertAlmostEqual(selector.normalized_provider_fee(0.75), 0.0045, places=8)
        row = sample(title="fee", price=0.75, won=True)
        row.update(_price=0.75, _pnl=0.25)
        stats = selector.summarize([row])
        self.assertAlmostEqual(stats["estimated_fees"], 0.0045, places=8)
        self.assertAlmostEqual(stats["estimated_pnl_fee_impact"], 0.006, places=8)
        self.assertAlmostEqual(stats["net_roi"], 0.3253333333, places=8)

    def test_losing_order_does_not_double_charge_embedded_fee(self):
        row = sample(title="loss", price=0.75, won=False)
        row.update(_price=0.75, _pnl=-0.75)
        stats = selector.summarize([row])
        self.assertAlmostEqual(stats["estimated_fees"], 0.0045, places=8)
        self.assertEqual(stats["estimated_pnl_fee_impact"], 0.0)
        self.assertEqual(stats["net_pnl"], -0.75)
        self.assertEqual(stats["net_roi"], -1.0)

    def test_hysteresis_requires_three_point_conservative_improvement(self):
        def cell(cell_id, score):
            return {"cell_id": cell_id, "eligible": True, "conservative_roi": score,
                    "net_roi": score, "samples": 100}
        cells = {regime: [] for regime in selector.REGIMES}
        cells["CHOP"] = [cell("challenger", 0.07), cell("incumbent", 0.05)]
        plan = selector.choose_plan(cells, {"CHOP": ["incumbent"], **{
            regime: [] for regime in selector.REGIMES if regime != "CHOP"
        }})
        self.assertEqual([item["cell_id"] for item in plan["CHOP"]],
                         ["challenger", "incumbent"])
        cells["CHOP"].append(cell("third", 0.09))
        plan = selector.choose_plan(cells, {"CHOP": ["challenger", "incumbent"]})
        self.assertEqual({item["cell_id"] for item in plan["CHOP"]},
                         {"challenger", "third"})

    def test_forward_shadow_never_uses_future_decision(self):
        records = []
        for hour in (1, 3):
            row = sample(title=f"m{hour}", ts=f"2026-08-01T0{hour}:00:00+00:00")
            row.update(_dt=datetime(2026, 8, 1, hour, tzinfo=timezone.utc), _price=0.60,
                       _phase=60, _pnl=0.40, _cell_id="strict_down:DOWN:60:0.55-0.69")
            records.append(row)
        decisions = [{
            "effective_at": "2026-08-01T02:00:00+00:00",
            "_dt": datetime(2026, 8, 1, 2, tzinfo=timezone.utc),
            "plan": {"CHOP": ["strict_down:DOWN:60:0.55-0.69"]},
        }]
        shadow = selector.build_forward_shadow(records, decisions)
        self.assertEqual([row["title"] for row in shadow], ["m3"])

    def test_regime_switch_requires_two_consecutive_snapshots(self):
        tracker = selector.AdaptiveRegimeTracker()

        def record(change, up_steps, down_steps):
            return {
                "regime": "UNCERTAIN",
                "regime_chg_3m": change,
                "regime_chg_5m": change,
                "regime_up_steps": up_steps,
                "regime_down_steps": down_steps,
            }

        first_up = tracker.classify(record(0.10, 4, 1))
        second_up = tracker.classify(record(0.10, 4, 1))
        first_down = tracker.classify(record(-0.10, 1, 4))
        second_down = tracker.classify(record(-0.10, 1, 4))
        self.assertEqual(first_up["regime"], "UNCERTAIN")
        self.assertEqual(second_up["regime"], "UP_TREND")
        self.assertEqual(first_down["regime"], "UP_TREND")
        self.assertEqual(second_down["regime"], "DOWN_TREND")

    def test_dynamic_regime_threshold_uses_prior_volatility_only(self):
        tracker = selector.AdaptiveRegimeTracker()
        tracker.scores.extend([0.08] * 10)
        result = tracker.classify({
            "regime_chg_3m": 0.09,
            "regime_chg_5m": 0.09,
            "regime_up_steps": 4,
            "regime_down_steps": 1,
        })
        self.assertAlmostEqual(result["trend_threshold"], 0.10)
        self.assertEqual(result["raw_regime"], "UNCERTAIN")

    def test_plan_deduplicates_same_market_direction_by_priority(self):
        timestamp = datetime(2026, 8, 1, tzinfo=timezone.utc)
        first = sample(title="same", rule="strict_down", phase=60)
        first.update(
            _dt=timestamp,
            _adaptive_regime="CHOP",
            _cell_id="strict_down:DOWN:60:0.55-0.69",
        )
        preferred = sample(title="same", rule="market_ob_taker", phase=60)
        preferred.update(
            _dt=timestamp,
            _adaptive_regime="CHOP",
            _cell_id="market_ob_taker:DOWN:60:0.55-0.69",
        )
        plan = {"CHOP": [preferred["_cell_id"], first["_cell_id"]]}
        selected = selector.select_records_by_plan([first, preferred], plan)
        self.assertEqual([row["_cell_id"] for row in selected], [preferred["_cell_id"]])

    def test_settlement_quality_split(self):
        self.assertEqual(
            selector.settlement_quality({"settlement_source": "binance_resolved"}),
            "OFFICIAL",
        )
        self.assertEqual(
            selector.settlement_quality({"settlement_source": "next_window_reference", "ch": 0}),
            "FALLBACK_ZERO",
        )
        self.assertEqual(selector.settlement_quality({}), "LEGACY")

    def test_v2_ranking_excludes_fallback_and_legacy_settlements(self):
        official = {**sample(title="official"), "settlement_source": "binance_resolved"}
        fallback = {
            **sample(title="fallback"),
            "settlement_source": "next_window_reference",
        }
        legacy = sample(title="legacy")
        self.assertEqual(selector.ranking_records([official, fallback, legacy]), [official])

    def test_quality_appendix_does_not_replace_shadow_plan(self):
        row = sample(title="official", ts="2026-08-01T00:00:00+00:00")
        row.update(
            settlement_source="binance_resolved",
            _dt=datetime(2026, 8, 1, tzinfo=timezone.utc),
            _price=0.60,
            _phase=60,
            _pnl=0.40,
            _cell_id="strict_down:DOWN:60:0.55-0.69",
        )
        appendix = "\n".join(selector.render_quality_appendix(
            datetime(2026, 8, 2, tzinfo=timezone.utc), [row]
        ))
        self.assertIn("Official Binance", appendix)
        self.assertIn("v2 ranks only official Binance settlements", appendix)

    def test_historical_live_negative_marks_candidate_as_do_not_live(self):
        rows = []
        for index in range(selector.LIVE_NEGATIVE_MIN_SETTLED):
            rows.append({
                "cell_id": "strict_down:DOWN:60:0.55-0.69",
                "regime": "CHOP",
                "market_title": f"live-{index}",
                "settled": True,
                "won": index < 5,
                "filled_usdt": 2.0,
                "realized_pnl": 1.0 if index < 5 else -2.0,
            })
        cells = {regime: [] for regime in selector.REGIMES}
        cells["CHOP"] = [{
            "cell_id": "strict_down:DOWN:60:0.55-0.69",
            "eligible": True,
        }]
        selector.annotate_live_evidence(cells, rows)
        cell = cells["CHOP"][0]
        self.assertEqual(cell["live_gate"], "LIVE_NEGATIVE")
        self.assertEqual(selector.candidate_decision("CHOP", cell, {}), "DO_NOT_LIVE")
        # Deployment vetoes do not stop shadow research sampling.
        self.assertTrue(cell["eligible"])

    def test_live_loader_uses_quote_band_and_submitted_amount_for_legacy_orders(self):
        events = [
            {"event": "QUOTING", "intent_id": "m:strict_down:60", "time": "t",
             "market_title": "market", "rule": "strict_down", "direction": "DOWN",
             "phase": 60, "displayed_price": "0.60"},
            {"event": "QUOTED", "intent_id": "m:strict_down:60", "quote_price": "0.60"},
            {"event": "SUBMITTED", "intent_id": "m:strict_down:60", "amount_usdt": "2.0"},
            {"event": "FILLED", "intent_id": "m:strict_down:60", "fill_price": "0.54",
             "filled_usdt": "1.98"},
            {"event": "SETTLED", "intent_id": "m:strict_down:60", "won": True,
             "realized_pnl": "1.0"},
        ]
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "live.jsonl"
            path.write_text("".join(json.dumps(row) + "\n" for row in events), encoding="utf-8")
            loaded = selector.load_live_execution_rows([], path)
        self.assertEqual(loaded[0]["cell_id"], "strict_down:DOWN:60:0.55-0.69")
        self.assertEqual(loaded[0]["requested_amount_usdt"], 2.0)
        self.assertEqual(loaded[0]["config_version"], "legacy-unversioned")

    def test_quote_watchlist_contains_research_and_up_execution_filter(self):
        self.assertEqual(
            set(selector.QUOTE_WATCHLIST_CELLS),
            {
                "ob:DOWN:30:0.40-0.54",
                "ob:DOWN:120:0.55-0.69",
                "ob:DOWN:60:0.40-0.54",
                "ob:DOWN:120:0.40-0.54",
                "market_ob_taker:UP:30:0.55-0.69",
                "market_ob_taker:UP:30:0.70-0.80",
                "strict_down:DOWN:120:0.55-0.69",
                "ob:DOWN:60:0.55-0.69",
                "strict_down:DOWN:60:0.55-0.69",
            } | set(selector.UP_POSITIVE_SHADOW_CELLS),
        )
        self.assertEqual(len(selector.UP_POSITIVE_SHADOW_RULES), 8)
        self.assertEqual(len(selector.UP_POSITIVE_SHADOW_CELLS), 32)
        self.assertEqual(len(selector.UP_POSITIVE_SHADOW_REGIME_CELLS), 92)
        self.assertEqual(
            set(selector.QUOTE_WATCHLIST_CELLS) & set(selector.CURRENT_LIVE_CELLS),
            {
                "ob:DOWN:120:0.40-0.54",
                "strict_down:DOWN:60:0.55-0.69",
                "strict_down:DOWN:120:0.55-0.69",
                "ob:UP:120:0.40-0.54",
                "market_ob_taker:UP:30:0.55-0.69",
                "ob:UP:120:0.55-0.69",
            },
        )
        self.assertNotIn("ob:UP:60:0.70-0.80", selector.CURRENT_LIVE_CELLS)
        self.assertIn("ob:UP:60:0.70-0.80", selector.QUOTE_WATCHLIST_CELLS)

    def test_positive_up_shadow_policy_has_expected_regime_gates(self):
        self.assertIn(
            ("DOWN_TREND", "ob:UP:30:0.40-0.54"),
            selector.UP_POSITIVE_SHADOW_REGIME_CELLS,
        )
        self.assertNotIn(
            ("CHOP", "ob:UP:30:0.40-0.54"),
            selector.UP_POSITIVE_SHADOW_REGIME_CELLS,
        )
        self.assertIn(
            ("UNCERTAIN", "strict_up:UP:30:0.55-0.69"),
            selector.UP_POSITIVE_SHADOW_REGIME_CELLS,
        )
        self.assertNotIn(
            ("DOWN_TREND", "strict_up:UP:30:0.55-0.69"),
            selector.UP_POSITIVE_SHADOW_REGIME_CELLS,
        )

    def test_quote_realistic_plan_ignores_signal_price_winner_until_quote_gate(self):
        cells = {regime: [] for regime in selector.REGIMES}
        cells["CHOP"] = [
            {"cell_id": "paper-winner", "eligible": True, "conservative_roi": 0.50},
            {"cell_id": "quote-winner", "eligible": True, "conservative_roi": 0.05},
        ]
        quote_stats = {
            ("CHOP", "paper-winner"): {
                "samples": 30, "net_pnl": -1.0, "net_roi": -0.01,
                "conservative_roi": -0.10, "band_match_rate": 0.90,
                "max_drawdown_usdt": 5.0,
            },
            ("CHOP", "quote-winner"): {
                "samples": 30, "net_pnl": 2.0, "net_roi": 0.05,
                "conservative_roi": 0.01, "band_match_rate": 0.80,
                "max_drawdown_usdt": 2.0,
            },
        }
        plan = selector.choose_quote_realistic_plan(cells, quote_stats)
        self.assertEqual([row["cell_id"] for row in plan["CHOP"]], ["quote-winner"])

    def test_current_live_label_respects_promoted_candidate_regimes(self):
        low_ob = {"cell_id": "ob:DOWN:60:0.40-0.54", "eligible": True}
        mid_ob = {"cell_id": "ob:DOWN:60:0.55-0.69", "eligible": True}
        s3_primary = {
            "cell_id": "strict_down:DOWN:120:0.55-0.69", "eligible": True,
        }
        s1_primary = {"cell_id": "ob:DOWN:30:0.40-0.54", "eligible": True}
        s5_primary = {"cell_id": "ob:DOWN:120:0.40-0.54", "eligible": True}
        s7_primary = {
            "cell_id": "strict_down:DOWN:60:0.55-0.69", "eligible": True,
        }
        u1_primary = {"cell_id": "ob:UP:60:0.40-0.54", "eligible": True}
        u1_low = {"cell_id": "ob:UP:60:0.20-0.39", "eligible": True}
        u1_high = {"cell_id": "ob:UP:60:0.55-0.69", "eligible": True}
        u120_primary = {"cell_id": "ob:UP:120:0.40-0.54", "eligible": True}
        u2_primary = {
            "cell_id": "strict_up:UP:30:0.55-0.69", "eligible": True,
        }
        u3_low = {"cell_id": "ob:UP:30:0.40-0.54", "eligible": True}
        u3_mid = {"cell_id": "ob:UP:30:0.55-0.69", "eligible": True}
        self.assertNotEqual(
            selector.candidate_decision("CHOP", low_ob, {}), "CURRENT_LIVE"
        )
        self.assertNotEqual(
            selector.candidate_decision("UNCERTAIN", low_ob, {}), "CURRENT_LIVE"
        )
        for regime in ("CHOP", "UP_TREND"):
            self.assertNotEqual(
                selector.candidate_decision(regime, mid_ob, {}), "CURRENT_LIVE"
            )
        self.assertNotEqual(
            selector.candidate_decision("UNCERTAIN", mid_ob, {}), "CURRENT_LIVE"
        )
        self.assertEqual(
            selector.candidate_decision("UNCERTAIN", s5_primary, {}),
            "CURRENT_LIVE",
        )
        for regime in ("CHOP", "UP_TREND", "DOWN_TREND"):
            self.assertNotEqual(
                selector.candidate_decision(regime, s5_primary, {}),
                "CURRENT_LIVE",
            )
        self.assertEqual(
            selector.candidate_decision("UNCERTAIN", s7_primary, {}),
            "CURRENT_LIVE",
        )
        for regime in ("CHOP", "UP_TREND", "DOWN_TREND"):
            self.assertNotEqual(
                selector.candidate_decision(regime, s7_primary, {}),
                "CURRENT_LIVE",
            )
        self.assertNotEqual(
            selector.candidate_decision("DOWN_TREND", mid_ob, {}), "CURRENT_LIVE"
        )
        for regime in ("CHOP", "DOWN_TREND", "UP_TREND", "UNCERTAIN"):
            self.assertNotEqual(
                selector.candidate_decision(regime, s1_primary, {}),
                "CURRENT_LIVE",
            )
        self.assertEqual(
            selector.candidate_decision("CHOP", s3_primary, {}),
            "CURRENT_LIVE",
        )
        self.assertNotEqual(
            selector.candidate_decision("UNCERTAIN", s3_primary, {}),
            "CURRENT_LIVE",
        )
        for candidate in (u120_primary,):
            for regime in ("CHOP", "UNCERTAIN"):
                self.assertEqual(
                    selector.candidate_decision(regime, candidate, {}),
                    "CURRENT_LIVE",
                )
            for regime in ("UP_TREND", "DOWN_TREND"):
                self.assertNotEqual(
                    selector.candidate_decision(regime, candidate, {}),
                    "CURRENT_LIVE",
                )
        for regime in ("CHOP", "UNCERTAIN", "UP_TREND", "DOWN_TREND"):
            self.assertNotEqual(
                selector.candidate_decision(regime, u1_primary, {}),
                "CURRENT_LIVE",
            )
        for u1_shadow in (u1_low, u1_high):
            for regime in ("CHOP", "UNCERTAIN", "UP_TREND", "DOWN_TREND"):
                self.assertNotEqual(
                    selector.candidate_decision(regime, u1_shadow, {}),
                    "CURRENT_LIVE",
                )
        for regime in ("CHOP", "UNCERTAIN", "UP_TREND", "DOWN_TREND"):
            self.assertNotEqual(
                selector.candidate_decision(regime, u2_primary, {}),
                "CURRENT_LIVE",
            )
        for cell in (u3_low, u3_mid):
            for regime in ("UP_TREND", "DOWN_TREND", "CHOP", "UNCERTAIN"):
                self.assertNotEqual(
                    selector.candidate_decision(regime, cell, {}), "CURRENT_LIVE"
                )

    def test_low_price_quote_summary_combines_regimes(self):
        cell = "market_ob_taker:UP:30:0.55-0.69"
        combined = selector.combine_quote_shadow_cell({
            ("CHOP", cell): {
                "attempts": 2, "quoted": 2, "band_matches": 1,
                "samples": 1, "wins": 1, "losses": 0,
                "stake": 8.0, "net_pnl": 4.0,
                "average_signal_to_display_drift": 0.01,
                "average_display_to_quote_drift": 0.02,
            },
            ("UP_TREND", cell): {
                "attempts": 1, "quoted": 1, "band_matches": 1,
                "samples": 1, "wins": 0, "losses": 1,
                "stake": 8.0, "net_pnl": -8.0,
                "average_signal_to_display_drift": 0.04,
                "average_display_to_quote_drift": -0.01,
            },
        }, cell)
        self.assertEqual(combined["attempts"], 3)
        self.assertEqual(combined["samples"], 2)
        self.assertEqual((combined["wins"], combined["losses"]), (1, 1))
        self.assertAlmostEqual(combined["net_roi"], -0.25)

    def test_rejected_price_drop_shadow_is_separate_and_official_only(self):
        research = {
            **sample(
                title="market-one", rule="market_ob_taker", direction="UP",
                phase=30, price=0.70, won=False,
            ),
            "settlement_source": "binance_resolved",
        }
        events = [
            {
                "event": "QUOTING", "intent_id": "one", "market_title": "market-one",
                "rule": "market_ob_taker", "direction": "UP", "phase": 30,
                "displayed_price": "0.70", "amount_usdt": "8.0",
            },
            {
                "event": "REJECTED", "intent_id": "one",
                "reason": "Effective quote price is outside 0.70-0.80",
                "rejected_quote_price": 0.68,
            },
            {
                "event": "QUOTING", "intent_id": "old-two-usdt", "market_title": "market-one",
                "rule": "market_ob_taker", "direction": "UP", "phase": 30,
                "displayed_price": "0.70", "amount_usdt": "2.0",
            },
            {
                "event": "REJECTED", "intent_id": "old-two-usdt",
                "reason": "Effective quote price is outside 0.70-0.80",
                "rejected_quote_price": 0.66,
            },
        ]
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "live.jsonl"
            path.write_text("".join(json.dumps(row) + "\n" for row in events), encoding="utf-8")
            result = selector.summarize_rejected_price_drop_shadow([research], path)
        self.assertEqual(result["attempts"], 1)
        self.assertEqual(result["samples"], 1)
        self.assertEqual((result["wins"], result["losses"]), (0, 1))
        self.assertEqual(result["net_pnl"], -8.0)

    def test_quote_summary_uses_only_current_2u_executable_samples(self):
        research = sample(title="market-one", rule="ob", direction="DOWN", phase=120)
        research["settlement_source"] = "binance_resolved"
        quotes = [
            {
                "quote_protocol_version": selector.QUOTE_PROTOCOL_VERSION,
                "title": "market-one", "rule": "ob", "direction": "DOWN", "phase": 120,
                "cell_id": "ob:DOWN:120:0.55-0.69", "regime": "CHOP",
                "status": "QUOTED", "amount_usdt": 2.0, "quote_price": 0.60,
                "net_shares": 3.275, "research_executable": True,
                "display_matches_selected_band": True,
                "quote_matches_selected_band": True,
                "signal_to_display_drift": 0.01, "display_to_quote_drift": 0.01,
            },
            {
                "title": "market-one", "rule": "ob", "direction": "DOWN", "phase": 120,
                "cell_id": "ob:DOWN:120:0.55-0.69", "regime": "CHOP",
                "status": "QUOTED", "amount_usdt": 8.0, "quote_price": 0.60,
                "matches_selected_band": True,
            },
        ]
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "quotes.jsonl"
            path.write_text("".join(json.dumps(row) + "\n" for row in quotes), encoding="utf-8")
            stats = selector.summarize_quote_shadow([research], path)
        cell = stats[("CHOP", "ob:DOWN:120:0.55-0.69")]
        self.assertEqual(cell["attempts"], 1)
        self.assertEqual(cell["samples"], 1)
        self.assertEqual(cell["stake"], 2.0)
        self.assertAlmostEqual(cell["net_pnl"], 1.275)

    def test_live_path_summary_excludes_old_and_non_inline_quote_protocols(self):
        research = sample(
            title="market-one", rule="ob", direction="DOWN", phase=30,
            price=0.50, won=True,
        )
        research["settlement_source"] = "binance_resolved"
        current = {
            "quote_protocol_version": selector.QUOTE_PROTOCOL_VERSION,
            "capture_source": "live_runner",
            "quote_sources": ["selector_plan", "candidate_watchlist"],
            "title": "market-one", "rule": "ob", "direction": "DOWN", "phase": 30,
            "cell_id": "ob:DOWN:30:0.40-0.54", "regime": "CHOP",
            "status": "QUOTED", "amount_usdt": 2.0, "quote_price": 0.50,
            "net_shares": 3.96, "research_executable": True,
            "live_quote_reused": True,
        }
        ignored = [
            {**current, "quote_protocol_version": "s1s3_live_s2_quote_v14"},
            {**current, "capture_source": "standalone_quote_shadow"},
            {**current, "quote_sources": ["candidate_watchlist"]},
        ]
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "quotes.jsonl"
            path.write_text(
                "".join(json.dumps(row) + "\n" for row in [current, *ignored]),
                encoding="utf-8",
            )
            stats = selector.summarize_live_path_adaptive_shadow([research], path)

        self.assertEqual(stats["attempts"], 1)
        self.assertEqual(stats["quoted"], 1)
        self.assertEqual(stats["executable"], 1)
        self.assertEqual(stats["settled"], 1)
        self.assertEqual((stats["wins"], stats["losses"]), (1, 0))
        self.assertEqual(stats["live_quote_reused"], 1)
        self.assertAlmostEqual(stats["net_pnl"], 1.96)


if __name__ == "__main__":
    unittest.main()
