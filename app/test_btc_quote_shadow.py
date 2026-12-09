import inspect
import json
import tempfile
import time
import unittest
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

import btc_quote_shadow as quote_shadow


class FakeClient:
    def __init__(self, *, price=0.62, display_price=0.62):
        self.price = price
        self.display_price = display_price
        self.quote_calls = []

    def prediction_markets(self):
        return {
            "marketTopics": [{
                "title": "BTC Up or Down 5m",
                "markets": [{
                    "title": "market-one",
                    "tradingStatus": "OPEN",
                    "outcomes": [
                        {"name": "Up", "tokenId": "up-token", "price": self.display_price},
                        {"name": "Down", "tokenId": "down-token", "price": self.display_price},
                    ],
                }],
            }],
        }

    def quote(self, **kwargs):
        self.quote_calls.append(kwargs)
        return {
            "tokenId": kwargs["token_id"],
            "amountIn": int(kwargs["amount_usdt"] * Decimal(10) ** 18),
            "amountOut": int(
                kwargs["amount_usdt"] / Decimal(str(self.price)) * Decimal(10) ** 18
            ),
            "feeAmount": int(Decimal("0.1") * Decimal(10) ** 18),
            "averagePrice": self.price,
            "quoteId": "must-not-be-persisted",
            "side": "BUY",
            "expireAt": int(time.time() * 1000) + 5_000,
        }


def open_record(**overrides):
    value = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "strategy_version": "research_v73_market_ob_taker_30s",
        "status": "OPEN",
        "title": "market-one",
        "rule": "market_ob_taker",
        "dir": "DOWN",
        "phase": 30,
        "mp": 0.62,
        "paper_stake_usdt": 2.0,
        "regime": "CHOP",
        "regime_chg_3m": 0.01,
        "regime_chg_5m": 0.01,
        "regime_up_steps": 3,
        "regime_down_steps": 2,
        "btc_move_pct": 0.01,
    }
    value.update(overrides)
    prepared = quote_shadow.prepare_record(value)
    assert prepared is not None
    prepared.update(
        _adaptive_regime="CHOP",
        _raw_regime="CHOP",
        _regime_score=0.0,
        _regime_trend_threshold=0.03,
        _regime_confirmed=True,
    )
    return prepared


class QuoteShadowTests(unittest.TestCase):
    def test_prepare_record_accepts_only_fresh_research_open_rows(self):
        self.assertIsNotNone(open_record())
        closed = open_record()
        closed["status"] = "SETTLED"
        self.assertIsNone(quote_shadow.prepare_record(closed))

    def test_selection_deduplicates_market_direction_and_uses_plan_priority(self):
        lower = open_record(rule="strict_down", phase=60)
        preferred = open_record(rule="market_ob_taker", phase=60)
        plan = {"plan": {"CHOP": [preferred["_cell_id"], lower["_cell_id"]]}}
        selected = quote_shadow.select_candidates([lower, preferred], plan, set())
        self.assertEqual([row["_cell_id"] for row in selected], [preferred["_cell_id"]])

    def test_watchlist_quotes_each_candidate_in_same_market_direction(self):
        ob = open_record(rule="ob", phase=120, mp=0.60)
        triple = open_record(rule="market_ob_taker", phase=120, mp=0.60)
        selector = {
            "plan": {"CHOP": []},
            "quote_watchlist": [ob["_cell_id"], triple["_cell_id"]],
        }
        selected = quote_shadow.select_candidates([ob, triple], selector, set())
        self.assertEqual(
            {row["_cell_id"] for row in selected},
            {ob["_cell_id"], triple["_cell_id"]},
        )
        self.assertTrue(all(
            row["_quote_sources"] == ["candidate_watchlist"] for row in selected
        ))

    def test_positive_up_cohort_collects_approved_regime_without_selector_refresh(self):
        candidate = open_record(
            rule="ob", dir="UP", phase=30, mp=0.50, regime="DOWN_TREND",
        )
        selected = quote_shadow.select_candidates(
            [candidate], {"plan": {"CHOP": []}, "quote_watchlist": []}, set()
        )
        self.assertEqual(len(selected), 1)
        self.assertEqual(
            selected[0]["_up_shadow_policy"],
            quote_shadow.UP_POSITIVE_SHADOW_POLICY,
        )
        result = quote_shadow.quote_candidate(
            FakeClient(price=0.50, display_price=0.50), "wallet", selected[0]
        )
        self.assertEqual(
            result["up_shadow_policy"], quote_shadow.UP_POSITIVE_SHADOW_POLICY
        )
        self.assertEqual(result["amount_usdt"], 2.0)
        self.assertFalse(result["live_executable"])
        self.assertTrue(result["shadow_live_equivalent_executable"])

    def test_positive_up_cohort_does_not_collect_negative_regime_cell(self):
        candidate = open_record(
            rule="ob", dir="UP", phase=30, mp=0.50, regime="CHOP",
        )
        selected = quote_shadow.select_candidates(
            [candidate], {"plan": {"CHOP": []}, "quote_watchlist": []}, set()
        )
        self.assertEqual(selected, [])

    def test_plan_and_watchlist_quote_the_same_cell_only_once(self):
        candidate = open_record(rule="market_ob_taker", phase=120, mp=0.60)
        selector = {
            "plan": {"CHOP": [candidate["_cell_id"]]},
            "quote_watchlist": [candidate["_cell_id"]],
        }
        selected = quote_shadow.select_candidates([candidate], selector, set())
        self.assertEqual(len(selected), 1)
        self.assertEqual(
            selected[0]["_quote_sources"],
            ["selector_plan", "candidate_watchlist"],
        )

    def test_low_price_up_watchlist_is_collected_as_separate_shadow_cohort(self):
        candidate = open_record(
            rule="market_ob_taker", dir="UP", phase=30, mp=0.60,
        )
        selector = {
            "plan": {"CHOP": []},
            "quote_watchlist": [candidate["_cell_id"]],
        }
        selected = quote_shadow.select_candidates([candidate], selector, set())
        self.assertEqual(len(selected), 1)
        result = quote_shadow.quote_candidate(
            FakeClient(price=0.62, display_price=0.61), "wallet", selected[0]
        )
        self.assertEqual(result["cell_id"], "market_ob_taker:UP:30:0.55-0.69")
        self.assertEqual(result["shadow_cohort"], "low_price_signal")
        self.assertTrue(result["research_executable"])
        self.assertTrue(result["live_executable"])

    def test_quote_result_is_sanitized_and_never_submits_an_order(self):
        client = FakeClient(price=0.62)
        result = quote_shadow.quote_candidate(
            client, "wallet",
            open_record(rule="strict_down", dir="DOWN", phase=120, mp=0.62),
        )
        self.assertEqual(result["status"], "QUOTED")
        self.assertEqual(len(client.quote_calls), 1)
        self.assertEqual(client.quote_calls[0]["amount_usdt"], Decimal("4.0"))
        self.assertEqual(
            result["quote_protocol_version"], quote_shadow.QUOTE_PROTOCOL_VERSION
        )
        self.assertEqual(result["live_entry_role"], "PRIMARY")
        self.assertTrue(result["live_entry_role_approved"])
        self.assertTrue(result["shadow_live_equivalent_executable"])
        self.assertTrue(result["live_executable"])
        self.assertNotIn("tokenId", result)
        self.assertNotIn("quoteId", result)
        self.assertNotIn("wallet", result)

    def test_shadow_rejects_quote_side_that_live_would_reject(self):
        client = FakeClient(price=0.50, display_price=0.50)
        original_quote = client.quote

        def wrong_side(**kwargs):
            value = original_quote(**kwargs)
            value["side"] = "SELL"
            return value

        client.quote = wrong_side
        result = quote_shadow.quote_candidate(
            client, "wallet", open_record(rule="ob", phase=30, mp=0.50)
        )
        self.assertEqual(result["status"], "QUOTE_FAILED")
        self.assertIn("side", result["reason"])

    def test_shadow_rejects_quote_expiry_that_live_would_reject(self):
        client = FakeClient(price=0.50, display_price=0.50)
        original_quote = client.quote

        def expired(**kwargs):
            value = original_quote(**kwargs)
            value["expireAt"] = int(time.time() * 1000) + 100
            return value

        client.quote = expired
        result = quote_shadow.quote_candidate(
            client, "wallet", open_record(rule="ob", phase=30, mp=0.50)
        )
        self.assertEqual(result["status"], "QUOTE_FAILED")
        self.assertIn("expires too soon", result["reason"])

    def test_shadow_requires_real_quote_fee_and_net_shares(self):
        for missing_field, expected_reason in (
            ("feeAmount", "fee amount"),
            ("amountOut", "net share amount"),
        ):
            client = FakeClient(price=0.50, display_price=0.50)
            original_quote = client.quote

            def incomplete(*, _missing=missing_field, **kwargs):
                value = original_quote(**kwargs)
                value.pop(_missing)
                return value

            client.quote = incomplete
            result = quote_shadow.quote_candidate(
                client, "wallet", open_record(rule="ob", phase=30, mp=0.50)
            )
            self.assertEqual(result["status"], "QUOTE_FAILED")
            self.assertIn(expected_reason, result["reason"])

    def test_live_path_reuses_exact_quote_without_requesting_a_second_quote(self):
        client = FakeClient(price=0.62, display_price=0.61)
        record = open_record(rule="strict_down", dir="DOWN", phase=120, mp=0.60)
        market = {"marketId": "market-1", "title": "market-one"}
        outcome = {"name": "Down", "tokenId": "down-token", "price": 0.61}
        quote = {
            "tokenId": "down-token",
            "amountIn": int(Decimal("4") * Decimal(10) ** 18),
            "amountOut": int(Decimal("6.451612") * Decimal(10) ** 18),
            "feeAmount": int(Decimal("0.1") * Decimal(10) ** 18),
            "averagePrice": 0.62,
            "quoteId": "must-not-be-persisted",
            "side": "BUY",
            "expireAt": int(time.time() * 1000) + 5_000,
        }

        result = quote_shadow.quote_candidate(
            client,
            "wallet",
            record,
            market_outcome=(market, outcome),
            quote_response=quote,
            capture_source="live_runner",
            live_quote_reused=True,
        )

        self.assertEqual(client.quote_calls, [])
        self.assertEqual(result["quote_price"], 0.62)
        self.assertEqual(result["display_price"], 0.61)
        self.assertEqual(result["capture_source"], "live_runner")
        self.assertTrue(result["live_quote_reused"])
        self.assertNotIn("quoteId", result)

    def test_selector_candidate_uses_two_usdt_quote(self):
        candidate = open_record(
            rule="ob", dir="DOWN", phase=60, mp=0.50,
        )
        selected = quote_shadow.select_candidates(
            [candidate], {"plan": {"CHOP": [candidate["_cell_id"]]}}, set()
        )
        self.assertEqual(len(selected), 1)
        client = FakeClient(price=0.50, display_price=0.50)
        result = quote_shadow.quote_candidate(client, "wallet", selected[0])
        self.assertEqual(client.quote_calls[0]["amount_usdt"], Decimal("2.0"))
        self.assertEqual(result["amount_usdt"], 2.0)

    def test_s4_watchlist_remains_two_usdt_shadow_only(self):
        candidate = open_record(
            rule="ob", dir="DOWN", phase=60, mp=0.50, regime="CHOP",
        )
        selected = quote_shadow.select_candidates(
            [candidate], {
                "plan": {"CHOP": []},
                "quote_watchlist": [candidate["_cell_id"]],
            }, set(),
        )
        self.assertEqual(len(selected), 1)
        result = quote_shadow.quote_candidate(
            FakeClient(price=0.50, display_price=0.50), "wallet", selected[0]
        )
        self.assertEqual(result["cell_id"], "ob:DOWN:60:0.40-0.54")
        self.assertEqual(result["amount_usdt"], 2.0)
        self.assertTrue(result["research_executable"])
        self.assertFalse(result["signal_policy_approved"])
        self.assertFalse(result["live_executable"])

    def test_direction_alignment_is_recorded_without_blocking_quote(self):
        aligned = quote_shadow.quote_candidate(
            FakeClient(price=0.50, display_price=0.50), "wallet",
            open_record(rule="ob", dir="DOWN", phase=60, mp=0.50,
                        btc_move_pct=-0.01),
        )
        conflict = quote_shadow.quote_candidate(
            FakeClient(price=0.50, display_price=0.50), "wallet",
            open_record(rule="ob", dir="DOWN", phase=60, mp=0.50,
                        btc_move_pct=0.01),
        )
        self.assertEqual(aligned["direction_alignment"], "ALIGNED")
        self.assertEqual(conflict["direction_alignment"], "CONFLICT")
        self.assertEqual(aligned["status"], "QUOTED")
        self.assertEqual(conflict["status"], "QUOTED")

    def test_s6_down_trend_candidate_is_two_usdt_shadow_only(self):
        candidate = open_record(
            rule="ob", dir="DOWN", phase=60, mp=0.60, regime="DOWN_TREND", tk=0,
            btc_move_pct=-0.007,
        )
        candidate.update(_raw_regime="DOWN_TREND", _adaptive_regime="DOWN_TREND")
        selected = quote_shadow.select_candidates(
            [candidate], {"plan": {"DOWN_TREND": [candidate["_cell_id"]]}}, set()
        )
        self.assertEqual(len(selected), 1)
        client = FakeClient(price=0.60, display_price=0.60)
        result = quote_shadow.quote_candidate(client, "wallet", selected[0])
        self.assertEqual(client.quote_calls[0]["amount_usdt"], Decimal("2.0"))
        self.assertEqual(result["amount_usdt"], 2.0)
        self.assertFalse(result["signal_policy_approved"])
        self.assertTrue(result["research_executable"])
        self.assertFalse(result["live_executable"])
        self.assertIn("not in the current live", result["signal_policy_reason"])

    def test_s1_chop_remains_two_usdt_shadow_only(self):
        candidate = open_record(
            rule="ob", dir="DOWN", phase=30, mp=0.50,
            regime="CHOP", tk=-50, btc_move_pct=-0.007,
        )
        at_cap = quote_shadow.quote_candidate(
            FakeClient(price=0.52, display_price=0.50), "wallet", candidate,
        )
        above_cap = quote_shadow.quote_candidate(
            FakeClient(price=0.53, display_price=0.50), "wallet", candidate,
        )
        self.assertEqual(at_cap["amount_usdt"], 2.0)
        self.assertTrue(at_cap["quote_signal_drift_approved"])
        self.assertFalse(at_cap["live_executable"])
        self.assertTrue(above_cap["quote_signal_drift_approved"])
        self.assertEqual(above_cap["quote_signal_drift_reason"], "")
        self.assertEqual(above_cap["quote_signal_drift"], 0.03)
        self.assertTrue(above_cap["shadow_live_equivalent_executable"])
        self.assertFalse(above_cap["live_executable"])

    def test_paused_s5_still_collects_four_usdt_shadow_quote(self):
        candidate = open_record(
            rule="ob", dir="DOWN", phase=120, mp=0.50,
            regime="UNCERTAIN", tk=0, btc_move_pct=0,
            regime_chg_5m=0.01,
        )
        result = quote_shadow.quote_candidate(
            FakeClient(price=0.50, display_price=0.50), "wallet", candidate,
        )
        self.assertEqual(result["amount_usdt"], 4.0)
        self.assertFalse(result["signal_policy_approved"])
        self.assertFalse(result["live_executable"])

    def test_s5_positive_btc_move_is_quoted_but_not_live_executable(self):
        candidate = open_record(
            rule="ob", dir="DOWN", phase=120, mp=0.50,
            regime="UNCERTAIN", tk=0, btc_move_pct=0.0001,
        )
        result = quote_shadow.quote_candidate(
            FakeClient(price=0.50, display_price=0.50), "wallet", candidate,
        )
        self.assertEqual(result["amount_usdt"], 4.0)
        self.assertFalse(result["signal_policy_approved"])
        self.assertFalse(result["live_executable"])
        self.assertIn("outside the approved live strategy allowlist", result["signal_policy_reason"])

    def test_market_ob_taker_up60_up_trend_is_two_usdt_shadow_only(self):
        candidate = open_record(
            rule="market_ob_taker", dir="UP", phase=60, mp=0.60,
            regime="UP_TREND", tk=0,
        )
        result = quote_shadow.quote_candidate(
            FakeClient(price=0.59, display_price=0.60), "wallet", candidate,
        )
        self.assertEqual(result["amount_usdt"], 2.0)
        self.assertFalse(result["signal_policy_approved"])
        self.assertFalse(result["live_executable"])
        self.assertIn("not in the current live", result["signal_policy_reason"])

    def test_market_ob_taker_up60_high_quote_is_preserved_as_shadow_only(self):
        candidate = open_record(
            rule="market_ob_taker", dir="UP", phase=60, mp=0.60,
            regime="UP_TREND", tk=0,
        )
        result = quote_shadow.quote_candidate(
            FakeClient(price=0.60, display_price=0.60), "wallet", candidate,
        )
        self.assertEqual(result["status"], "QUOTED")
        self.assertEqual(result["execution_ceiling"], 0.69)
        self.assertTrue(result["quote_within_execution_ceiling"])
        self.assertTrue(result["has_execution_headroom"])
        self.assertFalse(result["signal_policy_approved"])
        self.assertFalse(result["live_executable"])

    def test_strict_up60_up_trend_quote_through_069_is_shadow_only(self):
        candidate = open_record(
            rule="strict_up", dir="UP", phase=60, mp=0.60,
            regime="UP_TREND", tk=0,
        )
        result = quote_shadow.quote_candidate(
            FakeClient(price=0.69, display_price=0.60), "wallet", candidate,
        )
        self.assertEqual(result["amount_usdt"], 2.0)
        self.assertFalse(result["signal_policy_approved"])
        self.assertEqual(result["execution_ceiling"], 0.69)
        self.assertFalse(result["has_execution_headroom"])
        self.assertFalse(result["live_executable"])

    def test_strict_up60_quote_above_069_remains_shadow_only(self):
        candidate = open_record(
            rule="strict_up", dir="UP", phase=60, mp=0.60,
            regime="UP_TREND", tk=0,
        )
        result = quote_shadow.quote_candidate(
            FakeClient(price=0.70, display_price=0.60), "wallet", candidate,
        )
        self.assertEqual(result["status"], "QUOTED")
        self.assertFalse(result["signal_policy_approved"])
        self.assertFalse(result["quote_matches_selected_band"])
        self.assertFalse(result["live_executable"])

    def test_s6_weak_move_is_quoted_but_not_live_executable(self):
        candidate = open_record(
            rule="ob", dir="DOWN", phase=60, mp=0.60, regime="DOWN_TREND", tk=0,
            btc_move_pct=-0.0069,
        )
        result = quote_shadow.quote_candidate(
            FakeClient(price=0.60, display_price=0.60), "wallet", candidate,
        )
        self.assertEqual(result["status"], "QUOTED")
        self.assertTrue(result["research_executable"])
        self.assertFalse(result["signal_policy_approved"])
        self.assertFalse(result["live_executable"])
        self.assertIn("not in the current live", result["signal_policy_reason"])

    def test_u1_high_tier_remains_quoted_shadow(self):
        candidate = open_record(
            rule="ob", dir="UP", phase=60, mp=0.75, regime="UNCERTAIN", tk=0,
            btc_move_pct=0.01,
        )
        result = quote_shadow.quote_candidate(
            FakeClient(price=0.75, display_price=0.75), "wallet", candidate,
        )
        self.assertEqual(result["status"], "QUOTED")
        self.assertTrue(result["research_executable"])
        self.assertFalse(result["signal_policy_approved"])
        self.assertFalse(result["live_executable"])

    def test_s1_up_trend_is_quoted_but_never_live_executable(self):
        candidate = open_record(
            rule="ob", dir="DOWN", phase=30, mp=0.50,
            regime="UP_TREND", tk=0,
        )
        candidate["_adaptive_regime"] = "UP_TREND"
        selector = {
            "plan": {"UP_TREND": []},
            "quote_watchlist": [candidate["_cell_id"]],
        }
        selected = quote_shadow.select_candidates([candidate], selector, set())
        self.assertEqual(len(selected), 1)
        client = FakeClient(price=0.50, display_price=0.50)
        result = quote_shadow.quote_candidate(client, "wallet", selected[0])
        self.assertEqual(client.quote_calls[0]["amount_usdt"], Decimal("2.0"))
        self.assertFalse(result["signal_policy_approved"])
        self.assertTrue(result["research_executable"])
        self.assertFalse(result["live_executable"])

    def test_up_execution_filter_keeps_high_quotes_as_non_executable_shadow(self):
        candidate = open_record(
            rule="market_ob_taker", dir="UP", phase=30, mp=0.78,
        )
        selector = {
            "plan": {"CHOP": []},
            "quote_watchlist": [candidate["_cell_id"]],
        }
        selected = quote_shadow.select_candidates([candidate], selector, set())
        self.assertEqual(selected[0]["_shadow_cohort"], "up_execution_filter")
        result = quote_shadow.quote_candidate(
            FakeClient(price=0.76, display_price=0.78), "wallet", selected[0]
        )
        self.assertEqual(result["status"], "QUOTED")
        self.assertEqual(result["amount_usdt"], 2.0)
        self.assertEqual(result["execution_ceiling"], 0.74)
        self.assertFalse(result["quote_within_execution_ceiling"])
        self.assertFalse(result["live_executable"])

    def test_up_execution_filter_accepts_quote_with_required_headroom(self):
        candidate = open_record(
            rule="market_ob_taker", dir="UP", phase=30, mp=0.73,
            regime="UP_TREND", tk=75,
        )
        selector = {
            "plan": {"CHOP": []},
            "quote_watchlist": [candidate["_cell_id"]],
        }
        selected = quote_shadow.select_candidates([candidate], selector, set())
        result = quote_shadow.quote_candidate(
            FakeClient(price=0.72, display_price=0.73), "wallet", selected[0]
        )
        self.assertEqual(result["execution_ceiling"], 0.74)
        self.assertTrue(result["quote_within_execution_ceiling"])
        self.assertTrue(result["has_execution_headroom"])
        self.assertTrue(result["research_executable"])
        self.assertFalse(result["live_executable"])

    def test_live_quote_is_preserved_when_signal_policy_blocks_execution(self):
        candidate = open_record(
            rule="market_ob_taker", dir="UP", phase=30, mp=0.60,
            regime="UNCERTAIN", tk=92.5,
        )
        result = quote_shadow.quote_candidate(
            FakeClient(price=0.50, display_price=0.50), "wallet", candidate
        )
        self.assertEqual(result["status"], "QUOTED")
        self.assertFalse(result["signal_policy_approved"])
        self.assertIn("outside approved CHOP", result["signal_policy_reason"])
        self.assertFalse(result["live_executable"])

    def test_quote_diagnostics_split_market_move_from_execution_drift(self):
        client = FakeClient(price=0.66, display_price=0.64)
        record = open_record(mp=0.60, rule="strict_down", phase=120)
        record.update(
            _live_entry_role="PRIMARY",
            _live_entry_role_approved=True,
        )
        result = quote_shadow.quote_candidate(
            client, "wallet", record
        )
        self.assertAlmostEqual(result["signal_to_display_drift"], 0.04)
        self.assertAlmostEqual(result["display_to_quote_drift"], 0.02)
        self.assertTrue(result["shadow_live_equivalent_executable"])
        self.assertTrue(result["live_executable"])
        self.assertTrue(result["has_execution_headroom"])

    def test_optimization_tags_use_real_quote_fields(self):
        low_up = quote_shadow.quote_candidate(
            FakeClient(price=0.62, display_price=0.61), "wallet",
            open_record(rule="market_ob_taker", dir="UP", phase=30, mp=0.60),
        )
        s1 = quote_shadow.quote_candidate(
            FakeClient(price=0.50, display_price=0.50), "wallet",
            open_record(rule="ob", dir="DOWN", phase=30, mp=0.50),
        )
        self.assertIn("low_up_drift_le_0.02", low_up["experiment_tags"])
        self.assertIn("s1_quote_gte_0.50", s1["experiment_tags"])

    def test_s6_forward_experiment_tags_split_drop_and_quote_independently(self):
        base = {
            "status": "QUOTED",
            "time": "2026-09-11T22:40:00+00:00",
            "cell_id": "ob:DOWN:60:0.55-0.69",
            "price_drift": 0.0,
        }
        strong_low = quote_shadow.quote_experiment_tags({
            **base, "quote_price": 0.64, "entry_btc_move_pct": -0.025,
        })
        weak_high = quote_shadow.quote_experiment_tags({
            **base, "quote_price": 0.65, "entry_btc_move_pct": -0.0249,
        })
        self.assertIn("s6_btc_drop_ge_0.025", strong_low)
        self.assertIn("s6_quote_le_0.64", strong_low)
        self.assertIn("s6_drop_ge_0.025_and_quote_le_0.64", strong_low)
        self.assertIn("s6_btc_drop_lt_0.025", weak_high)
        self.assertIn("s6_quote_gt_0.64", weak_high)
        self.assertNotIn("s6_drop_ge_0.025_and_quote_le_0.64", weak_high)
        self.assertEqual(quote_shadow.quote_experiment_tags({
            **base,
            "time": "2026-09-11T22:38:59+00:00",
            "quote_price": 0.64,
            "entry_btc_move_pct": -0.03,
        }), [])

    def test_s3_timing_experiments_are_delayed_quote_only_candidates(self):
        candidate = open_record(
            rule="strict_down", dir="DOWN", phase=120, mp=0.60,
        )
        seen = set()
        scheduled = quote_shadow.schedule_s3_timing_experiments([candidate], seen)
        self.assertEqual(
            {row["_experimental_quote_phase"] for row in scheduled}, {105, 110}
        )
        self.assertTrue(all(
            row["_quote_sources"] == ["timing_experiment"] for row in scheduled
        ))
        due, future = quote_shadow.split_due_timing_experiments(
            scheduled, candidate["_dt"].timestamp() + 12,
        )
        self.assertEqual([row["_experimental_quote_phase"] for row in due], [110])
        self.assertEqual([row["_experimental_quote_phase"] for row in future], [105])

    def test_same_market_shadow_is_retained_but_dedup_blocked(self):
        candidate = open_record(
            rule="strict_down", dir="DOWN", phase=120, mp=0.60,
            regime="CHOP", market_id="market-1",
        )
        live_state = {"intents": {"market-1:market_ob_taker:30": {
            "status": "FILLED",
            "order_counted": True,
            "created_at": 1,
            "market_id": "market-1",
            "rule": "market_ob_taker",
            "direction": "UP",
            "phase": 30,
            "amount_usdt": "2",
            "filled_usdt": "2",
        }}}
        selected = quote_shadow.select_candidates(
            [candidate], {
                "plan": {"CHOP": []},
                "quote_watchlist": [candidate["_cell_id"]],
            },
            set(), live_state,
        )
        self.assertEqual(len(selected), 1)
        self.assertEqual(selected[0]["_live_entry_role"], "SAME_MARKET_DEDUP_BLOCKED")
        client = FakeClient(price=0.60, display_price=0.60)
        result = quote_shadow.quote_candidate(client, "wallet", selected[0])
        self.assertEqual(client.quote_calls[0]["amount_usdt"], Decimal("2.0"))
        self.assertEqual(result["amount_usdt"], 2.0)
        self.assertFalse(result["shadow_live_equivalent_executable"])

    def test_same_market_demoted_s3_pair_is_blocked(self):
        candidate = open_record(
            rule="ob", dir="DOWN", phase=30, mp=0.50,
            regime="CHOP", market_id="market-1", btc_move_pct=-0.01,
        )
        live_state = {"intents": {"market-1:strict_down:120": {
            "status": "FILLED", "order_counted": True, "created_at": 1,
            "market_id": "market-1", "rule": "strict_down", "direction": "DOWN",
            "phase": 120, "amount_usdt": "4", "filled_usdt": "4",
            "policy_id": "strict_down_down_120_055_069_uncertain_primary_4u",
        }}}
        selected = quote_shadow.select_candidates(
            [candidate], {
                "plan": {"CHOP": []},
                "quote_watchlist": [candidate["_cell_id"]],
            }, set(), live_state,
        )
        self.assertEqual(len(selected), 1)
        self.assertEqual(
            selected[0]["_live_entry_role"],
            "SAME_MARKET_DEDUP_BLOCKED",
        )
        result = quote_shadow.quote_candidate(
            FakeClient(price=0.50, display_price=0.50), "wallet", selected[0]
        )
        self.assertFalse(result["shadow_live_equivalent_executable"])
        self.assertFalse(result["live_executable"])
        self.assertEqual(result["fee_source"], "binance_quote_feeAmount")

    def test_same_direction_signal_is_blocked_by_same_market_dedup(self):
        candidate = open_record(
            rule="strict_down", dir="DOWN", phase=120, mp=0.60,
            market_id="market-1",
        )
        live_state = {"intents": {"market-1:ob:60": {
            "status": "FILLED",
            "order_counted": True,
            "created_at": 1,
            "market_id": "market-1",
            "rule": "ob",
            "direction": "DOWN",
            "phase": 60,
            "amount_usdt": "2",
            "filled_usdt": "2",
        }}}
        selected = quote_shadow.select_candidates(
            [candidate], {
                "plan": {"CHOP": []},
                "quote_watchlist": [candidate["_cell_id"]],
            },
            set(), live_state,
        )
        self.assertEqual(len(selected), 1)
        self.assertEqual(selected[0]["_live_entry_role"], "SAME_MARKET_DEDUP_BLOCKED")
        self.assertFalse(selected[0]["_live_entry_role_approved"])
        result = quote_shadow.quote_candidate(
            FakeClient(price=0.60, display_price=0.60), "wallet", selected[0]
        )
        self.assertFalse(result["live_executable"])

    def test_blocked_live_candidate_falls_back_to_two_usdt_research_shadow(self):
        candidate = open_record(
            rule="strict_down", dir="DOWN", phase=120, mp=0.60,
            regime="CHOP", market_id="market-1",
        )
        live_state = {"intents": {"market-1:market_ob_taker:30": {
            "status": "FILLED", "order_counted": True, "created_at": 1,
            "market_id": "market-1", "rule": "market_ob_taker",
            "direction": "UP", "phase": 30, "amount_usdt": "2",
            "filled_usdt": "2",
        }}}
        selector = {
            "plan": {"CHOP": [candidate["_cell_id"]]},
            "quote_watchlist": [candidate["_cell_id"]],
        }
        selected = quote_shadow.select_candidates(
            [candidate], selector, set(), live_state,
        )
        self.assertEqual(len(selected), 1)
        self.assertEqual(selected[0]["_shadow_amount_usdt"], 2.0)

    def test_s7_uncertain_uses_four_usdt_and_matches_live_policy(self):
        candidate = open_record(
            rule="strict_down", dir="DOWN", phase=60, mp=0.60,
            regime="UNCERTAIN", market_id="market-s7",
        )
        candidate["_adaptive_regime"] = "UNCERTAIN"
        candidate["_cell_id"] = "strict_down:DOWN:60:0.55-0.69"
        selected = quote_shadow.select_candidates(
            [candidate], {
                "plan": {"UNCERTAIN": [candidate["_cell_id"]]},
                "quote_watchlist": [candidate["_cell_id"]],
            }, set(), {"intents": {}},
        )
        self.assertEqual(len(selected), 1)
        self.assertTrue(selected[0]["_live_entry_role_approved"])
        self.assertEqual(selected[0]["_shadow_amount_usdt"], 4.0)
        result = quote_shadow.quote_candidate(
            FakeClient(price=0.60, display_price=0.60), "wallet", selected[0]
        )
        self.assertTrue(result["live_executable"])
        self.assertEqual(result["amount_usdt"], 4.0)

    def test_opposite_protection_summary_uses_combined_market_pnl(self):
        quote = {
            "shadow_cohort": "opposite_protection", "status": "QUOTED",
            "live_executable": True, "title": "market-one",
            "rule": "ob", "direction": "DOWN", "phase": 60,
            "first_live_rule": "market_ob_taker",
            "first_live_direction": "UP", "first_live_phase": 30,
            "amount_usdt": 1.0, "net_shares": 1.9,
            "fee_share_qty": 0.02, "quote_price": 0.5,
        }
        research = {
            "status": "SETTLED", "strategy_version": "research_v73_ob_60s",
            "title": "market-one", "rule": "ob", "dir": "DOWN",
            "phase": 60, "ok": True,
        }
        live_state = {"intents": {"market:market_ob_taker:30": {
            "settlement_counted": True, "market_title": "market-one",
            "rule": "market_ob_taker", "direction": "UP", "phase": 30,
            "realized_pnl": "-2",
        }}}
        with tempfile.TemporaryDirectory() as folder:
            research_path = Path(folder) / "research.jsonl"
            live_path = Path(folder) / "live.json"
            research_path.write_text(json.dumps(research) + "\n", encoding="utf-8")
            live_path.write_text(json.dumps(live_state), encoding="utf-8")
            with patch.object(quote_shadow, "RESEARCH_LOG", research_path), \
                    patch.object(quote_shadow, "LIVE_STATE_FILE", live_path):
                result = quote_shadow.summarize_opposite_protection([quote])
        self.assertEqual(result["settled"], 1)
        self.assertEqual(result["improved"], 1)
        self.assertAlmostEqual(result["protection_pnl"], 0.9)
        self.assertAlmostEqual(result["combined_pnl"], -1.1)
        self.assertAlmostEqual(result["estimated_fee_usdt"], 0.01)

    def test_direction_alignment_summary_splits_quote_realistic_results(self):
        quotes = [
            {
                "status": "QUOTED", "live_executable": True,
                "quote_protocol_version": quote_shadow.QUOTE_PROTOCOL_VERSION,
                "title": "aligned-market", "rule": "strict_down", "direction": "DOWN",
                "phase": 120, "cell_id": "strict_down:DOWN:120:0.55-0.69",
                "direction_alignment": "ALIGNED", "amount_usdt": 2.0,
                "net_shares": 3.0, "fee_share_qty": 0.02, "quote_price": 0.6,
            },
            {
                "status": "QUOTED", "live_executable": True,
                "quote_protocol_version": quote_shadow.QUOTE_PROTOCOL_VERSION,
                "title": "conflict-market", "rule": "strict_down", "direction": "DOWN",
                "phase": 120, "cell_id": "strict_down:DOWN:120:0.55-0.69",
                "direction_alignment": "CONFLICT", "amount_usdt": 2.0,
                "net_shares": 3.0, "fee_share_qty": 0.02, "quote_price": 0.6,
            },
        ]
        research = [
            {
                "status": "SETTLED", "strategy_version": "research_v73_strict_down_120s",
                "settlement_source": "binance_resolved", "title": "aligned-market",
                "rule": "strict_down", "dir": "DOWN", "phase": 120, "ok": True,
            },
            {
                "status": "SETTLED", "strategy_version": "research_v73_strict_down_120s",
                "settlement_source": "binance_resolved", "title": "conflict-market",
                "rule": "strict_down", "dir": "DOWN", "phase": 120, "ok": False,
            },
        ]
        with tempfile.TemporaryDirectory() as folder:
            research_path = Path(folder) / "research.jsonl"
            research_path.write_text(
                "".join(json.dumps(row) + "\n" for row in research),
                encoding="utf-8",
            )
            with patch.object(quote_shadow, "RESEARCH_LOG", research_path):
                result = quote_shadow.summarize_direction_alignment(quotes)
        self.assertEqual(result["ALIGNED"]["settled"], 1)
        self.assertEqual(result["ALIGNED"]["wins"], 1)
        self.assertAlmostEqual(result["ALIGNED"]["net_pnl"], 1.0)
        self.assertEqual(result["CONFLICT"]["settled"], 1)
        self.assertEqual(result["CONFLICT"]["losses"], 1)
        self.assertAlmostEqual(result["CONFLICT"]["net_pnl"], -2.0)

    def test_quote_requires_live_execution_headroom(self):
        record = open_record(mp=0.60, rule="strict_down", phase=120)
        record.update(
            _live_entry_role="PRIMARY",
            _live_entry_role_approved=True,
        )
        self.assertTrue(
            quote_shadow.quote_candidate(
                FakeClient(price=0.68, display_price=0.60), "wallet", record
            )["shadow_live_equivalent_executable"]
        )
        self.assertFalse(
            quote_shadow.quote_candidate(
                FakeClient(price=0.69, display_price=0.60), "wallet", record
            )["shadow_live_equivalent_executable"]
        )

    def test_module_has_no_mutating_prediction_call(self):
        source = inspect.getsource(quote_shadow)
        for forbidden in (
            ".place_market_order(",
            "place-order-bundle",
            ".batch_redeem(",
            "batch-redeem",
            "fundTransfer",
        ):
            self.assertNotIn(forbidden, source)

    def test_warm_tracker_counts_each_open_snapshot_once(self):
        first = open_record(ts="2026-08-01T00:00:00+00:00")
        duplicate_settlement = dict(first, status="SETTLED", pnl=0.38)
        second = open_record(
            ts="2026-08-01T00:01:00+00:00",
            title="market-two",
        )
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "research.jsonl"
            path.write_text(
                "".join(json.dumps(row, default=str) + "\n"
                        for row in (first, duplicate_settlement, second)),
                encoding="utf-8",
            )
            tracker = quote_shadow.AdaptiveRegimeTracker()
            offset = quote_shadow.warm_tracker(path, tracker)
            self.assertEqual(offset, path.stat().st_size)
            self.assertEqual(len(tracker.scores), 2)


if __name__ == "__main__":
    unittest.main()
