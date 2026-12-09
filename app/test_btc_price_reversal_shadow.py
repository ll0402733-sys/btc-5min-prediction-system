import ast
import json
import tempfile
import time
import tracemalloc
import unittest
from contextlib import ExitStack
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import btc_price_reversal_shadow as shadow
import predict_shadow_reconcile as reconciliation
from btc_live_execution import BinanceOfficialResultClient, PredictionClient


class FakeQuoteClient:
    def __init__(self):
        self.quote_calls = 0

    def prediction_markets(self):
        return {
            "marketTopics": [{
                "title": "BTC Up or Down 5m",
                "markets": [{
                    "marketId": "m1",
                    "title": "window-1",
                    "tradingStatus": "OPEN",
                    "outcomes": [
                        {"name": "Up", "price": "0.40", "tokenId": "up-public"},
                        {"name": "Down", "price": "0.60", "tokenId": "down-public"},
                    ],
                }],
            }],
        }

    def quote(self, **kwargs):
        self.quote_calls += 1
        return {
            "quoteId": "must-not-be-persisted",
            "tokenId": kwargs["token_id"],
            "side": "BUY",
            "amountIn": str(2 * 10**18),
            "amountOut": str(int(3.2 * 10**18)),
            "feeAmount": str(int(0.05 * 10**18)),
            "averagePrice": "0.60",
            "expireAt": int(time.time() * 1000) + 10_000,
        }

    def resolve_market(self, signal):
        direction = str(signal.get("dir", "")).upper()
        return SimpleNamespace(
            market_id=101,
            category_slug="btc-updown-5m-test",
            question=signal.get("title"),
            outcome_name=direction.title(),
            token_id=f"{direction.lower()}-must-not-be-persisted",
            fee_rate_bps=0,
            decimal_precision=2,
            is_neg_risk=False,
            is_yield_bearing=False,
        )

    def quote_market_buy(self, *, market, direction, stake_usdt, slippage_bps):
        self.quote_calls += 1
        return SimpleNamespace(
            average_price=Decimal("0.60"),
            best_book_price=Decimal("0.60"),
            worst_book_price=Decimal("0.60"),
            signed_max_price=Decimal("0.612244897959183673"),
            planned_spend_usdt=Decimal("2.0"),
            gross_shares=Decimal("3.2"),
            estimated_fee_shares=Decimal("0"),
            estimated_net_shares=Decimal("3.2"),
            slippage_bps=slippage_bps,
            depth_levels=1,
            orderbook_update_timestamp_ms=int(time.time() * 1000),
            market=market,
        )

    def prediction_market_detail(self, market_topic_id):
        return {
            "variantData": {"startPrice": "100000", "endPrice": "99980"},
            "markets": [{
                "marketId": "m1",
                "status": "RESOLVED",
                "outcomes": [
                    {"name": "Up", "price": "0"},
                    {"name": "Down", "price": "1"},
                ],
            }],
        }


def feed(distance=15.0, remaining=60.0):
    captured = int(time.time() * 1000)
    return {
        "captured_at": shadow.utc_iso(captured / 1000),
        "captured_at_epoch_ms": captured,
        "source": "binance_spot_depth20_100ms",
        "spot_mid": 100_000 + distance,
        "best_bid": 100_014,
        "best_ask": 100_016,
        "depth_age_ms": 20,
        "trade_age_ms": 40,
        "healthy": True,
        "market": {
            "market_id": "m1",
            "market_topic_id": "t1",
            "title": "window-1",
            "start_at_epoch_ms": captured - int((300 - remaining) * 1000),
            "end_at_epoch_ms": captured + int(remaining * 1000),
            "start_price": 100_000,
            "price_feed_provider": "CHAINLINK",
        },
    }


class PriceReversalShadowTests(unittest.TestCase):
    def test_direction_is_the_trailing_outcome(self):
        self.assertEqual(shadow.signal_direction(100, 101), "DOWN")
        self.assertEqual(shadow.signal_direction(100, 99), "UP")
        self.assertIsNone(shadow.signal_direction(100, 100))

    def test_feed_freshness_uses_embedded_exchange_clock_offset(self):
        local_ms = int(time.time() * 1000)
        sample = feed(distance=10, remaining=60)
        sample["exchange_clock"] = {"synced": True, "offset_ms": 700.0}
        sample["captured_at_epoch_ms"] = local_ms + 700
        self.assertEqual(
            shadow.feed_capture_age_ms(sample, local_epoch_ms=local_ms + 125),
            125,
        )
        self.assertTrue(shadow.feed_is_fresh(sample, local_now=(local_ms + 125) / 1000))
        sample["depth_age_ms"] = 1501
        self.assertFalse(shadow.feed_is_fresh(sample, local_now=(local_ms + 125) / 1000))

    def test_trigger_window_is_narrow_and_not_backfilled(self):
        node = shadow.TRIGGER_NODES[0]
        self.assertTrue(shadow.node_due(node, 60.8))
        self.assertTrue(shadow.node_due(node, 58.0))
        self.assertFalse(shadow.node_due(node, 57.4))
        self.assertFalse(shadow.node_due(node, 61.3))

    def test_legacy_threshold_memberships_remain_readable_for_history(self):
        node = shadow.TRIGGER_NODES[0]
        self.assertEqual(
            shadow.cohort_memberships(node, 19.9),
            ["T20", "R60_T20", "T30", "R60_T30", "T50", "R60_T50"],
        )
        self.assertEqual(
            shadow.cohort_memberships(node, 25),
            ["T30", "R60_T30", "T50", "R60_T50"],
        )
        self.assertEqual(
            shadow.cohort_memberships(node, 40),
            ["T50", "R60_T50"],
        )
        self.assertEqual(shadow.cohort_memberships(node, 51), [])

    def test_distance_intervals_are_mutually_exclusive(self):
        self.assertEqual(shadow.distance_interval(20), "D00_20")
        self.assertEqual(shadow.distance_interval(20.01), "D20_25")
        self.assertEqual(shadow.distance_interval(25), "D20_25")
        self.assertEqual(shadow.distance_interval(25.01), "D25_30")
        self.assertEqual(shadow.distance_interval(30.01), "D30_50")
        self.assertEqual(shadow.distance_interval(51), "DGT50")

    def test_d00_20_fine_distance_bands_are_mutually_exclusive(self):
        self.assertEqual(shadow.d00_20_distance_band(0), "D00_05")
        self.assertEqual(shadow.d00_20_distance_band(5), "D00_05")
        self.assertEqual(shadow.d00_20_distance_band(5.01), "D05_10")
        self.assertEqual(shadow.d00_20_distance_band(10.01), "D10_15")
        self.assertEqual(shadow.d00_20_distance_band(15.01), "D15_20")
        self.assertIsNone(shadow.d00_20_distance_band(20.01))

    def test_d00_20_detailed_trajectory_splits_approach(self):
        self.assertEqual(shadow.d00_20_trajectory_detail(-15), "APPROACH_GE15")
        self.assertEqual(shadow.d00_20_trajectory_detail(-5), "APPROACH_5_15")
        self.assertEqual(shadow.d00_20_trajectory_detail(-4.99), "FLAT_LT5")
        self.assertEqual(shadow.d00_20_trajectory_detail(5), "WIDEN_5_15")
        self.assertEqual(shadow.d00_20_trajectory_detail(15), "WIDEN_GE15")

    def test_d00_20_pre_registered_cohorts_identify_primary_and_secondary(self):
        row = {
            "node": "R30",
            "d00_20_distance_band": "D10_15",
            "direction": "DOWN",
            "crossing_observation_exact": True,
            "crossing_count_bucket": "CROSS_0_SAMPLED",
            "trajectory_bucket": "FLAT_LT5",
        }
        cohorts = shadow.d00_20_cohort_memberships(row)
        self.assertIn("D20_C0_ALL", cohorts)
        self.assertIn("D20_C1_EXACT_NO_CROSS", cohorts)
        self.assertIn("D20_C2_DOWN_EXACT_NO_CROSS", cohorts)
        self.assertIn("D20_C3_DOWN_EXACT_NO_CROSS_FLAT", cohorts)

    def test_refined_cohorts_are_forward_only_and_quote_secondary_is_nested(self):
        row = {
            "node": "R30",
            "d00_20_distance_band": "D15_20",
            "direction": "DOWN",
            "crossing_observation_exact": True,
            "crossing_count_bucket": "CROSS_0_SAMPLED",
            "trajectory_bucket": "FLAT_LT5",
            "local_market_regime": "CHOP",
            "quote_price": 0.20,
        }
        historical = shadow.d00_20_cohort_memberships(row)
        self.assertNotIn(
            "D20_C4_DOWN_NO_CROSS_D10_20_CHOP_UNCERTAIN", historical
        )
        row["r30_refined_forward_schema"] = shadow.R30_REFINED_FORWARD_SCHEMA
        forward = shadow.d00_20_cohort_memberships(row)
        self.assertIn("D20_C4_DOWN_NO_CROSS_D10_20_CHOP_UNCERTAIN", forward)
        self.assertIn("D20_C5_C4_QUOTE_010_029", forward)
        row["quote_price"] = 0.30
        outside_quote = shadow.d00_20_cohort_memberships(row)
        self.assertIn(
            "D20_C4_DOWN_NO_CROSS_D10_20_CHOP_UNCERTAIN", outside_quote
        )
        self.assertNotIn("D20_C5_C4_QUOTE_010_029", outside_quote)

    def test_trajectory_buckets_measure_change_not_final_distance(self):
        self.assertEqual(shadow.trajectory_bucket(-5), "APPROACH_GE5")
        self.assertEqual(shadow.trajectory_bucket(-4.99), "FLAT_LT5")
        self.assertEqual(shadow.trajectory_bucket(5), "WIDEN_5_15")
        self.assertEqual(shadow.trajectory_bucket(15), "WIDEN_GE15")

    def test_forward_trajectory_counts_sampled_crossings(self):
        first = feed(distance=12, remaining=60)
        track = shadow.start_trajectory(first)
        second = feed(distance=-3, remaining=45)
        second["captured_at_epoch_ms"] = first["captured_at_epoch_ms"] + 1000
        track = shadow.update_trajectory(track, second)
        third = feed(distance=4, remaining=30)
        third["captured_at_epoch_ms"] = first["captured_at_epoch_ms"] + 2000
        track = shadow.update_trajectory(track, third)
        self.assertEqual(track["crossing_count"], 2)
        self.assertTrue(track["complete_from_r60"])

    def test_recent_movement_records_price_and_distance_direction(self):
        first = feed(distance=10, remaining=60)
        track = shadow.start_trajectory(first)
        second = feed(distance=15, remaining=55)
        second["captured_at_epoch_ms"] = first["captured_at_epoch_ms"] + 5000
        track = shadow.update_trajectory(track, second)
        fields = shadow.recent_movement_fields(
            track,
            captured_epoch_ms=second["captured_at_epoch_ms"],
            opening_reference_price=100_000,
            seconds=5,
        )
        self.assertEqual(fields["recent_5s_price_direction"], "UP")
        self.assertEqual(fields["recent_5s_distance_direction"], "WIDEN")
        self.assertAlmostEqual(fields["recent_5s_spot_change_usd"], 5)
        self.assertAlmostEqual(
            fields["recent_5s_distance_velocity_usd_per_second"], 1
        )

    def test_d00_20_band_path_records_entry_exit_and_reentry(self):
        captured = int(time.time() * 1000)
        features = shadow.d00_20_band_path_features(
            {
                "recent_samples": [
                    [captured - 30_000, 100_010],
                    [captured - 20_000, 100_025],
                    [captured - 10_000, 100_015],
                    [captured, 100_012],
                ]
            },
            captured_epoch_ms=captured,
            opening_reference_price=100_000,
        )
        self.assertEqual(features["d00_20_band_entry_count"], 1)
        self.assertEqual(features["d00_20_band_exit_count"], 1)
        self.assertEqual(
            features["d00_20_band_transition_type"], "EXITED_AND_REENTERED"
        )

    def test_quoted_r30_marks_post_entry_favorable_and_adverse_path(self):
        first = feed(distance=10, remaining=60)
        track = shadow.start_trajectory(first)
        entry = feed(distance=8, remaining=30)
        entry["captured_at_epoch_ms"] = first["captured_at_epoch_ms"] + 30_000
        entry["market"]["end_at_epoch_ms"] = first["market"]["end_at_epoch_ms"]
        track = shadow.update_trajectory(track, entry)
        track = shadow.mark_r30_shadow_entry(track, entry, "DOWN")
        later = feed(distance=3, remaining=15)
        later["captured_at_epoch_ms"] = entry["captured_at_epoch_ms"] + 15_000
        later["market"]["end_at_epoch_ms"] = first["market"]["end_at_epoch_ms"]
        track = shadow.update_trajectory(track, later)
        fields = shadow.post_entry_path_fields(
            track, captured_epoch_ms=later["captured_at_epoch_ms"]
        )
        self.assertAlmostEqual(fields["r30_to_node_max_favorable_move_usd"], 5)
        self.assertAlmostEqual(fields["r30_to_node_max_adverse_move_usd"], 0)

    def test_r60_to_r30_velocity_uses_actual_elapsed_time(self):
        first = feed(distance=15, remaining=60)
        track = shadow.start_trajectory(first)
        second = feed(distance=9, remaining=30)
        second["captured_at_epoch_ms"] = first["captured_at_epoch_ms"] + 30_000
        track = shadow.update_trajectory(track, second)
        fields = shadow.trajectory_fields(
            shadow.TRIGGER_NODES[1],
            second,
            {
                "absolute_distance_usd": 15,
                "signed_distance_usd": 15,
                "capture_epoch_ms": first["captured_at_epoch_ms"],
            },
            track,
        )
        self.assertEqual(fields["r60_to_r30_distance_change_usd"], -6)
        self.assertEqual(fields["r60_to_r30_elapsed_seconds"], 30)
        self.assertAlmostEqual(
            fields["r60_to_r30_distance_velocity_usd_per_second"], -0.2
        )
        self.assertTrue(fields["crossing_observation_exact"])

    def test_profitability_path_features_are_pre_entry_and_live(self):
        captured = int(time.time() * 1000)
        samples = [
            [captured - 30_000 + index * 500, 100_000 + (2 if index % 2 else -2)]
            for index in range(61)
        ]
        features = shadow.profitability_path_features(
            {
                "recent_samples": samples,
                "crossing_count": 60,
                "complete_from_r60": True,
            },
            captured_epoch_ms=captured,
            opening_reference_price=100_000,
            remaining_seconds=30,
        )
        self.assertEqual(
            features["profitability_research_schema"],
            shadow.PROFITABILITY_RESEARCH_SCHEMA,
        )
        self.assertTrue(features["local_market_regime_fresh"])
        self.assertEqual(features["local_market_regime"], "CHOP")
        self.assertLessEqual(features["r60_r30_path_efficiency_ratio"], 0.35)
        self.assertIsNotNone(features["distance_volatility_z"])
        self.assertEqual(features["profitability_path_span_seconds"], 30)

    def test_profitability_ev_gate_uses_only_prior_settled_rows(self):
        current = {
            "node": "R30",
            "capture_epoch_ms": 100_000,
            "signal_distance_interval": "D00_20",
            "trajectory_bucket": "FLAT_LT5",
            "crossing_count_bucket": "CROSS_0_SAMPLED",
            "forward_candidate_executable": True,
            "effective_price_including_fee": 0.10,
            "quote_request_ms": 1000,
            "quote_response_remaining_seconds_wall": 29.5,
            "display_to_quote_absolute": 0.01,
            "quote_return_distance_change_usd": 0.5,
            "quote_return_same_side_of_open": True,
            "quote_expiry_margin_seconds_at_response": 3,
            "local_market_regime_fresh": True,
            "local_market_regime": "UNCERTAIN",
        }
        history = []
        for index in range(30):
            history.append({
                "node": "R30",
                "capture_epoch_ms": index + 1,
                "signal_distance_interval": "D00_20",
                "trajectory_bucket": "FLAT_LT5",
                "crossing_count_bucket": "CROSS_0_SAMPLED",
                "status": "SETTLED",
                "won": index < 15,
                "real_data_audit_schema": shadow.REAL_DATA_AUDIT_SCHEMA,
                "forward_candidate_executable": True,
                "settlement_source": "binance_resolved",
            })
        history.extend({
            "node": "R30",
            "capture_epoch_ms": 200_000 + index,
            "signal_distance_interval": "D00_20",
            "trajectory_bucket": "FLAT_LT5",
            "crossing_count_bucket": "CROSS_0_SAMPLED",
            "status": "SETTLED",
            "won": True,
            "real_data_audit_schema": shadow.REAL_DATA_AUDIT_SCHEMA,
            "forward_candidate_executable": True,
            "settlement_source": "binance_resolved",
        } for index in range(100))
        result = shadow.profitability_evidence_snapshot(current, history)
        self.assertEqual(result["profitability_prior_markets"], 30)
        self.assertEqual(result["profitability_prior_wins"], 15)
        self.assertTrue(result["profitability_execution_quality_passed"])
        self.assertTrue(result["profitability_candidate_executable"])

    def test_profitability_execution_gate_rejects_slow_quote(self):
        current = {
            "node": "R30",
            "capture_epoch_ms": 100_000,
            "signal_distance_interval": "D00_20",
            "trajectory_bucket": "FLAT_LT5",
            "crossing_count_bucket": "CROSS_0_SAMPLED",
            "forward_candidate_executable": True,
            "effective_price_including_fee": 0.10,
            "quote_request_ms": 2000.1,
            "quote_response_remaining_seconds_wall": 29.5,
            "display_to_quote_absolute": 0.01,
            "quote_return_distance_change_usd": 0.5,
            "quote_return_same_side_of_open": True,
            "quote_expiry_margin_seconds_at_response": 3,
            "local_market_regime_fresh": True,
        }
        result = shadow.profitability_evidence_snapshot(current, [])
        self.assertFalse(result["profitability_execution_quality_passed"])
        self.assertFalse(result["profitability_candidate_executable"])
        self.assertIn(
            "quote_latency_under_2s",
            result["profitability_candidate_failed_reasons"],
        )

    def test_profitability_experiment_assignment_is_stable_and_exclusive(self):
        first = [shadow.profitability_experiment_arm(str(index)) for index in range(50)]
        second = [shadow.profitability_experiment_arm(str(index)) for index in range(50)]
        self.assertEqual(first, second)
        self.assertEqual(
            set(first), {"R30_MOMENTUM_CONTROL", "R15_LATE_REVERSAL"}
        )

    def test_momentum_experiment_uses_leading_real_quote_without_secret_output(self):
        client = FakeQuoteClient()
        sample = feed(distance=15, remaining=30)
        good_proxy = {
            "operational": True,
            "fresh_within_20s": True,
            "consecutive_failures": 0,
            "dedicated_proxy": shadow.REQUIRED_BINANCE_PROXY,
            "selected_route": "verified-route",
            "health_latency_ms": 100,
            "updated_at": shadow.utc_iso(),
        }
        with tempfile.TemporaryDirectory() as folder:
            state = Path(folder) / "feed.json"
            state.write_text(json.dumps(sample), encoding="utf-8")
            with patch.object(shadow, "FEED_STATE", state), patch.object(
                shadow, "proxy_status_summary", return_value=good_proxy
            ):
                result = shadow.evaluate_profitability_experiment(
                    client,
                    "private-wallet",
                    sample,
                    arm="R30_MOMENTUM_CONTROL",
                    proxy_status=good_proxy,
                )
        self.assertEqual(result["status"], "QUOTED")
        self.assertEqual(result["direction"], "UP")
        self.assertEqual(result["direction_model"], "leading_outcome_momentum")
        self.assertTrue(result["excluded_from_overall_reversal_pnl"])
        serialized = json.dumps(result)
        self.assertNotIn("private-wallet", serialized)
        self.assertNotIn("must-not-be-persisted", serialized)

    def test_profitability_experiment_settlement_stays_in_separate_ledger(self):
        latest = {
            "m1:PROFIT_EXPERIMENT:R15_LATE_REVERSAL": {
                "experiment_id": "m1:PROFIT_EXPERIMENT:R15_LATE_REVERSAL",
                "profitability_experiment_schema": (
                    shadow.PROFITABILITY_EXPERIMENT_SCHEMA
                ),
                "market_id": "m1",
                "title": "window-1",
                "arm": "R15_LATE_REVERSAL",
                "node": "R15",
                "status": "QUOTED",
                "direction": "DOWN",
                "net_shares": 3.2,
                "stake_usdt": 2.0,
                "quote_contract_valid": True,
                "experiment_execution_aligned": True,
            }
        }
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder) / "experiments.jsonl"
            count = shadow.settle_profitability_experiments(
                latest,
                {"window-1": {
                    "result_direction": "DOWN",
                    "btc_start": 100_000,
                    "btc_end": 99_980,
                    "observation_source": "official_market_detail",
                }},
                output_path=output,
            )
            rows = [json.loads(line) for line in output.read_text().splitlines()]
        self.assertEqual(count, 1)
        self.assertAlmostEqual(rows[0]["net_pnl_usdt"], 1.2)
        self.assertTrue(rows[0]["excluded_from_overall_reversal_pnl"])
        self.assertEqual(rows[0]["settlement_source"], "binance_resolved")

    def test_r30_analysis_separates_discovery_and_forward_validation(self):
        latest = {
            "old:R60": {
                "attempt_id": "old:R60", "market_id": "old", "node": "R60",
                "absolute_distance_usd": 35, "signed_distance_usd": 35,
                "status": "SETTLED", "capture_time": "2026-01-01T00:00:00+00:00",
            },
            "old:R30": {
                "attempt_id": "old:R30", "market_id": "old", "node": "R30",
                "absolute_distance_usd": 23, "signed_distance_usd": 23,
                "status": "SETTLED", "won": True, "net_pnl_usdt": 8,
                "quote_price": 0.20, "capture_time": "2026-01-01T00:00:30+00:00",
            },
            "new:R60": {
                "attempt_id": "new:R60", "market_id": "new", "node": "R60",
                "absolute_distance_usd": 12, "signed_distance_usd": 12,
                "status": "SETTLED", "capture_time": "2026-01-02T00:00:00+00:00",
            },
            "new:R30": {
                "attempt_id": "new:R30", "market_id": "new", "node": "R30",
                "absolute_distance_usd": 23, "signed_distance_usd": -23,
                "analysis_phase": shadow.FORWARD_ANALYSIS_PHASE,
                "status": "SETTLED", "won": False, "net_pnl_usdt": -2,
                "quote_price": 0.10, "capture_time": "2026-01-02T00:00:30+00:00",
            },
        }
        result = shadow.trajectory_analysis(latest)
        self.assertEqual(result["phases"][shadow.DISCOVERY_ANALYSIS_PHASE]["settled"], 1)
        self.assertEqual(result["phases"][shadow.FORWARD_ANALYSIS_PHASE]["settled"], 1)
        self.assertEqual(
            result["distance_trajectory_cells"]["D20_25|APPROACH_GE5"]["settled"], 1
        )
        self.assertEqual(result["crossed_cells"]["D20_25"]["settled"], 1)
        candidate = result["candidate_validation"]["D20_25_APPROACH"]
        self.assertEqual(candidate["historical_discovery"]["settled"], 1)
        self.assertEqual(candidate["forward_all_r30"]["settled"], 0)

    def test_first_policy_is_independent_for_each_threshold(self):
        first = {"20": {}, "30": {}, "50": {}}
        memberships = shadow.add_first_policy_memberships(
            "m1", ["T30", "R60_T30", "T50", "R60_T50"], first, "R60"
        )
        self.assertIn("R_FIRST_T30", memberships)
        self.assertIn("R_FIRST_T50", memberships)
        second = shadow.add_first_policy_memberships(
            "m1", ["T20", "R30_T20", "T30", "R30_T30", "T50", "R30_T50"],
            first,
            "R30",
        )
        self.assertIn("R_FIRST_T20", second)
        self.assertNotIn("R_FIRST_T30", second)
        self.assertNotIn("R_FIRST_T50", second)

    def test_r60_is_observation_only_and_r30_uses_one_quote(self):
        client = FakeQuoteClient()
        first = {"20": {}, "30": {}, "50": {}}
        r60 = shadow.evaluate_node(
            client, "private-wallet", feed(), shadow.TRIGGER_NODES[0], first
        )
        self.assertEqual(r60["status"], "OBSERVED")
        self.assertEqual(client.quote_calls, 0)
        sample = feed(distance=15, remaining=30)
        good_proxy = {
            "operational": True,
            "fresh_within_20s": True,
            "consecutive_failures": 0,
            "dedicated_proxy": shadow.REQUIRED_BINANCE_PROXY,
            "selected_route": "verified-route",
            "health_latency_ms": 100,
            "updated_at": shadow.utc_iso(),
        }
        with tempfile.TemporaryDirectory() as folder:
            state = Path(folder) / "feed.json"
            state.write_text(json.dumps(sample), encoding="utf-8")
            with patch.object(shadow, "FEED_STATE", state), patch.object(
                shadow, "proxy_status_summary", return_value=good_proxy
            ):
                result = shadow.evaluate_node(
                    client,
                    "private-wallet",
                    sample,
                    shadow.TRIGGER_NODES[1],
                    first,
                    proxy_status=good_proxy,
                )
        self.assertEqual(result["status"], "QUOTED")
        self.assertEqual(client.quote_calls, 1)
        self.assertEqual(result["stake_usdt"], 2.0)
        self.assertAlmostEqual(result["net_shares"], 3.2)
        serialized = json.dumps(result)
        self.assertNotIn("private-wallet", serialized)
        self.assertNotIn("must-not-be-persisted", serialized)
        self.assertNotIn("up-public", serialized)
        self.assertNotIn("down-public", serialized)

    def test_r30_d00_20_candidate_requires_current_real_data_hard_gate(self):
        client = FakeQuoteClient()
        sample = feed(distance=15, remaining=30)
        first = feed(distance=16, remaining=60)
        first["captured_at_epoch_ms"] = sample["captured_at_epoch_ms"] - 30_000
        first["captured_at"] = shadow.utc_iso(first["captured_at_epoch_ms"] / 1000)
        first["market"]["start_at_epoch_ms"] = sample["market"]["start_at_epoch_ms"]
        first["market"]["end_at_epoch_ms"] = sample["market"]["end_at_epoch_ms"]
        sample["market"]["start_at_epoch_ms"] = first["market"]["start_at_epoch_ms"]
        track = shadow.start_trajectory(first)
        track = shadow.update_trajectory(track, sample)
        good_proxy = {
            "operational": True,
            "fresh_within_20s": True,
            "consecutive_failures": 0,
            "dedicated_proxy": shadow.REQUIRED_BINANCE_PROXY,
            "selected_route": "verified-route",
            "health_latency_ms": 100,
            "updated_at": shadow.utc_iso(),
        }
        with tempfile.TemporaryDirectory() as folder:
            state = Path(folder) / "feed.json"
            state.write_text(json.dumps(sample), encoding="utf-8")
            with patch.object(shadow, "FEED_STATE", state), patch.object(
                shadow, "proxy_status_summary", return_value=good_proxy
            ):
                result = shadow.evaluate_node(
                    client,
                    "private-wallet",
                    sample,
                    shadow.TRIGGER_NODES[1],
                    {"20": {}, "30": {}, "50": {}},
                    r60_row={
                        "absolute_distance_usd": 16,
                        "signed_distance_usd": 16,
                        "capture_epoch_ms": first["captured_at_epoch_ms"],
                    },
                    trajectory=track,
                    proxy_status=good_proxy,
                )
        self.assertTrue(result["forward_candidate_executable"])
        self.assertTrue(result["d00_20_execution_aligned"])
        self.assertIn("D20_C2_DOWN_EXACT_NO_CROSS", result["d00_20_cohorts"])
        self.assertIn(
            "D20_C3_DOWN_EXACT_NO_CROSS_FLAT", result["d00_20_cohorts"]
        )
        self.assertEqual(
            result["real_data_audit_schema"], shadow.REAL_DATA_AUDIT_SCHEMA
        )
        self.assertTrue(result["proxy_ready_at_signal"])
        self.assertTrue(result["quote_return_feed_healthy"])
        self.assertTrue(result["quote_return_proxy_ready"])

    def test_legacy_executable_flag_is_not_hard_gate_evidence(self):
        latest = {
            "m1:R60": {
                "attempt_id": "m1:R60", "market_id": "m1", "node": "R60",
                "absolute_distance_usd": 30, "signed_distance_usd": 30,
                "status": "SETTLED", "capture_time": "2026-01-01T00:00:00+00:00",
            },
            "m1:R30": {
                "attempt_id": "m1:R30", "market_id": "m1", "node": "R30",
                "absolute_distance_usd": 23, "signed_distance_usd": 23,
                "analysis_phase": shadow.FORWARD_ANALYSIS_PHASE,
                "forward_candidate_executable": True,
                "status": "SETTLED", "won": True, "net_pnl_usdt": 2,
                "capture_time": "2026-01-01T00:00:30+00:00",
            },
        }
        result = shadow.trajectory_analysis(latest)
        aligned = result["candidate_validation"]["D20_25_APPROACH"][
            "forward_execution_aligned"
        ]
        self.assertEqual(aligned["metrics"]["markets"], 0)
        self.assertFalse(aligned["ready_for_live_discussion"])

    def test_quote_return_snapshot_rechecks_distance_band(self):
        current = feed(distance=27, remaining=28)
        response_ms = current["captured_at_epoch_ms"] + 100
        result = shadow.quote_return_snapshot(
            current,
            market_id="m1",
            opening_reference_price=100_000,
            market_end_epoch_ms=current["market"]["end_at_epoch_ms"],
            quote_response_epoch_ms=response_ms,
            signal_distance_interval="D20_25",
            signal_signed_distance_usd=23,
        )
        self.assertTrue(result["quote_return_feed_valid"])
        self.assertEqual(result["quote_return_distance_interval"], "D25_30")
        self.assertFalse(result["quote_return_same_signal_distance_interval"])
        self.assertEqual(result["quote_return_distance_change_usd"], 4)
        self.assertTrue(result["quote_return_same_side_of_open"])
        unhealthy = dict(current)
        unhealthy["healthy"] = False
        unhealthy["health_reason"] = "depth_stale"
        rejected = shadow.quote_return_snapshot(
            unhealthy,
            market_id="m1",
            opening_reference_price=100_000,
            market_end_epoch_ms=current["market"]["end_at_epoch_ms"],
            quote_response_epoch_ms=response_ms,
            signal_distance_interval="D20_25",
        )
        self.assertFalse(rejected["quote_return_feed_valid"])
        self.assertFalse(rejected["quote_return_feed_healthy"])

    def test_quote_return_snapshot_uses_exchange_clock_for_age_and_remaining(self):
        local_ms = int(time.time() * 1000)
        current = feed(distance=23, remaining=30)
        current["exchange_clock"] = {"synced": True, "offset_ms": 700.0}
        current["captured_at_epoch_ms"] = local_ms + 700
        current["market"]["end_at_epoch_ms"] = local_ms + 700 + 30_000
        result = shadow.quote_return_snapshot(
            current,
            market_id="m1",
            opening_reference_price=100_000,
            market_end_epoch_ms=current["market"]["end_at_epoch_ms"],
            quote_response_epoch_ms=local_ms + 100,
            snapshot_observed_epoch_ms=local_ms + 125,
            signal_distance_interval="D20_25",
            signal_signed_distance_usd=23,
        )
        self.assertTrue(result["quote_return_feed_valid"])
        self.assertEqual(result["quote_return_feed_age_ms"], 100)
        self.assertEqual(result["quote_return_feed_snapshot_age_ms"], 125)
        self.assertEqual(result["quote_response_remaining_seconds_wall"], 29.9)

    def test_dedicated_proxy_requires_healthy_fresh_17897_status(self):
        good = {
            "operational": True,
            "fresh_within_20s": True,
            "consecutive_failures": 0,
            "dedicated_proxy": "http://127.0.0.1:17897",
        }
        self.assertTrue(shadow.dedicated_proxy_ready(good))
        self.assertFalse(shadow.dedicated_proxy_ready({**good, "operational": False}))
        self.assertFalse(shadow.dedicated_proxy_ready({**good, "fresh_within_20s": False}))
        self.assertFalse(shadow.dedicated_proxy_ready({**good, "consecutive_failures": 1}))
        self.assertFalse(shadow.dedicated_proxy_ready({
            **good, "dedicated_proxy": "http://127.0.0.1:7897"
        }))

    def test_run_rejects_any_proxy_other_than_dedicated_17897(self):
        with patch.dict(
            shadow.os.environ,
            {"BTC_BINANCE_PROXY": "http://127.0.0.1:7897"},
        ):
            with self.assertRaises(shadow.LiveSafetyError):
                shadow.run(once=True)

    def test_regime_is_read_from_matching_local_snapshot_only(self):
        captured = int(time.time() * 1000)
        snapshot_time = shadow.utc_iso((captured - 1000) / 1000)
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "snapshots.csv"
            path.write_text(
                "ts,window,phase,regime\n"
                f'{snapshot_time},"window-1",30,CHOP\n',
                encoding="utf-8",
            )
            result = shadow.latest_regime_snapshot("window-1", captured, path)
        self.assertEqual(result["market_regime"], "CHOP")
        self.assertTrue(result["market_regime_fresh"])
        self.assertLessEqual(result["market_regime_age_ms"], 1100)

    def test_r30_distance_over_20_skips_quote(self):
        client = FakeQuoteClient()
        first = {"20": {}, "30": {}, "50": {}}
        result = shadow.evaluate_node(
            client,
            "private-wallet",
            feed(distance=20.01, remaining=30),
            shadow.TRIGGER_NODES[1],
            first,
        )
        self.assertEqual(result["status"], "SKIPPED_D00_20_SCOPE")
        self.assertEqual(client.quote_calls, 0)

    def test_legacy_profitability_experiments_are_not_active(self):
        self.assertFalse(shadow.LEGACY_PROFITABILITY_EXPERIMENTS_ACTIVE)

    def test_settlement_uses_net_shares_and_official_direction(self):
        latest = {
            "m1:R60": {
                "attempt_id": "m1:R60",
                "status": "QUOTED",
                "title": "window-1",
                "direction": "DOWN",
                "net_shares": 3.2,
                "cohorts": ["T20", "R60_T20"],
            }
        }
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder) / "shadow.jsonl"
            with patch.object(shadow, "OUTPUT_LOG", output):
                count = shadow.settle_quotes(
                    latest,
                    {"window-1": {"result_direction": "DOWN", "btc_start": 1, "btc_end": 2}},
                )
        self.assertEqual(count, 1)
        self.assertEqual(latest["m1:R60"]["status"], "SETTLED")
        self.assertAlmostEqual(latest["m1:R60"]["net_pnl_usdt"], 1.2)
        self.assertEqual(latest["m1:R60"]["settlement_source"], "binance_resolved")

    def test_final_path_direction_uses_r10_and_r5_observations(self):
        row = {"market_id": "m1", "opening_reference_price": 100}
        result = {"btc_end": 105}
        observations = {
            "m1:OBS_R10": {
                "status": "OBSERVED", "spot_mid": 110, "absolute_distance_usd": 10,
            },
            "m1:OBS_R5": {
                "status": "OBSERVED", "spot_mid": 95, "absolute_distance_usd": 5,
            },
        }
        fields = shadow.final_path_fields(row, result, observations)
        self.assertEqual(fields["final_10s_price_direction"], "DOWN")
        self.assertEqual(fields["final_10s_distance_direction"], "APPROACH")
        self.assertEqual(fields["final_5s_price_direction"], "UP")
        self.assertEqual(fields["final_5s_distance_direction"], "FLAT")

    def test_outlier_removal_never_drops_losses_when_wins_are_absent(self):
        rows = [
            {
                "status": "SETTLED", "net_pnl_usdt": -2, "market_id": str(index),
                "capture_time": f"2026-01-01T00:00:0{index}+00:00", "won": False,
            }
            for index in range(3)
        ]
        result = shadow._outlier_sensitivity(rows)
        self.assertEqual(result["remove_top_3"]["removed_profitable"], 0)
        self.assertEqual(result["remove_top_3"]["settled"], 3)
        self.assertEqual(result["remove_top_3"]["net_pnl"], -6)

    def test_non_official_settlement_is_ignored(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "research.jsonl"
            path.write_text(
                json.dumps({
                    "status": "SETTLED", "settlement_source": "next_window_reference",
                    "result_direction": "UP", "title": "window-1",
                }) + "\n",
                encoding="utf-8",
            )
            _, results = shadow.read_official_results(path, 0, {})
        self.assertEqual(results, {})

    def test_market_detail_resolves_windows_without_research_signals(self):
        result = shadow.query_official_result(
            FakeQuoteClient(),
            {"market_topic_id": "t1", "market_id": "m1"},
        )
        self.assertEqual(result["result_direction"], "DOWN")
        self.assertEqual(result["btc_start"], "100000")
        self.assertEqual(result["btc_end"], "99980")
        self.assertEqual(result["observation_source"], "official_market_detail")

    def test_market_detail_client_method_is_strictly_read_only_get(self):
        client = PredictionClient("public-key", "secret")
        client.request = Mock(return_value={})
        client.prediction_market_detail("topic-1")
        client.request.assert_called_once_with(
            "GET",
            "/sapi/v1/w3w/wallet/prediction/market/detail",
            {"marketTopicId": "topic-1"},
        )

    def test_official_result_client_exposes_only_narrow_signed_get_surface(self):
        client = BinanceOfficialResultClient("public-key", "secret")
        client.request_get = Mock(return_value={})
        client.prediction_market_detail("topic-1")
        client.request_get.assert_called_once_with(
            "/sapi/v1/w3w/wallet/prediction/market/detail",
            {"marketTopicId": "topic-1"},
        )
        self.assertFalse(hasattr(client, "quote"))
        self.assertFalse(hasattr(client, "place_market_order"))

    def test_raw_trajectory_captures_warmup_and_canonical_ticks(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            writer = shadow.RawTrajectoryWriter(root / "raw")
            recorder = shadow.RawTrajectoryRecorder(
                writer, state_path=root / "state.json"
            )
            first = feed(distance=80, remaining=124)
            first_ms = first["captured_at_epoch_ms"]
            self.assertTrue(recorder.observe(first, valid_feed=True, now_epoch_ms=first_ms))
            second = feed(distance=75, remaining=119)
            second["market"]["market_id"] = "m1"
            second["market"]["title"] = "window-1"
            second["market"]["start_at_epoch_ms"] = first["market"]["start_at_epoch_ms"]
            second["market"]["end_at_epoch_ms"] = first["market"]["end_at_epoch_ms"]
            second["captured_at_epoch_ms"] = first_ms + 5000
            second["captured_at"] = shadow.utc_iso((first_ms + 5000) / 1000)
            self.assertTrue(recorder.observe(second, valid_feed=True, now_epoch_ms=first_ms + 5001))
            self.assertEqual(len(writer.buffer), 2)
            self.assertFalse(writer.buffer[0]["canonical_r120_to_r0"])
            self.assertTrue(writer.buffer[1]["canonical_r120_to_r0"])
            self.assertEqual(writer.buffer[0]["distance_interval"], "DGT50")
            self.assertEqual(recorder.active["canonical_sample_count"], 1)

    def test_raw_trajectory_deduplicates_feed_capture_timestamp(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            writer = shadow.RawTrajectoryWriter(root / "raw")
            recorder = shadow.RawTrajectoryRecorder(
                writer, state_path=root / "state.json"
            )
            sample = feed(distance=10, remaining=100)
            captured = sample["captured_at_epoch_ms"]
            self.assertTrue(recorder.observe(sample, valid_feed=True, now_epoch_ms=captured))
            self.assertFalse(recorder.observe(sample, valid_feed=True, now_epoch_ms=captured + 200))
            self.assertEqual(
                sum(item["event_type"] == "TICK" for item in writer.buffer), 1
            )

    def test_direct_raw_depth_uses_real_book_and_dedicated_proxy_metadata(self):
        local = feed(distance=10, remaining=100)
        received = local["captured_at_epoch_ms"] + 100
        direct = shadow.RawTrajectorySampler.direct_feed_from_message(
            json.dumps({
                "lastUpdateId": 1,
                "bids": [["100020", "1"], ["100019", "2"]],
                "asks": [["100022", "1"], ["100023", "2"]],
            }),
            local,
            received_epoch_ms=received,
        )
        self.assertEqual(direct["best_bid"], 100020)
        self.assertEqual(direct["best_ask"], 100022)
        self.assertEqual(direct["spot_mid"], 100021)
        self.assertEqual(
            direct["raw_transport_proxy"], shadow.REQUIRED_BINANCE_PROXY
        )
        self.assertEqual(
            direct["source"], "binance_spot_depth20_100ms_configured_route"
        )

    def test_direct_raw_depth_keeps_exchange_clock_timestamp_basis(self):
        local = feed(distance=10, remaining=100)
        local["exchange_clock"] = {"synced": True, "offset_ms": 700.0}
        received = int(time.time() * 1000)
        direct = shadow.RawTrajectorySampler.direct_feed_from_message(
            json.dumps({
                "lastUpdateId": 1,
                "bids": [["100020", "1"]],
                "asks": [["100022", "1"]],
            }),
            local,
            received_epoch_ms=received,
        )
        self.assertEqual(direct["captured_at_epoch_ms"], received + 700)
        self.assertTrue(
            shadow.RawTrajectorySampler._valid_feed(direct, received / 1000)
        )

    def test_raw_stale_feed_records_gap_without_old_price_tick(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            writer = shadow.RawTrajectoryWriter(root / "raw")
            recorder = shadow.RawTrajectoryRecorder(
                writer, state_path=root / "state.json"
            )
            sample = feed(distance=10, remaining=100)
            captured = sample["captured_at_epoch_ms"]
            recorder.observe(sample, valid_feed=True, now_epoch_ms=captured)
            stale = dict(sample)
            stale["healthy"] = False
            stale["health_reason"] = "depth_stale"
            recorder.observe(stale, valid_feed=False, now_epoch_ms=captured + 1000)
            recorder.observe(stale, valid_feed=False, now_epoch_ms=captured + 1200)
            recovered = dict(sample)
            recovered["captured_at_epoch_ms"] = captured + 1500
            recovered["captured_at"] = shadow.utc_iso((captured + 1500) / 1000)
            recorder.observe(
                recovered, valid_feed=True, now_epoch_ms=captured + 1600
            )
            event_types = [item["event_type"] for item in writer.buffer]
            self.assertEqual(event_types.count("TICK"), 2)
            self.assertEqual(event_types.count("GAP_START"), 1)
            gap = next(item for item in writer.buffer if item["event_type"] == "GAP_START")
            self.assertNotIn("spot_mid", gap)
            gap_end = next(item for item in writer.buffer if item["event_type"] == "GAP_END")
            self.assertGreaterEqual(
                gap_end["observed_at_epoch_ms"], gap["observed_at_epoch_ms"]
            )
            self.assertEqual(gap_end["gap_duration_ms"], 600)

    def test_raw_market_rollover_writes_quality_summary(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            writer = shadow.RawTrajectoryWriter(root / "raw")
            recorder = shadow.RawTrajectoryRecorder(
                writer, state_path=root / "state.json"
            )
            first = feed(distance=10, remaining=100)
            captured = first["captured_at_epoch_ms"]
            recorder.observe(first, valid_feed=True, now_epoch_ms=captured)
            second = feed(distance=60, remaining=124)
            second["market"]["market_id"] = "m2"
            second["market"]["market_topic_id"] = "t2"
            second["market"]["title"] = "window-2"
            second["captured_at_epoch_ms"] = captured + 301_000
            second["market"]["start_at_epoch_ms"] = captured + 176_000
            second["market"]["end_at_epoch_ms"] = captured + 425_000
            recorder.observe(second, valid_feed=True, now_epoch_ms=captured + 301_000)
            summaries = [
                item for item in writer.buffer
                if item["event_type"] == "MARKET_CAPTURE_SUMMARY"
            ]
            self.assertEqual(len(summaries), 1)
            self.assertEqual(summaries[0]["market_id"], "m1")
            self.assertEqual(recorder.active["market_id"], "m2")

    def test_raw_captured_market_settles_without_quote_candidate(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            writer = shadow.RawTrajectoryWriter(root / "raw")
            recorder = shadow.RawTrajectoryRecorder(
                writer, state_path=root / "state.json"
            )
            sample = feed(distance=80, remaining=100)
            captured = sample["captured_at_epoch_ms"]
            recorder.observe(sample, valid_feed=True, now_epoch_ms=captured)
            found = recorder.settle_pending(
                FakeQuoteClient(),
                {"window-1": {
                    "result_direction": "DOWN",
                    "btc_start": 100_000,
                    "btc_end": 99_980,
                    "settlement_source": "binance_resolved",
                    "observation_source": "official_research_ledger",
                }},
                {},
                now=sample["market"]["end_at_epoch_ms"] / 1000 + 3,
            )
            self.assertEqual(found, 1)
            self.assertEqual(recorder.total_settled_markets, 1)
            rows = [
                json.loads(line)
                for path in (root / "raw").glob("*.jsonl")
                for line in path.read_text(encoding="utf-8").splitlines()
            ]
            settlement = next(
                item for item in rows if item["event_type"] == "MARKET_SETTLEMENT"
            )
            self.assertEqual(settlement["result_direction"], "DOWN")
            self.assertEqual(recorder.pending_markets, {})

    def test_raw_write_failure_is_retained_and_does_not_raise(self):
        with tempfile.TemporaryDirectory() as folder:
            writer = shadow.RawTrajectoryWriter(Path(folder) / "raw")
            writer.submit({
                "event_type": "TICK",
                "market_id": "m1",
                "market_start_epoch_ms": int(time.time() * 1000),
            })
            with patch("pathlib.Path.open", side_effect=OSError("disk unavailable")):
                self.assertFalse(writer.flush())
            self.assertEqual(len(writer.buffer), 1)
            self.assertEqual(writer.write_errors, 1)

    def test_atomic_state_replace_retries_transient_windows_reader_lock(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "state.json"
            real_replace = shadow.os.replace
            calls = {"count": 0}

            def transient_replace(source, target):
                calls["count"] += 1
                if calls["count"] < 3:
                    raise PermissionError("temporary reader lock")
                return real_replace(source, target)

            with patch.object(shadow.os, "replace", side_effect=transient_replace):
                shadow.atomic_json(path, {"ok": True})
            self.assertGreaterEqual(calls["count"], 3)
            self.assertEqual(json.loads(path.read_text()), {"ok": True})

    def test_restart_state_deduplicates_nodes(self):
        latest = {"m1:R60": {"attempt_id": "m1:R60", "market_id": "m1", "node": "R60"}}
        seen, first = shadow.restore_runtime_state(latest, {})
        self.assertIn("m1:R60", seen)
        self.assertEqual(set(first), {"20", "30", "50"})

    def test_source_has_no_state_changing_client_path(self):
        source = Path(shadow.__file__).read_text(encoding="utf-8")
        tree = ast.parse(source)
        client_calls = {
            node.func.attr
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id == "client"
        }
        self.assertLessEqual(
            client_calls,
            {
                "prediction_markets",
                "prediction_market_detail",
                "resolve_market",
                "quote_market_buy",
            },
        )
        self.assertNotIn("submit_prepared_order", source)
        self.assertNotIn("place-order-bundle", source)
        self.assertNotIn("batch-redeem", source)


class R30QuoteLatencyTests(unittest.TestCase):
    def test_prefetch_resolves_metadata_once_per_market_without_quoting(self):
        client = FakeQuoteClient()
        client.resolve_market = Mock(wraps=client.resolve_market)
        sample = feed(remaining=48)
        state = shadow.prefetch_quote_metadata(client, sample, {})
        self.assertEqual(state["status"], "READY")
        self.assertEqual(client.quote_calls, 0)
        self.assertIs(shadow.prefetch_quote_metadata(client, sample, state), state)
        self.assertEqual(client.resolve_market.call_count, 1)
        next_sample = feed(remaining=48)
        next_sample["market"]["market_id"] = "m2"
        next_state = shadow.prefetch_quote_metadata(client, next_sample, state)
        self.assertEqual(next_state["market_id"], "m2")
        self.assertEqual(client.resolve_market.call_count, 2)
        self.assertEqual(client.quote_calls, 0)

    def test_prefetch_never_starts_close_to_r30_or_with_stale_feed(self):
        client = Mock()
        for remaining in (80, 60, 40, 31, 30):
            self.assertEqual(
                shadow.prefetch_quote_metadata(client, feed(remaining=remaining), {}), {}
            )
        stale = feed(remaining=48)
        stale["healthy"] = False
        self.assertEqual(shadow.prefetch_quote_metadata(client, stale, {}), {})
        client.resolve_market.assert_not_called()

    def test_failed_prefetch_keeps_real_r30_quote_fallback(self):
        client = FakeQuoteClient()
        market = client.resolve_market({"dir": "DOWN", "title": "window-1"})
        client.resolve_market = Mock(side_effect=[RuntimeError("offline"), market])
        state = shadow.prefetch_quote_metadata(client, feed(remaining=48), {})
        self.assertEqual(state["status"], "FAILED")
        self.assertIs(shadow.prefetch_quote_metadata(client, feed(remaining=48), state), state)
        result = shadow.request_real_quote(
            client, "", market_id="m1", title="window-1", direction="DOWN",
            market_end_epoch_ms=int(time.time() * 1000) + 30_000,
        )
        self.assertEqual(result["status"], "QUOTED")
        self.assertEqual(client.resolve_market.call_count, 2)
        self.assertEqual(client.quote_calls, 1)

    def test_timing_keeps_metadata_cost_inside_total_quote_latency(self):
        with patch.object(shadow.time, "perf_counter", side_effect=[100, 100.4, 100.65, 100.7]):
            result = shadow.request_real_quote(
                FakeQuoteClient(), "", market_id="m1", title="window-1", direction="DOWN",
                market_end_epoch_ms=int(time.time() * 1000) + 30_000,
            )
        self.assertEqual(result["quote_market_resolve_ms"], 400)
        self.assertEqual(result["quote_orderbook_calculation_ms"], 250)
        self.assertEqual(result["quote_request_ms"], 700)
        self.assertFalse(result["order_signed"])
        self.assertFalse(result["order_submission_capability"])

    def test_maintenance_guard_uses_exchange_clock_and_releases_after_window(self):
        sample = feed(remaining=64)
        local_now = sample["captured_at_epoch_ms"] / 1000
        sample["exchange_clock"] = {"synced": True, "offset_ms": 700}
        sample["market"]["end_at_epoch_ms"] += 700
        self.assertTrue(shadow.latency_sensitive_window(sample, local_now=local_now))
        self.assertTrue(shadow.latency_sensitive_window(sample, local_now=local_now + 34))
        self.assertFalse(shadow.latency_sensitive_window(sample, local_now=local_now - 2))
        self.assertFalse(shadow.latency_sensitive_window(sample, local_now=local_now + 67))

    def test_state_heartbeat_reuses_cached_summary_without_history_scan(self):
        cached = {"cached": True}
        with patch.object(shadow, "active_d00_20_summary", side_effect=AssertionError("slow scan")), \
             patch.object(shadow, "atomic_json") as write, \
             patch.object(shadow, "proxy_status_summary", return_value={}):
            shadow.save_runtime_state(
                latest={}, seen=set(), first_by_threshold={}, official_offset=0,
                last_feed=feed(remaining=30), active_trajectory=None,
                forward_validation_started_at="start", real_data_hard_gate_started_at="start",
                profitability_forward_started_at="start", profitability_experiment_started_at="start",
                d00_20_forward_started_at="start", r30_refined_forward_started_at="start",
                official_result_health={}, summary=cached, summary_computed_at="computed",
                quote_prefetch_state={"status": "READY", "market_id": "m1"},
            )
        payload = write.call_args.args[1]
        self.assertIs(payload["summary"], cached)
        self.assertEqual(payload["summary_computed_at"], "computed")
        self.assertTrue(payload["read_only_shadow"])
        self.assertEqual(payload["quote_metadata_prefetch"]["status"], "READY")

    def test_loop_defers_heavy_work_but_keeps_heartbeat_in_trigger_window(self):
        for remaining, critical in [(30, True), (100, False)]:
            with self.subTest(remaining=remaining), ExitStack() as stack:
                stack.enter_context(patch.dict(shadow.os.environ, {"BTC_BINANCE_PROXY": shadow.REQUIRED_BINANCE_PROXY}))
                sample = feed(distance=25, remaining=remaining)
                cached = {"cached": True}
                mocks = {}
                replacements = {
                    "acquire_lock": Mock(), "RawTrajectoryRecorder": Mock(),
                    "RawTrajectorySampler": Mock(), "load_latest_rows": {},
                    "apply_predict_settlements": 0, "load_latest_profitability_experiments": {},
                    "read_official_results": (0, {}), "settle_quotes": 0,
                    "settle_profitability_experiments": 0, "PredictReadOnlyClient": Mock(),
                    "probe_unresolved_official_results": 0, "active_d00_20_summary": cached,
                    "write_report": None, "save_runtime_state": None, "append_json": None,
                    "evaluate_node": {"status": "SKIPPED_D00_20_SCOPE"},
                    "proxy_status_summary": {"operational": True, "fresh_within_20s": True,
                        "consecutive_failures": 0, "dedicated_proxy": shadow.REQUIRED_BINANCE_PROXY},
                }
                for name, value in replacements.items():
                    mocks[name] = stack.enter_context(patch.object(shadow, name, return_value=value))
                stack.enter_context(patch.object(shadow.BinanceOfficialResultClient, "from_credentials", return_value=Mock()))
                stack.enter_context(patch.object(shadow, "read_json", side_effect=lambda path: sample if path == shadow.FEED_STATE else {"summary": cached}))
                shadow.run(once=True)
                mocks["save_runtime_state"].assert_called_once()
                self.assertIs(mocks["save_runtime_state"].call_args.kwargs["summary"], cached)
                if critical:
                    mocks["apply_predict_settlements"].assert_called_once()  # startup only
                    mocks["probe_unresolved_official_results"].assert_not_called()
                    mocks["active_d00_20_summary"].assert_not_called()
                    mocks["write_report"].assert_not_called()
                else:
                    self.assertEqual(mocks["apply_predict_settlements"].call_count, 2)
                    mocks["probe_unresolved_official_results"].assert_called_once()
                    mocks["active_d00_20_summary"].assert_called_once()
                    mocks["write_report"].assert_called_once_with({}, summary=cached)


class R30HistoryReliabilityTests(unittest.TestCase):
    def setUp(self):
        self.health = {"schema": "r30_history_io_v1", "read_open_failures": 0, "tasks": {}}
        replacement = patch.object(shadow, "HISTORY_MAINTENANCE", self.health)
        replacement.start()
        self.addCleanup(replacement.stop)

    def test_evidence_read_retries_sharing_conflict_and_streams_rows(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "evidence.jsonl"
            path.write_text('\ufeff{"attempt_id":"a"}\ninvalid\n{"attempt_id":"b"}\n', encoding="utf-8")
            real_open = Path.open
            attempts = []

            def opening(target, *args, **kwargs):
                attempts.append(target)
                if len(attempts) < 3:
                    raise PermissionError("sharing conflict")
                return real_open(target, *args, **kwargs)

            with patch.object(Path, "open", opening), patch.object(shadow.time, "sleep"):
                rows = shadow.read_predict_evidence(path)
                self.assertEqual(attempts, [])
                self.assertEqual(next(rows)["attempt_id"], "a")
                self.assertEqual(list(rows), [{"attempt_id": "b"}])
            self.assertEqual(len(attempts), 3)
            self.assertEqual(self.health["read_open_failures"], 2)

    def test_persistent_read_failure_is_bounded_and_next_cycle_recovers(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "evidence.jsonl"
            path.write_text('{"attempt_id":"a"}\n', encoding="utf-8")
            operation = lambda: list(shadow.read_predict_evidence(path))
            with patch.object(Path, "open", side_effect=PermissionError("busy")) as opening, \
                 patch.object(shadow.time, "sleep"):
                self.assertEqual(shadow.run_history_task("settlement_scan", operation), (False, None))
                self.assertEqual(opening.call_count, 3)
            self.assertEqual(self.health["tasks"]["settlement_scan"]["status"], "RETRY_PENDING")
            ok, result = shadow.run_history_task("settlement_scan", operation)
            self.assertTrue(ok)
            self.assertEqual(result, [{"attempt_id": "a"}])
            self.assertEqual(self.health["tasks"]["settlement_scan"]["status"], "OK")
            self.assertEqual(self.health["tasks"]["settlement_scan"]["errors"], 1)

    def test_predict_settlements_are_batched_idempotent_and_keep_official_pnl(self):
        latest = {f"m{i}:R30": {"attempt_id": f"m{i}:R30", "market_id": f"m{i}",
            "status": "QUOTED", "direction": "UP", "opening_reference_price": 100}
            for i in range(3)}
        evidence = [{"attempt_id": key, "settled": True, "settlement_source": "predict_resolved",
            "net_pnl_usdt": "1.23456789", "result_direction": "UP", "official_start_price": 100,
            "official_settlement_price": 105} for key in latest]
        evidence.insert(0, {"attempt_id": "m0:R30", "settled": True,
                            "settlement_source": "next_window_reference", "net_pnl_usdt": "999"})
        observations = {f"m{i}:OBS_R5": {"status": "OBSERVED", "spot_mid": 102,
            "absolute_distance_usd": 2} for i in range(3)}
        with patch.object(shadow, "read_predict_evidence", side_effect=lambda _: iter(evidence)), \
             patch.object(shadow, "PREDICT_SETTLEMENT_BATCH_SIZE", 2), \
             patch.object(shadow, "load_latest_trajectory_observations", return_value=observations) as load, \
             patch.object(shadow, "append_json") as append:
            self.assertEqual(shadow.apply_predict_settlements(latest), 2)
            self.assertEqual(shadow.apply_predict_settlements(latest), 1)
            self.assertEqual(shadow.apply_predict_settlements(latest), 0)
            self.assertEqual(append.call_count, 3)
            self.assertEqual([c.kwargs["market_ids"] for c in load.call_args_list],
                             [{"m0", "m1"}, {"m2"}])
        for row in latest.values():
            self.assertEqual(row["net_pnl_usdt"], "1.23456789")
            self.assertEqual(row["settlement_source"], "predict_resolved")
            self.assertEqual(row["final_5s_spot_to_settlement_change_usd"], 3)

    def test_incomplete_evidence_read_does_not_apply_partial_batch(self):
        latest = {"m:R30": {"attempt_id": "m:R30", "status": "QUOTED"}}

        def interrupted(_):
            yield {"attempt_id": "m:R30", "settled": True,
                   "settlement_source": "predict_resolved", "net_pnl_usdt": "1"}
            raise PermissionError("interrupted snapshot")

        with patch.object(shadow, "read_predict_evidence", interrupted), \
             patch.object(shadow, "append_json") as append:
            ok, _ = shadow.run_history_task("settlement_scan", shadow.apply_predict_settlements, latest)
        self.assertFalse(ok)
        self.assertEqual(latest["m:R30"]["status"], "QUOTED")
        append.assert_not_called()

    def test_settlement_skips_trajectory_scan_when_no_legacy_quote_needs_it(self):
        with patch.object(shadow, "load_latest_trajectory_observations", side_effect=AssertionError("unneeded scan")):
            self.assertEqual(shadow.settle_quotes({"m:R30": {
                "status": "QUOTED", "predict_market_id": 1, "title": "window",
            }}, {"window": {"result_direction": "UP"}}), 0)

    def test_compact_observations_preserve_history_summary_and_latest_record(self):
        records = [{"observation_id": f"m:OBS_R{node}", "market_id": "m", "node": f"R{node}",
                    "status": "OBSERVED", "analysis_phase": shadow.FORWARD_ANALYSIS_PHASE,
                    "spot_mid": 101, "unused_payload": [1, 2, 3]} for node in (15, 10, 5)]
        records += [{**records[1], "status": "MISSED_TIMING", "reason": "stale"},
                    {**records[0], "observation_id": "other:OBS_R15", "market_id": "other"}]
        latest = {"m:R30": {"attempt_id": "m:R30", "market_id": "m", "node": "R30",
                  "status": "SKIPPED_D00_20_SCOPE", "analysis_phase": shadow.FORWARD_ANALYSIS_PHASE}}
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "observations.jsonl"
            path.write_text("\n".join(json.dumps(r) for r in records) + "\n", encoding="utf-8")
            full = shadow.load_latest_trajectory_observations(path)
            compact = shadow.load_latest_trajectory_observations(path, fields=shadow.OBSERVATION_SUMMARY_FIELDS)
            selected = shadow.load_latest_trajectory_observations(path, market_ids={"m"})
            self.assertEqual(len(selected), 3)
            self.assertEqual(selected["m:OBS_R10"]["status"], "MISSED_TIMING")
            self.assertEqual(len(full), len(compact))
            with patch.object(shadow, "load_latest_trajectory_observations", return_value=full):
                expected = shadow.active_d00_20_summary(latest)
            with patch.object(shadow, "load_latest_trajectory_observations", return_value=compact):
                actual = shadow.active_d00_20_summary(latest)
            self.assertEqual(actual, expected)

    def test_summary_projection_reduces_peak_memory_without_dropping_records(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "observations.jsonl"
            with path.open("w", encoding="utf-8") as handle:
                for i in range(100):
                    handle.write(json.dumps({"observation_id": str(i), "market_id": str(i),
                        "node": "R5", "status": "OBSERVED", "raw_payload": "x" * 65536}) + "\n")
            peaks = []
            for fields in (None, shadow.OBSERVATION_SUMMARY_FIELDS):
                shadow.gc.collect()
                tracemalloc.start()
                try:
                    rows = shadow.load_latest_trajectory_observations(path, fields=fields)
                    self.assertEqual(len(rows), 100)
                    peaks.append(tracemalloc.get_traced_memory()[1])
                    del rows
                finally:
                    tracemalloc.stop()
            self.assertLess(peaks[1], peaks[0] / 2)

    def test_loop_keeps_heartbeat_and_cached_summary_after_history_failures(self):
        for target, error, task in [("apply_predict_settlements", PermissionError, "settlement_scan"),
                                    ("active_d00_20_summary", MemoryError, "summary")]:
            with self.subTest(target=target), ExitStack() as stack:
                stack.enter_context(patch.dict(shadow.os.environ, {"BTC_BINANCE_PROXY": shadow.REQUIRED_BINANCE_PROXY}))
                sample = feed(distance=25, remaining=100)
                cached = {"previous_complete_summary": True}
                replacements = {
                    "acquire_lock": Mock(), "RawTrajectoryRecorder": Mock(), "RawTrajectorySampler": Mock(),
                    "load_latest_rows": {}, "apply_predict_settlements": 0,
                    "load_latest_profitability_experiments": {}, "read_official_results": (0, {}),
                    "settle_quotes": 0, "settle_profitability_experiments": 0, "PredictReadOnlyClient": Mock(),
                    "probe_unresolved_official_results": 0, "active_d00_20_summary": cached,
                    "write_report": None, "save_runtime_state": None, "append_json": None,
                    "proxy_status_summary": {"operational": True, "fresh_within_20s": True,
                        "consecutive_failures": 0, "dedicated_proxy": shadow.REQUIRED_BINANCE_PROXY},
                }
                mocks = {name: stack.enter_context(patch.object(shadow, name, return_value=value))
                         for name, value in replacements.items()}
                mocks[target].side_effect = error("injected history failure")
                stack.enter_context(patch.object(shadow.BinanceOfficialResultClient, "from_credentials", return_value=Mock()))
                stack.enter_context(patch.object(shadow, "read_json", side_effect=lambda path:
                    sample if path == shadow.FEED_STATE else {"summary": cached, "summary_computed_at": "previous-asof"}))
                shadow.run(once=True)
                mocks["save_runtime_state"].assert_called_once()
                state = mocks["save_runtime_state"].call_args.kwargs
                self.assertIs(state["summary"], cached)
                if target == "active_d00_20_summary":
                    self.assertEqual(state["summary_computed_at"], "previous-asof")
                    mocks["write_report"].assert_not_called()
                self.assertEqual(self.health["tasks"][task]["status"], "RETRY_PENDING")


class OfficialFlatSettlementTests(unittest.TestCase):
    def detail(self):
        return {
            "markets": [{"marketId": "m1", "status": "RESOLVED", "outcomes": [
                {"name": "Up", "price": "0.5"}, {"name": "Down", "price": "0.5"},
            ]}],
            "variantData": {"startPrice": "59987.005", "endPrice": "59987.0050"},
        }

    def query(self, detail):
        client = Mock()
        client.prediction_market_detail.return_value = detail
        return shadow.query_official_result(client, {"market_id": "m1", "market_topic_id": "t1"})

    def test_resolved_flat_requires_equal_official_prices_and_half_payouts(self):
        result = self.query(self.detail())
        self.assertEqual(result["result_direction"], "FLAT")
        self.assertEqual(result["settlement_source"], "binance_resolved")
        self.assertEqual(result["btc_end"], "59987.0050")

    def test_missing_invalid_or_different_endpoints_do_not_create_draw(self):
        for start, end in [(None, None), ("bad", "bad"), ("NaN", "NaN"),
                           ("Infinity", "Infinity"), ("0", "0"), ("-1", "-1"),
                           ("59987.005", "59987.005000000001")]:
            with self.subTest(start=start, end=end):
                detail = self.detail()
                detail["variantData"] = {"startPrice": start, "endPrice": end}
                self.assertIsNone(self.query(detail))

    def test_unresolved_wrong_market_or_non_half_outcomes_do_not_create_draw(self):
        for kind in ["unresolved", "wrong_market", "non_half", "missing_outcome"]:
            with self.subTest(kind=kind):
                detail = self.detail()
                market = detail["markets"][0]
                if kind == "unresolved": market["status"] = "OPEN"
                elif kind == "wrong_market": market["marketId"] = "another"
                elif kind == "non_half": market["outcomes"][0]["price"] = "0.49"
                else: market["outcomes"].pop()
                self.assertIsNone(self.query(detail))

    def test_target_market_endpoints_take_precedence_over_topic_endpoints(self):
        detail = self.detail()
        detail["markets"][0]["variantData"] = {"startPrice": "100", "endPrice": "101"}
        self.assertIsNone(self.query(detail))
        detail["markets"][0]["variantData"]["endPrice"] = "100"
        result = self.query(detail)
        self.assertEqual(result["result_direction"], "FLAT")
        self.assertEqual(result["btc_end"], "100")

    def test_flat_pending_market_is_written_once_and_cleared_after_flush(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            writer = shadow.RawTrajectoryWriter(root / "raw")
            recorder = shadow.RawTrajectoryRecorder(writer, state_path=root / "state.json")
            sample = feed(distance=80, remaining=100)
            recorder.observe(sample, valid_feed=True, now_epoch_ms=sample["captured_at_epoch_ms"])
            client = Mock()
            client.prediction_market_detail.return_value = self.detail()
            now = sample["market"]["end_at_epoch_ms"] / 1000 + 3
            official, probes = {}, {}
            self.assertEqual(recorder.settle_pending(client, official, probes, now=now), 1)
            self.assertEqual(recorder.settle_pending(client, official, probes, now=now + 30), 0)
            self.assertEqual(recorder.pending_markets, {})
            self.assertEqual(recorder.total_settled_markets, 1)
            client.prediction_market_detail.assert_called_once()
            self.assertTrue(recorder.save())
            restored = shadow.RawTrajectoryRecorder(writer, state_path=root / "state.json")
            self.assertEqual(restored.settle_pending(client, {}, {}, now=now + 60), 0)
            self.assertEqual(restored.total_settled_markets, 1)
            client.prediction_market_detail.assert_called_once()
            rows = [json.loads(line) for path in (root / "raw").glob("*.jsonl")
                    for line in path.read_text(encoding="utf-8").splitlines()]
            settled = [r for r in rows if r["event_type"] == "MARKET_SETTLEMENT"]
            self.assertEqual(len(settled), 1)
            self.assertEqual(settled[0]["result_direction"], "FLAT")

    def test_flat_result_remains_pending_until_disk_flush_succeeds(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            writer = shadow.RawTrajectoryWriter(root / "raw")
            recorder = shadow.RawTrajectoryRecorder(writer, state_path=root / "state.json")
            sample = feed(distance=80, remaining=100)
            recorder.observe(sample, valid_feed=True, now_epoch_ms=sample["captured_at_epoch_ms"])
            client = Mock()
            client.prediction_market_detail.return_value = self.detail()
            now = sample["market"]["end_at_epoch_ms"] / 1000 + 3
            with patch.object(writer, "flush", return_value=False):
                self.assertEqual(recorder.settle_pending(client, {}, {}, now=now), 1)
                self.assertTrue(recorder.pending_markets["m1"]["settlement_queued"])
                self.assertEqual(recorder.total_settled_markets, 0)
            self.assertEqual(recorder.settle_pending(client, {}, {}, now=now + 30), 0)
            self.assertEqual(recorder.pending_markets, {})
            self.assertEqual(recorder.total_settled_markets, 1)
            client.prediction_market_detail.assert_called_once()
            rows = [json.loads(line) for path in (root / "raw").glob("*.jsonl")
                    for line in path.read_text(encoding="utf-8").splitlines()]
            self.assertEqual(sum(r["event_type"] == "MARKET_SETTLEMENT" for r in rows), 1)

    def test_flat_legacy_quotes_pay_half_and_cannot_settle_predict_quotes(self):
        result = self.query(self.detail())
        base = dict(status="QUOTED", title="window-1", direction="DOWN", net_shares=3.2)
        latest = {"legacy": dict(base), "predict": dict(base, predict_market_id=123)}
        experiments = {"experiment": dict(base)}
        with patch.object(shadow, "append_json") as append:
            self.assertEqual(shadow.settle_quotes(latest, {"window-1": result}, {}), 1)
            self.assertEqual(shadow.settle_quotes(latest, {"window-1": result}, {}), 0)
            self.assertEqual(shadow.settle_profitability_experiments(experiments, {"window-1": result}), 1)
            self.assertEqual(shadow.settle_profitability_experiments(experiments, {"window-1": result}), 0)
            self.assertEqual(append.call_count, 2)
        self.assertAlmostEqual(latest["legacy"]["net_pnl_usdt"], -0.4)
        self.assertAlmostEqual(experiments["experiment"]["net_pnl_usdt"], -0.4)
        self.assertEqual(latest["predict"]["status"], "QUOTED")
        summary = shadow.summarize_group([latest["legacy"]])
        self.assertEqual((summary["wins"], summary["losses"], summary["draws"]), (0, 0, 1))

    def test_official_ledger_preserves_flat_result(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "ledger.jsonl"
            path.write_text(json.dumps(dict(status="SETTLED", settlement_source="binance_resolved",
                result_direction="FLAT", title="window-1", btc_s=100, btc_e=100)) + "\n", encoding="utf-8")
            _, results = shadow.read_official_results(path, 0, {})
        self.assertEqual(results["window-1"]["result_direction"], "FLAT")


class ShadowReconcileReliabilityTests(unittest.TestCase):
    def setUp(self):
        self.health = dict(schema="shadow_reconcile_io_v1", permission_retries=0,
                           permission_failures=0, last_permission_error=None)
        patcher = patch.object(reconciliation, "IO_HEALTH", self.health)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_busy_atomic_replace_retries_without_rewriting_payload(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "snapshot.json"
            path.write_text('{"old":true}', encoding="utf-8")
            real_replace = reconciliation.os.replace
            attempts = []
            def replace(source, target):
                attempts.append(source)
                if len(attempts) < 3:
                    self.assertEqual(json.loads(path.read_text()), {"old": True})
                    raise PermissionError(13, "busy", str(target))
                return real_replace(source, target)
            with patch.object(reconciliation.os, "replace", side_effect=replace), \
                 patch.object(reconciliation.time, "sleep"), \
                 patch.object(Path, "write_text", autospec=True, side_effect=Path.write_text) as write:
                reconciliation.atomic(path, {"new": True})
                self.assertEqual(write.call_count, 1)
            self.assertEqual(json.loads(path.read_text()), {"new": True})
        self.assertEqual(self.health["permission_retries"], 2)
        self.assertEqual(self.health["permission_failures"], 0)

    def test_permanent_conflict_is_bounded_keeps_old_snapshot_and_recovers(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "snapshot.json"
            path.write_text('{"old":true}', encoding="utf-8")
            with patch.object(reconciliation.os, "replace", side_effect=PermissionError(13, "busy", str(path))) as replace, \
                 patch.object(reconciliation.time, "sleep") as sleep:
                with self.assertRaises(PermissionError) as raised:
                    reconciliation.atomic(path, {"new": True})
                self.assertEqual(replace.call_count, len(reconciliation.IO_RETRY_DELAYS))
                self.assertLessEqual(sum(call.args[0] for call in sleep.call_args_list), 2)
            self.assertEqual(json.loads(path.read_text()), {"old": True})
            error = reconciliation.io_error(raised.exception)
            self.assertEqual((error["operation"], error["file"]), ("replace", "snapshot.json"))
            reconciliation.atomic(path, {"new": True})
            self.assertEqual(json.loads(path.read_text()), {"new": True})
        self.assertEqual(self.health["permission_failures"], 1)

    @unittest.skipUnless(reconciliation.os.name == "nt", "Windows sharing semantics")
    def test_real_windows_reader_conflict_recovers_after_reader_closes(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "snapshot.json"
            path.write_text('{"old":true}', encoding="utf-8")
            with path.open("r", encoding="utf-8") as reader, \
                 patch.object(reconciliation.time, "sleep", side_effect=lambda _: reader.close()):
                reconciliation.atomic(path, {"new": True})
            self.assertEqual(json.loads(path.read_text()), {"new": True})
        self.assertGreaterEqual(self.health["permission_retries"], 1)

    def test_busy_cache_read_retries_but_never_turns_access_denial_into_empty_cache(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "cache.json"
            with patch.object(Path, "read_text", side_effect=[PermissionError("busy"), '{"123":{"status":"RESOLVED"}}']), \
                 patch.object(reconciliation.time, "sleep"):
                self.assertEqual(reconciliation.load(path)["123"]["status"], "RESOLVED")
            with patch.object(Path, "read_text", side_effect=PermissionError("busy")), \
                 patch.object(reconciliation.time, "sleep"):
                with self.assertRaises(PermissionError): reconciliation.load(path)

    def test_other_io_failure_is_not_retried(self):
        action = Mock(side_effect=OSError(28, "disk full"))
        with patch.object(reconciliation.time, "sleep") as sleep:
            with self.assertRaises(OSError):
                reconciliation.retry_permission("write_temp", Path("snapshot.tmp"), action)
            action.assert_called_once()
            sleep.assert_not_called()

    def test_clients_close_even_when_second_initialization_or_publication_fails(self):
        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder) / "source.jsonl"
            source.touch()
            for stage in ["initialization", "publication"]:
                with self.subTest(stage=stage), ExitStack() as stack:
                    stack.enter_context(patch.object(reconciliation, "REGULAR", source))
                    stack.enter_context(patch.object(reconciliation, "REVERSAL", source))
                    stack.enter_context(patch.object(reconciliation, "load", return_value={}))
                    clients = [Mock(), Mock()]
                    stack.enter_context(patch.object(reconciliation, "PredictReadOnlyClient", side_effect=[
                        clients[0], RuntimeError("init failed") if stage == "initialization" else clients[1]]))
                    publish = stack.enter_context(patch.object(reconciliation, "atomic", side_effect=PermissionError("busy")))
                    with self.assertRaises((RuntimeError, PermissionError)):
                        reconciliation.cycle()
                    clients[0].session.close.assert_called_once()
                    if stage == "publication": clients[1].session.close.assert_called_once()
                    else: publish.assert_not_called()
                    for client in clients: client._get.assert_not_called()

    def test_status_file_failure_does_not_prevent_next_cycle(self):
        with tempfile.TemporaryDirectory() as folder:
            with patch.object(reconciliation, "LOCK", Path(folder) / "lock"), \
                 patch("sys.argv", ["predict_shadow_reconcile.py"]), \
                 patch.object(reconciliation, "cycle", side_effect=[PermissionError("source busy"), {}, KeyboardInterrupt]) as cycle, \
                 patch.object(reconciliation, "atomic", side_effect=PermissionError("state busy")), \
                 patch.object(reconciliation.time, "sleep") as sleep, \
                 patch("builtins.print"):
                with self.assertRaises(KeyboardInterrupt): reconciliation.main()
                self.assertEqual(cycle.call_count, 3)
                self.assertEqual(sleep.call_count, 2)


if __name__ == "__main__":
    unittest.main()
