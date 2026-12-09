import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import btc_complete_review as review


class CompleteReviewTests(unittest.TestCase):
    def test_required_sections_are_fixed_and_unique(self):
        self.assertEqual(len(review.REQUIRED_SECTIONS), 14)
        self.assertEqual(len(set(review.REQUIRED_SECTIONS)), 14)
        self.assertTrue(review.REQUIRED_SECTIONS[0].startswith("一、"))
        self.assertTrue(review.REQUIRED_SECTIONS[-1].startswith("十二、"))
        self.assertIn("八（三）、UP方向专项审计", review.REQUIRED_SECTIONS)

    def test_latest_jsonl_deduplicates_trade_updates(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "ledger.jsonl"
            path.write_text(
                json.dumps({"trade_id": "a", "status": "OPEN"}) + "\n"
                + json.dumps({"trade_id": "a", "status": "SETTLED", "ok": True}) + "\n",
                encoding="utf-8",
            )
            rows = review.load_latest_jsonl(path)
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["status"], "SETTLED")

    def test_trade_summary_uses_live_aligned_net_and_stake(self):
        rows = [
            {"ok": True, "title": "m1", "pnl": 0.4, "paper_stake_usdt": 2, "live_net_pnl_usdt": 1.1},
            {"ok": False, "title": "m2", "pnl": -0.6, "paper_stake_usdt": 2, "live_net_pnl_usdt": -2},
        ]
        result = review.trade_summary(rows)
        self.assertEqual(result["samples"], 2)
        self.assertEqual(result["wins"], 1)
        self.assertEqual(result["aligned_samples"], 2)
        self.assertEqual(result["aligned_wins"], 1)
        self.assertEqual(result["aligned_losses"], 1)
        self.assertAlmostEqual(result["net_pnl"], -0.9)
        self.assertAlmostEqual(result["net_roi"], -0.225)

    def test_research_direction_metrics_are_official_and_periodized(self):
        now = datetime(2026, 9, 3, 20, 0, tzinfo=timezone.utc)
        rows = [
            {
                "trade_id": "up-recent", "status": "SETTLED",
                "settlement_source": "binance_resolved", "ts": now.isoformat(),
                "dir": "UP", "ok": True, "title": "m1", "pnl": 0.4,
                "paper_stake_usdt": 2, "live_net_pnl_usdt": 0.8,
            },
            {
                "trade_id": "down-recent", "status": "SETTLED",
                "settlement_source": "binance_resolved", "ts": now.isoformat(),
                "dir": "DOWN", "ok": False, "title": "m2", "pnl": -0.6,
                "paper_stake_usdt": 2, "live_net_pnl_usdt": -2,
            },
            {
                "trade_id": "up-old", "status": "SETTLED",
                "settlement_source": "binance_resolved",
                "ts": (now - timedelta(days=8)).isoformat(),
                "dir": "UP", "ok": False, "title": "m3", "pnl": -0.6,
                "paper_stake_usdt": 2, "live_net_pnl_usdt": None,
            },
            {
                "trade_id": "not-official", "status": "SETTLED",
                "settlement_source": "legacy_guess", "ts": now.isoformat(),
                "dir": "UP", "ok": True, "title": "m4", "pnl": 0.4,
                "paper_stake_usdt": 2, "live_net_pnl_usdt": 1,
            },
        ]
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "ledger.jsonl"
            path.write_text(
                "\n".join(json.dumps(row) for row in rows) + "\n",
                encoding="utf-8",
            )
            result = review.ledger_metrics(path, now, "rule_phase")

        self.assertEqual(result["directions"]["全部历史"]["UP"]["samples"], 2)
        self.assertEqual(result["directions"]["最近7天"]["UP"]["samples"], 1)
        self.assertEqual(result["directions"]["最近24小时"]["DOWN"]["samples"], 1)
        self.assertEqual(result["directions"]["最近24小时"]["UP"]["aligned_samples"], 1)
        self.assertAlmostEqual(
            result["directions"]["最近24小时"]["UP"]["net_pnl"], 0.8,
        )

    def test_live_direction_and_allowlist_helpers_keep_up_explicit(self):
        rows = [
            {"direction": "UP", "status": "REJECTED"},
            {"direction": "DOWN", "status": "REJECTED"},
            {"direction": "DOWN", "status": "REJECTED"},
        ]
        result = review.summarize_live_directions(rows)
        self.assertEqual(result["UP"]["attempts"], 1)
        self.assertEqual(result["DOWN"]["attempts"], 2)
        policies = (
            SimpleNamespace(strategy=("ob", "DOWN", 30)),
            SimpleNamespace(strategy=("market_ob_taker", "UP", 30)),
        )
        self.assertEqual(review.configured_live_directions(policies), ("DOWN", "UP"))

    def test_live_regime_summary_uses_entry_label_and_keeps_fixed_rows(self):
        rows = [
            {
                "signal_regime": "CHOP",
                "policy_id": "ob_down_30_040_054_test",
                "status": "REJECTED",
            },
            {
                "signal_regime": "DOWN_TREND",
                "policy_id": "ob_down_60_055_069_test",
                "status": "REJECTED",
            },
            {
                "regime": "UP_TREND",
                "policy_id": "ob_down_120_040_054_test",
                "status": "REJECTED",
            },
            {
                "signal_regime": "NOT_A_REGIME",
                "policy_id": "strict_down_down_120_055_069_test",
                "status": "REJECTED",
            },
        ]

        result = review.summarize_live_regimes(rows)

        self.assertEqual(
            list(result),
            ["UNCERTAIN", "UP_TREND", "DOWN_TREND", "CHOP", "UNKNOWN"],
        )
        self.assertEqual(result["UNCERTAIN"]["total"]["attempts"], 0)
        self.assertEqual(result["UP_TREND"]["total"]["attempts"], 1)
        self.assertEqual(result["DOWN_TREND"]["by_strategy"]["S6"]["attempts"], 1)
        self.assertEqual(result["CHOP"]["by_strategy"]["S1"]["attempts"], 1)
        self.assertEqual(result["UNKNOWN"]["by_strategy"]["S3"]["attempts"], 1)

    def test_up_formats_do_not_mix_simulated_and_real_quote_evidence(self):
        v73 = review.trade_summary([{
            "dir": "UP", "ok": True, "title": "m1", "pnl": 0.4,
            "paper_stake_usdt": 2, "live_net_pnl_usdt": 0.7,
        }])
        rendered = "\n".join(review.format_v73_direction_summary("全部历史", "UP", v73))
        self.assertIn("官方结算标签/信号价模拟", rendered)
        self.assertIn("live-aligned手续费模型模拟", rendered)
        self.assertNotIn("真实2U报价影子", rendered)

        quote_line = review.format_up_quote_shadow_summary("UP30 0.55-0.69", {
            "attempts": 4, "quoted": 3, "band_matches": 2,
            "samples": 1, "wins": 1, "losses": 0,
            "net_pnl": 0.5, "net_roi": 0.25, "conservative_roi": 0.1,
        })
        self.assertIn("真实2U报价影子", quote_line)
        self.assertIn("实盘等价可执行2", quote_line)
        self.assertIn("报价后可执行率66.67%", quote_line)
        self.assertIn("保守ROI +10.00%", quote_line)

        combined = review.combine_quote_shadow_cells(
            {
                ("UP_TREND", "ob:UP:30:0.40-0.54"): {
                    "attempts": 2, "quoted": 2, "band_matches": 1,
                    "samples": 1, "wins": 1, "losses": 0,
                    "stake": 2.0, "net_pnl": 0.5,
                },
                ("UP_TREND", "ob:UP:30:0.55-0.69"): {
                    "attempts": 1, "quoted": 1, "band_matches": 1,
                    "samples": 1, "wins": 0, "losses": 1,
                    "stake": 2.0, "net_pnl": -2.0,
                },
            },
            "UP_TREND",
            ("ob:UP:30:0.40-0.54", "ob:UP:30:0.55-0.69"),
        )
        self.assertEqual(combined["attempts"], 3)
        self.assertEqual(combined["samples"], 2)
        self.assertAlmostEqual(combined["net_roi"], -0.375)

    def test_ledger_metrics_keeps_current_and_latest_settled_versions_separate(self):
        now = datetime.now(timezone.utc)
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "ledger.jsonl"
            path.write_text(
                json.dumps({
                    "trade_id": "old-1",
                    "status": "SETTLED",
                    "settlement_source": "binance_resolved",
                    "ts": now.isoformat(),
                    "paper_accounting_version": "old_version",
                    "paper_stake_usdt": 2,
                    "live_net_pnl_usdt": 0.5,
                    "ok": True,
                    "title": "m1",
                }) + "\n",
                encoding="utf-8",
            )
            result = review.ledger_metrics(path, now, "rule_phase")
        self.assertEqual(result["current_version"], review.PAPER_ACCOUNTING_VERSION)
        self.assertEqual(result["current_aligned"]["samples"], 0)
        self.assertEqual(result["latest_settled_version"], "old_version")
        self.assertEqual(result["latest_settled_aligned"]["samples"], 1)

    def test_read_literal_assignment_accepts_utf8_bom(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "settings.py"
            path.write_text("RESEARCH_ONLY=True\n", encoding="utf-8-sig")
            self.assertIs(review.read_literal_assignment(path, "RESEARCH_ONLY"), True)

    def test_live_runtime_health_requires_all_local_order_gates(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            arm = root / "LIVE_ARMED.confirm"
            kill = root / "LIVE_KILL_SWITCH"
            arm.write_text(review.ARM_PHRASE + "\n", encoding="utf-8-sig")
            command_lines = [
                r'"C:\Python\python.exe" -u D:\system\btc_live_runner.py --live',
            ]

            healthy = review.live_runtime_health(
                command_lines, arm_file=arm, kill_file=kill,
            )
            self.assertTrue(healthy["process_running"])
            self.assertTrue(healthy["explicit_live"])
            self.assertTrue(healthy["arm_valid"])
            self.assertFalse(healthy["kill_switch_active"])
            self.assertTrue(healthy["order_gate_open"])
            self.assertEqual(healthy["blockers"], [])

            kill.touch()
            stopped = review.live_runtime_health(
                command_lines, arm_file=arm, kill_file=kill,
            )
            self.assertFalse(stopped["order_gate_open"])
            self.assertIn("LIVE_KILL_SWITCH已触发", stopped["blockers"])

    def test_live_runtime_health_never_equates_process_with_armed(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            arm = root / "LIVE_ARMED.confirm"
            arm.write_text("wrong phrase\n", encoding="utf-8")
            status = review.live_runtime_health(
                [r'python.exe D:\system\btc_live_runner.py'],
                arm_file=arm,
                kill_file=root / "LIVE_KILL_SWITCH",
            )
            self.assertTrue(status["process_running"])
            self.assertFalse(status["explicit_live"])
            self.assertFalse(status["arm_valid"])
            self.assertFalse(status["order_gate_open"])
            self.assertIn("执行器未使用--live启动", status["blockers"])
            self.assertIn("LIVE_ARMED.confirm内容无效", status["blockers"])

    def test_stable_live_label_prefers_policy_and_falls_back_to_exact_cell(self):
        self.assertEqual(
            review.stable_live_label({
                "policy_id": "ob_down_30_040_054_chop_primary_2u",
                "rule": "ob", "direction": "DOWN", "phase": 30,
                "signal_price": 0.40, "quote_price": 0.70,
            }),
            "S1",
        )
        self.assertEqual(
            review.stable_live_label({
                "rule": "strict_down", "direction": "DOWN", "phase": 60,
                "displayed_price": 0.61,
            }),
            "S7",
        )
        self.assertEqual(
            review.stable_live_label({
                "rule": "market_ob_taker", "direction": "UP", "phase": 30,
                "displayed_price": 0.61,
            }),
            review.UNCLASSIFIED_LIVE_LABEL,
        )
        self.assertEqual(
            review.stable_live_label({
                "policy_id": "ob_up_60_055_069_uncertain_primary_2u",
                "rule": "ob", "direction": "UP", "phase": 60,
                "signal_price": 0.60,
            }),
            "U1",
        )
        self.assertEqual(
            review.stable_live_label({
                "policy_id": "strict_up_up_30_055_069_chop_primary_2u",
                "rule": "strict_up", "direction": "UP", "phase": 30,
                "signal_price": 0.60,
            }),
            "U2",
        )
        self.assertEqual(
            review.stable_live_label({
                "policy_id": "strict_up_up_60_055_069_up_trend_quote069_primary_2u",
                "rule": "strict_up", "direction": "UP", "phase": 60,
                "signal_price": 0.60,
            }),
            "U5",
        )

    def test_live_intent_time_prefers_original_creation_time(self):
        created = datetime(2026, 8, 20, 1, 2, 3, tzinfo=timezone.utc)
        row = {
            "created_at": created.timestamp(),
            "submitted_at": "2026-08-21T01:02:03+00:00",
            "updated_at": "2026-08-22T01:02:03+00:00",
        }
        self.assertEqual(review.live_intent_time(row), created)

    def test_logger_metrics_reports_phase_gap_and_no_duplicates(self):
        now = datetime.now(timezone.utc)
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            settled = root / "settled.csv"
            snapshots = root / "snapshots.csv"
            settled.write_text(
                "ts,window,btc_start,btc_end,direction,mkt_up_price,mkt_down_price,orderbook_imbalance,regime\n"
                f"{(now-timedelta(minutes=10)).isoformat()},w1,1,2,UP,.5,.5,1,CHOP\n",
                encoding="utf-8",
            )
            snapshots.write_text(
                "ts,window,phase\n"
                f"{(now-timedelta(minutes=14)).isoformat()},w1,30\n"
                f"{(now-timedelta(minutes=13)).isoformat()},w1,60\n"
                f"{(now-timedelta(minutes=12)).isoformat()},w1,120\n"
                f"{(now-timedelta(minutes=10)).isoformat()},w1,SETTLE\n",
                encoding="utf-8",
            )
            original_data = review.DATA_DIR
            try:
                review.DATA_DIR = root
                (root / "btc_5min_data.csv").write_bytes(settled.read_bytes())
                (root / "btc_5min_snapshots.csv").write_bytes(snapshots.read_bytes())
                result = review.logger_metrics(now)
            finally:
                review.DATA_DIR = original_data
            self.assertEqual(result["recent_windows"], 1)
            self.assertEqual(result["complete_windows"], 1)
            self.assertEqual(result["duplicates"], 0)

    def test_s3_shadow_split_is_mutually_exclusive_and_periodized(self):
        now = datetime(2026, 8, 30, 4, 0, tzinfo=timezone.utc)

        def settlement(title, won):
            return {
                "title": title,
                "rule": "strict_down",
                "dir": "DOWN",
                "phase": 120,
                "ok": won,
                "settlement_source": "binance_resolved",
            }

        def quote(title, regime, when, quote_phase=120, *, adaptive=None):
            return {
                "time": when.isoformat(),
                "quote_protocol_version": review.quote_shadow.QUOTE_PROTOCOL_VERSION,
                "cell_id": review.selector.S3_CELL,
                "title": title,
                "rule": "strict_down",
                "direction": "DOWN",
                "phase": 120,
                "experimental_quote_phase": quote_phase,
                "live_signal_regime": regime,
                "regime": adaptive or regime,
                "status": "QUOTED",
                "shadow_live_equivalent_executable": True,
                "amount_usdt": 2.0,
                "net_shares": 3.2,
                "fee_share_qty": 0.01,
                "quote_price": 0.60,
                "effective_price_including_fee": 0.625,
                "signal_to_display_drift": 0.01,
                "display_to_quote_drift": 0.02,
            }

        recent = now - timedelta(hours=2)
        old = now - timedelta(days=10)
        research = [
            settlement("chop-win", True),
            settlement("uncertain-loss", False),
            settlement("down-old-win", True),
        ]
        rows = [
            quote("chop-win", "CHOP", recent, adaptive="DOWN_TREND"),
            quote("uncertain-loss", "UNCERTAIN", recent),
            quote("down-old-win", "DOWN_TREND", old),
            quote("unknown", "NOT_CLASSIFIED", recent),
            quote("chop-win", "CHOP", recent, 110),
            quote("uncertain-loss", "UNCERTAIN", recent, 105),
        ]

        result = review.s3_shadow_metrics(now, research, rows)
        all_base = result["periods"]["全部历史"][120]
        self.assertEqual(all_base["CHOP"]["attempts"], 1)
        self.assertEqual(all_base["CHOP"]["settled"], 1)
        self.assertEqual(all_base["CHOP"]["wins"], 1)
        self.assertEqual(all_base["CHOP"]["regime_disagreements"], 1)
        self.assertEqual(all_base["NON_CHOP"]["attempts"], 2)
        self.assertEqual(all_base["NON_CHOP"]["settled"], 2)
        self.assertEqual(all_base["NON_CHOP"]["wins"], 1)
        self.assertEqual(all_base["NON_CHOP"]["losses"], 1)
        self.assertAlmostEqual(all_base["NON_CHOP"]["net_pnl"], -0.8)
        self.assertEqual(
            all_base["NON_CHOP"]["attempts"],
            sum(all_base[name]["attempts"] for name in review.S3_NON_CHOP_REGIMES),
        )
        self.assertEqual(all_base["UNKNOWN"]["attempts"], 1)
        self.assertEqual(
            all_base["CHOP"]["attempts"]
            + all_base["NON_CHOP"]["attempts"]
            + all_base["UNKNOWN"]["attempts"],
            all_base["ALL"]["attempts"],
        )
        self.assertFalse(all_base["CHOP"]["initial_review_ready"])
        self.assertFalse(all_base["CHOP"]["deployment_evidence_ready"])

        recent_base = result["periods"]["最近7天"][120]
        self.assertEqual(recent_base["NON_CHOP"]["attempts"], 1)
        self.assertEqual(recent_base["DOWN_TREND"]["attempts"], 0)
        self.assertEqual(result["periods"]["全部历史"][110]["CHOP"]["attempts"], 1)
        self.assertEqual(result["periods"]["全部历史"][105]["NON_CHOP"]["attempts"], 1)
        self.assertEqual(result["periods"]["全部历史"][120]["CHOP"]["attempts"], 1)


if __name__ == "__main__":
    unittest.main()
