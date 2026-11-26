"""
Module: test_margin_gate.py
Business Role: 隔离版保证金闸门最小定向回归与 09:26 真实样本只读演练（含身份缺失、重复 ID、成交后旧快照保留与新快照释放对照）
Input Dependencies: margin_gate.py, scratch/verified_margin_20261123_092508.json
Core Outputs: unittest 回归结果
"""

from __future__ import annotations

import copy
import json
from pathlib import Path
import unittest

from margin_gate import MarginGate, MarginGateLimits, PlannedOpenOrder, evaluate_snapshot_dryrun

import os

REAL_SAMPLE_0926 = Path(os.environ["RAMAN_REAL_SAMPLE_JSON"]) if os.environ.get("RAMAN_REAL_SAMPLE_JSON") else None


def _make_offline_snapshot(
    *,
    captured_at: str = "2026-11-23T09:26:17+08:00",
    balance: float = 1_000_000.0,
    available: float = 500_000.0,
    curr_margin: float = 200_000.0,
    frozen_margin: float = 0.0,
    long_by_money: float = 0.12,
    long_by_vol: float = 500.0,
    short_by_money: float = 0.15,
    short_by_vol: float = 800.0,
    is_relative: int = 0,
    working_order: bool = False,
) -> dict:
    """明确标注的离线样本（覆盖非零按手费率、冻结、活动单、身份缺失、重复 ID 与快照刷新）。"""
    acct = "***22#60d3e2"
    day = "20261123"
    orders_payload = [{"order_ref": "101", "is_working": True}] if working_order else []
    return {
        "meta": {
            "sample_tag": "OFFLINE_SYNTHETIC_SAMPLE",
            "env_name": "simnow_live",
            "expected_account": acct,
            "trading_day": day,
            "captured_at": captured_at,
            "snapshot_dirty": False,
            "complete": True,
            "incomplete_reasons": [],
        },
        "queries": {
            "account": {
                "envelope": {"ok": True, "expected_account": acct, "trading_day": day},
                "payload": {
                    "account": acct,
                    "balance": balance,
                    "available": available,
                    "curr_margin": curr_margin,
                    "frozen_margin": frozen_margin,
                    "frozen_cash": 0.0,
                    "frozen_commission": 0.0,
                    "trading_day": day,
                },
            },
            "positions": {
                "envelope": {"ok": True, "expected_account": acct, "trading_day": day},
                "payload": [
                    {
                        "exchange_id": "SHFE",
                        "instrument_id": "rb2701",
                        "posi_direction": "2",
                        "hedge_flag": "1",
                        "position": 5,
                        "yd_position": 5,
                        "today_position": 0,
                        "use_margin": curr_margin,
                        "trading_day": day,
                    }
                ],
            },
            "orders_before": {"envelope": {"ok": True, "expected_account": acct, "trading_day": day}, "payload": orders_payload},
            "orders_after": {"envelope": {"ok": True, "expected_account": acct, "trading_day": day}, "payload": orders_payload},
            "margin_rates": [
                {
                    "envelope": {"ok": True, "expected_account": acct, "trading_day": day},
                    "instrument_metadata": {"envelope": {"ok": True, "expected_account": acct, "trading_day": day}},
                    "payload": [
                        {
                            "exchange_id": "",
                            "instrument_id": "rb2701",
                            "hedge_flag": "1",
                            "is_relative": is_relative,
                            "verified_exchange_id": "SHFE",
                            "volume_multiple": 10,
                            "long_margin_ratio_by_money": long_by_money,
                            "long_margin_ratio_by_volume": long_by_vol,
                            "short_margin_ratio_by_money": short_by_money,
                            "short_margin_ratio_by_volume": short_by_vol,
                        }
                    ],
                }
            ],
        },
    }


def _new_gate(snap: dict, limits: MarginGateLimits | None = None, explained_frozen: float = 0.0) -> MarginGate:
    return MarginGate(
        snap,
        limits=limits,
        session_env="simnow_live",
        session_account="***22#60d3e2",
        session_trading_day="20261123",
        explained_frozen_amount=explained_frozen,
    )


class TestMarginGate(unittest.TestCase):
    @unittest.skipUnless(REAL_SAMPLE_0926 is not None and REAL_SAMPLE_0926.is_file(), "Requires private broker snapshot fixture")
    def test_real_0926_sample_reconciliation_and_dryrun(self):
        self.assertTrue(REAL_SAMPLE_0926.exists(), f"缺少 09:26 真实样本: {REAL_SAMPLE_0926}")
        report = evaluate_snapshot_dryrun(
            REAL_SAMPLE_0926,
            planned_orders=[
                PlannedOpenOrder(
                    instrument_id="rb2701",
                    exchange_id="SHFE",
                    direction=1,
                    lots=5,
                    est_price=3500.0,
                    est_commission=25.0,
                    hedge_flag="1",
                    trading_day="20261123",
                    order_id="DRY-RB-1",
                ),
                PlannedOpenOrder(
                    instrument_id="UNKNOWN9999",
                    exchange_id="SHFE",
                    direction=1,
                    lots=1,
                    est_price=1000.0,
                    est_commission=5.0,
                    hedge_flag="1",
                    trading_day="20261123",
                    order_id="DRY-UNK-2",
                ),
            ],
        )
        rec = report["reconciliation"]
        self.assertTrue(rec["snapshot_ok"])
        self.assertEqual(rec["holdings"], 27)
        self.assertEqual(rec["total_lots"], 222)
        self.assertEqual(rec["verified_rates_count"], 27)
        self.assertAlmostEqual(rec["broker_curr_margin"], 1491317.40, places=2)
        self.assertAlmostEqual(rec["sum_use_margin"], 1491317.40, places=2)
        self.assertAlmostEqual(rec["use_margin_diff"], 0.00, places=2)

        d0 = report["decisions"][0]
        self.assertTrue(d0["allowed"])
        self.assertEqual(d0["volume_multiple"], 10)
        self.assertAlmostEqual(d0["order_margin"], 28000.00, places=2)
        self.assertAlmostEqual(d0["order_total_cash_need"], 28025.00, places=2)

        d1 = report["decisions"][1]
        self.assertFalse(d1["allowed"])
        self.assertTrue(any(r.startswith("MISSING_VERIFIED_MARGIN_RATE") for r in d1["reasons"]))

    @unittest.skipUnless(REAL_SAMPLE_0926 is not None and REAL_SAMPLE_0926.is_file(), "Requires private broker snapshot fixture")
    def test_identity_missing_on_real_sample_and_rate_envelope_rejected(self):
        # 复现审稿反例：清空 meta.expected_account/env_name、删费率信封 expected_account/trading_day、计划单省略上下文 → 必拒
        raw = json.loads(REAL_SAMPLE_0926.read_text(encoding="utf-8"))
        tampered = copy.deepcopy(raw)
        tampered["meta"]["expected_account"] = ""
        tampered["meta"]["env_name"] = ""
        for entry in tampered["queries"]["margin_rates"]:
            entry["envelope"].pop("expected_account", None)
            entry["envelope"].pop("trading_day", None)

        gate = MarginGate(tampered)
        d = gate.evaluate_open(PlannedOpenOrder("rb2701", "SHFE", 1, 5, 3500.0, order_id="ID-MISS-1"))
        self.assertFalse(d.allowed)
        self.assertIn("SNAPSHOT_ENV_MISSING", d.reasons)
        self.assertIn("SNAPSHOT_ACCOUNT_MISSING", d.reasons)
        self.assertIn("SESSION_ENV_MISSING", d.reasons)

        # 仅删除费率信封 expected_account/trading_day（快照 meta 完好）→ 严禁由快照推断补齐，必拒
        rate_stripped = copy.deepcopy(raw)
        for entry in rate_stripped["queries"]["margin_rates"]:
            if entry["payload"] and entry["payload"][0]["instrument_id"].lower() == "rb2701":
                entry["envelope"].pop("expected_account", None)
                entry["envelope"].pop("trading_day", None)
        gate2 = MarginGate(
            rate_stripped,
            session_env=raw["meta"]["env_name"],
            session_account=raw["meta"]["expected_account"],
            session_trading_day=raw["meta"]["trading_day"],
        )
        d2 = gate2.evaluate_open(PlannedOpenOrder("rb2701", "SHFE", 1, 5, 3500.0, order_id="ID-MISS-2"))
        self.assertFalse(d2.allowed)
        self.assertTrue(any(r.startswith("RATE_ENVELOPE_IDENTITY_MISSING") for r in d2.reasons))

    @unittest.skipUnless(REAL_SAMPLE_0926 is not None and REAL_SAMPLE_0926.is_file(), "Requires private broker snapshot fixture")
    def test_duplicate_order_id_rejected_and_zero_fill_release_only(self):
        snap = json.loads(REAL_SAMPLE_0926.read_text(encoding="utf-8"))
        gate = MarginGate(
            snap,
            session_env=snap["meta"]["env_name"],
            session_account=snap["meta"]["expected_account"],
            session_trading_day=snap["meta"]["trading_day"],
        )
        order = PlannedOpenOrder("rb2701", "SHFE", 1, 5, 3500.0, est_commission=25.0, order_id="DUP-ORD-1")
        d1 = gate.evaluate_open(order)
        self.assertTrue(d1.allowed)
        self.assertAlmostEqual(gate.unreflected_batch_cash, 28025.0, places=2)

        # 同 ID 复入必须拒绝，预留保持 28,025.0 绝不翻倍
        d2 = gate.evaluate_open(order)
        self.assertFalse(d2.allowed)
        self.assertTrue(any(r.startswith("DUPLICATE_ORDER_ID_RESERVATION") for r in d2.reasons))
        self.assertAlmostEqual(gate.unreflected_batch_cash, 28025.0, places=2)

        # 确认零成交且已终止才可直接释放
        ok, msg = gate.release_reservation("DUP-ORD-1", terminal_zero_fill=True)
        self.assertTrue(ok)
        self.assertEqual(msg, "RELEASED_TERMINAL_ZERO_FILL")
        self.assertAlmostEqual(gate.unreflected_batch_cash, 0.0, places=2)

    @unittest.skipUnless(REAL_SAMPLE_0926 is not None and REAL_SAMPLE_0926.is_file(), "Requires private broker snapshot fixture")
    def test_filled_or_unknown_order_halts_batch_and_forbids_timestamp_only_release(self):
        # 复现 09:47 反例：用 09:26 样本预留 RB 5 手 28,025 元，禁止凭改写或删除 captured_at 逐单释放
        raw = json.loads(REAL_SAMPLE_0926.read_text(encoding="utf-8"))
        gate = MarginGate(
            raw,
            session_env=raw["meta"]["env_name"],
            session_account=raw["meta"]["expected_account"],
            session_trading_day=raw["meta"]["trading_day"],
        )
        d1 = gate.evaluate_open(
            PlannedOpenOrder("rb2701", "SHFE", 1, 5, 3500.0, est_commission=25.0, order_id="FILL-ORD-1")
        )
        self.assertTrue(d1.allowed)
        self.assertAlmostEqual(gate.unreflected_batch_cash, 28025.0, places=2)

        # 确认已移除任意 refreshed_snapshot 解预留分支（即使把 captured_at 改晚或删除也无入口可绕过）
        tampered_later = copy.deepcopy(raw)
        tampered_later["meta"]["captured_at"] = "2026-11-23T09:59:59+08:00"
        tampered_no_ts = copy.deepcopy(raw)
        tampered_no_ts["meta"].pop("captured_at", None)
        for fake_snap in (tampered_later, tampered_no_ts):
            with self.assertRaises(TypeError):
                gate.release_reservation("FILL-ORD-1", refreshed_snapshot=fake_snap)  # type: ignore[call-arg]

        # 非零成交 / 未知终态：拒绝释放、保留 28,025 元预留，且立即停止本批新增风险
        ok_hold, msg_hold = gate.release_reservation("FILL-ORD-1")
        self.assertFalse(ok_hold)
        self.assertEqual(msg_hold, "RESERVATION_HELD_REQUIRES_NEW_BATCH_REPLAN")
        self.assertAlmostEqual(gate.unreflected_batch_cash, 28025.0, places=2)

        d2_halted = gate.evaluate_open(
            PlannedOpenOrder("rb2701", "SHFE", 1, 1, 3500.0, est_commission=5.0, order_id="FILL-ORD-2")
        )
        self.assertFalse(d2_halted.allowed)
        self.assertTrue(any(r.startswith("BATCH_HALTED_PENDING_RECONCILE") for r in d2_halted.reasons))

    @unittest.skipUnless(REAL_SAMPLE_0926 is not None and REAL_SAMPLE_0926.is_file(), "Requires private broker snapshot fixture")
    def test_missing_or_invalid_orders_evidence_rejected(self):
        # 复现 09:47 反例：删除 orders_before / orders_after 或回包形状非法均必拒开
        raw = json.loads(REAL_SAMPLE_0926.read_text(encoding="utf-8"))
        no_orders = copy.deepcopy(raw)
        no_orders["queries"].pop("orders_before", None)
        no_orders["queries"].pop("orders_after", None)
        gate_no_ord = MarginGate(
            no_orders,
            session_env=raw["meta"]["env_name"],
            session_account=raw["meta"]["expected_account"],
            session_trading_day=raw["meta"]["trading_day"],
        )
        d_no_ord = gate_no_ord.evaluate_open(
            PlannedOpenOrder("rb2701", "SHFE", 1, 5, 3500.0, est_commission=25.0, order_id="NO-ORD-1")
        )
        self.assertFalse(d_no_ord.allowed)
        self.assertIn("ORDERS_QUERY_MISSING:orders_before", d_no_ord.reasons)
        self.assertIn("ORDERS_QUERY_MISSING:orders_after", d_no_ord.reasons)

        bad_shape = copy.deepcopy(raw)
        bad_shape["queries"]["orders_after"]["payload"] = {"bad": "shape"}
        bad_shape["queries"]["orders_before"]["envelope"]["ok"] = False
        gate_bad = MarginGate(
            bad_shape,
            session_env=raw["meta"]["env_name"],
            session_account=raw["meta"]["expected_account"],
            session_trading_day=raw["meta"]["trading_day"],
        )
        d_bad = gate_bad.evaluate_open(
            PlannedOpenOrder("rb2701", "SHFE", 1, 1, 3500.0, order_id="BAD-ORD-1")
        )
        self.assertFalse(d_bad.allowed)
        self.assertIn("ORDERS_QUERY_NOT_OK:orders_before", d_bad.reasons)
        self.assertIn("ORDERS_PAYLOAD_INVALID:orders_after", d_bad.reasons)

    def test_offline_long_short_and_nonzero_by_volume_rates(self):
        snap = _make_offline_snapshot(
            balance=2_000_000.0,
            available=1_000_000.0,
            curr_margin=200_000.0,
            long_by_money=0.12,
            long_by_vol=500.0,
            short_by_money=0.15,
            short_by_vol=800.0,
        )
        gate = _new_gate(snap, limits=MarginGateLimits(max_portfolio_margin_ratio=0.50, max_symbol_margin_ratio=0.25))
        d_buy = gate.evaluate_open(PlannedOpenOrder("rb2701", "SHFE", 1, 2, 3000.0, est_commission=10.0, order_id="BV-1"))
        self.assertTrue(d_buy.allowed)
        self.assertAlmostEqual(d_buy.order_margin, 8200.0, places=2)
        self.assertAlmostEqual(d_buy.order_total_cash_need, 8210.0, places=2)

        d_sell = gate.evaluate_open(PlannedOpenOrder("rb2701", "SHFE", -1, 3, 3000.0, est_commission=15.0, order_id="BV-2"))
        self.assertTrue(d_sell.allowed)
        self.assertAlmostEqual(d_sell.order_margin, 15900.0, places=2)
        self.assertAlmostEqual(d_sell.order_total_cash_need, 15915.0, places=2)

    def test_unexplained_frozen_or_working_orders_pause_and_explained_frozen_not_double_deducted(self):
        snap_frozen = _make_offline_snapshot(
            balance=1_000_000.0,
            available=100_000.0,
            curr_margin=50_000.0,
            frozen_margin=60_000.0,
            long_by_money=0.10,
            long_by_vol=0.0,
        )
        # 未解释冻结 → 暂缓新增风险
        gate_unexp = _new_gate(snap_frozen, limits=MarginGateLimits(max_portfolio_margin_ratio=0.50, max_symbol_margin_ratio=0.20))
        d_unexp = gate_unexp.evaluate_open(PlannedOpenOrder("rb2701", "SHFE", 1, 1, 3000.0, order_id="FRZ-1"))
        self.assertFalse(d_unexp.allowed)
        self.assertTrue(any(r.startswith("UNEXPLAINED_BROKER_FROZEN") for r in d_unexp.reasons))

        # 已解释冻结（已反映在 Available=100,000）→ 90,000 单放行，绝不把 60,000 再减一次
        gate_exp = _new_gate(
            snap_frozen,
            limits=MarginGateLimits(max_portfolio_margin_ratio=0.50, max_symbol_margin_ratio=0.20),
            explained_frozen=60_000.0,
        )
        d_exp = gate_exp.evaluate_open(PlannedOpenOrder("rb2701", "SHFE", 1, 30, 3000.0, est_commission=100.0, order_id="FRZ-2"))
        self.assertTrue(d_exp.allowed)
        self.assertAlmostEqual(d_exp.effective_available_before, 100_000.0, places=2)

        # 存在活动单 → 暂缓新增风险
        snap_work = _make_offline_snapshot(working_order=True)
        gate_work = _new_gate(snap_work)
        d_work = gate_work.evaluate_open(PlannedOpenOrder("rb2701", "SHFE", 1, 1, 3000.0, order_id="WRK-1"))
        self.assertFalse(d_work.allowed)
        self.assertTrue(any(r.startswith("ACTIVE_WORKING_ORDERS_PRESENT") for r in d_work.reasons))

    def test_missing_broker_rate_no_static_fallback_and_caps_and_mismatches(self):
        local_static_margin_rates = {"CU": 0.12, "RB": 0.10}
        self.assertIn("CU", local_static_margin_rates)

        snap = _make_offline_snapshot(
            balance=1_000_000.0,
            available=50_000.0,
            curr_margin=200_000.0,
            long_by_money=0.10,
            long_by_vol=0.0,
        )
        gate = _new_gate(snap, limits=MarginGateLimits(max_portfolio_margin_ratio=0.25, max_symbol_margin_ratio=0.22))

        self.assertTrue(any(r.startswith("MISSING_VERIFIED_MARGIN_RATE") for r in gate.evaluate_open(
            PlannedOpenOrder("cu2701", "SHFE", 1, 1, 75000.0, order_id="M-1")).reasons))
        self.assertTrue(any(r.startswith("RATE_EXCHANGE_MISMATCH") for r in gate.evaluate_open(
            PlannedOpenOrder("rb2701", "DCE", 1, 1, 3000.0, order_id="M-2")).reasons))
        self.assertTrue(any(r.startswith("RATE_HEDGE_MISMATCH") for r in gate.evaluate_open(
            PlannedOpenOrder("rb2701", "SHFE", 1, 1, 3000.0, hedge_flag="3", order_id="M-3")).reasons))
        self.assertTrue(any(r.startswith("TRADING_DAY_MISMATCH") for r in gate.evaluate_open(
            PlannedOpenOrder("rb2701", "SHFE", 1, 1, 3000.0, trading_day="20261120", order_id="M-4")).reasons))
        self.assertTrue(any(r.startswith("ENV_MISMATCH") for r in gate.evaluate_open(
            PlannedOpenOrder("rb2701", "SHFE", 1, 1, 3000.0, expected_env="other_env", order_id="M-5")).reasons))

        snap_rel = _make_offline_snapshot(is_relative=1)
        self.assertTrue(any(r.startswith("RELATIVE_RATE_UNSUPPORTED") for r in _new_gate(snap_rel).evaluate_open(
            PlannedOpenOrder("rb2701", "SHFE", 1, 1, 3000.0, order_id="M-6")).reasons))

        # 组合/单品种/可用资金上限拒开
        d_cap = gate.evaluate_open(PlannedOpenOrder("rb2701", "SHFE", 1, 20, 3000.0, est_commission=10.0, order_id="M-7"))
        self.assertFalse(d_cap.allowed)
        self.assertTrue(any(r.startswith("EXCEED_AVAILABLE_CASH") for r in d_cap.reasons))
        self.assertTrue(any(r.startswith("EXCEED_PORTFOLIO_MARGIN_CAP") for r in d_cap.reasons))
        self.assertTrue(any(r.startswith("EXCEED_SYMBOL_MARGIN_CAP") for r in d_cap.reasons))

    def test_46_percent_is_blocked_by_45_percent_stage_cap(self):
        snap = _make_offline_snapshot(balance=1_000_000.0, available=550_000.0,
                                      curr_margin=450_000.0, long_by_money=0.10, long_by_vol=0.0)
        order = PlannedOpenOrder("rb2701", "SHFE", 1, 1, 10000.0, order_id="STAGE1")
        gate = _new_gate(snap, limits=MarginGateLimits(max_portfolio_margin_ratio=0.45, max_symbol_margin_ratio=1.0))
        decision = gate.evaluate_open(order)
        self.assertFalse(decision.allowed)
        self.assertIn("EXCEED_PORTFOLIO_MARGIN_CAP:ratio=0.4600>0.4500", decision.reasons)


if __name__ == "__main__":
    unittest.main(verbosity=2)
