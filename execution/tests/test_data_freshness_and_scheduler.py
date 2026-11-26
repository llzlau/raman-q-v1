"""
Module: test_data_freshness_and_scheduler.py
Business Role: 数据更新与调度定向验证（盘后基差落盘正例、缺数/旧信号拒新仓反例、守护漏跑/失败/完成与跨重启防重复触发）
Input Dependencies: data_freshness_and_scheduler.py, scripts/fetch_commodity_spot_basis.py (隔离重定向复用，生产零写入)
Core Outputs: unittest 定向回归结果
"""

from __future__ import annotations

import contextlib
import datetime
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest

import pandas as pd

from data_freshness_and_scheduler import (
    DaemonSlotLedger,
    DataFreshnessReport,
    SlotStatus,
    check_data_freshness_gate,
    run_daemon_tick,
)

SCRIPTS_DIR = Path(os.environ.get("RAMAN_SCRIPTS_DIR", ""))
PLATFORM_DIR = Path(os.environ.get("RAMAN_PLATFORM_DIR", ""))
for _d in (SCRIPTS_DIR, PLATFORM_DIR):
    if str(_d) and _d.exists() and str(_d) not in sys.path:
        sys.path.insert(0, str(_d))

try:
    import fetch_commodity_spot_basis as basis_fetcher  # noqa: E402
    import util_specs as sp  # noqa: E402
except ImportError:
    basis_fetcher = None
    sp = None

REAL_SAMPLE_0926 = Path(__file__).resolve().parents[2] / "data" / "margins" / "verified_margin_latest.json"


def _write_contract_csv(contracts_dir: Path, sym: str, contract: str, dates: list[str]) -> None:
    p = contracts_dir / sym / f"{contract}.csv"
    p.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"date": dates, "close": [3500.0] * len(dates)}).to_csv(p, index=False)


class TestDataFreshnessAndScheduler(unittest.TestCase):
    @unittest.skipUnless(basis_fetcher is not None, "Requires external basis fetcher fixture")
    def test_post_close_basis_save_and_freshness_gate_positive(self):
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            spot_dir = td_path / "spot_basis"
            spot_dir.mkdir(parents=True, exist_ok=True)
            contracts_dir = td_path / "contracts"

            # 复用已验证的 save_and_update_database，重定向 SPOT_DIR 到隔离临时目录（生产零写入）
            orig_spot_dir = basis_fetcher.SPOT_DIR
            try:
                basis_fetcher.SPOT_DIR = str(spot_dir)
                df_new = pd.DataFrame(
                    [
                        {"date": "2026-11-19", "symbol": "RB", "dom_contract": "RB2701", "basis": 50.0},
                        {"date": "2026-11-19", "symbol": "AU", "dom_contract": "AU2706", "basis": 12.0},
                        {"date": "2026-11-20", "symbol": "RB", "dom_contract": "RB2701", "basis": 55.0},
                        {"date": "2026-11-20", "symbol": "AU", "dom_contract": "AU2706", "basis": 14.0},
                    ]
                )
                with contextlib.redirect_stdout(io.StringIO()):
                    basis_fetcher.save_and_update_database(df_new)
            finally:
                basis_fetcher.SPOT_DIR = orig_spot_dir

            master_csv = spot_dir / "ALL_SPOT_BASIS_DAILY.csv"
            self.assertTrue(master_csv.exists())
            self.assertTrue((spot_dir / "RB_spot_basis.csv").exists())
            self.assertTrue((spot_dir / "AU_spot_basis.csv").exists())

            _write_contract_csv(contracts_dir, "RB", "RB2701", ["2026-11-19", "2026-11-20"])
            _write_contract_csv(contracts_dir, "AU", "AU2706", ["2026-11-19", "2026-11-20"])

            rep = check_data_freshness_gate(
                master_csv,
                contracts_dir,
                expected_signal_date="2026-11-20",
                required_symbols=["RB", "AU"],
                held_contracts=[("RB", "RB2701")],
            )
            self.assertTrue(rep.ok)
            self.assertTrue(rep.allow_new_risk)
            self.assertGreaterEqual(rep.basis_max_date, "2026-11-20")
            self.assertEqual(rep.reasons, [])

    def test_stale_or_missing_data_blocks_new_risk(self):
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            contracts_dir = td_path / "contracts"

            # 1) 基差表停留在 11-17（旧信号）→ 拒新仓
            stale_basis = td_path / "stale_basis.csv"
            pd.DataFrame(
                [
                    {"date": "2026-11-17", "symbol": "RB", "dom_contract": "RB2701", "basis": 50.0},
                    {"date": "2026-11-17", "symbol": "AU", "dom_contract": "AU2706", "basis": 12.0},
                ]
            ).to_csv(stale_basis, index=False)
            _write_contract_csv(contracts_dir, "RB", "RB2701", ["2026-11-19", "2026-11-20"])

            rep_stale = check_data_freshness_gate(
                stale_basis,
                contracts_dir,
                expected_signal_date="2026-11-20",
                required_symbols=["RB", "AU"],
                held_contracts=[("RB", "RB2701")],
            )
            self.assertFalse(rep_stale.ok)
            self.assertFalse(rep_stale.allow_new_risk)
            self.assertTrue(any(r.startswith("BASIS_STALE") for r in rep_stale.reasons))
            self.assertEqual(rep_stale.missing_basis_symbols, ["AU", "RB"])

            # 2) 基差当日缺 AU 且持仓合约 RB2701 日线停留在 11-19 → 拒新仓并报清楚
            partial_basis = td_path / "partial_basis.csv"
            pd.DataFrame(
                [{"date": "2026-11-20", "symbol": "RB", "dom_contract": "RB2701", "basis": 55.0}]
            ).to_csv(partial_basis, index=False)
            _write_contract_csv(contracts_dir, "RB", "RB2701", ["2026-11-19"])

            rep_part = check_data_freshness_gate(
                partial_basis,
                contracts_dir,
                expected_signal_date="2026-11-20",
                required_symbols=["RB", "AU"],
                held_contracts=[("RB", "RB2701")],
            )
            self.assertFalse(rep_part.ok)
            self.assertFalse(rep_part.allow_new_risk)
            self.assertEqual(rep_part.missing_basis_symbols, ["AU"])
            self.assertTrue(any(r.startswith("CONTRACT_BAR_STALE:RB:RB2701") for r in rep_part.reasons))

    def test_daemon_distinguishes_not_run_missed_failed_completed_and_prevents_same_day_duplicate(self):
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            # 1) 未到时点（NOT_RUN）→ 错过窗口（MISSED），均不盲触发
            ledger_miss = DaemonSlotLedger(td_path / "sched_miss.json")
            calls_miss = 0

            def _trade_miss():
                nonlocal calls_miss
                calls_miss += 1

            r_before = run_daemon_tick(
                datetime.datetime(2026, 11, 23, 8, 59, 0), ledger_miss, trade_time="09:01", grace_minutes=5, trade_fn=_trade_miss
            )
            self.assertEqual(r_before["trade"]["status"], SlotStatus.NOT_RUN.value)
            self.assertEqual(calls_miss, 0)

            r_missed = run_daemon_tick(
                datetime.datetime(2026, 11, 23, 9, 10, 0), ledger_miss, trade_time="09:01", grace_minutes=5, trade_fn=_trade_miss
            )
            self.assertEqual(r_missed["trade"]["status"], SlotStatus.MISSED.value)
            self.assertEqual(calls_miss, 0)

            # 2) 窗口内执行异常 → 明确记为 FAILED（不伪装为 COMPLETED）
            ledger_fail = DaemonSlotLedger(td_path / "sched_fail.json")

            def _trade_fail():
                raise RuntimeError("SIMULATED_CYCLE_FAILURE")

            r_fail = run_daemon_tick(
                datetime.datetime(2026, 11, 23, 9, 1, 10), ledger_fail, trade_time="09:01", grace_minutes=5, trade_fn=_trade_fail
            )
            self.assertEqual(r_fail["trade"]["status"], SlotStatus.FAILED.value)
            self.assertIn("SIMULATED_CYCLE_FAILURE", r_fail["trade"]["detail"])

            # 3) 窗口内成功 → COMPLETED；同业务日重复滴答 + 重启重读账本均零重复触发
            state_ok = td_path / "sched_ok.json"
            ledger_ok = DaemonSlotLedger(state_ok)
            calls_ok = 0

            def _trade_ok():
                nonlocal calls_ok
                calls_ok += 1

            r_ok1 = run_daemon_tick(
                datetime.datetime(2026, 11, 23, 9, 1, 5), ledger_ok, trade_time="09:01", grace_minutes=5, trade_fn=_trade_ok
            )
            self.assertEqual(r_ok1["trade"]["status"], SlotStatus.COMPLETED.value)
            self.assertEqual(calls_ok, 1)

            # 同日再次滴答（09:02）→ 不重跑
            r_ok2 = run_daemon_tick(
                datetime.datetime(2026, 11, 23, 9, 2, 0), ledger_ok, trade_time="09:01", grace_minutes=5, trade_fn=_trade_ok
            )
            self.assertEqual(r_ok2["trade"]["status"], SlotStatus.COMPLETED.value)
            self.assertEqual(calls_ok, 1)

            # 模拟守护进程同日重启（新建 DaemonSlotLedger 从磁盘恢复）→ 仍不重复触发
            ledger_restarted = DaemonSlotLedger(state_ok)
            r_ok3 = run_daemon_tick(
                datetime.datetime(2026, 11, 23, 9, 3, 0), ledger_restarted, trade_time="09:01", grace_minutes=5, trade_fn=_trade_ok
            )
            self.assertEqual(r_ok3["trade"]["status"], SlotStatus.COMPLETED.value)
            self.assertEqual(calls_ok, 1)

    @unittest.skipUnless(sp is not None and REAL_SAMPLE_0926.is_file(), "Requires private market data fixture")
    def test_real_1120_files_all_37_symbols_zero_czce_false_positives(self):
        # 只读核查真实 11-20 基差与合约日线（含 09:26 样本 27 个持仓合约与全部 37 品种，含郑商所 3 位码归一化）
        self.assertTrue(sp.BASIS_PATH.exists())
        self.assertTrue(REAL_SAMPLE_0926.exists())
        snap = json.loads(REAL_SAMPLE_0926.read_text(encoding="utf-8"))
        held: list[tuple[str, str]] = []
        for row in snap["queries"]["positions"]["payload"]:
            inst = str(row["instrument_id"]).strip()
            sym = "".join(ch for ch in inst if ch.isalpha()).upper()
            held.append((sym, inst))

        rep = check_data_freshness_gate(
            sp.BASIS_PATH,
            sp.CONTRACTS_DIR,
            expected_signal_date="2026-11-20",
            required_symbols=list(sp.COMMODITY_SPECS.keys()),
            held_contracts=held,
        )
        self.assertTrue(rep.ok, f"真实 11-20 只读核查不应有误报: {rep.reasons}")
        self.assertTrue(rep.allow_new_risk)
        self.assertGreaterEqual(rep.basis_max_date, "2026-11-20")
        self.assertEqual(rep.stale_or_missing_contracts, [])

    def test_daemon_marks_failed_when_callback_returns_failure_summary(self):
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            # 1) 更新函数正常返回 failed>0 摘要 → 必须标 FAILED，不得标 COMPLETED
            ledger1 = DaemonSlotLedger(td_path / "sched_ret_fail.json")
            r1 = run_daemon_tick(
                datetime.datetime(2026, 11, 23, 15, 16, 0),
                ledger1,
                update_time="15:15",
                grace_minutes=5,
                update_fn=lambda: {"latest_basis_date": "2026-11-20", "updated": 35, "empty": 0, "failed": 2},
            )
            self.assertEqual(r1["update"]["status"], SlotStatus.FAILED.value)
            self.assertIn("FAILED_COUNT:2", r1["update"]["detail"])

            # 2) 回调返回覆盖不合格的 DataFreshnessReport(ok=False) → 必须标 FAILED
            ledger2 = DaemonSlotLedger(td_path / "sched_rep_fail.json")
            r2 = run_daemon_tick(
                datetime.datetime(2026, 11, 23, 15, 16, 0),
                ledger2,
                update_time="15:15",
                grace_minutes=5,
                update_fn=lambda: DataFreshnessReport(
                    ok=False,
                    allow_new_risk=False,
                    expected_signal_date="2026-11-23",
                    basis_max_date="2026-11-20",
                    missing_basis_symbols=["RB"],
                    stale_or_missing_contracts=[],
                    reasons=["BASIS_STALE"],
                ),
            )
            self.assertEqual(r2["update"]["status"], SlotStatus.FAILED.value)
            self.assertIn("RESULT_NOT_OK", r2["update"]["detail"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
