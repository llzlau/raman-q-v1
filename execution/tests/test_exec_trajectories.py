"""
Module: test_exec_trajectories.py
Business Role: 同版定向验收套件（轨迹 A 有旧仓先平->重查->闸门后开；轨迹 B 部分成交/撤单未知断线重启零重单与人工签收；并发锁/有效空目标/无效信号对照）
Input Dependencies: run_nexus_exec_next.py, margin_gate.py (已封板), data_freshness_and_scheduler.py
Core Outputs: unittest 验收结果 + 两条结构化轨迹日志 JSON
"""

from __future__ import annotations

import json
from pathlib import Path
import tempfile
import threading
import types
import unittest

from ctp_exec_adapter import CtpExecutionAdapter
from data_freshness_and_scheduler import DataFreshnessReport
from margin_gate import MarginGateLimits
from probe_ctp_readonly import ProbeConfig
from run_nexus_exec_next import (
    AccountSingleWriterLock,
    ExecutionStateStore,
    NexusExecutionRunner,
    OrderSubmitResult,
    SingleCloseGuard,
    TargetSpec,
    run_exec_cli,
)

SCRATCH_DIR = Path(__file__).resolve().parents[2] / "scratch"
REAL_SAMPLE_0926 = Path(__file__).resolve().parents[2] / "data" / "margins" / "verified_margin_latest.json"


def _build_broker_snapshot(
    *,
    captured_at: str,
    balance: float,
    available: float,
    curr_margin: float,
    positions: list[dict],
    orders: list[dict] | None = None,
    trades: list[dict] | None = None,
) -> dict:
    acct = "***22#60d3e2"
    day = "20261123"
    orders_list = orders or []
    trades_list = trades or []
    return {
        "meta": {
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
                    "frozen_margin": 0.0,
                    "frozen_cash": 0.0,
                    "frozen_commission": 0.0,
                    "trading_day": day,
                },
            },
            "positions": {
                "envelope": {"ok": True, "expected_account": acct, "trading_day": day},
                "payload": positions,
            },
            "orders_before": {"envelope": {"ok": True, "expected_account": acct, "trading_day": day}, "payload": orders_list},
            "orders_after": {"envelope": {"ok": True, "expected_account": acct, "trading_day": day}, "payload": orders_list},
            "trades": {"envelope": {"ok": True, "expected_account": acct, "trading_day": day}, "payload": trades_list},
            "margin_rates": [
                {
                    "envelope": {"ok": True, "expected_account": acct, "trading_day": day},
                    "instrument_metadata": {"envelope": {"ok": True, "expected_account": acct, "trading_day": day}},
                    "payload": [
                        {
                            "exchange_id": "",
                            "instrument_id": "rb2701",
                            "hedge_flag": "1",
                            "is_relative": 0,
                            "verified_exchange_id": "SHFE",
                            "volume_multiple": 10,
                            "long_margin_ratio_by_money": 0.16,
                            "long_margin_ratio_by_volume": 0.0,
                            "short_margin_ratio_by_money": 0.16,
                            "short_margin_ratio_by_volume": 0.0,
                        }
                    ],
                },
                {
                    "envelope": {"ok": True, "expected_account": acct, "trading_day": day},
                    "instrument_metadata": {"envelope": {"ok": True, "expected_account": acct, "trading_day": day}},
                    "payload": [
                        {
                            "exchange_id": "",
                            "instrument_id": "au2706",
                            "hedge_flag": "1",
                            "is_relative": 0,
                            "verified_exchange_id": "SHFE",
                            "volume_multiple": 1000,
                            "long_margin_ratio_by_money": 0.14,
                            "long_margin_ratio_by_volume": 0.0,
                            "short_margin_ratio_by_money": 0.14,
                            "short_margin_ratio_by_volume": 0.0,
                        }
                    ],
                },
            ],
        },
    }


class _TrajectoryAAdapter:
    """模拟轨迹 A：初始持有 SHFE:rb2701 多头 4 手（昨 3 今 1，占用 22,400），平仓全成后柜台实仓归 0、资金释放，再开 SHFE:au2706 买 1 手。"""

    def __init__(self):
        self.fetch_count = 0
        self.submitted: list[dict] = []
        self._closed_lots = 0

    def fetch_snapshot(self) -> dict:
        self.fetch_count += 1
        if self._closed_lots < 4:
            return _build_broker_snapshot(
                captured_at="2026-11-23T09:01:01+08:00",
                balance=1_000_000.0,
                available=977_600.0,
                curr_margin=22_400.0,
                positions=[
                    {
                        "exchange_id": "SHFE",
                        "instrument_id": "rb2701",
                        "posi_direction": "2",
                        "hedge_flag": "1",
                        "position": 4,
                        "yd_position": 3,
                        "today_position": 1,
                        "use_margin": 22_400.0,
                        "trading_day": "20261123",
                    }
                ],
            )
        # 平仓后柜台刷新：rb2701 归 0，可用恢复 1,000,000
        return _build_broker_snapshot(
            captured_at="2026-11-23T09:01:08+08:00",
            balance=1_000_000.0,
            available=1_000_000.0,
            curr_margin=0.0,
            positions=[],
        )

    def submit_order_and_wait(self, **kwargs) -> OrderSubmitResult:
        self.submitted.append(dict(kwargs))
        if kwargs["offset_flag"] in ("CLOSE_YD", "CLOSE_TODAY", "CLOSE"):
            self._closed_lots += int(kwargs["qty"])
        return OrderSubmitResult(
            cl_ord_id=kwargs["cl_ord_id"],
            state="ALL_TRADED",
            front_id=11,
            session_id=2233,
            order_ref=str(100 + len(self.submitted)),
            order_sys_id=f"SYS{100 + len(self.submitted)}",
            filled_qty=int(kwargs["qty"]),
            detail="FILLED",
        )


class _TrajectoryBAdapter:
    """模拟轨迹 B：首次发单 4 手部成 1 手且撤单未确认（CANCEL_UNCONFIRMED）；重启后柜台查回原单与 1 手成交、实仓 1 手。"""

    def __init__(self):
        self.submitted: list[dict] = []
        self.order_active_after_restart = True

    def fetch_snapshot(self) -> dict:
        if not self.submitted:
            return _build_broker_snapshot(
                captured_at="2026-11-23T09:01:01+08:00",
                balance=1_000_000.0,
                available=1_000_000.0,
                curr_margin=0.0,
                positions=[],
            )
        # 重启后柜台回报原单 + 逐笔成交 + 实仓 1 手
        orig_order = {
            "exchange_id": "SHFE",
            "instrument_id": "rb2701",
            "front_id": 11,
            "session_id": 2233,
            "order_ref": "201",
            "order_sys_id": "SYS201",
            "order_status": "1" if self.order_active_after_restart else "5",
            "vol_original": 4,
            "vol_traded": 1,
            "vol_total": 3 if self.order_active_after_restart else 0,
            "is_working": self.order_active_after_restart,
            "is_terminal": not self.order_active_after_restart,
        }
        trade_row = {
            "trade_key": "SHFE|TRD201|0|0",
            "exchange_id": "SHFE",
            "instrument_id": "rb2701",
            "order_ref": "201",
            "order_sys_id": "SYS201",
            "trade_id": "TRD201",
            "price": 3500.0,
            "volume": 1,
            "trade_time": "09:01:03",
        }
        pos_row = {
            "exchange_id": "SHFE",
            "instrument_id": "rb2701",
            "posi_direction": "2",
            "hedge_flag": "1",
            "position": 1,
            "yd_position": 0,
            "today_position": 1,
            "use_margin": 5600.0,
            "trading_day": "20261123",
        }
        return _build_broker_snapshot(
            captured_at="2026-11-23T09:02:10+08:00",
            balance=1_000_000.0,
            available=994_400.0,
            curr_margin=5600.0,
            positions=[pos_row],
            orders=[orig_order],
            trades=[trade_row],
        )

    def submit_order_and_wait(self, **kwargs) -> OrderSubmitResult:
        self.submitted.append(dict(kwargs))
        return OrderSubmitResult(
            cl_ord_id=kwargs["cl_ord_id"],
            state="CANCEL_UNCONFIRMED",
            front_id=11,
            session_id=2233,
            order_ref="201",
            order_sys_id="SYS201",
            filled_qty=1,
            detail="PARTIAL_1_CANCEL_TIMEOUT",
        )


class TestExecutionTrajectories(unittest.TestCase):
    def test_trajectory_A_close_requery_then_open(self):
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            adapter = _TrajectoryAAdapter()
            store = ExecutionStateStore(td_path / "exec_a.db")
            runner = NexusExecutionRunner(
                adapter=adapter,
                state_store=store,
                lock_dir=td_path,
                env_name="simnow_live",
                account="***22#60d3e2",
                trading_day="20261123",
                authorized_symbols={"RB", "AU"},
                limits=MarginGateLimits(max_portfolio_margin_ratio=0.50, max_symbol_margin_ratio=0.20),
            )
            fresh_ok = DataFreshnessReport(True, True, "2026-11-20", "2026-11-20", [], [], [])
            res = runner.run_batch(
                batch_id="TRAJ_A",
                mode="live",
                targets={
                    "RB": TargetSpec("rb2701", "SHFE", 0, 3500.0),
                    "AU": TargetSpec("au2706", "SHFE", 1, 600.0, est_commission=20.0),
                },
                signal_valid=True,
                data_report=fresh_ok,
            )
            self.assertEqual(res["status"], "COMPLETED")
            # 必须先拆 CLOSE_YD 3 + CLOSE_TODAY 1，再重查柜台，最后才开 AU 1 手
            self.assertEqual(len(adapter.submitted), 3)
            self.assertEqual(adapter.submitted[0]["offset_flag"], "CLOSE_YD")
            self.assertEqual(adapter.submitted[0]["qty"], 3)
            self.assertEqual(adapter.submitted[1]["offset_flag"], "CLOSE_TODAY")
            self.assertEqual(adapter.submitted[1]["qty"], 1)
            self.assertEqual(adapter.submitted[2]["offset_flag"], "OPEN")
            self.assertEqual(adapter.submitted[2]["instrument_id"], "au2706")
            self.assertEqual(adapter.fetch_count, 2)

            phases = [(e["phase"], e["action"]) for e in res["events"]]
            idx_close_last = max(i for i, pa in enumerate(phases) if pa == ("PHASE1_CLOSE", "RESULT"))
            idx_requery = phases.index(("PHASE2_REQUERY", "FETCH_AFTER_CLOSE"))
            idx_gate = phases.index(("PHASE3_OPEN", "MARGIN_GATE"))
            idx_open = phases.index(("PHASE3_OPEN", "SUBMIT"))
            self.assertLess(idx_close_last, idx_requery)
            self.assertLess(idx_requery, idx_gate)
            self.assertLess(idx_gate, idx_open)

            # 落盘轨迹 A 结构化日志
            SCRATCH_DIR.mkdir(parents=True, exist_ok=True)
            (SCRATCH_DIR / "trajectory_A_close_requery_open.json").write_text(
                json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8"
            )

    def test_trajectory_B_partial_unknown_restart_zero_dup_and_operator_signoff(self):
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            db_path = td_path / "exec_b.db"
            adapter = _TrajectoryBAdapter()
            fresh_ok = DataFreshnessReport(True, True, "2026-11-20", "2026-11-20", [], [], [])

            # Run 1：提交 4 手后部成 1 手、撤单未确认 → 触发保护锁并中断
            runner1 = NexusExecutionRunner(
                adapter=adapter,
                state_store=ExecutionStateStore(db_path),
                lock_dir=td_path,
                env_name="simnow_live",
                account="***22#60d3e2",
                trading_day="20261123",
                authorized_symbols={"RB"},
            )
            res1 = runner1.run_batch(
                batch_id="TRAJ_B",
                mode="live",
                targets={"RB": TargetSpec("rb2701", "SHFE", 4, 3500.0, est_commission=20.0)},
                signal_valid=True,
                data_report=fresh_ok,
            )
            self.assertEqual(res1["status"], "HALTED_PENDING_RECONCILE")
            self.assertEqual(len(adapter.submitted), 1)
            orig_cl_id = adapter.submitted[0]["cl_ord_id"]

            # Run 2：模拟进程重启，新建 Runner 从 SQLite 恢复 → 查回原单与成交，零重复发单，给出值班人接手清单
            runner2 = NexusExecutionRunner(
                adapter=adapter,
                state_store=ExecutionStateStore(db_path),
                lock_dir=td_path,
                env_name="simnow_live",
                account="***22#60d3e2",
                trading_day="20261123",
                authorized_symbols={"RB"},
            )
            res2 = runner2.run_batch(
                batch_id="TRAJ_B_RESTART",
                mode="live",
                targets={"RB": TargetSpec("rb2701", "SHFE", 4, 3500.0, est_commission=20.0)},
                signal_valid=True,
                data_report=fresh_ok,
            )
            self.assertEqual(res2["status"], "HALTED_PENDING_RECONCILE")
            self.assertEqual(res2["submitted_orders"], 0)
            self.assertEqual(len(adapter.submitted), 1)  # 零重复发单！
            self.assertEqual(res2["handoff_items"][0]["cl_ord_id"], orig_cl_id)
            self.assertEqual(res2["handoff_items"][0]["broker_trades_qty"], 1)

            # 即使活动单变为 0，未人工签收仍拒绝发单（活动单为零不足以清锁）
            adapter.order_active_after_restart = False
            res3 = runner2.run_batch(
                batch_id="TRAJ_B_NO_SIGNOFF",
                mode="live",
                targets={"RB": TargetSpec("rb2701", "SHFE", 4, 3500.0, est_commission=20.0)},
                signal_valid=True,
                data_report=fresh_ok,
            )
            self.assertEqual(res3["status"], "HALTED_PENDING_RECONCILE")
            self.assertEqual(len(adapter.submitted), 1)

            # 值班人显式签收清锁：缺柜台快照或原单未终态均拒清锁，仅凭同账户终态+成交+实仓证据才解锁
            store_op = ExecutionStateStore(db_path)
            ok_no_snap, msg_no_snap = store_op.operator_signoff_unlock(
                operator="duty_op_01",
                verified_order_ids=[orig_cl_id],
                note="no broker snapshot",
            )
            self.assertFalse(ok_no_snap)
            self.assertEqual(msg_no_snap, "SIGNOFF_BROKER_SNAPSHOT_REQUIRED")

            # 原单仍在途（is_working=True, is_terminal=False）→ 拒清锁
            adapter.order_active_after_restart = True
            active_snap = adapter.fetch_snapshot()
            ok_not_term, msg_not_term = store_op.operator_signoff_unlock(
                operator="duty_op_01",
                verified_order_ids=[orig_cl_id],
                note="still working",
                broker_snapshot=active_snap,
                expected_env="simnow_live",
                expected_account="***22#60d3e2",
                expected_trading_day="20261123",
            )
            self.assertFalse(ok_not_term)
            self.assertTrue(msg_not_term.startswith("SIGNOFF_BROKER_ORDER_NOT_TERMINAL"))

            # 复现 10:24 反例：终态原单+逐笔成交齐全，但清空实仓明细 → 必须拒清锁（SIGNOFF_POSITION_MISMATCH）
            adapter.order_active_after_restart = False
            terminal_snap = adapter.fetch_snapshot()
            no_pos_snap = json.loads(json.dumps(terminal_snap))
            no_pos_snap["queries"]["positions"]["payload"] = []
            ok_no_pos, msg_no_pos = store_op.operator_signoff_unlock(
                operator="duty_op_01",
                verified_order_ids=[orig_cl_id],
                note="positions cleared",
                broker_snapshot=no_pos_snap,
                expected_env="simnow_live",
                expected_account="***22#60d3e2",
                expected_trading_day="20261123",
            )
            self.assertFalse(ok_no_pos)
            self.assertTrue(msg_no_pos.startswith("SIGNOFF_POSITION_MISMATCH"))

            # 原单已达柜台终态（is_terminal=True, vol_traded=1）、逐笔成交=1手且实仓=1手 → 放行签收清锁
            ok_good, msg_good = store_op.operator_signoff_unlock(
                operator="duty_op_01",
                verified_order_ids=[orig_cl_id],
                note="已核实 SYS201 部成 1 手、撤 3 手、实仓 1 手，确认解除保护",
                broker_snapshot=terminal_snap,
                expected_env="simnow_live",
                expected_account="***22#60d3e2",
                expected_trading_day="20261123",
            )
            self.assertTrue(ok_good)
            self.assertEqual(msg_good, "UNLOCKED_BY_OPERATOR_SIGNOFF")
            lock_after = store_op.get_lock()
            self.assertFalse(lock_after["locked"])
            self.assertEqual(lock_after["operator"], "duty_op_01")

            # 落盘轨迹 B 结构化日志
            SCRATCH_DIR.mkdir(parents=True, exist_ok=True)
            (SCRATCH_DIR / "trajectory_B_partial_unknown_restart_handoff.json").write_text(
                json.dumps(
                    {
                        "run1_partial_unknown": res1,
                        "run2_restart_reconcile": res2,
                        "run3_zero_working_still_locked": res3,
                        "signoff_without_broker_snapshot": msg_no_snap,
                        "signoff_with_non_terminal_order": msg_not_term,
                        "signoff_with_missing_position": msg_no_pos,
                        "operator_signoff_lock_state": lock_after,
                    },
                    ensure_ascii=False,
                    indent=2,
                ),
                encoding="utf-8",
            )

    def test_blocker_A_rejected_close_blocks_open_and_missing_data_report_blocks_open(self):
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)

            # 反例 A1：两笔 RB 平仓均被拒、零成交，柜台仓位未减 → 必须拦截 AU 开仓，禁止返回 COMPLETED
            class _RejectCloseAdapter(_TrajectoryAAdapter):
                def submit_order_and_wait(self, **kwargs) -> OrderSubmitResult:
                    self.submitted.append(dict(kwargs))
                    return OrderSubmitResult(
                        cl_ord_id=kwargs["cl_ord_id"],
                        state="REJECTED",
                        front_id=11,
                        session_id=2233,
                        order_ref=str(300 + len(self.submitted)),
                        filled_qty=0,
                        detail="CLOSE_REJECTED_TEST",
                    )

            adp_rej = _RejectCloseAdapter()
            runner_rej = NexusExecutionRunner(
                adapter=adp_rej,
                state_store=ExecutionStateStore(td_path / "rej.db"),
                lock_dir=td_path,
                env_name="simnow_live",
                account="***22#60d3e2",
                trading_day="20261123",
                authorized_symbols={"RB", "AU"},
            )
            fresh_ok = DataFreshnessReport(True, True, "2026-11-20", "2026-11-20", [], [], [])
            res_rej = runner_rej.run_batch(
                batch_id="BLK_A1",
                mode="live",
                targets={
                    "RB": TargetSpec("rb2701", "SHFE", 0, 3500.0),
                    "AU": TargetSpec("au2706", "SHFE", 1, 600.0, est_commission=20.0),
                },
                signal_valid=True,
                data_report=fresh_ok,
            )
            self.assertEqual(res_rej["status"], "HALTED_CLOSE_INCOMPLETE")
            self.assertEqual(res_rej["reason"], "CLOSE_INCOMPLETE_BLOCK_OPEN")
            self.assertTrue(all(o["offset_flag"] != "OPEN" for o in adp_rej.submitted))

            # 反例 A2：live 模式省略 data_report=None → 禁止新开 AU
            adp_nodata = _TrajectoryAAdapter()
            runner_nodata = NexusExecutionRunner(
                adapter=adp_nodata,
                state_store=ExecutionStateStore(td_path / "nodata.db"),
                lock_dir=td_path,
                env_name="simnow_live",
                account="***22#60d3e2",
                trading_day="20261123",
                authorized_symbols={"RB", "AU"},
            )
            res_nodata = runner_nodata.run_batch(
                batch_id="BLK_A2",
                mode="live",
                targets={
                    "RB": TargetSpec("rb2701", "SHFE", 0, 3500.0),
                    "AU": TargetSpec("au2706", "SHFE", 1, 600.0, est_commission=20.0),
                },
                signal_valid=True,
                data_report=None,
            )
            self.assertEqual(res_nodata["status"], "COMPLETED_NO_NEW_RISK")
            self.assertEqual(res_nodata["detail"], ["DATA_REPORT_MISSING"])
            self.assertTrue(all(o["offset_flag"] != "OPEN" for o in adp_nodata.submitted))

    def test_ctp_adapter_preallocates_order_ref_and_cli_loads_real_targets(self):
        # 1) 验证 CtpExecutionAdapter 默认只读拒绝发单；开启后预分配 OrderRef 并在回调后完成
        class _Obj:
            def __init__(self, **kw):
                for k, v in kw.items():
                    setattr(self, k, v)

        fake_tdapi = types.SimpleNamespace(
            THOST_TERT_QUICK=1,
            THOST_FTDC_HF_Speculation="1",
            THOST_FTDC_D_Buy="0",
            THOST_FTDC_D_Sell="1",
            THOST_FTDC_OF_Open="0",
            THOST_FTDC_OF_Close="1",
            THOST_FTDC_OF_CloseToday="3",
            THOST_FTDC_OF_CloseYesterday="4",
            THOST_FTDC_OPT_LimitPrice="2",
            THOST_FTDC_TC_GFD="3",
            THOST_FTDC_VC_AV="1",
            THOST_FTDC_CC_Immediately="1",
            THOST_FTDC_FCC_NotForceClose="0",
            THOST_FTDC_OST_AllTraded="0",
            THOST_FTDC_OST_Canceled="5",
            THOST_FTDC_AF_Delete="0",
            CThostFtdcReqAuthenticateField=lambda: _Obj(),
            CThostFtdcReqUserLoginField=lambda: _Obj(),
            CThostFtdcInputOrderField=lambda: _Obj(),
            CThostFtdcInputOrderActionField=lambda: _Obj(),
        )

        class _FakeExecApi:
            def __init__(self, mode: str = "fill"):
                self.spi = None
                self.mode = mode
                self.last_order_ref = ""
                self.cancel_reqs: list[Any] = []

            def RegisterSpi(self, spi):
                self.spi = spi

            def SubscribePrivateTopic(self, _):
                pass

            def SubscribePublicTopic(self, _):
                pass

            def RegisterFront(self, _):
                pass

            def Init(self):
                threading.Thread(target=self.spi.OnFrontConnected, daemon=True).start()

            def ReqAuthenticate(self, _req, req_id):
                self.spi.OnRspAuthenticate(_Obj(), _Obj(ErrorID=0, ErrorMsg=""), req_id, True)
                return 0

            def ReqUserLogin(self, _req, req_id):
                self.spi.OnRspUserLogin(
                    _Obj(FrontID=7, SessionID=8899, TradingDay="20261123", MaxOrderRef="500"),
                    _Obj(ErrorID=0, ErrorMsg=""),
                    req_id,
                    True,
                )
                return 0

            def ReqOrderInsert(self, req, _req_id):
                self.last_order_ref = req.OrderRef
                if self.mode == "timeout_cancel_unconfirmed":
                    return 0
                if self.mode == "timeout_cancel_ok":
                    # 模拟 DCE/SHFE 真实右对齐带 6 个前导空格的 OrderSysID 挂单回报
                    def _cb_working():
                        self.spi.OnRtnOrder(
                            _Obj(
                                OrderRef=req.OrderRef,
                                OrderSysID="      311953",
                                OrderStatus="3",
                                VolumeTraded=0,
                                StatusMsg="未成交",
                            )
                        )
                    threading.Thread(target=_cb_working, daemon=True).start()
                    return 0

                def _cb():
                    self.spi.OnRtnTrade(
                        _Obj(
                            OrderRef=req.OrderRef,
                            ExchangeID=req.ExchangeID,
                            TradeID="T777",
                            Direction=req.Direction,
                            OffsetFlag=req.CombOffsetFlag,
                            Volume=req.VolumeTotalOriginal,
                            Price=req.LimitPrice,
                        )
                    )
                    self.spi.OnRtnOrder(
                        _Obj(
                            OrderRef=req.OrderRef,
                            OrderSysID="SYS777",
                            OrderStatus="0",
                            VolumeTraded=req.VolumeTotalOriginal,
                            StatusMsg="全部成交",
                        )
                    )

                threading.Thread(target=_cb, daemon=True).start()
                return 0

            def ReqOrderAction(self, req, _req_id):
                self.cancel_reqs.append(req)
                if self.mode == "timeout_cancel_ok":
                    def _cb_cancel():
                        self.spi.OnRtnOrder(
                            _Obj(
                                OrderRef=self.last_order_ref,
                                OrderSysID=getattr(req, "OrderSysID", "      311953"),
                                OrderStatus="5",
                                VolumeTraded=0,
                                StatusMsg="已撤单",
                            )
                        )
                    threading.Thread(target=_cb_cancel, daemon=True).start()
                return 0

            def Release(self):
                pass

        cfg = ProbeConfig("9999", "123456", "pwd", "app", "auth", "tcp://127.0.0.1:0", query_interval_sec=0.0)
        ro_adp = CtpExecutionAdapter(cfg, allow_live_order=False, tdapi_mod=fake_tdapi, api_factory=lambda _f: _FakeExecApi())
        self.assertTrue(ro_adp.connect(timeout=2.0))
        with self.assertRaises(RuntimeError):
            ro_adp.submit_order_and_wait(
                cl_ord_id="C1", instrument_id="rb2701", exchange_id="SHFE", direction=1, offset_flag="OPEN", qty=1, limit_price=3500.0
            )

        live_api = _FakeExecApi()
        live_adp = CtpExecutionAdapter(cfg, allow_live_order=True, tdapi_mod=fake_tdapi, api_factory=lambda _f: live_api)
        self.assertTrue(live_adp.connect(timeout=2.0))
        fid, sid, pre_ref = live_adp.reserve_order_identity()
        self.assertEqual((fid, sid, pre_ref), (7, 8899, "501"))
        res_ord = live_adp.submit_order_and_wait(
            cl_ord_id="C2", instrument_id="rb2701", exchange_id="SHFE", direction=1, offset_flag="OPEN", qty=2, limit_price=3500.0, order_ref=pre_ref
        )
        self.assertEqual(live_api.last_order_ref, "501")
        self.assertEqual(res_ord.state, "ALL_TRADED")
        self.assertEqual(res_ord.order_sys_id, "SYS777")
        self.assertEqual(res_ord.filled_qty, 2)

        # 1b) 提交后超时必须显式发送单次 ReqOrderAction(Delete)：未确认终态 → CANCEL_UNCONFIRMED；确认撤单 → CANCELED
        api_unconf = _FakeExecApi(mode="timeout_cancel_unconfirmed")
        adp_unconf = CtpExecutionAdapter(cfg, allow_live_order=True, tdapi_mod=fake_tdapi, api_factory=lambda _f: api_unconf)
        self.assertTrue(adp_unconf.connect(timeout=2.0))
        res_unconf = adp_unconf.submit_order_and_wait(
            cl_ord_id="C_TO_1", instrument_id="rb2701", exchange_id="SHFE", direction=1, offset_flag="OPEN", qty=1, limit_price=3500.0, timeout=0.05, cancel_timeout=0.05
        )
        self.assertEqual(len(api_unconf.cancel_reqs), 1)
        self.assertEqual(api_unconf.cancel_reqs[0].OrderRef, "501")
        self.assertEqual(api_unconf.cancel_reqs[0].ActionFlag, "0")
        self.assertEqual(res_unconf.state, "CANCEL_UNCONFIRMED")

        api_cok = _FakeExecApi(mode="timeout_cancel_ok")
        adp_cok = CtpExecutionAdapter(cfg, allow_live_order=True, tdapi_mod=fake_tdapi, api_factory=lambda _f: api_cok)
        self.assertTrue(adp_cok.connect(timeout=2.0))
        res_cok = adp_cok.submit_order_and_wait(
            cl_ord_id="C_TO_2", instrument_id="c2701", exchange_id="DCE", direction=1, offset_flag="OPEN", qty=1, limit_price=2100.0, timeout=0.05, cancel_timeout=0.5
        )
        self.assertEqual(len(api_cok.cancel_reqs), 1)
        # 逐字保留右对齐前导空格发送 ReqOrderAction，结果中返回规范化去空格值用于显示/匹配
        self.assertEqual(api_cok.cancel_reqs[0].OrderSysID, "      311953")
        self.assertEqual(api_cok.cancel_reqs[0].ActionFlag, "0")
        self.assertEqual(res_cok.state, "CANCELED")
        self.assertEqual(res_cok.order_sys_id, "311953")

        # 2) 验证 CLI 可加载真实快照 + 带仓目标 JSON 做只读计划，以及 simnow-trial 前置门禁零连接拒绝
        if not REAL_SAMPLE_0926.is_file():
            self.skipTest("Requires private broker snapshot fixture")
        self.assertTrue(REAL_SAMPLE_0926.exists())
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            t_path = td_path / "targets.json"
            out_path = td_path / "cli_plan.json"
            t_path.write_text(
                json.dumps(
                    {
                        "authorized_symbols": ["RB"],
                        "signal_valid": True,
                        "targets": {"RB": {"instrument_id": "rb2701", "exchange_id": "SHFE", "signed_lots": 0, "est_price": 3500.0}},
                    }
                ),
                encoding="utf-8",
            )
            rc = run_exec_cli(
                [
                    "--snapshot",
                    str(REAL_SAMPLE_0926),
                    "--targets-json",
                    str(t_path),
                    "--db",
                    str(td_path / "cli.db"),
                    "--legacy-executor-stopped",
                    "--out",
                    str(out_path),
                ]
            )
            self.assertEqual(rc, 0)
            plan_out = json.loads(out_path.read_text(encoding="utf-8"))
            self.assertEqual(plan_out["status"], "READONLY_PLAN_OK")
            self.assertEqual(plan_out["submitted_orders"], 0)
            self.assertGreater(len(plan_out["close_legs"]), 0)
            self.assertTrue(plan_out["cli_context"]["legacy_executor_stopped"])

            # simnow-trial 缺少 --legacy-executor-stopped / --lock-dir 或存在未核销保护锁 → 零连接拒绝
            connect_spy = 0

            def _spy_factory(_cfg, _insts):
                nonlocal connect_spy
                connect_spy += 1
                raise AssertionError("SHOULD_NOT_CONNECT")

            locked_db = td_path / "locked_trial.db"
            ExecutionStateStore(locked_db).set_lock("OLD_PENDING_LOCK", [{"cl_ord_id": "OLD-1"}])
            trial_out = td_path / "trial_blocked.json"
            rc_trial = run_exec_cli(
                [
                    "--mode",
                    "simnow-trial",
                    "--db",
                    str(locked_db),
                    "--out",
                    str(trial_out),
                ],
                adapter_factory=_spy_factory,
            )
            self.assertEqual(rc_trial, 2)
            self.assertEqual(connect_spy, 0)
            trial_res = json.loads(trial_out.read_text(encoding="utf-8"))
            self.assertEqual(trial_res["status"], "REJECTED_BEFORE_CONNECT")
            self.assertIn("LEGACY_EXECUTOR_NOT_CONFIRMED_STOPPED", trial_res["errors"])
            self.assertIn("SHARED_LOCK_DIR_REQUIRED", trial_res["errors"])
            self.assertIn("TRIAL_BLOCKED_UNRESOLVED_LOCK_OR_INTENTS", trial_res["errors"])

    def test_single_writer_lock_and_valid_empty_vs_invalid_signal_and_stale_data(self):
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            # 1) 同账户唯一写入者互斥锁拒绝并发双进程
            lk1 = AccountSingleWriterLock(td_path, "simnow_live", "***22#60d3e2")
            self.assertTrue(lk1.acquire())
            try:
                adapter = _TrajectoryAAdapter()
                runner = NexusExecutionRunner(
                    adapter=adapter,
                    state_store=ExecutionStateStore(td_path / "exec_c.db"),
                    lock_dir=td_path,
                    env_name="simnow_live",
                    account="***22#60d3e2",
                    trading_day="20261123",
                    authorized_symbols={"RB"},
                )
                res_busy = runner.run_batch(batch_id="BUSY", mode="live", targets={}, signal_valid=True)
                self.assertEqual(res_busy["reason"], "ACCOUNT_WRITER_LOCK_BUSY")
                self.assertEqual(len(adapter.submitted), 0)
            finally:
                lk1.release()

            # 2) 默认只读模式：无效信号零委托 vs 有效空目标生成平仓腿但不发单
            adapter2 = _TrajectoryAAdapter()
            runner2 = NexusExecutionRunner(
                adapter=adapter2,
                state_store=ExecutionStateStore(td_path / "exec_d.db"),
                lock_dir=td_path,
                env_name="simnow_live",
                account="***22#60d3e2",
                trading_day="20261123",
                authorized_symbols={"RB", "AU"},
            )
            res_inv = runner2.run_batch(batch_id="INV", mode="readonly", targets={"RB": TargetSpec("rb2701", "SHFE", 0, 3500.0)}, signal_valid=False)
            self.assertEqual(res_inv["close_legs"], [])
            res_empty = runner2.run_batch(batch_id="EMP", mode="readonly", targets={"RB": TargetSpec("rb2701", "SHFE", 0, 3500.0)}, signal_valid=True)
            self.assertEqual(len(res_empty["close_legs"]), 2)  # 昨 3 + 今 1
            self.assertEqual(len(adapter2.submitted), 0)

            # 3) 数据闸门不通过时禁止新开仓（允许平仓但 Phase 3 拦截开仓）
            stale_rep = DataFreshnessReport(False, False, "2026-11-20", "2026-11-17", ["AU"], [], ["BASIS_STALE"])
            res_stale = runner2.run_batch(
                batch_id="STALE",
                mode="live",
                targets={"RB": TargetSpec("rb2701", "SHFE", 0, 3500.0), "AU": TargetSpec("au2706", "SHFE", 1, 600.0)},
                signal_valid=True,
                data_report=stale_rep,
            )
            self.assertEqual(res_stale["status"], "COMPLETED_NO_NEW_RISK")
            self.assertEqual(res_stale["reason"], "DATA_FRESHNESS_BLOCKED")
            self.assertTrue(all(o["offset_flag"] != "OPEN" for o in adapter2.submitted))

    @unittest.skipUnless(REAL_SAMPLE_0926.is_file(), "Requires private broker snapshot fixture")
    def test_single_close_only_guard_and_quote_archive(self):
        # 11:15 执行前唯一必核项：用 09:26 真实原件 + 全量多腿目标，验证单笔减仓硬门禁强制只留指定合约/方向 1 笔 1 手、零开仓、留存旧合约盘口报价
        self.assertTrue(REAL_SAMPLE_0926.exists())
        targets_file = Path(__file__).resolve().parent / "fixtures" / "takeover_targets_20261123.json"
        self.assertTrue(targets_file.exists())

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            quote_path = td_path / "quote_eb2612.json"
            out_path = td_path / "single_close_plan.json"
            quote_path.write_text(
                json.dumps(
                    {
                        "instrument_id": "eb2612",
                        "bid1": 8395.0,
                        "ask1": 8398.0,
                        "last_price": 8396.0,
                        "quoted_at": "2026-11-23T09:01:02+08:00",
                    },
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )
            # 传入全量 37 品种目标（原含 10 笔平仓、34 个开仓目标），门禁指定仅平旧合约 eb2612 卖平 1 手、使用旧合约 bid1=8395.0
            rc = run_exec_cli(
                [
                    "--mode",
                    "readonly",
                    "--snapshot",
                    str(REAL_SAMPLE_0926),
                    "--targets-json",
                    str(targets_file),
                    "--only-close-instrument",
                    "eb2612",
                    "--only-close-direction",
                    "-1",
                    "--max-close-lots",
                    "1",
                    "--close-limit-price",
                    "8395.0",
                    "--quote-json",
                    str(quote_path),
                    "--db",
                    str(td_path / "single_close.db"),
                    "--lock-dir",
                    str(td_path),
                    "--legacy-executor-stopped",
                    "--out",
                    str(out_path),
                ]
            )
            self.assertEqual(rc, 0)
            out = json.loads(out_path.read_text(encoding="utf-8"))
            self.assertEqual(out["status"], "READONLY_PLAN_OK")
            self.assertEqual(out["submitted_orders"], 0)
            self.assertEqual(out["open_specs"], [])
            self.assertEqual(len(out["close_legs"]), 1)
            leg = out["close_legs"][0]
            self.assertEqual(leg["instrument_id"], "eb2612")
            self.assertEqual(leg["direction"], -1)
            self.assertEqual(leg["qty"], 1)
            self.assertAlmostEqual(leg["est_price"], 8395.0, places=2)
            self.assertEqual(leg["quote_snapshot"]["bid1"], 8395.0)
            self.assertEqual(leg["quote_snapshot"]["quoted_at"], "2026-11-23T09:01:02+08:00")


if __name__ == "__main__":
    unittest.main(verbosity=2)
