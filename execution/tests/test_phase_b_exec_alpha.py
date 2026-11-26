"""
Module: test_phase_b_exec_alpha.py
Business Role: Phase B-1 & Phase B-2 验收测试（会话缓存与跨期持仓覆盖、换月旧合约 L1 定价、分层/点差感知穿价、qty==1 Maker-then-Taker）
Input Dependencies: probe_ctp_readonly.py, run_nexus_exec_next.py, util_l1_and_plan.py, margin_gate.py
Core Outputs: unittest 离线验证结果
"""

from __future__ import annotations

from dataclasses import dataclass
import contextlib
import io
import json
from pathlib import Path
import tempfile
import threading
import types
import unittest

from data_freshness_and_scheduler import DataFreshnessReport
from margin_gate import MarginGate
from probe_ctp_readonly import CtpReadOnlyProbe, ProbeConfig
from run_nexus_exec_next import (
    ExecutionStateStore,
    NexusExecutionRunner,
    OrderSubmitResult,
    TargetSpec,
    _build_close_and_open_legs,
    run_exec_cli,
)
from util_l1_and_plan import resolve_cross_ticks


@dataclass
class _Obj:
    def __init__(self, **kwargs):
        for k, v in kwargs.items():
            setattr(self, k, v)


def _make_fake_tdapi():
    mod = types.SimpleNamespace()
    mod.THOST_TERT_QUICK = 1
    mod.THOST_FTDC_HF_Speculation = "1"
    mod.THOST_FTDC_PC_Futures = "1"
    for cls_name in (
        "CThostFtdcReqAuthenticateField",
        "CThostFtdcReqUserLoginField",
        "CThostFtdcQryTradingAccountField",
        "CThostFtdcQryInvestorPositionField",
        "CThostFtdcQryOrderField",
        "CThostFtdcQryTradeField",
        "CThostFtdcQryInstrumentMarginRateField",
        "CThostFtdcQryInstrumentField",
    ):
        setattr(mod, cls_name, lambda _n=cls_name: _Obj())
    return mod


class _CountingFakeTraderApi:
    """带查询计数器的离线 CTP API，用于验证会话缓存与跨期持仓自动补齐。"""

    def __init__(self):
        self.spi = None
        self.qry_instrument_calls = 0
        self.qry_margin_calls = 0
        self.qry_account_calls = 0

    def RegisterSpi(self, spi):
        self.spi = spi

    def SubscribePrivateTopic(self, _):
        pass

    def SubscribePublicTopic(self, _):
        pass

    def RegisterFront(self, _):
        pass

    def Init(self):
        threading.Thread(target=lambda: self.spi.OnFrontConnected(), daemon=True).start()

    def Release(self):
        pass

    def ReqAuthenticate(self, _req, req_id):
        self.spi.OnRspAuthenticate(_Obj(), _Obj(ErrorID=0, ErrorMsg=""), req_id, True)
        return 0

    def ReqUserLogin(self, _req, req_id):
        self.spi.OnRspUserLogin(
            _Obj(FrontID=11, SessionID=223344, TradingDay="20261125"),
            _Obj(ErrorID=0, ErrorMsg=""),
            req_id,
            True,
        )
        return 0

    def _async(self, fn):
        threading.Thread(target=fn, daemon=True).start()
        return 0

    def ReqQryTradingAccount(self, _req, req_id):
        self.qry_account_calls += 1

        def _cb():
            acct = _Obj(
                BrokerID="9999",
                InvestorID="123456",
                TradingDay="20261125",
                Balance=1_000_000.0,
                Available=976_000.0,
                CurrMargin=24_000.0,
                CloseProfit=0.0,
                PositionProfit=0.0,
                Commission=0.0,
                FrozenMargin=0.0,
                FrozenCash=0.0,
                FrozenCommission=0.0,
            )
            self.spi.OnRspQryTradingAccount(acct, _Obj(ErrorID=0, ErrorMsg=""), req_id, True)

        return self._async(_cb)

    def ReqQryInvestorPosition(self, _req, req_id):
        def _cb():
            pos = _Obj(
                BrokerID="9999",
                InvestorID="123456",
                TradingDay="20261125",
                ExchangeID="SHFE",
                InstrumentID="rb2701",
                PosiDirection="2",
                HedgeFlag="1",
                Position=4,
                YdPosition=4,
                TodayPosition=0,
                LongFrozen=0,
                ShortFrozen=0,
                UseMargin=24_000.0,
            )
            self.spi.OnRspQryInvestorPosition(pos, _Obj(ErrorID=0, ErrorMsg=""), req_id, True)

        return self._async(_cb)

    def ReqQryOrder(self, _req, req_id):
        return self._async(lambda: self.spi.OnRspQryOrder(None, _Obj(ErrorID=0, ErrorMsg=""), req_id, True))

    def ReqQryTrade(self, _req, req_id):
        return self._async(lambda: self.spi.OnRspQryTrade(None, _Obj(ErrorID=0, ErrorMsg=""), req_id, True))

    def ReqQryInstrument(self, req, req_id):
        self.qry_instrument_calls += 1
        inst = str(getattr(req, "InstrumentID", "rb2701"))
        mult = 1000 if inst.lower().startswith("au") else 10

        def _cb():
            row = _Obj(
                InstrumentID=inst,
                ExchangeID="SHFE",
                VolumeMultiple=mult,
                ProductClass="1",
            )
            self.spi.OnRspQryInstrument(row, _Obj(ErrorID=0, ErrorMsg=""), req_id, True)

        return self._async(_cb)

    def ReqQryInstrumentMarginRate(self, req, req_id):
        self.qry_margin_calls += 1
        inst = str(getattr(req, "InstrumentID", "rb2701"))

        def _cb():
            row = _Obj(
                BrokerID="9999",
                InvestorID="123456",
                ExchangeID="SHFE",
                InstrumentID=inst,
                HedgeFlag="1",
                IsRelative=0,
                LongMarginRatioByMoney=0.14,
                LongMarginRatioByVolume=0.0,
                ShortMarginRatioByMoney=0.14,
                ShortMarginRatioByVolume=0.0,
            )
            self.spi.OnRspQryInstrumentMarginRate(row, _Obj(ErrorID=0, ErrorMsg=""), req_id, True)

        return self._async(_cb)


def _build_roll_snapshot(captured_at: str, positions: list[dict], balance: float = 1_000_000.0, curr_margin: float = 0.0) -> dict:
    acct = "***22#60d3e2"
    day = "20261125"
    rates = []
    for inst, mult in (("rb2610", 10), ("rb2701", 10), ("au2706", 1000)):
        rates.append(
            {
                "envelope": {"ok": True, "expected_account": acct, "trading_day": day},
                "instrument_metadata": {"envelope": {"ok": True, "expected_account": acct, "trading_day": day}},
                "payload": [
                    {
                        "exchange_id": "SHFE",
                        "instrument_id": inst,
                        "hedge_flag": "1",
                        "is_relative": 0,
                        "verified_exchange_id": "SHFE",
                        "volume_multiple": mult,
                        "long_margin_ratio_by_money": 0.14,
                        "long_margin_ratio_by_volume": 0.0,
                        "short_margin_ratio_by_money": 0.14,
                        "short_margin_ratio_by_volume": 0.0,
                    }
                ],
            }
        )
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
                    "available": balance - curr_margin,
                    "curr_margin": curr_margin,
                    "frozen_margin": 0.0,
                    "frozen_cash": 0.0,
                    "frozen_commission": 0.0,
                    "trading_day": day,
                },
            },
            "positions": {"envelope": {"ok": True, "expected_account": acct, "trading_day": day}, "payload": positions},
            "orders_before": {"envelope": {"ok": True, "expected_account": acct, "trading_day": day}, "payload": []},
            "orders_after": {"envelope": {"ok": True, "expected_account": acct, "trading_day": day}, "payload": []},
            "trades": {"envelope": {"ok": True, "expected_account": acct, "trading_day": day}, "payload": []},
            "margin_rates": rates,
        },
    }


class TestPhaseBExecAlpha(unittest.TestCase):
    def test_session_cache_skips_redundant_margin_queries_and_covers_unlisted_holdings(self):
        with tempfile.TemporaryDirectory() as td:
            api = _CountingFakeTraderApi()
            cfg = ProbeConfig(
                env_name="simnow_live",
                broker_id="9999",
                user_id="123456",
                password="secret",
                app_id="app",
                auth_code="auth",
                trade_front="tcp://127.0.0.1:1",
                flow_dir=Path(td) / "flow",
                query_interval_sec=0.0,
            )
            probe = CtpReadOnlyProbe(cfg, tdapi_mod=_make_fake_tdapi(), api_factory=lambda _f: api)
            self.assertTrue(probe.connect(timeout=2.0))
            try:
                # rb2701 在持仓中但未列入 instruments，应自动补查并缓存
                snap1 = probe.collect_snapshot(["SHFE:au2706"], verify_margin=True)
                self.assertTrue(snap1["meta"]["complete"])
                self.assertTrue(snap1["margin_reconciliation"]["match"])
                self.assertEqual(api.qry_instrument_calls, 2)
                self.assertEqual(api.qry_margin_calls, 2)
                self.assertEqual(api.qry_account_calls, 1)

                # PHASE2_REQUERY 第二次调用：应命中缓存，0 次新增合约/保证金查询
                snap2 = probe.collect_snapshot(["SHFE:au2706"], verify_margin=True)
                self.assertTrue(snap2["meta"]["complete"])
                self.assertTrue(snap2["margin_reconciliation"]["match"])
                self.assertEqual(api.qry_instrument_calls, 2)
                self.assertEqual(api.qry_margin_calls, 2)
                self.assertEqual(api.qry_account_calls, 2)

                gate = MarginGate(
                    snap2,
                    session_env="simnow_live",
                    session_account=cfg.expected_account,
                    session_trading_day="20261125",
                )
                self.assertEqual(gate.snapshot_errors, [])
            finally:
                probe.release()

    def test_roll_close_uses_old_contract_live_l1_not_new_contract_est_price(self):
        positions = [
            {
                "exchange_id": "SHFE",
                "instrument_id": "rb2610",
                "posi_direction": "2",
                "hedge_flag": "1",
                "position": 2,
                "yd_position": 1,
                "today_position": 1,
                "use_margin": 9520.0,
                "trading_day": "20261125",
            }
        ]
        targets = {"RB": TargetSpec("rb2701", "SHFE", 2, 3600.0)}

        # 1) _build_close_and_open_legs 绝不能把新合约价 3600.0 赋给旧合约 rb2610
        close_legs, open_specs, _ = _build_close_and_open_legs(
            positions, targets, signal_valid=True, authorized_symbols={"RB"}
        )
        self.assertEqual(len(close_legs), 2)
        self.assertTrue(all(leg["is_roll"] for leg in close_legs))
        self.assertTrue(all(leg["est_price"] == 0.0 for leg in close_legs))
        self.assertEqual([leg["offset_flag"] for leg in close_legs], ["CLOSE_YD", "CLOSE_TODAY"])
        self.assertEqual(len(open_specs), 1)

        # 2) live 模式下 quote_provider 在 PHASE1_CLOSE 与 PHASE3_OPEN 前实时刷新 L1
        class _RollAdapter:
            def __init__(self):
                self.closed = 0
                self.submitted = []

            def fetch_snapshot(self):
                if self.closed < 2:
                    return _build_roll_snapshot("2026-11-25T21:05:01+08:00", positions, curr_margin=9520.0)
                return _build_roll_snapshot("2026-11-25T21:05:05+08:00", [], curr_margin=0.0)

            def submit_order_and_wait(self, **kwargs):
                self.submitted.append(dict(kwargs))
                if kwargs["offset_flag"] in ("CLOSE_YD", "CLOSE_TODAY", "CLOSE"):
                    self.closed += int(kwargs["qty"])
                return OrderSubmitResult(
                    cl_ord_id=kwargs["cl_ord_id"],
                    state="ALL_TRADED",
                    front_id=1,
                    session_id=1,
                    order_ref=str(len(self.submitted)),
                    order_sys_id=f"S{len(self.submitted)}",
                    filled_qty=int(kwargs["qty"]),
                )

        quote_calls: list[list[str]] = []

        def _quote_provider(insts: list[str]) -> dict[str, dict[str, float]]:
            quote_calls.append(list(insts))
            return {
                "rb2610": {"bid1": 3400.0, "ask1": 3401.0, "last": 3400.0, "upper_limit": 3700.0, "lower_limit": 3100.0},
                "rb2701": {"bid1": 3600.0, "ask1": 3601.0, "last": 3600.0, "upper_limit": 3900.0, "lower_limit": 3300.0},
            }

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            adapter = _RollAdapter()
            runner = NexusExecutionRunner(
                adapter=adapter,
                state_store=ExecutionStateStore(td_path / "exec.db"),
                lock_dir=td_path,
                env_name="simnow_live",
                account="***22#60d3e2",
                trading_day="20261125",
                authorized_symbols={"RB"},
                quote_provider=_quote_provider,
            )
            rep = DataFreshnessReport(True, True, "2026-11-25", "2026-11-25", [], [], [])
            res = runner.run_batch(batch_id="ROLL1", mode="live", targets=targets, signal_valid=True, data_report=rep)
            self.assertEqual(res["status"], "COMPLETED")
            self.assertEqual(len(adapter.submitted), 3)
            # 两笔旧合约平仓应使用 rb2610 的 bid1 - 1*tick = 3399.0（绝非 3600.0）
            self.assertEqual(adapter.submitted[0]["instrument_id"], "rb2610")
            self.assertEqual(adapter.submitted[0]["offset_flag"], "CLOSE_YD")
            self.assertAlmostEqual(adapter.submitted[0]["limit_price"], 3399.0)
            self.assertEqual(adapter.submitted[1]["instrument_id"], "rb2610")
            self.assertEqual(adapter.submitted[1]["offset_flag"], "CLOSE_TODAY")
            self.assertAlmostEqual(adapter.submitted[1]["limit_price"], 3399.0)
            # 新合约开仓使用 rb2701 的 ask1 + 1*tick = 3602.0
            self.assertEqual(adapter.submitted[2]["instrument_id"], "rb2701")
            self.assertEqual(adapter.submitted[2]["offset_flag"], "OPEN")
            self.assertAlmostEqual(adapter.submitted[2]["limit_price"], 3602.0)
            self.assertEqual(quote_calls, [["rb2610"], ["rb2610"], ["rb2701"]])

    def test_phase_b2_tiered_and_spread_aware_cross_ticks(self):
        # Tier-1 窄点差换月 -> 1t；非换月紧急平仓 -> 2t
        self.assertEqual(resolve_cross_ticks("RB", 2, 0, bid1=3500.0, ask1=3501.0, tick=1.0, is_roll=True), 1)
        self.assertEqual(resolve_cross_ticks("RB", 2, 0, bid1=3500.0, ask1=3501.0, tick=1.0, is_roll=False), 2)
        # Tier-1 宽点差(>1.5*tick) 即使换月也回退 2t
        self.assertEqual(resolve_cross_ticks("RB", 2, 0, bid1=3500.0, ask1=3503.0, tick=1.0, is_roll=True), 2)
        # Tier-2 品种即使窄点差也保留 2t
        self.assertEqual(resolve_cross_ticks("LH", 2, 0, bid1=9470.0, ask1=9475.0, tick=5.0, is_roll=True), 2)

    def test_maker_then_taker_qty1_only_with_distinct_cl_ord_ids_and_no_lock(self):
        class _MtAdapter:
            def __init__(self):
                self.submitted = []

            def fetch_snapshot(self):
                return _build_roll_snapshot("2026-11-25T21:05:01+08:00", [], balance=2_000_000.0, curr_margin=0.0)

            def submit_order_and_wait(self, **kwargs):
                self.submitted.append(dict(kwargs))
                if kwargs["cl_ord_id"].endswith("-O2M-rb2701"):
                    return OrderSubmitResult(
                        cl_ord_id=kwargs["cl_ord_id"],
                        state="CANCELED",
                        front_id=1,
                        session_id=1,
                        order_ref="1",
                        order_sys_id="M1",
                        filled_qty=0,
                        detail="MAKER_TIMEOUT",
                    )
                return OrderSubmitResult(
                    cl_ord_id=kwargs["cl_ord_id"],
                    state="ALL_TRADED",
                    front_id=1,
                    session_id=1,
                    order_ref=str(len(self.submitted)),
                    order_sys_id=f"T{len(self.submitted)}",
                    filled_qty=int(kwargs["qty"]),
                )

        adapter = _MtAdapter()

        def _mt_quotes(_insts):
            if any(s["cl_ord_id"].endswith("-O2M-rb2701") for s in adapter.submitted):
                return {
                    "rb2701": {"bid1": 3501.0, "ask1": 3502.0, "last": 3501.0, "upper_limit": 3800.0, "lower_limit": 3200.0},
                    "au2706": {"bid1": 600.0, "ask1": 600.02, "last": 600.0, "upper_limit": 650.0, "lower_limit": 550.0},
                }
            return {
                "rb2701": {"bid1": 3500.0, "ask1": 3501.0, "last": 3500.0, "upper_limit": 3800.0, "lower_limit": 3200.0},
                "au2706": {"bid1": 600.0, "ask1": 600.02, "last": 600.0, "upper_limit": 650.0, "lower_limit": 550.0},
            }

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            store = ExecutionStateStore(td_path / "exec_mt.db")
            runner = NexusExecutionRunner(
                adapter=adapter,
                state_store=store,
                lock_dir=td_path,
                env_name="simnow_live",
                account="***22#60d3e2",
                trading_day="20261125",
                authorized_symbols={"RB", "AU"},
                quote_provider=_mt_quotes,
                maker_taker_qty1=True,
                maker_timeout_sec=0.1,
            )
            rep = DataFreshnessReport(True, True, "2026-11-25", "2026-11-25", [], [], [])
            res = runner.run_batch(
                batch_id="MT1",
                mode="live",
                targets={
                    "RB": TargetSpec("rb2701", "SHFE", 1, 3500.0),   # qty == 1 -> Maker-then-Taker
                    "AU": TargetSpec("au2706", "SHFE", 2, 600.0),    # qty == 2 -> 直接 Taker
                },
                signal_valid=True,
                data_report=rep,
            )
            self.assertEqual(res["status"], "COMPLETED")
            self.assertFalse(store.get_lock()["locked"])
            self.assertEqual(len(adapter.submitted), 3)
            # AU (sorted first) qty=2 -> 直接 Taker -O1-au2706
            self.assertIn("-O1-au2706", adapter.submitted[0]["cl_ord_id"])
            # RB qty=1 -> Maker -O2M-rb2701 (3500.0) 然后 Taker -O2T-rb2701 (3502.0 + 1 = 3503.0)
            self.assertIn("-O2M-rb2701", adapter.submitted[1]["cl_ord_id"])
            self.assertAlmostEqual(adapter.submitted[1]["limit_price"], 3500.0)
            self.assertIn("-O2T-rb2701", adapter.submitted[2]["cl_ord_id"])
            self.assertAlmostEqual(adapter.submitted[2]["limit_price"], 3503.0)

    def test_collect_snapshot_retries_transient_margin_rate_drop_once(self):
        class _TransientDropApi(_CountingFakeTraderApi):
            def __init__(self):
                super().__init__()
                self._dropped_once = False

            def ReqQryInstrumentMarginRate(self, req, req_id):
                inst = str(getattr(req, "InstrumentID", ""))
                if inst == "au2706" and not self._dropped_once:
                    self._dropped_once = True
                    self.qry_margin_calls += 1
                    return self._async(lambda: self.spi.OnRspQryInstrumentMarginRate(None, _Obj(ErrorID=0, ErrorMsg=""), req_id, True))
                return super().ReqQryInstrumentMarginRate(req, req_id)

        with tempfile.TemporaryDirectory() as td:
            api = _TransientDropApi()
            cfg = ProbeConfig(
                env_name="simnow_live",
                broker_id="9999",
                user_id="123456",
                password="secret",
                app_id="app",
                auth_code="auth",
                trade_front="tcp://127.0.0.1:1",
                flow_dir=Path(td) / "flow",
                query_interval_sec=0.0,
            )
            probe = CtpReadOnlyProbe(cfg, tdapi_mod=_make_fake_tdapi(), api_factory=lambda _f: api)
            self.assertTrue(probe.connect(timeout=2.0))
            try:
                snap = probe.collect_snapshot(["SHFE:au2706"], verify_margin=True)
                self.assertTrue(snap["meta"]["complete"])
                self.assertTrue(snap["margin_reconciliation"]["match"])
                self.assertEqual(api.qry_margin_calls, 3)  # au2706 重试 1 次成功 + rb2701 1 次
            finally:
                probe.release()

    def test_run_exec_cli_prints_snapshot_incomplete_summary_on_rejected_exit(self):
        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            cfg_path = td_path / "ctp_cfg.json"
            cfg_path.write_text(
                json.dumps(
                    {
                        "broker_id": "9999",
                        "user_id": "123456",
                        "password": "secret",
                        "envs": {"simnow_live": {"trade_front": "tcp://127.0.0.1:1"}},
                    }
                ),
                encoding="utf-8",
            )
            targets_path = td_path / "targets.json"
            targets_path.write_text(
                json.dumps(
                    {
                        "authorized_symbols": ["MA"],
                        "signal_valid": True,
                        "targets": {"MA": {"instrument_id": "MA701", "exchange_id": "CZCE", "signed_lots": 1, "est_price": 2500.0}},
                    }
                ),
                encoding="utf-8",
            )
            basis_path = td_path / "basis.csv"
            basis_path.write_text("date,symbol,spot,futures,basis\n2026-11-25,MA,2500,2500,0\n", encoding="utf-8")
            contracts_dir = td_path / "contracts"
            contracts_dir.mkdir()
            (contracts_dir / "MA701.csv").write_text("date,open,high,low,close,volume\n2026-11-25,2500,2510,2490,2500,100\n", encoding="utf-8")
            out_path = td_path / "out.json"

            class _BadSnapAdapter:
                trading_day = "20261125"

                def connect(self, timeout=15.0):
                    return True

                def fetch_snapshot(self):
                    return {
                        "meta": {
                            "env_name": "simnow_live",
                            "expected_account": "***56#x",
                            "trading_day": "20261125",
                            "snapshot_dirty": False,
                            "complete": False,
                            "snapshot_status": "INCOMPLETE",
                            "incomplete_reasons": ["MARGIN_RATE_MISSING:CZCE:MA701", "HOLDING_RATE_COVERAGE_MISSING"],
                        },
                        "queries": {},
                    }

                def release(self):
                    pass

            buf = io.StringIO()
            with contextlib.redirect_stdout(buf):
                rc = run_exec_cli(
                    [
                        "--mode",
                        "simnow-trial",
                        "--config",
                        str(cfg_path),
                        "--env",
                        "simnow_live",
                        "--targets-json",
                        str(targets_path),
                        "--basis-path",
                        str(basis_path),
                        "--contracts-dir",
                        str(contracts_dir),
                        "--expected-signal-date",
                        "2026-11-25",
                        "--db",
                        str(td_path / "exec.db"),
                        "--lock-dir",
                        str(td_path),
                        "--legacy-executor-stopped",
                        "--out",
                        str(out_path),
                    ],
                    adapter_factory=lambda _cfg, _insts: _BadSnapAdapter(),
                )
            stdout_txt = buf.getvalue()
            self.assertEqual(rc, 2)
            self.assertIn("SNAPSHOT_INVALID", stdout_txt)
            self.assertIn("SNAPSHOT_INCOMPLETE", stdout_txt)

    def test_gap_guard_zone1_zone2_zone3_and_tick_rounding(self):
        # 构造包含 lh2703 (DCE) 与 rb2701 (SHFE) 的快照
        def _snap_for_gap(positions: list[dict] | None = None):
            snap = _build_roll_snapshot("2026-11-25T09:05:01+08:00", positions or [], balance=2_000_000.0, curr_margin=0.0)
            snap["queries"]["margin_rates"].append(
                {
                    "envelope": {"ok": True, "expected_account": "***22#60d3e2", "trading_day": "20261125"},
                    "instrument_metadata": {"envelope": {"ok": True, "expected_account": "***22#60d3e2", "trading_day": "20261125"}},
                    "payload": [
                        {
                            "exchange_id": "DCE",
                            "instrument_id": "lh2703",
                            "hedge_flag": "1",
                            "is_relative": 0,
                            "verified_exchange_id": "DCE",
                            "volume_multiple": 16,
                            "long_margin_ratio_by_money": 0.14,
                            "long_margin_ratio_by_volume": 0.0,
                            "short_margin_ratio_by_money": 0.14,
                            "short_margin_ratio_by_volume": 0.0,
                        }
                    ],
                }
            )
            return snap

        class _GapAdapter:
            def __init__(self, cancel_all: bool = False):
                self.submitted = []
                self.cancel_all = cancel_all

            def fetch_snapshot(self):
                return _snap_for_gap()

            def submit_order_and_wait(self, **kwargs):
                self.submitted.append(dict(kwargs))
                if self.cancel_all:
                    return OrderSubmitResult(
                        cl_ord_id=kwargs["cl_ord_id"],
                        state="CANCELED",
                        front_id=1,
                        session_id=1,
                        order_ref=str(len(self.submitted)),
                        order_sys_id=f"C{len(self.submitted)}",
                        filled_qty=0,
                    )
                return OrderSubmitResult(
                    cl_ord_id=kwargs["cl_ord_id"],
                    state="ALL_TRADED",
                    front_id=1,
                    session_id=1,
                    order_ref=str(len(self.submitted)),
                    order_sys_id=f"F{len(self.submitted)}",
                    filled_qty=int(kwargs["qty"]),
                )

        rep = DataFreshnessReport(True, True, "2026-11-25", "2026-11-25", [], [], [])

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            # 1) Zone 1 (<=1.5%): 正常执行
            ad1 = _GapAdapter()
            r1 = NexusExecutionRunner(
                adapter=ad1,
                state_store=ExecutionStateStore(td_path / "z1.db"),
                lock_dir=td_path,
                env_name="simnow_live",
                account="***22#60d3e2",
                trading_day="20261125",
                authorized_symbols={"LH"},
                quote_provider=lambda _i: {"lh2703": {"bid1": 9500.0, "ask1": 9505.0, "last": 9500.0, "upper_limit": 10500.0, "lower_limit": 8500.0}},
            )
            res1 = r1.run_batch(batch_id="Z1", mode="live", targets={"LH": TargetSpec("lh2703", "DCE", -1, 9500.0, ref_price=9620.0)}, signal_valid=True, data_report=rep)
            self.assertEqual(res1["status"], "COMPLETED")
            self.assertEqual(len(ad1.submitted), 1)
            self.assertAlmostEqual(ad1.submitted[0]["limit_price"], 9490.0)  # 9500 - 2*5

            # 2) Zone 2 (1.5% < gap <= 3.0%, need_open == 1): 空头 ceil(9620*0.985/5)*5 = 9480.0；未成交释锁并记 ADVERSE_GAP_CAPPED_UNFILLED
            ad2 = _GapAdapter(cancel_all=True)
            st2 = ExecutionStateStore(td_path / "z2.db")
            r2 = NexusExecutionRunner(
                adapter=ad2,
                state_store=st2,
                lock_dir=td_path,
                env_name="simnow_live",
                account="***22#60d3e2",
                trading_day="20261125",
                authorized_symbols={"LH"},
                quote_provider=lambda _i: {"lh2703": {"bid1": 9420.0, "ask1": 9425.0, "last": 9420.0, "upper_limit": 10500.0, "lower_limit": 8500.0}},
            )
            res2 = r2.run_batch(batch_id="Z2S", mode="live", targets={"LH": TargetSpec("lh2703", "DCE", -1, 9420.0, ref_price=9620.0)}, signal_valid=True, data_report=rep)
            self.assertEqual(res2["status"], "COMPLETED")
            self.assertFalse(st2.get_lock()["locked"])
            self.assertEqual(len(ad2.submitted), 1)  # 无 Taker fallback
            self.assertAlmostEqual(ad2.submitted[0]["limit_price"], 9480.0)
            self.assertTrue(any(e.get("action") == "ADVERSE_GAP_CAPPED_UNFILLED" and e["detail"]["sym"] == "LH" for e in res2["events"]))

            # 2b) Zone 2 多头 tick 向下取整: floor(3500*1.015/1)*1 = 3552.0
            ad2b = _GapAdapter()
            r2b = NexusExecutionRunner(
                adapter=ad2b,
                state_store=ExecutionStateStore(td_path / "z2b.db"),
                lock_dir=td_path,
                env_name="simnow_live",
                account="***22#60d3e2",
                trading_day="20261125",
                authorized_symbols={"RB"},
                quote_provider=lambda _i: {"rb2701": {"bid1": 3569.0, "ask1": 3570.0, "last": 3570.0, "upper_limit": 3900.0, "lower_limit": 3100.0}},
            )
            res2b = r2b.run_batch(batch_id="Z2L", mode="live", targets={"RB": TargetSpec("rb2701", "SHFE", 1, 3570.0, ref_price=3500.0)}, signal_valid=True, data_report=rep)
            self.assertEqual(res2b["status"], "COMPLETED")
            self.assertEqual(len(ad2b.submitted), 1)
            self.assertAlmostEqual(ad2b.submitted[0]["limit_price"], 3552.0)

            # 2c) Zone 2 need_open > 1 -> ADVERSE_GAP_SKIP（防部分成交锁）
            ad2c = _GapAdapter()
            r2c = NexusExecutionRunner(
                adapter=ad2c,
                state_store=ExecutionStateStore(td_path / "z2c.db"),
                lock_dir=td_path,
                env_name="simnow_live",
                account="***22#60d3e2",
                trading_day="20261125",
                authorized_symbols={"LH"},
                quote_provider=lambda _i: {"lh2703": {"bid1": 9420.0, "ask1": 9425.0, "last": 9420.0, "upper_limit": 10500.0, "lower_limit": 8500.0}},
            )
            res2c = r2c.run_batch(batch_id="Z2M", mode="live", targets={"LH": TargetSpec("lh2703", "DCE", -2, 9420.0, ref_price=9620.0)}, signal_valid=True, data_report=rep)
            self.assertEqual(res2c["status"], "COMPLETED")
            self.assertEqual(len(ad2c.submitted), 0)
            self.assertTrue(any(e.get("action") == "ADVERSE_GAP_SKIP" and e["detail"]["zone"] == "ZONE_2_QTY_GT_1" for e in res2c["events"]))

            # 3) Zone 3 (>3.0% 或临近跌停): ADVERSE_GAP_SKIP，0 委托
            ad3 = _GapAdapter()
            r3 = NexusExecutionRunner(
                adapter=ad3,
                state_store=ExecutionStateStore(td_path / "z3.db"),
                lock_dir=td_path,
                env_name="simnow_live",
                account="***22#60d3e2",
                trading_day="20261125",
                authorized_symbols={"LH"},
                quote_provider=lambda _i: {"lh2703": {"bid1": 9300.0, "ask1": 9305.0, "last": 9300.0, "upper_limit": 10500.0, "lower_limit": 8500.0}},
            )
            res3 = r3.run_batch(batch_id="Z3", mode="live", targets={"LH": TargetSpec("lh2703", "DCE", -1, 9300.0, ref_price=9620.0)}, signal_valid=True, data_report=rep)
            self.assertEqual(res3["status"], "COMPLETED")
            self.assertEqual(len(ad3.submitted), 0)
            self.assertTrue(any(e.get("action") == "ADVERSE_GAP_SKIP" and e["detail"]["zone"] == "ZONE_3" for e in res3["events"]))

    def test_gap_guard_does_not_block_phase1_close(self):
        positions = [
            {
                "exchange_id": "SHFE",
                "instrument_id": "rb2701",
                "posi_direction": "2",
                "hedge_flag": "1",
                "position": 1,
                "yd_position": 1,
                "today_position": 0,
                "use_margin": 4900.0,
                "trading_day": "20261125",
            }
        ]

        class _CloseOnlyAdapter:
            def __init__(self):
                self.closed = 0
                self.submitted = []

            def fetch_snapshot(self):
                if self.closed < 1:
                    return _build_roll_snapshot("2026-11-25T09:05:01+08:00", positions, curr_margin=4900.0)
                return _build_roll_snapshot("2026-11-25T09:05:03+08:00", [], curr_margin=0.0)

            def submit_order_and_wait(self, **kwargs):
                self.submitted.append(dict(kwargs))
                if kwargs["offset_flag"] in ("CLOSE_YD", "CLOSE_TODAY", "CLOSE"):
                    self.closed += int(kwargs["qty"])
                return OrderSubmitResult(
                    cl_ord_id=kwargs["cl_ord_id"],
                    state="ALL_TRADED",
                    front_id=1,
                    session_id=1,
                    order_ref=str(len(self.submitted)),
                    order_sys_id=f"S{len(self.submitted)}",
                    filled_qty=int(kwargs["qty"]),
                )

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            ad = _CloseOnlyAdapter()
            runner = NexusExecutionRunner(
                adapter=ad,
                state_store=ExecutionStateStore(td_path / "close_uncond.db"),
                lock_dir=td_path,
                env_name="simnow_live",
                account="***22#60d3e2",
                trading_day="20261125",
                authorized_symbols={"RB", "AU"},
                quote_provider=lambda _i: {
                    "rb2701": {"bid1": 3100.0, "ask1": 3101.0, "last": 3100.0, "upper_limit": 3900.0, "lower_limit": 3000.0},
                    "au2706": {"bid1": 630.0, "ask1": 631.0, "last": 630.0, "upper_limit": 660.0, "lower_limit": 540.0},
                },
            )
            rep = DataFreshnessReport(True, True, "2026-11-25", "2026-11-25", [], [], [])
            res = runner.run_batch(
                batch_id="C_UNCOND",
                mode="live",
                targets={
                    "RB": TargetSpec("rb2701", "SHFE", 0, 3100.0, ref_price=3500.0),   # 大幅跳空平仓，必须无条件执行
                    "AU": TargetSpec("au2706", "SHFE", 1, 631.0, ref_price=600.0),    # >3% Zone 3 开仓，必须跳过
                },
                signal_valid=True,
                data_report=rep,
            )
            self.assertEqual(res["status"], "COMPLETED")
            self.assertEqual(len(ad.submitted), 1)
            self.assertEqual(ad.submitted[0]["instrument_id"], "rb2701")
            self.assertEqual(ad.submitted[0]["offset_flag"], "CLOSE_YD")
            self.assertTrue(any(e.get("action") == "ADVERSE_GAP_SKIP" and e["detail"]["sym"] == "AU" for e in res["events"]))


if __name__ == "__main__":
    unittest.main(verbosity=2)
