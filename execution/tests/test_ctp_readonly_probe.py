"""
Module: test_ctp_readonly_probe.py
Business Role: 隔离只读 CTP 探针离线最小正反例测试套件
Input Dependencies: probe_ctp_readonly.py
Core Outputs: unittest 离线验证结果 (覆盖成功、超时、空回报、错日/错户、重放/串包、哨兵费率、跨查询撕裂与只读红线)
"""

from __future__ import annotations

from dataclasses import dataclass
import json
import math
from pathlib import Path
import tempfile
import threading
import types
import unittest

from probe_ctp_readonly import CtpReadOnlyProbe, ProbeConfig, load_probe_config, run_readonly_probe_cli, sanitize_probe_report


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


class _FakeTraderApi:
    def __init__(self, scenario: str = "happy"):
        self.spi: Any = None
        self.scenario = scenario
        self._order_calls = 0

    def RegisterSpi(self, spi):
        self.spi = spi

    def SubscribePrivateTopic(self, _):
        pass

    def SubscribePublicTopic(self, _):
        pass

    def RegisterFront(self, _):
        pass

    def Init(self):
        threading.Thread(target=self._login_flow, daemon=True).start()

    def Release(self):
        pass

    def _login_flow(self):
        self.spi.OnFrontConnected()

    def ReqAuthenticate(self, _req, req_id):
        self.spi.OnRspAuthenticate(_Obj(), _Obj(ErrorID=0, ErrorMsg=""), req_id, True)
        return 0

    def ReqUserLogin(self, _req, req_id):
        self.spi.OnRspUserLogin(
            _Obj(FrontID=11, SessionID=223344, TradingDay="20261123"),
            _Obj(ErrorID=0, ErrorMsg=""),
            req_id,
            True,
        )
        return 0

    def _async(self, fn):
        threading.Thread(target=fn, daemon=True).start()
        return 0

    def ReqQryTradingAccount(self, _req, req_id):
        def _cb():
            if self.scenario == "timeout_acct":
                return
            if self.scenario == "empty_acct":
                self.spi.OnRspQryTradingAccount(None, _Obj(ErrorID=0, ErrorMsg=""), req_id, True)
                return
            if self.scenario == "wrong_day":
                self.spi.OnRspQryTradingAccount(
                    _Obj(
                        BrokerID="9999",
                        InvestorID="123456",
                        TradingDay="20261120",
                        Balance=1000000.0,
                        Available=900000.0,
                        CurrMargin=100000.0,
                        CloseProfit=0.0,
                        PositionProfit=0.0,
                        Commission=0.0,
                        FrozenMargin=0.0,
                        FrozenCash=0.0,
                        FrozenCommission=0.0,
                    ),
                    _Obj(ErrorID=0, ErrorMsg=""),
                    req_id,
                    True,
                )
                return
            if self.scenario == "wrong_account":
                self.spi.OnRspQryTradingAccount(
                    _Obj(
                        BrokerID="9999",
                        InvestorID="OTHER_USER",
                        TradingDay="20261123",
                        Balance=1000000.0,
                        Available=900000.0,
                        CurrMargin=100000.0,
                        CloseProfit=0.0,
                        PositionProfit=0.0,
                        Commission=0.0,
                        FrozenMargin=0.0,
                        FrozenCash=0.0,
                        FrozenCommission=0.0,
                    ),
                    _Obj(ErrorID=0, ErrorMsg=""),
                    req_id,
                    True,
                )
                return
            acct = _Obj(
                BrokerID="9999",
                InvestorID="123456",
                TradingDay="20261123",
                Balance=2000000.0,
                Available=1750000.0,
                CurrMargin=250000.0,
                CloseProfit=1200.0,
                PositionProfit=-500.0,
                Commission=120.0,
                FrozenMargin=0.0,
                FrozenCash=0.0,
                FrozenCommission=0.0,
            )
            self.spi.OnRspQryTradingAccount(acct, _Obj(ErrorID=0, ErrorMsg=""), req_id, True)
            if self.scenario == "dup_callback":
                # 重复回报 / 迟到串包必须被拒绝并记入 stray
                self.spi.OnRspQryTradingAccount(acct, _Obj(ErrorID=0, ErrorMsg=""), req_id, True)
                self.spi.OnRspQryTradingAccount(acct, _Obj(ErrorID=0, ErrorMsg=""), 999999, True)

        return self._async(_cb)

    def ReqQryInvestorPosition(self, _req, req_id):
        def _cb():
            pos = _Obj(
                BrokerID="9999",
                InvestorID="123456",
                TradingDay="20261123",
                ExchangeID="SHFE",
                InstrumentID="rb2701",
                PosiDirection="2",
                HedgeFlag="1",
                Position=4,
                YdPosition=3,
                TodayPosition=1,
                LongFrozen=0,
                ShortFrozen=0,
                UseMargin=24000.0,
            )
            self.spi.OnRspQryInvestorPosition(pos, _Obj(ErrorID=0, ErrorMsg=""), req_id, True)

        return self._async(_cb)

    def ReqQryOrder(self, _req, req_id):
        self._order_calls += 1

        def _cb():
            if self.scenario == "empty_orders_trades":
                self.spi.OnRspQryOrder(None, _Obj(ErrorID=0, ErrorMsg=""), req_id, True)
                return
            working = _Obj(
                BrokerID="9999",
                InvestorID="123456",
                TradingDay="20261123",
                ExchangeID="SHFE",
                InstrumentID="rb2701",
                FrontID=11,
                SessionID=223344,
                OrderRef="101",
                OrderSysID="SYS101",
                Direction="0",
                CombOffsetFlag="0",
                LimitPrice=3500.0,
                VolumeTotalOriginal=2,
                VolumeTraded=1,
                VolumeTotal=1,
                OrderStatus="1",
                OrderSubmitStatus="0",
                InsertDate="20261123",
                InsertTime="09:01:02",
                UpdateTime="09:01:05",
                CancelTime="",
                StatusMsg="部分成交还在队列中",
            )
            terminal_vol = 2 if (self.scenario == "dirty_snapshot" and self._order_calls > 1) else 1
            terminal_st = "0" if (self.scenario == "dirty_snapshot" and self._order_calls > 1) else "5"
            terminal = _Obj(
                BrokerID="9999",
                InvestorID="123456",
                TradingDay="20261123",
                ExchangeID="SHFE",
                InstrumentID="rb2701",
                FrontID=11,
                SessionID=223344,
                OrderRef="100",
                OrderSysID="SYS100",
                Direction="1",
                CombOffsetFlag="3",
                LimitPrice=3510.0,
                VolumeTotalOriginal=2,
                VolumeTraded=terminal_vol,
                VolumeTotal=0,
                OrderStatus=terminal_st,
                OrderSubmitStatus="0",
                InsertDate="20261123",
                InsertTime="09:00:05",
                UpdateTime="09:00:10",
                CancelTime="09:00:10",
                StatusMsg="已撤单",
            )
            self.spi.OnRspQryOrder(working, _Obj(ErrorID=0, ErrorMsg=""), req_id, False)
            self.spi.OnRspQryOrder(terminal, _Obj(ErrorID=0, ErrorMsg=""), req_id, True)

        return self._async(_cb)

    def ReqQryTrade(self, _req, req_id):
        def _cb():
            if self.scenario == "empty_orders_trades":
                self.spi.OnRspQryTrade(None, _Obj(ErrorID=0, ErrorMsg=""), req_id, True)
                return
            t1 = _Obj(
                BrokerID="9999",
                InvestorID="123456",
                TradingDay="20261123",
                ExchangeID="SHFE",
                InstrumentID="rb2701",
                OrderRef="101",
                OrderSysID="SYS101",
                TradeID="TRD9001",
                Direction="0",
                OffsetFlag="0",
                HedgeFlag="1",
                Price=3500.0,
                Volume=1,
                TradeDate="20261123",
                TradeTime="09:01:03",
            )
            self.spi.OnRspQryTrade(t1, _Obj(ErrorID=0, ErrorMsg=""), req_id, False)
            if self.scenario == "trade_conflict":
                t_bad = _Obj(
                    BrokerID="9999",
                    InvestorID="123456",
                    TradingDay="20261123",
                    ExchangeID="SHFE",
                    InstrumentID="rb2701",
                    OrderRef="101",
                    OrderSysID="SYS101",
                    TradeID="TRD9001",
                    Direction="0",
                    OffsetFlag="0",
                    HedgeFlag="1",
                    Price=3505.0,
                    Volume=2,
                    TradeDate="20261123",
                    TradeTime="09:01:03",
                )
                self.spi.OnRspQryTrade(t_bad, _Obj(ErrorID=0, ErrorMsg=""), req_id, True)
            else:
                # 相同成交键幂等重复包，应被去重不报错
                self.spi.OnRspQryTrade(t1, _Obj(ErrorID=0, ErrorMsg=""), req_id, True)

        return self._async(_cb)

    def ReqQryInstrument(self, req, req_id):
        future = _Obj(InstrumentID=req.InstrumentID, ExchangeID="SHFE", VolumeMultiple=10, ProductClass="1")
        option = _Obj(InstrumentID=req.InstrumentID + "C3300", ExchangeID="SHFE", VolumeMultiple=10, ProductClass="2")
        self.spi.OnRspQryInstrument(future, None, req_id, False)
        self.spi.OnRspQryInstrument(option, None, req_id, True)
        return 0

    def ReqQryInstrumentMarginRate(self, req, req_id):
        def _cb():
            if self.scenario == "bad_margin":
                mr = _Obj(
                    BrokerID="9999",
                    InvestorID="123456",
                    ExchangeID="SHFE",
                    InstrumentID=req.InstrumentID,
                    HedgeFlag="1",
                    InvestorRange="1",
                    IsRelative=0,
                    LongMarginRatioByMoney=1.7976931348623157e308,
                    LongMarginRatioByVolume=0.0,
                    ShortMarginRatioByMoney=math.nan,
                    ShortMarginRatioByVolume=0.0,
                )
                self.spi.OnRspQryInstrumentMarginRate(mr, _Obj(ErrorID=0, ErrorMsg=""), req_id, True)
                return
            if self.scenario == "wrong_margin_inst":
                mr = _Obj(
                    BrokerID="9999",
                    InvestorID="123456",
                    ExchangeID="SHFE",
                    InstrumentID="au2706",
                    HedgeFlag="1",
                    InvestorRange="1",
                    IsRelative=0,
                    LongMarginRatioByMoney=0.12,
                    LongMarginRatioByVolume=0.0,
                    ShortMarginRatioByMoney=0.13,
                    ShortMarginRatioByVolume=0.0,
                )
                self.spi.OnRspQryInstrumentMarginRate(mr, _Obj(ErrorID=0, ErrorMsg=""), req_id, True)
                return
            if self.scenario == "wrong_margin_exch":
                mr = _Obj(
                    BrokerID="9999",
                    InvestorID="123456",
                    ExchangeID="DCE",
                    InstrumentID=req.InstrumentID,
                    HedgeFlag="1",
                    InvestorRange="1",
                    IsRelative=0,
                    LongMarginRatioByMoney=0.12,
                    LongMarginRatioByVolume=0.0,
                    ShortMarginRatioByMoney=0.13,
                    ShortMarginRatioByVolume=0.0,
                )
                self.spi.OnRspQryInstrumentMarginRate(mr, _Obj(ErrorID=0, ErrorMsg=""), req_id, True)
                return
            if self.scenario == "wrong_margin_hedge":
                mr = _Obj(
                    BrokerID="9999",
                    InvestorID="123456",
                    ExchangeID="SHFE",
                    InstrumentID=req.InstrumentID,
                    HedgeFlag="3",
                    InvestorRange="1",
                    IsRelative=0,
                    LongMarginRatioByMoney=0.12,
                    LongMarginRatioByVolume=0.0,
                    ShortMarginRatioByMoney=0.13,
                    ShortMarginRatioByVolume=0.0,
                )
                self.spi.OnRspQryInstrumentMarginRate(mr, _Obj(ErrorID=0, ErrorMsg=""), req_id, True)
                return
            mr = _Obj(
                BrokerID="9999",
                InvestorID="123456",
                ExchangeID="" if self.scenario == "empty_rate_exchange" else "SHFE",
                InstrumentID=req.InstrumentID,
                HedgeFlag="1",
                InvestorRange="1",
                IsRelative=0,
                LongMarginRatioByMoney=0.12,
                LongMarginRatioByVolume=0.0,
                ShortMarginRatioByMoney=0.13,
                ShortMarginRatioByVolume=0.0,
            )
            self.spi.OnRspQryInstrumentMarginRate(mr, _Obj(ErrorID=0, ErrorMsg=""), req_id, True)

        return self._async(_cb)


def _new_probe(scenario: str, timeout: float = 1.0) -> CtpReadOnlyProbe:
    cfg = ProbeConfig(
        broker_id="9999",
        user_id="123456",
        password="secret_password",
        app_id="simnow_app",
        auth_code="auth_xyz",
        trade_front="tcp://127.0.0.1:0",
        query_interval_sec=0.0,
        query_timeout_sec=timeout,
    )
    probe = CtpReadOnlyProbe(cfg, tdapi_mod=_make_fake_tdapi(), api_factory=lambda _f: _FakeTraderApi(scenario))
    assert probe.connect(timeout=2.0)
    return probe


class TestCtpReadOnlyProbe(unittest.TestCase):
    def test_margin_binding_ignores_option_rows_and_verifies_requested_venue(self):
        probe = _new_probe("empty_rate_exchange")
        self.addCleanup(probe.release)
        reply = probe.query_margin_rates("rb2701", "SHFE")
        self.assertTrue(reply["envelope"]["ok"])
        self.assertEqual(reply["payload"][0]["verified_exchange_id"], "SHFE")
        self.assertEqual(len(reply["instrument_metadata"]["payload"]), 1)
        self.assertFalse(probe.query_margin_rates("rb2701", "DCE")["envelope"]["ok"])
        account = probe.probe_account()
        exported = sanitize_probe_report({"queries": {"account": account, "margin_rates": [reply]}})
        self.assertTrue(exported["queries"]["account"]["envelope"]["ok"])
        self.assertNotIn("123456", str(exported))

    def test_readonly_surface_has_no_order_mutation_methods(self):
        for forbidden in ("ReqOrderInsert", "ReqOrderAction", "submit_limit_order", "cancel_order"):
            self.assertFalse(hasattr(CtpReadOnlyProbe, forbidden))

    def test_happy_full_snapshot_and_sanitization(self):
        probe = _new_probe("happy")
        snap = probe.collect_snapshot(instruments=["rb2701"])
        q = snap["queries"]
        self.assertTrue(q["account"]["envelope"]["ok"])
        self.assertEqual(q["positions"]["payload"][0]["yd_position"], 3)
        self.assertEqual(q["positions"]["payload"][0]["today_position"], 1)

        orders_before = q["orders_before"]["payload"]
        orders = q["orders_after"]["payload"]
        self.assertEqual(len(orders_before), 2)
        self.assertEqual(len(orders), 2)
        self.assertTrue(any(o["is_working"] and not o["is_terminal"] for o in orders))
        self.assertTrue(any(o["is_terminal"] and o["order_status"] == "5" for o in orders))

        trades = q["trades"]["payload"]
        self.assertEqual(len(trades), 1)
        self.assertEqual(trades[0]["trade_key"], "SHFE|TRD9001|0|0")

        mr = q["margin_rates"][0]
        self.assertTrue(mr["envelope"]["ok"])
        self.assertAlmostEqual(mr["payload"][0]["long_margin_ratio_by_money"], 0.12)
        self.assertAlmostEqual(mr["payload"][0]["short_margin_ratio_by_money"], 0.13)
        self.assertFalse(snap["meta"]["snapshot_dirty"])
        self.assertTrue(snap["meta"]["complete"])
        self.assertEqual(snap["meta"]["snapshot_status"], "COMPLETE")
        self.assertEqual(snap["meta"]["covered_instruments"], ["rb2701"])
        self.assertEqual(snap["meta"]["missing_instruments"], [])

        san = sanitize_probe_report(snap)
        dumped = json.dumps(san, ensure_ascii=False)
        self.assertNotIn("123456", dumped)
        self.assertNotIn("9999", dumped)
        self.assertNotIn("secret_password", dumped)

    def test_timeout_and_empty_account_rejected(self):
        probe_to = _new_probe("timeout_acct", timeout=0.05)
        res_to = probe_to.probe_account()
        self.assertFalse(res_to["envelope"]["ok"])
        self.assertIn("PROBE_TIMEOUT", res_to["envelope"]["error"])

        probe_empty = _new_probe("empty_acct")
        res_empty = probe_empty.probe_account()
        self.assertFalse(res_empty["envelope"]["ok"])
        self.assertEqual(res_empty["envelope"]["error"], "PROBE_EMPTY_ACCOUNT")

    def test_empty_orders_and_trades_allowed_as_empty_ok(self):
        probe = _new_probe("empty_orders_trades")
        ord_res = probe.probe_orders()
        trd_res = probe.probe_trades()
        self.assertTrue(ord_res["envelope"]["ok"])
        self.assertTrue(ord_res["envelope"]["empty_ok"])
        self.assertTrue(trd_res["envelope"]["ok"])
        self.assertTrue(trd_res["envelope"]["empty_ok"])

    def test_wrong_trading_day_and_wrong_account_rejected(self):
        p_day = _new_probe("wrong_day")
        r_day = p_day.probe_account()
        self.assertFalse(r_day["envelope"]["ok"])
        self.assertIn("ENVELOPE_TRADING_DAY_MISMATCH", r_day["envelope"]["error"])

        p_acct = _new_probe("wrong_account")
        r_acct = p_acct.probe_account()
        self.assertFalse(r_acct["envelope"]["ok"])
        self.assertIn("ENVELOPE_ACCOUNT_MISMATCH", r_acct["envelope"]["error"])

    def test_duplicate_and_stray_callbacks_and_trade_conflict(self):
        p_dup = _new_probe("dup_callback")
        r_dup = p_dup.probe_account()
        self.assertTrue(r_dup["envelope"]["ok"])
        self.assertGreaterEqual(len(p_dup._stray_responses), 2)

        p_conf = _new_probe("trade_conflict")
        r_conf = p_conf.probe_trades()
        self.assertFalse(r_conf["envelope"]["ok"])
        self.assertIn("TRADE_KEY_CONFLICT", r_conf["envelope"]["error"])

    def test_margin_rate_sentinel_and_dirty_snapshot_detected(self):
        p_mr = _new_probe("bad_margin")
        r_mr = p_mr.probe_margin_rate("rb2701")
        self.assertFalse(r_mr["envelope"]["ok"])
        self.assertEqual(r_mr["envelope"]["error"], "MARGIN_RATE_INVALID_OR_SENTINEL")

        p_dirty = _new_probe("dirty_snapshot")
        snap = p_dirty.collect_snapshot(instruments=["rb2701"])
        self.assertTrue(snap["meta"]["snapshot_dirty"])
        self.assertFalse(snap["meta"]["complete"])
        self.assertEqual(snap["meta"]["snapshot_status"], "DIRTY_CHANGED")
        self.assertIn("ORDERS_CHANGED_DURING_CAPTURE", snap["meta"]["incomplete_reasons"])
        self.assertNotEqual(
            snap["queries"]["orders_before"]["payload"],
            snap["queries"]["orders_after"]["payload"],
        )

    def test_margin_rate_identity_mismatch_and_incomplete_report(self):
        p_inst = _new_probe("wrong_margin_inst")
        snap_inst = p_inst.collect_snapshot(instruments=["rb2701"])
        self.assertFalse(snap_inst["meta"]["complete"])
        self.assertEqual(snap_inst["meta"]["snapshot_status"], "INCOMPLETE")
        self.assertEqual(snap_inst["meta"]["covered_instruments"], [])
        self.assertEqual(snap_inst["meta"]["missing_instruments"], ["rb2701"])
        self.assertIn("MARGIN_RATE_INSTRUMENT_MISMATCH", snap_inst["queries"]["margin_rates"][0]["envelope"]["error"])

        p_exch = _new_probe("wrong_margin_exch")
        r_exch = p_exch.probe_margin_rate("rb2701", exchange_id="SHFE")
        self.assertFalse(r_exch["envelope"]["ok"])
        self.assertIn("MARGIN_RATE_EXCHANGE_MISMATCH", r_exch["envelope"]["error"])

        p_hedge = _new_probe("wrong_margin_hedge")
        r_hedge = p_hedge.probe_margin_rate("rb2701")
        self.assertFalse(r_hedge["envelope"]["ok"])
        self.assertIn("MARGIN_RATE_HEDGE_MISMATCH", r_hedge["envelope"]["error"])

        p_empty_inst = _new_probe("happy")
        snap_empty = p_empty_inst.collect_snapshot(instruments=[])
        self.assertFalse(snap_empty["meta"]["complete"])
        self.assertIn("NO_INSTRUMENTS_REQUESTED", snap_empty["meta"]["incomplete_reasons"])

    def test_cli_requires_explicit_known_env_with_zero_connect_calls_and_nonzero_on_incomplete(self):
        connect_calls = 0

        class _SpyProbe(CtpReadOnlyProbe):
            def __init__(self, cfg):
                super().__init__(cfg, tdapi_mod=_make_fake_tdapi(), api_factory=lambda _f: _FakeTraderApi("wrong_margin_inst"))

            def connect(self, timeout: float = 15.0) -> bool:
                nonlocal connect_calls
                connect_calls += 1
                return super().connect(timeout=timeout)

        with tempfile.TemporaryDirectory() as td:
            td_path = Path(td)
            cfg_path = td_path / "ctp_cfg.json"
            out_path = td_path / "probe_out.json"
            cfg_path.write_text(
                json.dumps(
                    {
                        "broker_id": "9999",
                        "user_id": "123456",
                        "password": "secret",
                        "active_env": "live_session",
                        "envs": {
                            "live_session": {"trade_front": "tcp://127.0.0.1:1"},
                            "simnow_readonly": {"trade_front": "tcp://127.0.0.1:2"},
                        },
                    }
                ),
                encoding="utf-8",
            )
            # 1) 未传 --env → argparse 直接拒绝，零连接调用
            with self.assertRaises(SystemExit):
                run_readonly_probe_cli(["--config", str(cfg_path), "--instruments", "rb2701", "--out", str(out_path)], probe_cls=_SpyProbe)
            self.assertEqual(connect_calls, 0)

            # 2) load_probe_config 空/未知环境 → 拒绝，零连接调用
            with self.assertRaises(ValueError):
                load_probe_config(cfg_path, env_override=None)
            with self.assertRaises(ValueError):
                run_readonly_probe_cli(
                    ["--config", str(cfg_path), "--env", "unknown_env", "--instruments", "rb2701", "--out", str(out_path)],
                    probe_cls=_SpyProbe,
                )
            self.assertEqual(connect_calls, 0)

            # 3) 显式合法环境但采集不完整（错合约费率）→ 留诊断 JSON 且返回非 0 退出码
            rc = run_readonly_probe_cli(
                ["--config", str(cfg_path), "--env", "simnow_readonly", "--instruments", "rb2701", "--out", str(out_path)],
                probe_cls=_SpyProbe,
            )
            self.assertEqual(rc, 2)
            self.assertEqual(connect_calls, 1)
            diag = json.loads(out_path.read_text(encoding="utf-8"))
            self.assertFalse(diag["meta"]["complete"])
            self.assertEqual(diag["meta"]["snapshot_status"], "INCOMPLETE")
            self.assertIn("MARGIN_RATE_MISSING:rb2701", diag["meta"]["incomplete_reasons"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
