"""
Module: probe_ctp_readonly.py
Business Role: 隔离只读 CTP 探针 (复用账户/持仓/委托骨架，补齐已终结原单、逐笔成交、拟开合约双向保证金率与信封脱敏取证)
Input Dependencies: openctp_ctp.tdapi (or injected mock tdapi for offline verification), ctp_config_local.json (optional)
Core Outputs: CtpReadOnlyProbe, ProbeConfig, sanitize_probe_report, run_readonly_probe_cli
"""

from __future__ import annotations

import argparse
import copy
from dataclasses import dataclass, field
from datetime import datetime
import hashlib
import json
import math
import os
from pathlib import Path
import threading
import time
from typing import Any, Iterable

try:
    from openctp_ctp import tdapi as _default_tdapi
except ImportError:  # pragma: no cover - 允许无 openctp_ctp 环境注入 mock tdapi 跑离线测试
    _default_tdapi = None


SENTINEL_FLOAT = 1.0e15

# 非终态活动委托状态集合（与 util_ctp_bridge.py 对齐）
NON_TERMINAL_ORDER_STATUSES = {"1", "2", "3", "4", "a", "b", "c"}
TERMINAL_ORDER_STATUSES = {"0", "5"}  # AllTraded='0', Canceled='5'


def _safe_str(obj: Any, attr: str, default: str = "") -> str:
    if obj is None:
        return default
    if isinstance(obj, dict):
        v = obj.get(attr, default)
    else:
        v = getattr(obj, attr, default)
    return str(v if v is not None else default).strip()


def _safe_int(obj: Any, attr: str, default: int = 0) -> int:
    if obj is None:
        return default
    v = obj.get(attr, default) if isinstance(obj, dict) else getattr(obj, attr, default)
    if v is None or v == "":
        return default
    return int(v)


def _finite_float(obj: Any, attr: str) -> float | None:
    if obj is None:
        return None
    v = obj.get(attr, None) if isinstance(obj, dict) else getattr(obj, attr, None)
    if v is None:
        return None
    try:
        fv = float(v)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(fv) or abs(fv) >= SENTINEL_FLOAT:
        return None
    return fv


def _mask_secret(val: str, keep_tail: int = 2) -> str:
    s = str(val or "").strip()
    if not s:
        return ""
    digest = hashlib.sha256(s.encode("utf-8")).hexdigest()[:6]
    tail = s[-keep_tail:] if len(s) > keep_tail else "*"
    return f"***{tail}#{digest}"


def sanitize_probe_report(report: dict[str, Any]) -> dict[str, Any]:
    """脱敏只读采样原件：遮蔽 BrokerID/InvestorID/UserID/AccountID/AppID 及会话号，保留结构、时点与数值证据。"""
    raw = json.loads(json.dumps(report, ensure_ascii=False))
    meta = raw.get("meta", {})
    for k in ("broker_id", "user_id", "investor_id", "expected_account", "app_id"):
        if meta.get(k):
            meta[k] = _mask_secret(str(meta[k]))
    if "front_id" in meta and meta["front_id"] is not None:
        meta["front_id"] = "MASKED"
    if "session_id" in meta and meta["session_id"] is not None:
        meta["session_id"] = "MASKED"

    def _scrub_row(row: dict[str, Any]) -> None:
        for key in ("broker_id", "investor_id", "user_id", "account_id", "account", "expected_account"):
            value = row.get(key)
            if isinstance(value, (str, int)) and value:
                row[key] = _mask_secret(str(value))
        if "front_id" in row and row["front_id"] is not None:
            row["front_id"] = "MASKED"
        if "session_id" in row and row["session_id"] is not None:
            row["session_id"] = "MASKED"

    def scrub_queries(value):
        if isinstance(value, dict):
            _scrub_row(value)
            for nested in value.values():
                scrub_queries(nested)
        elif isinstance(value, list):
            for nested in value:
                scrub_queries(nested)

    scrub_queries(raw.get("queries", {}))
    return raw


@dataclass
class ProbeConfig:
    broker_id: str
    user_id: str
    password: str
    app_id: str
    auth_code: str
    trade_front: str
    env_name: str = "readonly_probe"
    flow_dir: Path = Path(__file__).resolve().parent / "scratch" / "ctp_flow_probe"
    query_interval_sec: float = 1.15
    query_timeout_sec: float = 8.0

    @property
    def expected_account(self) -> str:
        return f"{self.broker_id}_{self.user_id}"


def load_probe_config(
    config_path: Path,
    env_override: str | None = None,
    password_override: str | None = None,
) -> ProbeConfig:
    env_name = str(env_override or "").strip()
    if not env_name:
        raise ValueError("EXPLICIT_ENV_REQUIRED: 必须显式指定已授权环境 (--env)，禁止回落默认环境")
    raw = json.loads(config_path.read_text(encoding="utf-8"))
    envs = raw.get("envs")
    if not isinstance(envs, dict) or env_name not in envs:
        known = sorted(envs.keys()) if isinstance(envs, dict) else []
        raise ValueError(f"UNKNOWN_ENV:{env_name} (已知环境: {known})")
    env_cfg = envs[env_name]
    trade_front = str(env_cfg.get("trade_front", "")).strip()
    if not trade_front:
        raise ValueError(f"ENV_TRADE_FRONT_MISSING:{env_name}")
    pwd = password_override or raw.get("password") or os.environ.get("CTP_PROBE_PASSWORD", "")
    return ProbeConfig(
        broker_id=str(raw["broker_id"]),
        user_id=str(raw["user_id"]),
        password=str(pwd),
        app_id=str(raw.get("app_id", "")),
        auth_code=str(raw.get("auth_code", "")),
        trade_front=trade_front,
        env_name=env_name,
    )


@dataclass
class _ProbePendingQuery:
    req_id: int
    query_name: str
    expected_account: str
    expected_trading_day: str
    requested_at: datetime
    event: threading.Event = field(default_factory=threading.Event)
    rc: int | None = None
    received_at: datetime | None = None
    b_is_last: bool = False
    err_id: int = 0
    err_msg: str = ""
    err: str = ""
    expired: bool = False
    seen_rsp_ids: set[int] = field(default_factory=set)
    data: dict[str, Any] = field(default_factory=dict)
    items: list[dict[str, Any]] = field(default_factory=list)
    seen_trade_keys: dict[str, tuple[int, float]] = field(default_factory=dict)
    expected_instrument: str = ""
    expected_exchange_id: str = ""
    expected_hedge_flag: str = ""


class CtpReadOnlyProbe:
    """
    严格只读 CTP 探针：
    - 仅注册/调用 ReqQry* 只读接口，物理上不包含 ReqOrderInsert / ReqOrderAction。
    - 复用 _PendingQuery 请求信封机制，覆盖：
      1) ReqQryTradingAccount
      2) ReqQryInvestorPosition
      3) ReqQryOrder (同时保留活动单与已终结原单)
      4) ReqQryTrade (逐笔成交，含唯一键冲突检测)
      5) ReqQryInstrumentMarginRate (拟开合约多空保证金率)
    """

    def __init__(self, cfg: ProbeConfig, tdapi_mod: Any = None, api_factory: Any = None):
        self.cfg = cfg
        self.tdapi = tdapi_mod or _default_tdapi
        if self.tdapi is None:
            raise RuntimeError("openctp_ctp.tdapi 不可用，请使用 py -3.11 或注入 mock tdapi")
        self._api_factory = api_factory
        self.api: Any = None
        self.front_id: int | None = None
        self.session_id: int | None = None
        self.trading_day: str = ""
        self.last_error: str = ""

        self._ready_evt = threading.Event()
        self._qry_lock = threading.Lock()
        self._pending_lock = threading.Lock()
        self._pending: dict[int, _ProbePendingQuery] = {}
        self._stray_responses: list[dict[str, Any]] = []
        self._req_seq = 0
        self._last_qry_ts = 0.0
        self._instrument_cache: dict[tuple[str, str], dict[str, Any]] = {}
        self._verified_margin_cache: dict[tuple[str, str, str], dict[str, Any]] = {}

    def _next_req_id(self) -> int:
        self._req_seq += 1
        return self._req_seq

    def _throttle(self) -> None:
        elapsed = time.monotonic() - self._last_qry_ts
        if elapsed < self.cfg.query_interval_sec:
            time.sleep(self.cfg.query_interval_sec - elapsed)
        self._last_qry_ts = time.monotonic()

    def _begin_query(
        self,
        query_name: str,
        *,
        expected_instrument: str = "",
        expected_exchange_id: str = "",
        expected_hedge_flag: str = "",
    ) -> _ProbePendingQuery:
        with self._pending_lock:
            req_id = self._next_req_id()
            q = _ProbePendingQuery(
                req_id=req_id,
                query_name=query_name,
                expected_account=self.cfg.expected_account,
                expected_trading_day=str(self.trading_day or "").replace("-", "")[:8],
                requested_at=datetime.now().astimezone(),
                expected_instrument=expected_instrument.strip(),
                expected_exchange_id=expected_exchange_id.strip(),
                expected_hedge_flag=expected_hedge_flag.strip(),
            )
            self._pending[req_id] = q
            return q

    def _end_query(self, req_id: int) -> None:
        with self._pending_lock:
            q = self._pending.pop(req_id, None)
            if q is not None:
                q.expired = True

    def _record_stray(self, query_name: str, n_request_id: Any, reason: str) -> None:
        self._stray_responses.append({
            "query_name": query_name,
            "n_request_id": int(n_request_id) if n_request_id is not None else None,
            "reason": reason,
            "received_at": datetime.now().astimezone().isoformat(),
        })
        del self._stray_responses[:-100]

    def _match_pending(self, query_name: str, n_request_id: Any) -> _ProbePendingQuery | None:
        if n_request_id is None:
            self._record_stray(query_name, n_request_id, "REQUEST_ID_MISSING")
            return None
        rid = int(n_request_id)
        q = self._pending.get(rid)
        if q is None or q.expired:
            self._record_stray(query_name, rid, "STRAY_OR_EXPIRED_REQUEST")
            return None
        if q.query_name != query_name:
            self._record_stray(query_name, rid, f"QUERY_NAME_MISMATCH:{q.query_name}")
            return None
        if q.b_is_last:
            self._record_stray(query_name, rid, "DUPLICATE_AFTER_LAST")
            return None
        return q

    def _make_spi(self) -> Any:
        base = getattr(self.tdapi, "CThostFtdcTraderSpi", None)
        if base is None:
            return self
        outer = self

        class _SpiAdapter(base):
            def __init__(self):
                super().__init__()

            def OnFrontConnected(self):
                outer.OnFrontConnected()

            def OnFrontDisconnected(self, nReason):
                outer.OnFrontDisconnected(nReason)

            def OnRspAuthenticate(self, pRspAuthenticateField, pRspInfo, nRequestID, bIsLast):
                outer.OnRspAuthenticate(pRspAuthenticateField, pRspInfo, nRequestID, bIsLast)

            def OnRspUserLogin(self, pRspUserLogin, pRspInfo, nRequestID, bIsLast):
                outer.OnRspUserLogin(pRspUserLogin, pRspInfo, nRequestID, bIsLast)

            def OnRspQryTradingAccount(self, pTradingAccount, pRspInfo, nRequestID, bIsLast):
                outer.OnRspQryTradingAccount(pTradingAccount, pRspInfo, nRequestID, bIsLast)

            def OnRspQryInvestorPosition(self, pInvestorPosition, pRspInfo, nRequestID, bIsLast):
                outer.OnRspQryInvestorPosition(pInvestorPosition, pRspInfo, nRequestID, bIsLast)

            def OnRspQryOrder(self, pOrder, pRspInfo, nRequestID, bIsLast):
                outer.OnRspQryOrder(pOrder, pRspInfo, nRequestID, bIsLast)

            def OnRspQryTrade(self, pTrade, pRspInfo, nRequestID, bIsLast):
                outer.OnRspQryTrade(pTrade, pRspInfo, nRequestID, bIsLast)

            def OnRspQryInstrumentMarginRate(self, pInstrumentMarginRate, pRspInfo, nRequestID, bIsLast):
                outer.OnRspQryInstrumentMarginRate(pInstrumentMarginRate, pRspInfo, nRequestID, bIsLast)

            def OnRspQryInstrument(self, instrument, info, request_id, is_last):
                outer.OnRspQryInstrument(instrument, info, request_id, is_last)

        return _SpiAdapter()

    # ---- 连接与登录 ----
    def connect(self, timeout: float = 15.0) -> bool:
        self._ready_evt.clear()
        self.last_error = ""
        self._instrument_cache.clear()
        self._verified_margin_cache.clear()
        self.cfg.flow_dir.mkdir(parents=True, exist_ok=True)
        if self._api_factory is not None:
            self.api = self._api_factory(str(self.cfg.flow_dir) + os.sep)
        else:
            self.api = self.tdapi.CThostFtdcTraderApi.CreateFtdcTraderApi(str(self.cfg.flow_dir) + os.sep)
        self._spi = self._make_spi()
        self.api.RegisterSpi(self._spi)
        self.api.SubscribePrivateTopic(self.tdapi.THOST_TERT_QUICK)
        self.api.SubscribePublicTopic(self.tdapi.THOST_TERT_QUICK)
        self.api.RegisterFront(self.cfg.trade_front)
        self.api.Init()
        return self._ready_evt.wait(timeout)

    def release(self) -> None:
        if self.api is not None:
            if hasattr(self.api, "RegisterSpi"):
                try:
                    self.api.RegisterSpi(None)
                except Exception:
                    pass
            if hasattr(self.api, "Release"):
                self.api.Release()
            self.api = None
        self._spi = None
        self._instrument_cache.clear()
        self._verified_margin_cache.clear()

    def OnFrontConnected(self) -> None:
        req = self.tdapi.CThostFtdcReqAuthenticateField()
        req.BrokerID = self.cfg.broker_id
        req.UserID = self.cfg.user_id
        req.AppID = self.cfg.app_id
        req.AuthCode = self.cfg.auth_code
        self.api.ReqAuthenticate(req, self._next_req_id())

    def OnFrontDisconnected(self, nReason: int) -> None:
        self.last_error = f"TD_DISCONNECTED({nReason})"
        self._instrument_cache.clear()
        self._verified_margin_cache.clear()

    def OnRspAuthenticate(self, pRspAuthenticateField, pRspInfo, nRequestID, bIsLast) -> None:
        if pRspInfo and int(getattr(pRspInfo, "ErrorID", 0)) != 0:
            self.last_error = f"AUTH_ERR({pRspInfo.ErrorID}: {getattr(pRspInfo, 'ErrorMsg', '')})"
            self._ready_evt.set()
            return
        req = self.tdapi.CThostFtdcReqUserLoginField()
        req.BrokerID = self.cfg.broker_id
        req.UserID = self.cfg.user_id
        req.Password = self.cfg.password
        self.api.ReqUserLogin(req, self._next_req_id())

    def OnRspUserLogin(self, pRspUserLogin, pRspInfo, nRequestID, bIsLast) -> None:
        if pRspInfo and int(getattr(pRspInfo, "ErrorID", 0)) != 0:
            self.last_error = f"LOGIN_ERR({pRspInfo.ErrorID}: {getattr(pRspInfo, 'ErrorMsg', '')})"
            self._ready_evt.set()
            return
        self.front_id = _safe_int(pRspUserLogin, "FrontID")
        self.session_id = _safe_int(pRspUserLogin, "SessionID")
        self.trading_day = _safe_str(pRspUserLogin, "TradingDay").replace("-", "")[:8]
        # 只读探针不做结算确认写入动作，直接就绪；若前置要求确认由维护方既有会话处理或显式开启
        self._ready_evt.set()

    # ---- 通用执行器与信封 ----
    def _build_envelope(self, q: _ProbePendingQuery, *, ok: bool, empty_ok: bool = False) -> dict[str, Any]:
        done_at = q.received_at or datetime.now().astimezone()
        elapsed_ms = round((done_at - q.requested_at).total_seconds() * 1000.0, 2)
        return {
            "query_name": q.query_name,
            "req_id": q.req_id,
            "rc": q.rc,
            "b_is_last": q.b_is_last,
            "ok": ok,
            "empty_ok": empty_ok,
            "error_id": q.err_id,
            "error_msg": q.err_msg,
            "error": q.err,
            "expected_account": q.expected_account,
            "trading_day": q.expected_trading_day,
            "requested_at": q.requested_at.isoformat(),
            "received_at": q.received_at.isoformat() if q.received_at else None,
            "elapsed_ms": elapsed_ms,
        }

    def _run_query(
        self,
        query_name: str,
        req_fn,
        *,
        allow_empty: bool,
        timeout: float | None = None,
        expected_instrument: str = "",
        expected_exchange_id: str = "",
        expected_hedge_flag: str = "",
    ) -> dict[str, Any]:
        t_out = timeout if timeout is not None else self.cfg.query_timeout_sec
        with self._qry_lock:
            self._throttle()
            q = self._begin_query(
                query_name,
                expected_instrument=expected_instrument,
                expected_exchange_id=expected_exchange_id,
                expected_hedge_flag=expected_hedge_flag,
            )
            try:
                rc = int(req_fn(q.req_id))
                q.rc = rc
                if rc != 0:
                    q.err = f"REQ_RC_NONZERO:{rc}"
                    return {"envelope": self._build_envelope(q, ok=False), "payload": None}
                if not q.event.wait(t_out):
                    q.err = f"PROBE_TIMEOUT:{query_name}"
                    return {"envelope": self._build_envelope(q, ok=False), "payload": None}
                with self._pending_lock:
                    if q.err:
                        return {"envelope": self._build_envelope(q, ok=False), "payload": None}
                    if not q.b_is_last:
                        q.err = f"PROBE_MISSING_LAST:{query_name}"
                        return {"envelope": self._build_envelope(q, ok=False), "payload": None}
                    if query_name == "ReqQryTradingAccount":
                        if not q.data:
                            q.err = "PROBE_EMPTY_ACCOUNT"
                            return {"envelope": self._build_envelope(q, ok=False), "payload": None}
                        return {"envelope": self._build_envelope(q, ok=True), "payload": dict(q.data)}
                    items = list(q.items)
                    if not items and not allow_empty:
                        q.err = f"PROBE_EMPTY_PAYLOAD:{query_name}"
                        return {"envelope": self._build_envelope(q, ok=False), "payload": []}
                    return {
                        "envelope": self._build_envelope(q, ok=True, empty_ok=(len(items) == 0 and allow_empty)),
                        "payload": items,
                    }
            finally:
                self._end_query(q.req_id)

    def _verify_identity(self, q: _ProbePendingQuery, obj: Any, *, require_day: bool = True) -> str:
        broker_v = _safe_str(obj, "BrokerID")
        user_v = _safe_str(obj, "InvestorID") or _safe_str(obj, "AccountID")
        got_acct = f"{broker_v}_{user_v}" if broker_v and user_v else ""
        if not got_acct:
            return "ENVELOPE_IDENTITY_UNKNOWN"
        if got_acct.upper() != q.expected_account.upper():
            return f"ENVELOPE_ACCOUNT_MISMATCH:{got_acct}!={q.expected_account}"
        if require_day:
            got_day = _safe_str(obj, "TradingDay").replace("-", "")[:8]
            if not q.expected_trading_day or got_day != q.expected_trading_day:
                return f"ENVELOPE_TRADING_DAY_MISMATCH:{got_day}!={q.expected_trading_day}"
        return ""

    # ---- 1. 资金账户查询 ----
    def probe_account(self, timeout: float | None = None) -> dict[str, Any]:
        def _send(req_id: int) -> int:
            req = self.tdapi.CThostFtdcQryTradingAccountField()
            req.BrokerID = self.cfg.broker_id
            req.InvestorID = self.cfg.user_id
            return self.api.ReqQryTradingAccount(req, req_id)

        return self._run_query("ReqQryTradingAccount", _send, allow_empty=False, timeout=timeout)

    def OnRspQryTradingAccount(self, pTradingAccount, pRspInfo, nRequestID, bIsLast) -> None:
        now = datetime.now().astimezone()
        with self._pending_lock:
            q = self._match_pending("ReqQryTradingAccount", nRequestID)
            if q is None:
                return
            q.received_at = now
            if pRspInfo and _safe_int(pRspInfo, "ErrorID", 0) != 0:
                q.err_id = _safe_int(pRspInfo, "ErrorID", 0)
                q.err_msg = _safe_str(pRspInfo, "ErrorMsg")
                q.err = f"QRY_ACCT_ERR({q.err_id}:{q.err_msg})"
            elif pTradingAccount is not None and not q.err:
                id_err = self._verify_identity(q, pTradingAccount, require_day=True)
                if id_err:
                    q.err = id_err
                else:
                    vals: dict[str, float] = {}
                    bad: list[str] = []
                    for attr, key in (
                        ("Balance", "balance"),
                        ("Available", "available"),
                        ("CurrMargin", "curr_margin"),
                        ("CloseProfit", "close_profit"),
                        ("PositionProfit", "position_profit"),
                        ("Commission", "commission"),
                        ("FrozenMargin", "frozen_margin"),
                        ("FrozenCash", "frozen_cash"),
                        ("FrozenCommission", "frozen_commission"),
                    ):
                        fv = _finite_float(pTradingAccount, attr)
                        if fv is None:
                            bad.append(f"INVALID_FIELD:{key}")
                        else:
                            vals[key] = fv
                    if bad:
                        q.err = ";".join(bad)
                    else:
                        q.data = {
                            **vals,
                            "trading_day": _safe_str(pTradingAccount, "TradingDay").replace("-", "")[:8],
                            "account": f"{_safe_str(pTradingAccount, 'BrokerID')}_{_safe_str(pTradingAccount, 'InvestorID') or _safe_str(pTradingAccount, 'AccountID')}",
                        }
            if bIsLast:
                q.b_is_last = True
                q.event.set()

    # ---- 2. 持仓查询 (含物理合约、方向、今昨可平) ----
    def probe_positions(self, timeout: float | None = None) -> dict[str, Any]:
        def _send(req_id: int) -> int:
            req = self.tdapi.CThostFtdcQryInvestorPositionField()
            req.BrokerID = self.cfg.broker_id
            req.InvestorID = self.cfg.user_id
            return self.api.ReqQryInvestorPosition(req, req_id)

        return self._run_query("ReqQryInvestorPosition", _send, allow_empty=True, timeout=timeout)

    def OnRspQryInvestorPosition(self, pInvestorPosition, pRspInfo, nRequestID, bIsLast) -> None:
        now = datetime.now().astimezone()
        with self._pending_lock:
            q = self._match_pending("ReqQryInvestorPosition", nRequestID)
            if q is None:
                return
            q.received_at = now
            if pRspInfo and _safe_int(pRspInfo, "ErrorID", 0) != 0:
                q.err_id = _safe_int(pRspInfo, "ErrorID", 0)
                q.err_msg = _safe_str(pRspInfo, "ErrorMsg")
                q.err = f"QRY_POS_ERR({q.err_id}:{q.err_msg})"
            elif pInvestorPosition is not None and not q.err:
                id_err = self._verify_identity(q, pInvestorPosition, require_day=True)
                if id_err:
                    q.err = id_err
                else:
                    pos_qty = _safe_int(pInvestorPosition, "Position", 0)
                    if pos_qty > 0:
                        q.items.append({
                            "exchange_id": _safe_str(pInvestorPosition, "ExchangeID"),
                            "instrument_id": _safe_str(pInvestorPosition, "InstrumentID"),
                            "posi_direction": _safe_str(pInvestorPosition, "PosiDirection"),
                            "hedge_flag": _safe_str(pInvestorPosition, "HedgeFlag"),
                            "position": pos_qty,
                            "yd_position": _safe_int(pInvestorPosition, "YdPosition", 0),
                            "today_position": _safe_int(pInvestorPosition, "TodayPosition", 0),
                            "long_frozen": _safe_int(pInvestorPosition, "LongFrozen", 0),
                            "short_frozen": _safe_int(pInvestorPosition, "ShortFrozen", 0),
                            "use_margin": _finite_float(pInvestorPosition, "UseMargin"),
                            "trading_day": _safe_str(pInvestorPosition, "TradingDay").replace("-", "")[:8],
                        })
            if bIsLast:
                q.b_is_last = True
                q.event.set()

    # ---- 3. 委托查询 (活动单 + 已终结原单全量采集) ----
    def probe_orders(self, instrument_id: str = "", order_sys_id: str = "", timeout: float | None = None) -> dict[str, Any]:
        def _send(req_id: int) -> int:
            req = self.tdapi.CThostFtdcQryOrderField()
            req.BrokerID = self.cfg.broker_id
            req.InvestorID = self.cfg.user_id
            if instrument_id:
                req.InstrumentID = instrument_id
            if order_sys_id:
                req.OrderSysID = order_sys_id
            return self.api.ReqQryOrder(req, req_id)

        return self._run_query("ReqQryOrder", _send, allow_empty=True, timeout=timeout)

    def OnRspQryOrder(self, pOrder, pRspInfo, nRequestID, bIsLast) -> None:
        now = datetime.now().astimezone()
        with self._pending_lock:
            q = self._match_pending("ReqQryOrder", nRequestID)
            if q is None:
                return
            q.received_at = now
            if pRspInfo and _safe_int(pRspInfo, "ErrorID", 0) != 0:
                q.err_id = _safe_int(pRspInfo, "ErrorID", 0)
                q.err_msg = _safe_str(pRspInfo, "ErrorMsg")
                q.err = f"QRY_ORD_ERR({q.err_id}:{q.err_msg})"
            elif pOrder is not None and not q.err:
                id_err = self._verify_identity(q, pOrder, require_day=True)
                if id_err:
                    q.err = id_err
                else:
                    st = _safe_str(pOrder, "OrderStatus")
                    q.items.append({
                        "exchange_id": _safe_str(pOrder, "ExchangeID"),
                        "instrument_id": _safe_str(pOrder, "InstrumentID"),
                        "front_id": _safe_int(pOrder, "FrontID", 0),
                        "session_id": _safe_int(pOrder, "SessionID", 0),
                        "order_ref": _safe_str(pOrder, "OrderRef"),
                        "order_sys_id": _safe_str(pOrder, "OrderSysID"),
                        "direction": _safe_str(pOrder, "Direction"),
                        "comb_offset_flag": _safe_str(pOrder, "CombOffsetFlag"),
                        "limit_price": _finite_float(pOrder, "LimitPrice"),
                        "vol_original": _safe_int(pOrder, "VolumeTotalOriginal", 0),
                        "vol_traded": _safe_int(pOrder, "VolumeTraded", 0),
                        "vol_total": _safe_int(pOrder, "VolumeTotal", 0),
                        "order_status": st,
                        "order_submit_status": _safe_str(pOrder, "OrderSubmitStatus"),
                        "is_terminal": st in TERMINAL_ORDER_STATUSES,
                        "is_working": st in NON_TERMINAL_ORDER_STATUSES,
                        "insert_date": _safe_str(pOrder, "InsertDate"),
                        "insert_time": _safe_str(pOrder, "InsertTime"),
                        "update_time": _safe_str(pOrder, "UpdateTime"),
                        "cancel_time": _safe_str(pOrder, "CancelTime"),
                        "status_msg": _safe_str(pOrder, "StatusMsg"),
                        "trading_day": _safe_str(pOrder, "TradingDay").replace("-", "")[:8],
                    })
            if bIsLast:
                q.b_is_last = True
                q.event.set()

    # ---- 4. 逐笔成交查询 (ReqQryTrade) ----
    def probe_trades(self, instrument_id: str = "", trade_id: str = "", timeout: float | None = None) -> dict[str, Any]:
        def _send(req_id: int) -> int:
            req = self.tdapi.CThostFtdcQryTradeField()
            req.BrokerID = self.cfg.broker_id
            req.InvestorID = self.cfg.user_id
            if instrument_id:
                req.InstrumentID = instrument_id
            if trade_id:
                req.TradeID = trade_id
            return self.api.ReqQryTrade(req, req_id)

        return self._run_query("ReqQryTrade", _send, allow_empty=True, timeout=timeout)

    def OnRspQryTrade(self, pTrade, pRspInfo, nRequestID, bIsLast) -> None:
        now = datetime.now().astimezone()
        with self._pending_lock:
            q = self._match_pending("ReqQryTrade", nRequestID)
            if q is None:
                return
            q.received_at = now
            if pRspInfo and _safe_int(pRspInfo, "ErrorID", 0) != 0:
                q.err_id = _safe_int(pRspInfo, "ErrorID", 0)
                q.err_msg = _safe_str(pRspInfo, "ErrorMsg")
                q.err = f"QRY_TRD_ERR({q.err_id}:{q.err_msg})"
            elif pTrade is not None and not q.err:
                id_err = self._verify_identity(q, pTrade, require_day=True)
                if id_err:
                    q.err = id_err
                else:
                    exch = _safe_str(pTrade, "ExchangeID")
                    tid = _safe_str(pTrade, "TradeID")
                    t_dir = _safe_str(pTrade, "Direction")
                    t_off = _safe_str(pTrade, "OffsetFlag")
                    qty = _safe_int(pTrade, "Volume", 0)
                    px = _finite_float(pTrade, "Price")
                    if px is None or qty <= 0:
                        q.err = f"TRADE_FIELD_INVALID:tid={tid},qty={qty},px={px}"
                    else:
                        tkey = f"{exch}|{tid}|{t_dir}|{t_off}" if tid else ""
                        if tkey and tkey in q.seen_trade_keys:
                            pq, ppx = q.seen_trade_keys[tkey]
                            if pq == qty and abs(ppx - px) <= 1e-8:
                                # 同成交键幂等重复包忽略，不重复入表
                                pass
                            else:
                                q.err = f"TRADE_KEY_CONFLICT:{tkey}"
                        else:
                            if tkey:
                                q.seen_trade_keys[tkey] = (qty, px)
                            q.items.append({
                                "trade_key": tkey,
                                "exchange_id": exch,
                                "instrument_id": _safe_str(pTrade, "InstrumentID"),
                                "order_ref": _safe_str(pTrade, "OrderRef"),
                                "order_sys_id": _safe_str(pTrade, "OrderSysID"),
                                "trade_id": tid,
                                "direction": t_dir,
                                "offset_flag": t_off,
                                "hedge_flag": _safe_str(pTrade, "HedgeFlag"),
                                "price": px,
                                "volume": qty,
                                "trade_date": _safe_str(pTrade, "TradeDate"),
                                "trade_time": _safe_str(pTrade, "TradeTime"),
                                "trading_day": _safe_str(pTrade, "TradingDay").replace("-", "")[:8],
                            })
            if bIsLast:
                q.b_is_last = True
                q.event.set()

    def query_instrument(self, instrument_id: str) -> dict[str, Any]:
        day_key = str(self.trading_day or "").replace("-", "")[:8]
        inst_u = str(instrument_id or "").strip().upper()
        cache_key = (day_key, inst_u)
        if day_key and inst_u and cache_key in self._instrument_cache:
            return copy.deepcopy(self._instrument_cache[cache_key])

        def send(request_id):
            request = self.tdapi.CThostFtdcQryInstrumentField()
            request.InstrumentID = instrument_id
            return self.api.ReqQryInstrument(request, request_id)

        res = self._run_query(
            "ReqQryInstrument", send, allow_empty=False, expected_instrument=instrument_id
        )
        if day_key and inst_u and res["envelope"]["ok"] and len(res.get("payload") or []) == 1:
            self._instrument_cache[cache_key] = copy.deepcopy(res)
        return res

    def OnRspQryInstrument(self, instrument, info, request_id, is_last):
        with self._pending_lock:
            q = self._match_pending("ReqQryInstrument", request_id)
            if q is None:
                return
            q.received_at = datetime.now().astimezone()
            if info and _safe_int(info, "ErrorID", 0):
                q.err_id = _safe_int(info, "ErrorID", 0)
                q.err = f"QRY_INSTRUMENT_ERR:{q.err_id}"
            elif instrument is not None and not q.err:
                code = _safe_str(instrument, "InstrumentID")
                exchange = _safe_str(instrument, "ExchangeID")
                multiplier = _safe_int(instrument, "VolumeMultiple")
                # SimNow also returns related options for a futures instrument query.
                if code.upper() == q.expected_instrument.upper():
                    futures_class = str(self.tdapi.THOST_FTDC_PC_Futures)
                    if not exchange or multiplier <= 0 or _safe_str(instrument, "ProductClass") != futures_class:
                        q.err = "INSTRUMENT_METADATA_MISMATCH"
                    else:
                        q.items.append({
                            "instrument_id": code, "exchange_id": exchange, "volume_multiple": multiplier,
                        })
            if is_last:
                q.b_is_last = True
                q.event.set()

    def query_margin_rates(self, instrument_id: str, exchange_id: str = "") -> dict[str, Any]:
        """Bind one contract's rate to independently queried metadata in this session."""
        day_key = str(self.trading_day or "").replace("-", "")[:8]
        inst_u = str(instrument_id or "").strip().upper()
        exch_u = str(exchange_id or "").strip().upper()
        cache_key = (day_key, inst_u, exch_u)
        if day_key and inst_u and cache_key in self._verified_margin_cache:
            return copy.deepcopy(self._verified_margin_cache[cache_key])

        metadata = self.query_instrument(instrument_id)
        rows = metadata["payload"] or []
        if not metadata["envelope"]["ok"] or len(rows) != 1:
            return {"envelope": {**metadata["envelope"], "ok": False}, "payload": [],
                    "instrument_metadata": metadata, "verification_error": "INSTRUMENT_NOT_UNIQUE"}
        instrument = rows[0]
        venue = instrument["exchange_id"]
        if exchange_id and venue.upper() != exchange_id.upper():
            return {"envelope": {**metadata["envelope"], "ok": False}, "payload": [],
                    "instrument_metadata": metadata, "verification_error": "INSTRUMENT_EXCHANGE_MISMATCH"}

        reply = self.probe_margin_rate(instrument_id)
        reply["instrument_metadata"] = metadata
        rates = reply["payload"] or []
        if not reply["envelope"]["ok"]:
            return reply
        if len(rates) != 1 or rates[0]["exchange_id"].upper() not in ("", venue.upper()):
            return {**reply, "envelope": {**reply["envelope"], "ok": False}, "payload": [],
                    "verification_error": "MARGIN_RATE_EXCHANGE_OR_CARDINALITY_MISMATCH"}
        row = rates[0]
        if row["is_relative"] != 0 or any(
            money < 0 or volume < 0 or money + volume <= 0
            for money, volume in (
                (row["long_margin_ratio_by_money"], row["long_margin_ratio_by_volume"]),
                (row["short_margin_ratio_by_money"], row["short_margin_ratio_by_volume"]),
            )
        ):
            return {**reply, "envelope": {**reply["envelope"], "ok": False}, "payload": [],
                    "verification_error": "MARGIN_RATE_UNSUPPORTED"}
        row["verified_exchange_id"] = venue
        row["volume_multiple"] = instrument["volume_multiple"]
        if day_key and inst_u and reply["envelope"]["ok"]:
            snap_copy = copy.deepcopy(reply)
            self._verified_margin_cache[cache_key] = snap_copy
            if not exch_u and venue:
                self._verified_margin_cache[(day_key, inst_u, venue.upper())] = copy.deepcopy(snap_copy)
        return reply

    # ---- 5. 拟开合约双向动态保证金率查询 (ReqQryInstrumentMarginRate) ----
    def probe_margin_rate(
        self,
        instrument_id: str,
        exchange_id: str = "",
        timeout: float | None = None,
    ) -> dict[str, Any]:
        hedge_flag = str(self.tdapi.THOST_FTDC_HF_Speculation)

        def _send(req_id: int) -> int:
            req = self.tdapi.CThostFtdcQryInstrumentMarginRateField()
            req.BrokerID = self.cfg.broker_id
            req.InvestorID = self.cfg.user_id
            req.InstrumentID = instrument_id
            req.HedgeFlag = hedge_flag
            if exchange_id:
                req.ExchangeID = exchange_id
            return self.api.ReqQryInstrumentMarginRate(req, req_id)

        return self._run_query(
            "ReqQryInstrumentMarginRate",
            _send,
            allow_empty=False,
            timeout=timeout,
            expected_instrument=instrument_id,
            expected_exchange_id=exchange_id,
            expected_hedge_flag=hedge_flag,
        )

    def OnRspQryInstrumentMarginRate(self, pInstrumentMarginRate, pRspInfo, nRequestID, bIsLast) -> None:
        now = datetime.now().astimezone()
        with self._pending_lock:
            q = self._match_pending("ReqQryInstrumentMarginRate", nRequestID)
            if q is None:
                return
            q.received_at = now
            if pRspInfo and _safe_int(pRspInfo, "ErrorID", 0) != 0:
                q.err_id = _safe_int(pRspInfo, "ErrorID", 0)
                q.err_msg = _safe_str(pRspInfo, "ErrorMsg")
                q.err = f"QRY_MARGIN_ERR({q.err_id}:{q.err_msg})"
            elif pInstrumentMarginRate is not None and not q.err:
                # 保证金率结构无 TradingDay 字段，仅核账户/BrokerID 归属
                id_err = self._verify_identity(q, pInstrumentMarginRate, require_day=False)
                if id_err:
                    q.err = id_err
                else:
                    got_inst = _safe_str(pInstrumentMarginRate, "InstrumentID")
                    got_exch = _safe_str(pInstrumentMarginRate, "ExchangeID")
                    got_hedge = _safe_str(pInstrumentMarginRate, "HedgeFlag")
                    if not got_inst or got_inst.upper() != q.expected_instrument.upper():
                        q.err = f"MARGIN_RATE_INSTRUMENT_MISMATCH:{got_inst}!={q.expected_instrument}"
                    elif q.expected_exchange_id and got_exch.upper() != q.expected_exchange_id.upper():
                        q.err = f"MARGIN_RATE_EXCHANGE_MISMATCH:{got_exch}!={q.expected_exchange_id}"
                    elif q.expected_hedge_flag and got_hedge != q.expected_hedge_flag:
                        q.err = f"MARGIN_RATE_HEDGE_MISMATCH:{got_hedge}!={q.expected_hedge_flag}"
                    else:
                        l_money = _finite_float(pInstrumentMarginRate, "LongMarginRatioByMoney")
                        l_vol = _finite_float(pInstrumentMarginRate, "LongMarginRatioByVolume")
                        s_money = _finite_float(pInstrumentMarginRate, "ShortMarginRatioByMoney")
                        s_vol = _finite_float(pInstrumentMarginRate, "ShortMarginRatioByVolume")
                        if None in (l_money, l_vol, s_money, s_vol):
                            q.err = "MARGIN_RATE_INVALID_OR_SENTINEL"
                        else:
                            q.items.append({
                                "exchange_id": got_exch,
                                "instrument_id": got_inst,
                                "hedge_flag": got_hedge,
                                "investor_range": _safe_str(pInstrumentMarginRate, "InvestorRange"),
                                "is_relative": _safe_int(pInstrumentMarginRate, "IsRelative", -1),
                                "long_margin_ratio_by_money": l_money,
                                "long_margin_ratio_by_volume": l_vol,
                                "short_margin_ratio_by_money": s_money,
                                "short_margin_ratio_by_volume": s_vol,
                            })
            if bIsLast:
                q.b_is_last = True
                q.event.set()

    # ---- 全套只读采样 + 跨查询一致性与完整性校验 ----
    def collect_snapshot(self, instruments: Iterable[str] = (), *, verify_margin: bool = False) -> dict[str, Any]:
        inst_specs: list[tuple[str, str]] = []
        for raw_item in instruments:
            s = str(raw_item or "").strip()
            if not s:
                continue
            if ":" in s:
                exch, inst = s.split(":", 1)
                inst_specs.append((inst.strip(), exch.strip()))
            else:
                inst_specs.append((s, ""))

        orders_before = self.probe_orders()
        acct = self.probe_account()
        pos = self.probe_positions()
        if verify_margin and pos["envelope"]["ok"]:
            seen_specs = {(inst.upper(), exch.upper()) for inst, exch in inst_specs}
            seen_insts = {inst.upper() for inst, exch in inst_specs if not exch}
            for row in pos["payload"]:
                if int(row.get("position", 0) or 0) <= 0:
                    continue
                h_inst = str(row.get("instrument_id", "")).strip()
                h_exch = str(row.get("exchange_id", "")).strip()
                if not h_inst:
                    continue
                if h_inst.upper() in seen_insts or (h_inst.upper(), h_exch.upper()) in seen_specs:
                    continue
                inst_specs.append((h_inst, h_exch))
                seen_specs.add((h_inst.upper(), h_exch.upper()))
        trades = self.probe_trades()
        query_rate = self.query_margin_rates if verify_margin else self.probe_margin_rate

        def _fetch_rate(inst: str, exch: str) -> dict[str, Any]:
            res = query_rate(inst, exchange_id=exch)
            if verify_margin and (not res["envelope"]["ok"] or not (res.get("payload") or [])):
                res = query_rate(inst, exchange_id=exch)
            return res

        margin_rates = [_fetch_rate(inst, exch) for inst, exch in inst_specs]
        # 复核窗口内是否出现新委托/状态变化，防止跨查询撕裂；保留前后两次查询证据
        orders_after = self.probe_orders()

        dirty = False
        if orders_before["envelope"]["ok"] and orders_after["envelope"]["ok"]:
            sig_before = [(o["order_ref"], o["order_sys_id"], o["order_status"], o["vol_traded"]) for o in orders_before["payload"]]
            sig_after = [(o["order_ref"], o["order_sys_id"], o["order_status"], o["vol_traded"]) for o in orders_after["payload"]]
            dirty = sig_before != sig_after

        incomplete_reasons: list[str] = []
        if not acct["envelope"]["ok"]:
            incomplete_reasons.append("ACCOUNT_QUERY_FAILED")
        if not pos["envelope"]["ok"]:
            incomplete_reasons.append("POSITIONS_QUERY_FAILED")
        if not orders_before["envelope"]["ok"]:
            incomplete_reasons.append("ORDERS_BEFORE_QUERY_FAILED")
        if not orders_after["envelope"]["ok"]:
            incomplete_reasons.append("ORDERS_AFTER_QUERY_FAILED")
        if not trades["envelope"]["ok"]:
            incomplete_reasons.append("TRADES_QUERY_FAILED")

        requested_instruments = [f"{exch}:{inst}" if exch else inst for inst, exch in inst_specs]
        covered_instruments: list[str] = []
        missing_instruments: list[str] = []
        if not inst_specs:
            incomplete_reasons.append("NO_INSTRUMENTS_REQUESTED")
        else:
            for (inst, exch), mr in zip(inst_specs, margin_rates):
                label = f"{exch}:{inst}" if exch else inst
                rows = mr.get("payload") or []
                if mr["envelope"]["ok"] and len(rows) > 0:
                    covered_instruments.append(label)
                else:
                    missing_instruments.append(label)
                    incomplete_reasons.append(f"MARGIN_RATE_MISSING:{label}")

        margin_reconciliation = None
        if verify_margin and acct["envelope"]["ok"] and pos["envelope"]["ok"]:
            holdings = [row for row in pos["payload"] if row["position"] > 0]
            verified = {
                (row["verified_exchange_id"].upper(), row["instrument_id"].upper(), row["hedge_flag"])
                for result in margin_rates if result["envelope"]["ok"] for row in result["payload"]
            }
            missing = sorted({
                (row["exchange_id"].upper(), row["instrument_id"].upper(), row["hedge_flag"])
                for row in holdings
            } - verified)
            margin_values = [row["use_margin"] for row in holdings]
            usage = round(sum(margin_values), 2) if all(v is not None and v >= 0 for v in margin_values) else None
            curr = acct["payload"]["curr_margin"]
            reconciled = usage is not None and curr is not None and curr >= 0 and abs(curr - usage) < 0.01
            margin_reconciliation = {
                "holdings": len(holdings), "use_margin": usage, "curr_margin": curr,
                "match": reconciled, "missing_rate_keys": missing,
            }
            if missing:
                incomplete_reasons.append("HOLDING_RATE_COVERAGE_MISSING")
            if not reconciled:
                incomplete_reasons.append("POSITION_USE_MARGIN_MISMATCH")

        if dirty:
            incomplete_reasons.append("ORDERS_CHANGED_DURING_CAPTURE")

        complete = len(incomplete_reasons) == 0
        if complete:
            snapshot_status = "COMPLETE"
        elif incomplete_reasons == ["ORDERS_CHANGED_DURING_CAPTURE"]:
            snapshot_status = "DIRTY_CHANGED"
        else:
            snapshot_status = "INCOMPLETE"

        return {
            "meta": {
                "probe_mode": "READONLY_ONLY",
                "env_name": self.cfg.env_name,
                "broker_id": self.cfg.broker_id,
                "user_id": self.cfg.user_id,
                "expected_account": self.cfg.expected_account,
                "trading_day": self.trading_day,
                "front_id": self.front_id,
                "session_id": self.session_id,
                "captured_at": datetime.now().astimezone().isoformat(),
                "requested_instruments": requested_instruments,
                "covered_instruments": covered_instruments,
                "missing_instruments": missing_instruments,
                "snapshot_dirty": dirty,
                "complete": complete,
                "snapshot_status": snapshot_status,
                "incomplete_reasons": incomplete_reasons,
                "stray_response_count": len(self._stray_responses),
            },
            "margin_reconciliation": margin_reconciliation,
            "queries": {
                "account": acct,
                "positions": pos,
                "orders_before": orders_before,
                "orders_after": orders_after,
                "trades": trades,
                "margin_rates": margin_rates,
            },
        }


def run_readonly_probe_cli(argv: list[str] | None = None, probe_cls: Any = CtpReadOnlyProbe) -> int:
    """
    只读探针 CLI（连接前强制校验显式 --env 与拟采合约列表；仅完整且无变动采样返回 0）。
    无凭据示例：
      python execution/probe_ctp_readonly.py \
        --config config/ctp_config.example.json --env simnow_readonly \
        --instruments rb2701 SHFE:au2706 --out logs/probe_out.json
    """
    parser = argparse.ArgumentParser(description="Nexus 隔离只读 CTP 探针（仅授权维护方按窗口执行）")
    parser.add_argument("--config", type=Path, required=True, help="CTP 配置文件路径")
    parser.add_argument("--env", type=str, required=True, help="显式指定已授权配置环境名（禁止回落默认）")
    parser.add_argument("--instruments", nargs="+", required=True, help="拟采样保证金率的合约列表（支持 INST 或 EXCH:INST）")
    parser.add_argument("--verify-margin", action="store_true")
    parser.add_argument("--out", type=Path, required=True, help="输出脱敏 JSON 路径")
    args = parser.parse_args(argv)

    cfg = load_probe_config(args.config, env_override=args.env)
    probe = probe_cls(cfg)
    if not probe.connect(timeout=15.0):
        print(f"连接/登录失败: {probe.last_error}")
        return 1
    try:
        raw = (
            probe.collect_snapshot(args.instruments, verify_margin=True)
            if args.verify_margin else probe.collect_snapshot(args.instruments)
        )
        sanitized = sanitize_probe_report(raw)
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(sanitized, ensure_ascii=False, indent=2), encoding="utf-8")
        meta = sanitized["meta"]
        print(
            f"只读采样已脱敏写入: {args.out} | status={meta['snapshot_status']} "
            f"| complete={meta['complete']} | reasons={meta['incomplete_reasons']}"
        )
        return 0 if meta["complete"] else 2
    finally:
        probe.release()


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(run_readonly_probe_cli())
