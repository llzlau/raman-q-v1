"""
Module: ctp_exec_adapter.py
Business Role: 隔离版具体 CTP 执行适配器（复用 CtpReadOnlyProbe 采集与校验骨架 + 预分配 OrderRef/FrontID/SessionID + 限价单提交与撤单跟踪）
Input Dependencies: probe_ctp_readonly.py, run_nexus_exec_next.py, openctp_ctp.tdapi (or mock tdapi)
Core Outputs: CtpExecutionAdapter
"""

from __future__ import annotations

from dataclasses import dataclass, field
import threading
from typing import Any, Iterable

from probe_ctp_readonly import CtpReadOnlyProbe, ProbeConfig
from run_nexus_exec_next import OrderSubmitResult


@dataclass
class _OrderSlot:
    cl_ord_id: str
    order_ref: str
    exchange_id: str
    instrument_id: str
    req_qty: int
    front_id: int
    session_id: int
    done_event: threading.Event = field(default_factory=threading.Event)
    order_sys_id: str = ""
    raw_order_sys_id: str = ""
    status: str = "SUBMITTED"
    status_msg: str = ""
    traded_qty: int = 0
    reported_traded_qty: int = 0
    trade_conflict: bool = False


class CtpExecutionAdapter(CtpReadOnlyProbe):
    """
    隔离版具体 CTP 执行适配器：
    - 继承 CtpReadOnlyProbe，复用账户/持仓/全量委托/逐笔成交/已绑定交易所动态保证金率查询；
    - 提供 reserve_order_identity() 在落盘本地意图前预分配 (FrontID, SessionID, OrderRef)，
      保证“提交前到返回之间崩溃”仍可按柜台原单标识回查；
    - 仅在显式 allow_live_order=True 时开放 submit_order_and_wait，默认禁止发单。
    """

    def __init__(
        self,
        cfg: ProbeConfig,
        *,
        instruments: Iterable[str] = (),
        allow_live_order: bool = False,
        tdapi_mod: Any = None,
        api_factory: Any = None,
    ):
        super().__init__(cfg, tdapi_mod=tdapi_mod, api_factory=api_factory)
        self.instruments = list(instruments)
        self.allow_live_order = bool(allow_live_order)
        self._order_lock = threading.Lock()
        self._order_ref_seq = 1
        self._slots: dict[str, _OrderSlot] = {}
        self._seen_trades: dict[str, tuple[int, float]] = {}

    def _make_spi(self) -> Any:
        base = getattr(self.tdapi, "CThostFtdcTraderSpi", None)
        if base is None:
            return self
        outer = self
        readonly_spi = super()._make_spi()

        class _ExecSpiAdapter(type(readonly_spi)):
            def OnRspOrderInsert(self, pInputOrder, pRspInfo, nRequestID, bIsLast):
                outer.OnRspOrderInsert(pInputOrder, pRspInfo, nRequestID, bIsLast)

            def OnErrRtnOrderInsert(self, pInputOrder, pRspInfo):
                outer.OnErrRtnOrderInsert(pInputOrder, pRspInfo)

            def OnRspOrderAction(self, pInputOrderAction, pRspInfo, nRequestID, bIsLast):
                outer.OnRspOrderAction(pInputOrderAction, pRspInfo, nRequestID, bIsLast)

            def OnErrRtnOrderAction(self, pOrderAction, pRspInfo):
                outer.OnErrRtnOrderAction(pOrderAction, pRspInfo)

            def OnRtnOrder(self, pOrder):
                outer.OnRtnOrder(pOrder)

            def OnRtnTrade(self, pTrade):
                outer.OnRtnTrade(pTrade)

        return _ExecSpiAdapter()

    def OnRspUserLogin(self, pRspUserLogin, pRspInfo, nRequestID, bIsLast) -> None:
        if pRspInfo is None or int(getattr(pRspInfo, "ErrorID", 0)) == 0:
            try:
                raw_max = str(getattr(pRspUserLogin, "MaxOrderRef", "") or "0").strip() or "0"
                with self._order_lock:
                    self._order_ref_seq = max(self._order_ref_seq, int(raw_max) + 1)
            except ValueError:
                pass
        super().OnRspUserLogin(pRspUserLogin, pRspInfo, nRequestID, bIsLast)

    def reserve_order_identity(self) -> tuple[int, int, str]:
        """在写本地 WAL 意图前预分配单调递增 OrderRef，绑定当前会话 FrontID/SessionID。"""
        with self._order_lock:
            ref = str(self._order_ref_seq)
            self._order_ref_seq += 1
            return int(self.front_id or 0), int(self.session_id or 0), ref

    def fetch_snapshot(self) -> dict[str, Any]:
        return self.collect_snapshot(self.instruments, verify_margin=True)

    def _send_single_cancel(self, slot: _OrderSlot) -> int:
        """超时后复用单次确认撤单路径（ReqOrderAction Delete），保留原始右对齐 OrderSysID，不盲目假设已撤。"""
        req = self.tdapi.CThostFtdcInputOrderActionField()
        req.BrokerID = self.cfg.broker_id
        req.InvestorID = self.cfg.user_id
        req.ExchangeID = slot.exchange_id
        req.InstrumentID = slot.instrument_id
        if slot.raw_order_sys_id:
            req.OrderSysID = slot.raw_order_sys_id
        else:
            req.FrontID = slot.front_id
            req.SessionID = slot.session_id
            req.OrderRef = slot.order_ref
        req.ActionFlag = self.tdapi.THOST_FTDC_AF_Delete
        return int(self.api.ReqOrderAction(req, self._next_req_id()))

    def submit_order_and_wait(
        self,
        *,
        cl_ord_id: str,
        instrument_id: str,
        exchange_id: str,
        direction: int,
        offset_flag: str,
        qty: int,
        limit_price: float,
        order_ref: str = "",
        timeout: float = 8.0,
        cancel_timeout: float = 5.0,
    ) -> OrderSubmitResult:
        if not self.allow_live_order:
            raise RuntimeError("CTP_ADAPTER_READONLY_MODE: allow_live_order=False 禁止发单")
        if self.api is None:
            raise RuntimeError("CTP_ADAPTER_NOT_CONNECTED")

        if order_ref:
            fid, sid, ref = int(self.front_id or 0), int(self.session_id or 0), str(order_ref).strip()
        else:
            fid, sid, ref = self.reserve_order_identity()

        slot = _OrderSlot(
            cl_ord_id=cl_ord_id,
            order_ref=ref,
            exchange_id=exchange_id,
            instrument_id=instrument_id,
            req_qty=int(qty),
            front_id=fid,
            session_id=sid,
        )
        with self._order_lock:
            self._slots[ref] = slot

        req = self.tdapi.CThostFtdcInputOrderField()
        req.BrokerID = self.cfg.broker_id
        req.InvestorID = self.cfg.user_id
        req.UserID = self.cfg.user_id
        req.ExchangeID = exchange_id
        req.InstrumentID = instrument_id
        req.OrderRef = ref
        req.Direction = self.tdapi.THOST_FTDC_D_Buy if direction > 0 else self.tdapi.THOST_FTDC_D_Sell

        exch_u = exchange_id.upper()
        if offset_flag == "OPEN":
            req.CombOffsetFlag = self.tdapi.THOST_FTDC_OF_Open
        elif offset_flag == "CLOSE_TODAY":
            req.CombOffsetFlag = self.tdapi.THOST_FTDC_OF_CloseToday if exch_u in ("SHFE", "INE") else self.tdapi.THOST_FTDC_OF_Close
        elif offset_flag == "CLOSE_YD":
            req.CombOffsetFlag = self.tdapi.THOST_FTDC_OF_CloseYesterday if exch_u in ("SHFE", "INE") else self.tdapi.THOST_FTDC_OF_Close
        else:
            req.CombOffsetFlag = self.tdapi.THOST_FTDC_OF_Close

        req.CombHedgeFlag = self.tdapi.THOST_FTDC_HF_Speculation
        req.OrderPriceType = self.tdapi.THOST_FTDC_OPT_LimitPrice
        req.LimitPrice = float(limit_price)
        req.VolumeTotalOriginal = int(qty)
        req.TimeCondition = self.tdapi.THOST_FTDC_TC_GFD
        req.VolumeCondition = self.tdapi.THOST_FTDC_VC_AV
        req.MinVolume = 1
        req.ContingentCondition = self.tdapi.THOST_FTDC_CC_Immediately
        req.ForceCloseReason = self.tdapi.THOST_FTDC_FCC_NotForceClose
        req.IsAutoSuspend = 0

        rc = int(self.api.ReqOrderInsert(req, self._next_req_id()))
        if rc != 0:
            slot.status = "REJECTED"
            slot.status_msg = f"REQ_INSERT_RC({rc})"
            slot.done_event.set()
        else:
            done = slot.done_event.wait(timeout)
            if not done:
                # 提交后超时：必须显式发出单次撤单并等待终态确认；未确认终态一律标 CANCEL_UNCONFIRMED 保锁
                cancel_rc = self._send_single_cancel(slot)
                cancel_done = slot.done_event.wait(cancel_timeout) if cancel_rc == 0 else False
                if not cancel_done:
                    slot.status = "CANCEL_UNCONFIRMED"
                    slot.status_msg = (
                        f"{slot.status_msg};" if slot.status_msg else ""
                    ) + f"ORDER_TIMEOUT_CANCEL_UNCONFIRMED(cancel_rc={cancel_rc})"

        with self._order_lock:
            final_state = "PARTIAL_UNKNOWN" if slot.trade_conflict else slot.status
            return OrderSubmitResult(
                cl_ord_id=cl_ord_id,
                state=final_state,
                front_id=slot.front_id,
                session_id=slot.session_id,
                order_ref=slot.order_ref,
                order_sys_id=slot.order_sys_id,
                filled_qty=slot.traded_qty,
                detail=slot.status_msg,
            )

    def OnRspOrderInsert(self, pInputOrder, pRspInfo, nRequestID, bIsLast) -> None:
        if pInputOrder is None:
            return
        ref = str(getattr(pInputOrder, "OrderRef", "") or "").strip()
        with self._order_lock:
            slot = self._slots.get(ref)
            if slot is not None and pRspInfo and int(getattr(pRspInfo, "ErrorID", 0)) != 0:
                slot.status = "REJECTED"
                slot.status_msg = f"RSP_ERR({pRspInfo.ErrorID}:{getattr(pRspInfo, 'ErrorMsg', '')})"
                slot.done_event.set()

    def OnErrRtnOrderInsert(self, pInputOrder, pRspInfo) -> None:
        self.OnRspOrderInsert(pInputOrder, pRspInfo, 0, True)

    def OnRspOrderAction(self, pInputOrderAction, pRspInfo, nRequestID, bIsLast) -> None:
        if pInputOrderAction is None:
            return
        ref = str(getattr(pInputOrderAction, "OrderRef", "") or "").strip()
        with self._order_lock:
            slot = self._slots.get(ref)
            if slot is not None and pRspInfo and int(getattr(pRspInfo, "ErrorID", 0)) != 0:
                slot.status_msg = f"CANCEL_RSP_ERR({pRspInfo.ErrorID}:{getattr(pRspInfo, 'ErrorMsg', '')})"

    def OnErrRtnOrderAction(self, pOrderAction, pRspInfo) -> None:
        self.OnRspOrderAction(pOrderAction, pRspInfo, 0, True)

    def OnRtnOrder(self, pOrder) -> None:
        if pOrder is None:
            return
        ref = str(getattr(pOrder, "OrderRef", "") or "").strip()
        with self._order_lock:
            slot = self._slots.get(ref)
            if slot is None:
                return
            raw_sys_id = str(getattr(pOrder, "OrderSysID", "") or "")
            if raw_sys_id.strip():
                slot.raw_order_sys_id = raw_sys_id
                slot.order_sys_id = raw_sys_id.strip()
            slot.status_msg = str(getattr(pOrder, "StatusMsg", "") or "")
            slot.reported_traded_qty = max(slot.reported_traded_qty, int(getattr(pOrder, "VolumeTraded", 0) or 0))
            st = str(getattr(pOrder, "OrderStatus", "") or "")
            if st == str(self.tdapi.THOST_FTDC_OST_AllTraded):
                slot.status = "ALL_TRADED"
                if (not slot.trade_conflict) and slot.traded_qty >= max(slot.reported_traded_qty, slot.req_qty):
                    slot.done_event.set()
            elif st == str(self.tdapi.THOST_FTDC_OST_Canceled):
                slot.status = "CANCELED"
                if (not slot.trade_conflict) and slot.traded_qty >= slot.reported_traded_qty:
                    slot.done_event.set()

    def OnRtnTrade(self, pTrade) -> None:
        if pTrade is None:
            return
        ref = str(getattr(pTrade, "OrderRef", "") or "").strip()
        qty = int(getattr(pTrade, "Volume", 0) or 0)
        px = float(getattr(pTrade, "Price", 0.0) or 0.0)
        tid = str(getattr(pTrade, "TradeID", "") or "").strip()
        exch = str(getattr(pTrade, "ExchangeID", "") or "").strip()
        t_dir = str(getattr(pTrade, "Direction", "") or "").strip()
        t_off = str(getattr(pTrade, "OffsetFlag", "") or "").strip()
        with self._order_lock:
            slot = self._slots.get(ref)
            if slot is None:
                return
            tkey = f"{exch or slot.exchange_id}|{tid}|{t_dir}|{t_off}" if tid else ""
            if tkey and tkey in self._seen_trades:
                pq, ppx = self._seen_trades[tkey]
                if pq == qty and abs(ppx - px) <= 1e-8:
                    return
                slot.trade_conflict = True
                slot.status_msg = f"TRADE_CONFLICT:{tkey}"
                return
            if tkey:
                self._seen_trades[tkey] = (qty, px)
            slot.traded_qty += qty
            if (not slot.trade_conflict) and slot.status == "ALL_TRADED" and slot.traded_qty >= max(slot.reported_traded_qty, slot.req_qty):
                slot.done_event.set()
            elif (not slot.trade_conflict) and slot.status == "CANCELED" and slot.traded_qty >= slot.reported_traded_qty:
                slot.done_event.set()
