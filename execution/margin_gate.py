"""
Module: margin_gate.py
Business Role: 隔离版保证金闸门 (复用已验证的账户/逐仓 UseMargin/合约元数据/双向动态保证金率，强制身份归属、防同 ID 复入、成交后须凭新快照释放预留)
Input Dependencies: probe_ctp_readonly.py 产出的脱敏快照结构 (如 verified_margin_20261123_092508.json)
Core Outputs: MarginGateLimits, PlannedOpenOrder, MarginGate, evaluate_snapshot_dryrun
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
import json
import math
from pathlib import Path
import re
from typing import Any, Iterable


def _extract_symbol(instrument_id: str) -> str:
    m = re.match(r"([A-Za-z]+)", str(instrument_id or "").strip())
    return m.group(1).upper() if m else ""


def _is_finite(val: Any) -> bool:
    try:
        return math.isfinite(float(val))
    except (TypeError, ValueError):
        return False


def _norm_day(val: Any) -> str:
    return str(val or "").strip().replace("-", "")[:8]


@dataclass(frozen=True)
class MarginGateLimits:
    max_portfolio_margin_ratio: float = 0.50
    max_symbol_margin_ratio: float = 0.15
    use_margin_tolerance: float = 0.01


@dataclass(frozen=True)
class PlannedOpenOrder:
    instrument_id: str
    exchange_id: str
    direction: int          # +1 BUY/LONG, -1 SELL/SHORT
    lots: int
    est_price: float
    est_commission: float = 0.0
    hedge_flag: str = "1"   # "1" Speculation
    trading_day: str = ""   # 会话/计划业务日（须与运行会话或闸门上下文一致，不可全空）
    order_id: str = ""      # 委托唯一键（用于防同 ID 复入与预留释放）
    expected_env: str = ""  # 会话环境名
    expected_account: str = ""  # 会话账户身份


@dataclass
class GateDecision:
    allowed: bool
    reasons: list[str]
    instrument_id: str
    exchange_id: str
    symbol: str
    direction: int
    hedge_flag: str
    lots: int
    est_price: float
    est_commission: float
    order_id: str = ""
    volume_multiple: int | None = None
    ratio_by_money: float | None = None
    ratio_by_volume: float | None = None
    order_margin: float | None = None
    order_total_cash_need: float | None = None
    broker_equity: float = 0.0
    broker_available: float = 0.0
    broker_curr_margin: float = 0.0
    broker_frozen_already_in_available: float = 0.0
    unreflected_batch_reserved_before: float = 0.0
    effective_available_before: float = 0.0
    portfolio_margin_after: float | None = None
    portfolio_margin_ratio_after: float | None = None
    symbol_margin_after: float | None = None
    symbol_margin_ratio_after: float | None = None
    formula: str = ""

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


class MarginGate:
    """
    隔离版保证金闸门：
    - 已有占用以柜台 CurrMargin、Available 与逐仓 UseMargin 为权威依据；
    - 强制核验会话、账户、持仓与费率信封身份（env / account / trading_day），缺项一律拒开，严禁由快照补齐推断；
    - 遇已有活动单或未解释的柜台冻结时暂缓新增风险；
    - 同 order_id 禁止重复占位；仅确认零成交终态可直接释放，已有成交或未知终态须凭新柜台快照刷新后才解除预留。
    """

    def __init__(
        self,
        snapshot: dict[str, Any],
        limits: MarginGateLimits | None = None,
        *,
        session_env: str = "",
        session_account: str = "",
        session_trading_day: str = "",
        explained_frozen_amount: float = 0.0,
    ):
        self.limits = limits or MarginGateLimits()
        self.session_env = str(session_env or "").strip()
        self.session_account = str(session_account or "").strip()
        self.session_trading_day = _norm_day(session_trading_day)
        self.explained_frozen_amount = max(0.0, float(explained_frozen_amount)) if _is_finite(explained_frozen_amount) else 0.0

        self.snapshot: dict[str, Any] = {}
        self.snapshot_errors: list[str] = []
        if not _is_finite(explained_frozen_amount) or float(explained_frozen_amount) < 0.0:
            self.snapshot_errors.append("EXPLAINED_FROZEN_INVALID")
        for lname in (
            "max_port_margin_ratio",
            "max_symbol_margin_ratio",
            "min_available_cash_ratio",
            "use_margin_tolerance",
        ):
            lval = getattr(self.limits, lname, None)
            if not _is_finite(lval) or float(lval) < 0.0:
                self.snapshot_errors.append(f"LIMIT_INVALID:{lname}")
        self.captured_at: str = ""
        self.trading_day: str = ""
        self.env_name: str = ""
        self.expected_account: str = ""
        self.equity: float = 0.0
        self.available: float = 0.0
        self.curr_margin: float = 0.0
        self.frozen_total: float = 0.0
        self.holdings_count: int = 0
        self.total_lots: int = 0
        self.sum_use_margin: float = 0.0
        self.use_margin_diff: float = 0.0
        self.symbol_use_margin: dict[str, float] = {}
        self.verified_rates: dict[tuple[str, str, str], dict[str, Any]] = {}
        self._rate_diagnostics: dict[str, list[str]] = {}

        # 本轮尚未反映到柜台的占用累加器 + 逐单预留表 + 串行批次停发标记
        self.unreflected_batch_margin: float = 0.0
        self.unreflected_batch_cash: float = 0.0
        self.unreflected_symbol_margin: dict[str, float] = {}
        self._active_reservations: dict[str, tuple[str, float, float]] = {}
        self.batch_halted_reason: str = ""

        self._load_snapshot(snapshot)

    def _load_snapshot(self, snap: dict[str, Any]) -> None:
        self.snapshot = snap
        self.snapshot_errors = []
        self.symbol_use_margin = {}
        self.verified_rates = {}
        self._rate_diagnostics = {}
        self.holdings_count = 0
        self.total_lots = 0
        self.sum_use_margin = 0.0
        self.use_margin_diff = 0.0

        meta = snap.get("meta") or {}
        queries = snap.get("queries") or {}
        self.captured_at = str(meta.get("captured_at") or "").strip()
        self.env_name = str(meta.get("env_name") or "").strip()
        self.expected_account = str(meta.get("expected_account") or "").strip()
        self.trading_day = _norm_day(meta.get("trading_day"))

        if not self.env_name:
            self.snapshot_errors.append("SNAPSHOT_ENV_MISSING")
        if not self.expected_account:
            self.snapshot_errors.append("SNAPSHOT_ACCOUNT_MISSING")
        if not self.trading_day:
            self.snapshot_errors.append("SNAPSHOT_TRADING_DAY_MISSING")
        if meta.get("snapshot_dirty"):
            self.snapshot_errors.append("SNAPSHOT_DIRTY")
        if not meta.get("complete", False):
            self.snapshot_errors.append(f"SNAPSHOT_INCOMPLETE:{meta.get('incomplete_reasons', [])}")
        if self.session_env and self.env_name and self.env_name != str(self.session_env).strip():
            self.snapshot_errors.append(f"SESSION_ENV_MISMATCH:snapshot={self.env_name}!=session={self.session_env}")
        if self.session_account and self.expected_account and self.expected_account != str(self.session_account).strip():
            self.snapshot_errors.append(f"SESSION_ACCOUNT_MISMATCH:snapshot={self.expected_account}!=session={self.session_account}")
        if self.session_trading_day and self.trading_day and self.trading_day != _norm_day(self.session_trading_day):
            self.snapshot_errors.append(f"SESSION_TRADING_DAY_MISMATCH:snapshot={self.trading_day}!=session={_norm_day(self.session_trading_day)}")

        # 1. 账户查询与身份强校验
        acct_q = queries.get("account") or {}
        acct_env = acct_q.get("envelope") or {}
        acct_pay = acct_q.get("payload") or {}
        if not acct_env.get("ok") or not isinstance(acct_pay, dict) or not acct_pay:
            self.snapshot_errors.append("ACCOUNT_QUERY_NOT_OK")
        else:
            env_acct = str(acct_env.get("expected_account") or "").strip()
            env_day = _norm_day(acct_env.get("trading_day"))
            pay_acct = str(acct_pay.get("account") or "").strip()
            pay_day = _norm_day(acct_pay.get("trading_day"))
            if not env_acct or not env_day or not pay_acct or not pay_day:
                self.snapshot_errors.append("ACCOUNT_IDENTITY_MISSING")
            elif (
                (self.expected_account and (env_acct != self.expected_account or pay_acct != self.expected_account))
                or (self.trading_day and (env_day != self.trading_day or pay_day != self.trading_day))
            ):
                self.snapshot_errors.append("ACCOUNT_IDENTITY_MISMATCH")

            bal = acct_pay.get("balance")
            avail = acct_pay.get("available")
            cm = acct_pay.get("curr_margin")
            fm = acct_pay.get("frozen_margin", 0.0)
            fc = acct_pay.get("frozen_cash", 0.0)
            fcomm = acct_pay.get("frozen_commission", 0.0)
            if not all(_is_finite(v) for v in (bal, avail, cm, fm, fc, fcomm)):
                self.snapshot_errors.append("ACCOUNT_NUMERIC_INVALID")
            else:
                self.equity = float(bal)
                self.available = float(avail)
                self.curr_margin = float(cm)
                self.frozen_total = float(fm) + float(fc) + float(fcomm)
                if self.equity <= 0:
                    self.snapshot_errors.append("ACCOUNT_EQUITY_NON_POSITIVE")
                if self.frozen_total > self.explained_frozen_amount + 1e-6:
                    self.snapshot_errors.append(
                        f"UNEXPLAINED_BROKER_FROZEN:frozen={self.frozen_total:.2f}>explained={self.explained_frozen_amount:.2f}"
                    )

        # 2. 持仓查询与身份、UseMargin 对账校验
        pos_q = queries.get("positions") or {}
        pos_env = pos_q.get("envelope") or {}
        pos_rows = pos_q.get("payload")
        if not pos_env.get("ok") or not isinstance(pos_rows, list):
            self.snapshot_errors.append("POSITIONS_QUERY_NOT_OK")
        else:
            p_acct = str(pos_env.get("expected_account") or "").strip()
            p_day = _norm_day(pos_env.get("trading_day"))
            if not p_acct or not p_day:
                self.snapshot_errors.append("POSITIONS_IDENTITY_MISSING")
            elif (self.expected_account and p_acct != self.expected_account) or (
                self.trading_day and p_day != self.trading_day
            ):
                self.snapshot_errors.append("POSITIONS_IDENTITY_MISMATCH")

            self.holdings_count = len(pos_rows)
            for row in pos_rows:
                if not isinstance(row, dict):
                    self.snapshot_errors.append("POSITION_ROW_INVALID")
                    continue
                row_day = _norm_day(row.get("trading_day"))
                if not row_day or (self.trading_day and row_day != self.trading_day):
                    self.snapshot_errors.append(f"POSITION_TRADING_DAY_MISMATCH:{row.get('instrument_id')}")
                raw_pos = row.get("position", 0)
                try:
                    lots = int(raw_pos)
                except (TypeError, ValueError):
                    self.snapshot_errors.append(f"POSITION_LOTS_INVALID:{row.get('instrument_id')}")
                    continue
                um = row.get("use_margin")
                if not _is_finite(um) or float(um) < 0:
                    self.snapshot_errors.append(f"POSITION_USE_MARGIN_INVALID:{row.get('instrument_id')}")
                    continue
                um_f = float(um)
                self.total_lots += lots
                self.sum_use_margin += um_f
                sym = _extract_symbol(row.get("instrument_id", ""))
                if lots > 0 and not sym:
                    self.snapshot_errors.append(f"POSITION_SYMBOL_MISSING:{row.get('instrument_id')}")
                elif sym:
                    self.symbol_use_margin[sym] = self.symbol_use_margin.get(sym, 0.0) + um_f
            self.use_margin_diff = round(self.sum_use_margin - self.curr_margin, 6)
            if abs(self.use_margin_diff) > self.limits.use_margin_tolerance:
                self.snapshot_errors.append(
                    f"USE_MARGIN_CURR_MARGIN_MISMATCH:sum={self.sum_use_margin:.2f},curr={self.curr_margin:.2f},diff={self.use_margin_diff:.2f}"
                )

        # 3. 前后委托查询强校验：缺失、失败、身份不符或回包形状不合法一律拒开；有活动单暂缓新增风险
        for okey in ("orders_before", "orders_after"):
            oq = queries.get(okey)
            if not isinstance(oq, dict):
                self.snapshot_errors.append(f"ORDERS_QUERY_MISSING:{okey}")
                continue
            oenv = oq.get("envelope")
            opay = oq.get("payload")
            if not isinstance(oenv, dict) or not oenv.get("ok", False):
                self.snapshot_errors.append(f"ORDERS_QUERY_NOT_OK:{okey}")
                continue
            o_acct = str(oenv.get("expected_account") or "").strip()
            o_day = _norm_day(oenv.get("trading_day"))
            if not o_acct or not o_day:
                self.snapshot_errors.append(f"ORDERS_IDENTITY_MISSING:{okey}")
            elif (self.expected_account and o_acct != self.expected_account) or (
                self.trading_day and o_day != self.trading_day
            ):
                self.snapshot_errors.append(f"ORDERS_IDENTITY_MISMATCH:{okey}")
            if not isinstance(opay, list) or any(not isinstance(item, dict) for item in opay):
                self.snapshot_errors.append(f"ORDERS_PAYLOAD_INVALID:{okey}")
                continue
            for orow in opay:
                if orow.get("is_working"):
                    self.snapshot_errors.append(f"ACTIVE_WORKING_ORDERS_PRESENT:{okey}")
                    break

        # 4. 费率解析：信封缺 expected_account 或 trading_day 一律拒绝，严禁由快照推断补齐
        for entry in queries.get("margin_rates") or []:
            env = entry.get("envelope") or {}
            inst_meta = entry.get("instrument_metadata") or {}
            inst_meta_env = inst_meta.get("envelope") or {}
            inst_meta_ok = bool(inst_meta_env.get("ok", False))
            rows = entry.get("payload") or []
            verr = entry.get("verification_error") or env.get("error") or ""
            key_hint = str((rows[0].get("instrument_id") if rows else "") or "UNKNOWN").upper()
            if not env.get("ok") or not inst_meta_ok or len(rows) != 1 or verr:
                self._rate_diagnostics.setdefault(key_hint, []).append(verr or "RATE_ENTRY_NOT_OK")
                continue

            rate_acct = str(env.get("expected_account") or "").strip()
            rate_day = _norm_day(env.get("trading_day"))
            if not rate_acct or not rate_day:
                self._rate_diagnostics.setdefault(key_hint, []).append("RATE_ENVELOPE_IDENTITY_MISSING")
                continue
            meta_acct = str(inst_meta_env.get("expected_account") or "").strip()
            meta_day = _norm_day(inst_meta_env.get("trading_day"))
            if not meta_acct or not meta_day:
                self._rate_diagnostics.setdefault(key_hint, []).append("INSTRUMENT_META_IDENTITY_MISSING")
                continue
            if meta_acct != rate_acct or meta_day != rate_day:
                self._rate_diagnostics.setdefault(key_hint, []).append("INSTRUMENT_META_IDENTITY_MISMATCH")
                continue

            row = rows[0]
            inst = str(row.get("instrument_id") or "").strip().upper()
            exch = str(row.get("verified_exchange_id") or "").strip().upper()
            hedge = str(row.get("hedge_flag") or "").strip()
            is_rel = int(row.get("is_relative", -1))
            mult = int(row.get("volume_multiple", 0))
            if not inst or not exch or not hedge or mult <= 0:
                self._rate_diagnostics.setdefault(inst or "UNKNOWN", []).append("RATE_IDENTITY_OR_MULT_INVALID")
                continue
            if is_rel != 0:
                self._rate_diagnostics.setdefault(inst, []).append(f"RELATIVE_RATE_UNSUPPORTED:is_relative={is_rel}")
                continue
            lm = row.get("long_margin_ratio_by_money")
            lv = row.get("long_margin_ratio_by_volume")
            sm = row.get("short_margin_ratio_by_money")
            sv = row.get("short_margin_ratio_by_volume")
            if not all(_is_finite(v) and float(v) >= 0.0 for v in (lm, lv, sm, sv)):
                self._rate_diagnostics.setdefault(inst, []).append("RATE_NUMERIC_INVALID")
                continue
            self.verified_rates[(inst, exch, hedge)] = {
                "instrument_id": str(row["instrument_id"]).strip(),
                "verified_exchange_id": exch,
                "hedge_flag": hedge,
                "is_relative": is_rel,
                "volume_multiple": mult,
                "long_margin_ratio_by_money": float(lm),
                "long_margin_ratio_by_volume": float(lv),
                "short_margin_ratio_by_money": float(sm),
                "short_margin_ratio_by_volume": float(sv),
                "trading_day": rate_day,
                "expected_account": rate_acct,
            }

    def _pop_reservation(self, oid: str) -> bool:
        rec = self._active_reservations.pop(oid, None)
        if rec is None:
            return False
        sym, margin_amt, cash_amt = rec
        self.unreflected_batch_margin = max(0.0, round(self.unreflected_batch_margin - margin_amt, 6))
        self.unreflected_batch_cash = max(0.0, round(self.unreflected_batch_cash - cash_amt, 6))
        if sym in self.unreflected_symbol_margin:
            rem = max(0.0, round(self.unreflected_symbol_margin[sym] - margin_amt, 6))
            if rem <= 1e-6:
                self.unreflected_symbol_margin.pop(sym, None)
            else:
                self.unreflected_symbol_margin[sym] = rem
        return True

    def release_reservation(
        self,
        order_id: str,
        *,
        terminal_zero_fill: bool = False,
    ) -> tuple[bool, str]:
        """
        释放单笔预留（首版串行最小语义）：
        - 仅确认零成交且已终止（terminal_zero_fill=True，如撤单/拒单）可直接释放；
        - 部分成交、全部成交或未知终态禁止逐单解预留（也不接受任意仅改时间的快照直接释放）：
          保留原预留并结束本轮新增风险，须关闭旧批、核实原单终态与逐笔成交、重采新鲜账户与仓位后走下一批重新规划。
        """
        oid = str(order_id or "").strip()
        if oid not in self._active_reservations:
            return False, "RESERVATION_NOT_FOUND"

        if terminal_zero_fill:
            self._pop_reservation(oid)
            return True, "RELEASED_TERMINAL_ZERO_FILL"

        self.batch_halted_reason = f"BATCH_HALTED_PENDING_RECONCILE:{oid}"
        return False, "RESERVATION_HELD_REQUIRES_NEW_BATCH_REPLAN"

    def reconciliation_summary(self) -> dict[str, Any]:
        return {
            "env_name": self.env_name,
            "expected_account": self.expected_account,
            "trading_day": self.trading_day,
            "holdings": self.holdings_count,
            "total_lots": self.total_lots,
            "verified_rates_count": len(self.verified_rates),
            "broker_equity": round(self.equity, 2),
            "broker_available": round(self.available, 2),
            "broker_curr_margin": round(self.curr_margin, 2),
            "sum_use_margin": round(self.sum_use_margin, 2),
            "use_margin_diff": round(self.use_margin_diff, 2),
            "broker_frozen_already_in_available": round(self.frozen_total, 2),
            "snapshot_ok": len(self.snapshot_errors) == 0,
            "snapshot_errors": list(self.snapshot_errors),
        }

    def evaluate_open(self, order: PlannedOpenOrder, *, commit_if_allowed: bool = True) -> GateDecision:
        inst_u = str(order.instrument_id or "").strip().upper()
        exch_u = str(order.exchange_id or "").strip().upper()
        hedge = str(order.hedge_flag or "").strip()
        sym = _extract_symbol(inst_u)
        oid = str(order.order_id or "").strip()

        reasons: list[str] = list(self.snapshot_errors)
        if self.batch_halted_reason:
            reasons.append(self.batch_halted_reason)
        eff_avail_before = self.available - self.unreflected_batch_cash

        def _reject(extra: list[str], **kwargs: Any) -> GateDecision:
            return GateDecision(
                allowed=False,
                reasons=reasons + extra,
                instrument_id=order.instrument_id,
                exchange_id=order.exchange_id,
                symbol=sym,
                direction=order.direction,
                hedge_flag=hedge,
                lots=order.lots,
                est_price=order.est_price,
                est_commission=order.est_commission,
                order_id=oid,
                broker_equity=round(self.equity, 2),
                broker_available=round(self.available, 2),
                broker_curr_margin=round(self.curr_margin, 2),
                broker_frozen_already_in_available=round(self.frozen_total, 2),
                unreflected_batch_reserved_before=round(self.unreflected_batch_cash, 2),
                effective_available_before=round(eff_avail_before, 2),
                **kwargs,
            )

        # 1. 强制运行会话上下文（环境 / 账户 / 业务日）不可缺省，且与快照一致
        req_env = str(order.expected_env or self.session_env).strip()
        req_acct = str(order.expected_account or self.session_account).strip()
        req_day = _norm_day(order.trading_day or self.session_trading_day)
        if not req_env:
            return _reject(["SESSION_ENV_MISSING"])
        if not req_acct:
            return _reject(["SESSION_ACCOUNT_MISSING"])
        if not req_day:
            return _reject(["SESSION_TRADING_DAY_MISSING"])
        if req_env != self.env_name:
            return _reject([f"ENV_MISMATCH:order={req_env}!=snapshot={self.env_name}"])
        if req_acct != self.expected_account:
            return _reject([f"ACCOUNT_MISMATCH:order={req_acct}!=snapshot={self.expected_account}"])
        if req_day != self.trading_day:
            return _reject([f"TRADING_DAY_MISMATCH:order={req_day}!=snapshot={self.trading_day}"])

        # 2. 委托 ID 必填（提交占位时）且禁止同 ID 复入
        if commit_if_allowed and not oid:
            return _reject(["ORDER_ID_MISSING"])
        if oid and oid in self._active_reservations:
            return _reject([f"DUPLICATE_ORDER_ID_RESERVATION:{oid}"])

        # 3. 基础参数校验
        if order.direction not in (1, -1):
            return _reject(["INVALID_DIRECTION"])
        if not isinstance(order.lots, int) or isinstance(order.lots, bool) or order.lots <= 0:
            return _reject(["INVALID_LOTS"])
        if not _is_finite(order.est_price) or float(order.est_price) <= 0:
            return _reject(["INVALID_EST_PRICE"])
        if not _is_finite(order.est_commission) or float(order.est_commission) < 0:
            return _reject(["INVALID_EST_COMMISSION"])

        # 4. 按 (物理合约, 交易所, 投保标志) 查找已验证费率
        rate = self.verified_rates.get((inst_u, exch_u, hedge))
        if rate is None:
            same_inst = [v for (ci, _, _), v in self.verified_rates.items() if ci == inst_u]
            diag = self._rate_diagnostics.get(inst_u, [])
            if any("RATE_ENVELOPE_IDENTITY_MISSING" in d or "INSTRUMENT_META_IDENTITY" in d for d in diag):
                return _reject([f"RATE_ENVELOPE_IDENTITY_MISSING:{inst_u}"])
            if any("RELATIVE_RATE_UNSUPPORTED" in d for d in diag):
                return _reject([f"RELATIVE_RATE_UNSUPPORTED:{inst_u}"])
            if same_inst:
                exches = sorted({v["verified_exchange_id"] for v in same_inst})
                hedges = sorted({v["hedge_flag"] for v in same_inst})
                if exch_u not in exches:
                    return _reject([f"RATE_EXCHANGE_MISMATCH:got={exch_u},verified={exches}"])
                if hedge not in hedges:
                    return _reject([f"RATE_HEDGE_MISMATCH:got={hedge},verified={hedges}"])
            return _reject([f"MISSING_VERIFIED_MARGIN_RATE:{exch_u}:{inst_u}:hedge={hedge}"])

        if rate["trading_day"] != self.trading_day:
            return _reject([f"RATE_TRADING_DAY_MISMATCH:rate={rate['trading_day']}!=snapshot={self.trading_day}"])
        if rate["expected_account"] != self.expected_account:
            return _reject([f"RATE_ACCOUNT_MISMATCH:rate={rate['expected_account']}!=snapshot={self.expected_account}"])

        # 5. 方向费率选择与绝对保证金计算
        mult = rate["volume_multiple"]
        if order.direction == 1:
            r_money = rate["long_margin_ratio_by_money"]
            r_vol = rate["long_margin_ratio_by_volume"]
        else:
            r_money = rate["short_margin_ratio_by_money"]
            r_vol = rate["short_margin_ratio_by_volume"]

        if r_money + r_vol <= 0:
            return _reject(["ZERO_DIRECTION_MARGIN_RATE"])

        order_margin = (float(order.est_price) * mult * r_money + r_vol) * order.lots
        order_total_cash = order_margin + float(order.est_commission)
        formula = (
            f"({order.est_price:.4f} * {mult} * {r_money:.6f} + {r_vol:.4f}) * {order.lots} "
            f"= {order_margin:.2f}; + comm {order.est_commission:.2f} = {order_total_cash:.2f}"
        )

        # 6. 三重限额核验（不重复扣减柜台 Available 已反映的冻结）
        port_margin_after = self.curr_margin + self.unreflected_batch_margin + order_margin
        port_ratio_after = (port_margin_after / self.equity) if self.equity > 0 else float("inf")
        sym_margin_before = self.symbol_use_margin.get(sym, 0.0) + self.unreflected_symbol_margin.get(sym, 0.0)
        sym_margin_after = sym_margin_before + order_margin
        sym_ratio_after = (sym_margin_after / self.equity) if self.equity > 0 else float("inf")

        limit_reasons: list[str] = []
        if order_total_cash > eff_avail_before + 1e-6:
            limit_reasons.append(
                f"EXCEED_AVAILABLE_CASH:need={order_total_cash:.2f}>effective_available={eff_avail_before:.2f}"
            )
        if port_ratio_after > self.limits.max_portfolio_margin_ratio + 1e-9:
            limit_reasons.append(
                f"EXCEED_PORTFOLIO_MARGIN_CAP:ratio={port_ratio_after:.4f}>{self.limits.max_portfolio_margin_ratio:.4f}"
            )
        if sym_ratio_after > self.limits.max_symbol_margin_ratio + 1e-9:
            limit_reasons.append(
                f"EXCEED_SYMBOL_MARGIN_CAP:{sym}:ratio={sym_ratio_after:.4f}>{self.limits.max_symbol_margin_ratio:.4f}"
            )

        all_reasons = reasons + limit_reasons
        allowed = len(all_reasons) == 0
        reserved_before = self.unreflected_batch_cash
        if allowed and commit_if_allowed:
            self._active_reservations[oid] = (sym, order_margin, order_total_cash)
            self.unreflected_batch_margin += order_margin
            self.unreflected_batch_cash += order_total_cash
            self.unreflected_symbol_margin[sym] = self.unreflected_symbol_margin.get(sym, 0.0) + order_margin

        return GateDecision(
            allowed=allowed,
            reasons=all_reasons,
            instrument_id=order.instrument_id,
            exchange_id=order.exchange_id,
            symbol=sym,
            direction=order.direction,
            hedge_flag=hedge,
            lots=order.lots,
            est_price=float(order.est_price),
            est_commission=float(order.est_commission),
            order_id=oid,
            volume_multiple=mult,
            ratio_by_money=r_money,
            ratio_by_volume=r_vol,
            order_margin=round(order_margin, 2),
            order_total_cash_need=round(order_total_cash, 2),
            broker_equity=round(self.equity, 2),
            broker_available=round(self.available, 2),
            broker_curr_margin=round(self.curr_margin, 2),
            broker_frozen_already_in_available=round(self.frozen_total, 2),
            unreflected_batch_reserved_before=round(reserved_before, 2),
            effective_available_before=round(eff_avail_before, 2),
            portfolio_margin_after=round(port_margin_after, 2),
            portfolio_margin_ratio_after=round(port_ratio_after, 6),
            symbol_margin_after=round(sym_margin_after, 2),
            symbol_margin_ratio_after=round(sym_ratio_after, 6),
            formula=formula,
        )


def evaluate_snapshot_dryrun(
    snapshot_path: Path,
    planned_orders: Iterable[PlannedOpenOrder],
    limits: MarginGateLimits | None = None,
    *,
    session_env: str = "",
    session_account: str = "",
    session_trading_day: str = "",
) -> dict[str, Any]:
    """候选统一只读/离线 dry-run 入口：校验快照对账并逐笔输出拟开仓判定与计算依据（脱敏样本仅作 dry-run）。"""
    snap = json.loads(snapshot_path.read_text(encoding="utf-8"))
    meta = snap.get("meta") or {}
    gate = MarginGate(
        snap,
        limits=limits,
        session_env=session_env or str(meta.get("env_name") or ""),
        session_account=session_account or str(meta.get("expected_account") or ""),
        session_trading_day=session_trading_day or str(meta.get("trading_day") or ""),
    )
    decisions = [gate.evaluate_open(order, commit_if_allowed=True).as_dict() for order in planned_orders]
    return {
        "snapshot_path": str(snapshot_path),
        "reconciliation": gate.reconciliation_summary(),
        "decisions": decisions,
    }
