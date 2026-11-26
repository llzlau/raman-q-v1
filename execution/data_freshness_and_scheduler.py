"""
Module: data_freshness_and_scheduler.py
Business Role: 隔离版盘后数据新鲜度/完整性闸门 + 守护进程状态账本（区分未运行/漏跑/失败/完成并防同业务日重复触发）
Input Dependencies: pandas, fetch_commodity_spot_basis.save_and_update_database (隔离目录重定向复用)
Core Outputs: DataFreshnessReport, check_data_freshness_gate, SlotStatus, DaemonSlotLedger, run_daemon_tick
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
import datetime
from enum import Enum
import json
import os
from pathlib import Path
import sys
from typing import Any, Callable, Iterable

import pandas as pd

_PLATFORM_DIR = Path(os.environ.get("RAMAN_PLATFORM_DIR", str(Path(__file__).resolve().parents[1] / "external_platform")))
if _PLATFORM_DIR.exists() and str(_PLATFORM_DIR) not in sys.path:
    sys.path.insert(0, str(_PLATFORM_DIR))

try:
    import util_instrument_lifecycle as _lc
except ImportError:  # pragma: no cover
    _lc = None


def _norm_contract_code(sym: str, raw_contract: str, on_date_iso: str) -> str:
    s = str(sym or "").strip().upper()
    c = str(raw_contract or "").strip().upper()
    if not s or not c or c == "NAN":
        return ""
    if _lc is not None:
        norm = _lc.normalize_code(s, c, pd.Timestamp(on_date_iso))
        if norm:
            return str(norm).strip().upper()
    return c


def _norm_iso_day(val: Any) -> str:
    s = str(val or "").strip()
    if len(s) == 8 and s.isdigit():
        s = f"{s[:4]}-{s[4:6]}-{s[6:]}"
    else:
        s = s[:10]
    try:
        return datetime.datetime.strptime(s, "%Y-%m-%d").strftime("%Y-%m-%d")
    except ValueError:
        return ""


@dataclass
class DataFreshnessReport:
    ok: bool
    allow_new_risk: bool
    expected_signal_date: str
    basis_max_date: str
    missing_basis_symbols: list[str]
    stale_or_missing_contracts: list[str]
    reasons: list[str]

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)


def check_data_freshness_gate(
    basis_path: Path,
    contracts_dir: Path,
    *,
    expected_signal_date: str,
    required_symbols: Iterable[str],
    held_contracts: Iterable[tuple[str, str]] = (),
) -> DataFreshnessReport:
    """
    核查到期应有的交易日与必需品种/合约日线覆盖：
    - 基差表缺失或滞后于 expected_signal_date → 禁止新增风险；
    - expected_signal_date 当日缺少任一必需品种 → 禁止新增风险；
    - 持仓或必需品种主力合约日线缺失或滞后于 expected_signal_date → 禁止新增风险。
    """
    exp_day = _norm_iso_day(expected_signal_date)
    req_syms = sorted({str(s).strip().upper() for s in required_symbols if str(s).strip()})
    reasons: list[str] = []
    basis_max_date = ""
    missing_basis_symbols: list[str] = []
    stale_or_missing_contracts: list[str] = []
    contracts_to_check: set[tuple[str, str]] = set()
    for sym, c in held_contracts:
        norm_c = _norm_contract_code(sym, c, exp_day)
        if norm_c:
            contracts_to_check.add((str(sym).strip().upper(), norm_c))

    if not basis_path.exists():
        reasons.append(f"BASIS_FILE_MISSING:{basis_path}")
    else:
        df_b = pd.read_csv(basis_path, low_memory=False)
        if df_b.empty or "date" not in df_b.columns or "symbol" not in df_b.columns:
            reasons.append("BASIS_SCHEMA_OR_ROWS_EMPTY")
        else:
            df_b["date"] = pd.to_datetime(df_b["date"], errors="coerce").dt.strftime("%Y-%m-%d")
            df_b["symbol"] = df_b["symbol"].astype(str).str.strip().str.upper()
            valid_dates = df_b["date"].dropna()
            if valid_dates.empty:
                reasons.append("BASIS_NO_VALID_DATES")
            else:
                basis_max_date = str(valid_dates.max())
                if basis_max_date < exp_day:
                    reasons.append(f"BASIS_STALE:max={basis_max_date}<expected={exp_day}")
                on_day = df_b[df_b["date"] == exp_day]
                present_syms = set(on_day["symbol"].unique())
                missing_basis_symbols = [s for s in req_syms if s not in present_syms]
                if missing_basis_symbols:
                    reasons.append(f"BASIS_MISSING_SYMBOLS:{missing_basis_symbols}")
                if "dom_contract" in on_day.columns:
                    for _, row in on_day[on_day["symbol"].isin(req_syms)].iterrows():
                        norm_c = _norm_contract_code(str(row["symbol"]), str(row.get("dom_contract") or ""), exp_day)
                        if norm_c:
                            contracts_to_check.add((str(row["symbol"]), norm_c))

    for sym, contract in sorted(contracts_to_check):
        csv_path = contracts_dir / sym / f"{contract}.csv"
        if not csv_path.exists():
            tag = f"{sym}:{contract}:MISSING"
            stale_or_missing_contracts.append(tag)
            reasons.append(f"CONTRACT_BAR_MISSING:{sym}:{contract}")
            continue
        df_c = pd.read_csv(csv_path, usecols=["date"], dtype={"date": str}, low_memory=False)
        if df_c.empty:
            tag = f"{sym}:{contract}:EMPTY"
            stale_or_missing_contracts.append(tag)
            reasons.append(f"CONTRACT_BAR_EMPTY:{sym}:{contract}")
            continue
        c_dates = df_c["date"].map(_norm_iso_day)
        c_valid = c_dates[c_dates != ""]
        c_max = str(c_valid.max()) if not c_valid.empty else ""
        if (not c_max) or (c_max < exp_day) or (exp_day not in set(c_valid)):
            tag = f"{sym}:{contract}:STALE({c_max}<{exp_day})"
            stale_or_missing_contracts.append(tag)
            reasons.append(f"CONTRACT_BAR_STALE:{sym}:{contract}:{c_max}<{exp_day}")

    ok = len(reasons) == 0
    return DataFreshnessReport(
        ok=ok,
        allow_new_risk=ok,
        expected_signal_date=exp_day,
        basis_max_date=basis_max_date,
        missing_basis_symbols=missing_basis_symbols,
        stale_or_missing_contracts=stale_or_missing_contracts,
        reasons=reasons,
    )


class SlotStatus(str, Enum):
    NOT_RUN = "NOT_RUN"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    MISSED = "MISSED"


class DaemonSlotLedger:
    """持久化守护调度账本：按 (trading_day, slot) 落盘，跨重启防同业务日重复触发，明确区分未运行/漏跑/失败/完成。"""

    def __init__(self, state_path: Path):
        self.state_path = state_path
        self._records: dict[str, dict[str, Any]] = {}
        self._load()

    def _key(self, trading_day: str, slot: str) -> str:
        return f"{_norm_iso_day(trading_day)}|{slot}"

    def _load(self) -> None:
        if self.state_path.exists():
            raw = json.loads(self.state_path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                self._records = raw

    def _save(self) -> None:
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.state_path.with_suffix(self.state_path.suffix + ".tmp")
        tmp.write_text(json.dumps(self._records, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.replace(self.state_path)

    def get_status(self, trading_day: str, slot: str) -> SlotStatus:
        rec = self._records.get(self._key(trading_day, slot))
        if not rec:
            return SlotStatus.NOT_RUN
        return SlotStatus(rec["status"])

    def get_record(self, trading_day: str, slot: str) -> dict[str, Any]:
        rec = self._records.get(self._key(trading_day, slot))
        if not rec:
            return {"trading_day": _norm_iso_day(trading_day), "slot": slot, "status": SlotStatus.NOT_RUN.value}
        return dict(rec)

    def set_record(self, trading_day: str, slot: str, status: SlotStatus, *, at: str, detail: str = "") -> None:
        self._records[self._key(trading_day, slot)] = {
            "trading_day": _norm_iso_day(trading_day),
            "slot": slot,
            "status": status.value,
            "updated_at": at,
            "detail": detail,
        }
        self._save()


def _parse_hhmm(hhmm: str) -> tuple[int, int]:
    hh, mm = hhmm.strip().split(":", 1)
    return int(hh), int(mm)


def _result_succeeded(res: Any) -> tuple[bool, str]:
    """判定调度回调返回值是否真正成功：失败摘要、ok=False、allow_new_risk=False 或 failed>0 均不得标 COMPLETED。"""
    if res is None or res is True:
        return True, "OK"
    if res is False:
        return False, "RETURNED_FALSE"
    if hasattr(res, "ok") and isinstance(getattr(res, "ok"), bool):
        if not res.ok:
            reasons = getattr(res, "reasons", "")
            return False, f"RESULT_NOT_OK:{reasons}"
        return True, "OK"
    if isinstance(res, dict):
        if "ok" in res and not bool(res["ok"]):
            return False, f"DICT_NOT_OK:{res.get('reasons') or res.get('error') or res}"
        if "allow_new_risk" in res and not bool(res["allow_new_risk"]):
            return False, f"ALLOW_NEW_RISK_FALSE:{res.get('reasons') or res}"
        if "failed" in res and int(res.get("failed") or 0) > 0:
            return False, f"FAILED_COUNT:{res['failed']}"
        return True, "OK"
    return True, "OK"


def run_daemon_tick(
    now: datetime.datetime,
    ledger: DaemonSlotLedger,
    *,
    update_time: str = "15:15",
    trade_time: str = "09:01",
    grace_minutes: int = 5,
    update_fn: Callable[[], Any] | None = None,
    trade_fn: Callable[[], Any] | None = None,
) -> dict[str, dict[str, Any]]:
    """
    守护进程单次滴答（与现役 run_daemon 同入口语义）：
    - 周末不触发；
    - 到达目标时点且在 grace_minutes 内：仅当状态为 NOT_RUN 时触发一次；成功记 COMPLETED，异常记 FAILED；
    - 超过目标时点 + grace_minutes 且仍为 NOT_RUN：记为 MISSED（不晚点盲触发）；
    - 已为 COMPLETED / FAILED / MISSED / RUNNING 时同业务日不再重复触发。
    """
    dstr = now.strftime("%Y-%m-%d")
    now_iso = now.isoformat()
    results: dict[str, dict[str, Any]] = {}

    if now.weekday() >= 5:
        for slot in ("update", "trade"):
            results[slot] = ledger.get_record(dstr, slot)
        return results

    slots = (
        ("trade", trade_time, trade_fn),
        ("update", update_time, update_fn),
    )
    for slot_name, target_hhmm, fn in slots:
        cur = ledger.get_status(dstr, slot_name)
        th, tm = _parse_hhmm(target_hhmm)
        target_dt = now.replace(hour=th, minute=tm, second=0, microsecond=0)
        deadline_dt = target_dt + datetime.timedelta(minutes=grace_minutes)

        if cur != SlotStatus.NOT_RUN:
            results[slot_name] = ledger.get_record(dstr, slot_name)
            continue

        if now < target_dt:
            results[slot_name] = ledger.get_record(dstr, slot_name)
            continue

        if now > deadline_dt:
            ledger.set_record(
                dstr,
                slot_name,
                SlotStatus.MISSED,
                at=now_iso,
                detail=f"MISSED_WINDOW:target={target_hhmm},grace={grace_minutes}m",
            )
            results[slot_name] = ledger.get_record(dstr, slot_name)
            continue

        # 在合法窗口 [target_dt, deadline_dt] 内首次触发
        ledger.set_record(dstr, slot_name, SlotStatus.RUNNING, at=now_iso)
        try:
            res = fn() if fn is not None else None
            ok, detail = _result_succeeded(res)
            if ok:
                ledger.set_record(dstr, slot_name, SlotStatus.COMPLETED, at=now_iso, detail=detail)
            else:
                ledger.set_record(dstr, slot_name, SlotStatus.FAILED, at=now_iso, detail=detail)
        except Exception as exc:
            ledger.set_record(dstr, slot_name, SlotStatus.FAILED, at=now_iso, detail=f"{type(exc).__name__}:{exc}")
        results[slot_name] = ledger.get_record(dstr, slot_name)

    return results
