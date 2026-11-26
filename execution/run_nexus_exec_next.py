"""
Module: run_nexus_exec_next.py
Business Role: Nexus 隔离版带仓执行入口（默认只读计划；实发需显式环境与账户唯一写入锁；串行先平->重查->闸门后开；部分成交/撤单未知重启零重单与人工签收）
Input Dependencies: margin_gate.py (已封板), data_freshness_and_scheduler.py
Core Outputs: AccountSingleWriterLock, ExecutionStateStore, NexusExecutionRunner, run_exec_cli
"""

from __future__ import annotations

import argparse
import contextlib
from dataclasses import asdict, dataclass, field
from datetime import datetime
import json
import math
import os
from pathlib import Path
import sqlite3
import threading
from typing import Any, Callable, Protocol

from data_freshness_and_scheduler import DataFreshnessReport, check_data_freshness_gate
from margin_gate import MarginGate, MarginGateLimits, PlannedOpenOrder
from util_l1_and_plan import compute_l1_limit_price, fetch_live_l1_quotes, get_symbol_tick, resolve_cross_ticks


_PROC_WRITER_LOCK_GUARD = threading.Lock()
_PROC_WRITER_LOCKS: dict[str, threading.Lock] = {}


class AccountSingleWriterLock:
    """
    同账户唯一写入者互斥锁（进程内线程锁 + 跨进程文件锁）：
    - 锁文件沿用 `.acct_{safe_acct}.cycle.lock` 命名，与现役 `util_risk_resilience.AccountExclusiveLock` 同格式；
    - 仅当 `lock_dir` 与现役指向同一目录时才与现役共用互斥；隔离目录测试下仅作隔离沙盒内互斥。
    """

    def __init__(self, lock_dir: Path, env_name: str, account: str):
        safe_env = "".join(ch if ch.isalnum() or ch in "-_" else "_" for ch in str(env_name))
        safe_acct = "".join(ch if ch.isalnum() or ch in "-_" else "_" for ch in str(account))
        self.key = f"{safe_env}__{safe_acct}"
        self.lock_file = lock_dir / f".acct_{safe_acct}.cycle.lock"
        self._mem_lock: threading.Lock | None = None
        self._fh = None

    def acquire(self) -> bool:
        with _PROC_WRITER_LOCK_GUARD:
            lk = _PROC_WRITER_LOCKS.setdefault(self.key, threading.Lock())
        if not lk.acquire(blocking=False):
            return False
        self._mem_lock = lk
        fh = None
        try:
            self.lock_file.parent.mkdir(parents=True, exist_ok=True)
            fh = open(self.lock_file, "a+b")
            fh.seek(0)
            if os.path.getsize(self.lock_file) == 0:
                fh.write(b"0")
                fh.flush()
            fh.seek(0)
            if os.name == "nt":
                import msvcrt
                msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            self._fh = fh
            return True
        except OSError:
            if fh is not None:
                try:
                    fh.close()
                except OSError:
                    pass
            self._mem_lock.release()
            self._mem_lock = None
            return False

    def release(self) -> None:
        if self._fh is not None:
            try:
                self._fh.seek(0)
                if os.name == "nt":
                    import msvcrt
                    msvcrt.locking(self._fh.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl
                    fcntl.flock(self._fh.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
            finally:
                self._fh.close()
                self._fh = None
        if self._mem_lock is not None:
            try:
                self._mem_lock.release()
            finally:
                self._mem_lock = None


class ExecutionStateStore:
    """最小 SQLite WAL 本地持久状态：提交前委托意图、原单标识、保护锁与人工签收审计。"""

    def __init__(self, db_path: Path):
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    @contextlib.contextmanager
    def _conn(self):
        con = sqlite3.connect(str(self.db_path), timeout=5.0)
        con.row_factory = sqlite3.Row
        con.execute("PRAGMA journal_mode=WAL;")
        try:
            yield con
            con.commit()
        except Exception:
            con.rollback()
            raise
        finally:
            con.close()

    def _init_db(self) -> None:
        with self._conn() as con:
            con.execute(
                """
                CREATE TABLE IF NOT EXISTS order_intents (
                    cl_ord_id TEXT PRIMARY KEY,
                    batch_id TEXT NOT NULL,
                    env_name TEXT NOT NULL,
                    account TEXT NOT NULL,
                    trading_day TEXT NOT NULL,
                    instrument_id TEXT NOT NULL,
                    exchange_id TEXT NOT NULL,
                    direction INTEGER NOT NULL,
                    offset_flag TEXT NOT NULL,
                    req_qty INTEGER NOT NULL,
                    limit_price REAL NOT NULL,
                    state TEXT NOT NULL,
                    front_id INTEGER DEFAULT 0,
                    session_id INTEGER DEFAULT 0,
                    order_ref TEXT DEFAULT '',
                    order_sys_id TEXT DEFAULT '',
                    filled_qty INTEGER DEFAULT 0,
                    detail TEXT DEFAULT '',
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """
            )
            con.execute(
                """
                CREATE TABLE IF NOT EXISTS protection_lock (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    locked INTEGER NOT NULL,
                    reason TEXT NOT NULL,
                    pending_orders_json TEXT NOT NULL,
                    operator TEXT DEFAULT '',
                    signed_at TEXT DEFAULT '',
                    signoff_note TEXT DEFAULT '',
                    updated_at TEXT NOT NULL
                )
                """
            )

    def record_intent_before_submit(self, intent: dict[str, Any]) -> bool:
        """提交前幂等写入委托意图；若 cl_ord_id 已存在返回 False（跨重启防重）。"""
        now = datetime.now().astimezone().isoformat()
        with self._conn() as con:
            cur = con.execute("SELECT 1 FROM order_intents WHERE cl_ord_id = ?", (intent["cl_ord_id"],))
            if cur.fetchone() is not None:
                return False
            con.execute(
                """
                INSERT INTO order_intents (
                    cl_ord_id, batch_id, env_name, account, trading_day,
                    instrument_id, exchange_id, direction, offset_flag,
                    req_qty, limit_price, state, front_id, session_id,
                    order_ref, order_sys_id, filled_qty, detail, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    intent["cl_ord_id"],
                    intent["batch_id"],
                    intent["env_name"],
                    intent["account"],
                    intent["trading_day"],
                    intent["instrument_id"],
                    intent["exchange_id"],
                    int(intent["direction"]),
                    intent["offset_flag"],
                    int(intent["req_qty"]),
                    float(intent["limit_price"]),
                    "PENDING_SUBMIT",
                    int(intent.get("front_id", 0)),
                    int(intent.get("session_id", 0)),
                    str(intent.get("order_ref", "")),
                    str(intent.get("order_sys_id", "")),
                    0,
                    "",
                    now,
                    now,
                ),
            )
            return True

    def update_intent(
        self,
        cl_ord_id: str,
        *,
        state: str,
        front_id: int | None = None,
        session_id: int | None = None,
        order_ref: str | None = None,
        order_sys_id: str | None = None,
        filled_qty: int | None = None,
        detail: str | None = None,
    ) -> None:
        now = datetime.now().astimezone().isoformat()
        fields = ["state = ?", "updated_at = ?"]
        vals: list[Any] = [state, now]
        for col, v in (
            ("front_id", front_id),
            ("session_id", session_id),
            ("order_ref", order_ref),
            ("order_sys_id", order_sys_id),
            ("filled_qty", filled_qty),
            ("detail", detail),
        ):
            if v is not None:
                fields.append(f"{col} = ?")
                vals.append(v)
        vals.append(cl_ord_id)
        with self._conn() as con:
            con.execute(f"UPDATE order_intents SET {', '.join(fields)} WHERE cl_ord_id = ?", vals)

    def list_unresolved_intents(self) -> list[dict[str, Any]]:
        terminal = ("ALL_TRADED", "CANCELED", "REJECTED", "RECONCILED_MANUAL")
        with self._conn() as con:
            rows = con.execute(
                f"SELECT * FROM order_intents WHERE state NOT IN ({','.join('?' for _ in terminal)}) ORDER BY created_at",
                terminal,
            ).fetchall()
            return [dict(r) for r in rows]

    def get_lock(self) -> dict[str, Any]:
        with self._conn() as con:
            row = con.execute("SELECT * FROM protection_lock WHERE id = 1").fetchone()
            if row is None:
                return {"locked": False, "reason": "", "pending_orders": [], "operator": "", "signed_at": "", "signoff_note": ""}
            d = dict(row)
            return {
                "locked": bool(d["locked"]),
                "reason": d["reason"],
                "pending_orders": json.loads(d["pending_orders_json"] or "[]"),
                "operator": d["operator"],
                "signed_at": d["signed_at"],
                "signoff_note": d["signoff_note"],
                "updated_at": d["updated_at"],
            }

    def set_lock(self, reason: str, pending_orders: list[dict[str, Any]]) -> None:
        now = datetime.now().astimezone().isoformat()
        with self._conn() as con:
            con.execute(
                """
                INSERT INTO protection_lock (id, locked, reason, pending_orders_json, operator, signed_at, signoff_note, updated_at)
                VALUES (1, 1, ?, ?, '', '', '', ?)
                ON CONFLICT(id) DO UPDATE SET
                    locked = 1,
                    reason = excluded.reason,
                    pending_orders_json = excluded.pending_orders_json,
                    operator = '',
                    signed_at = '',
                    signoff_note = '',
                    updated_at = excluded.updated_at
                """,
                (reason, json.dumps(pending_orders, ensure_ascii=False), now),
            )

    def operator_signoff_unlock(
        self,
        *,
        operator: str,
        verified_order_ids: list[str],
        note: str,
        broker_snapshot: dict[str, Any] | None = None,
        expected_env: str = "",
        expected_account: str = "",
        expected_trading_day: str = "",
    ) -> tuple[bool, str]:
        """
        人工显式签收清锁：
        - 活动单为零不足以清锁；无柜台原单终态、逐笔成交与实仓证据一律拒清锁；
        - 必须传入同环境/同账户/同交易日完整柜台快照，逐一核实全部待查原单已达终态且成交量与逐笔成交一致。
        """
        op = str(operator or "").strip()
        nt = str(note or "").strip()
        if not op or not nt:
            return False, "SIGNOFF_OPERATOR_OR_NOTE_MISSING"
        lock = self.get_lock()
        if not lock["locked"]:
            return True, "ALREADY_UNLOCKED"
        if not isinstance(broker_snapshot, dict):
            return False, "SIGNOFF_BROKER_SNAPSHOT_REQUIRED"

        meta = broker_snapshot.get("meta") or {}
        queries = broker_snapshot.get("queries") or {}
        if meta.get("snapshot_dirty") or not meta.get("complete", False):
            return False, "SIGNOFF_BROKER_SNAPSHOT_INCOMPLETE"
        snap_env = str(meta.get("env_name") or "").strip()
        snap_acct = str(meta.get("expected_account") or "").strip()
        snap_day = str(meta.get("trading_day") or "").replace("-", "")[:8]
        exp_env = str(expected_env or "").strip()
        exp_acct = str(expected_account or "").strip()
        exp_day = str(expected_trading_day or "").replace("-", "")[:8]
        if not snap_env or not snap_acct or not snap_day or not exp_env or not exp_acct or not exp_day:
            return False, "SIGNOFF_IDENTITY_MISSING"
        if snap_env != exp_env or snap_acct != exp_acct or snap_day != exp_day:
            return False, "SIGNOFF_IDENTITY_MISMATCH"

        for qk in ("account", "positions", "orders_after", "trades"):
            qobj = queries.get(qk)
            if not isinstance(qobj, dict) or not (qobj.get("envelope") or {}).get("ok", False):
                return False, f"SIGNOFF_QUERY_NOT_OK:{qk}"

        broker_orders = queries["orders_after"].get("payload")
        broker_trades = queries["trades"].get("payload")
        broker_positions = queries["positions"].get("payload")
        if not isinstance(broker_orders, list) or not isinstance(broker_trades, list) or not isinstance(broker_positions, list):
            return False, "SIGNOFF_PAYLOAD_INVALID"

        required_ids = {str(p.get("cl_ord_id", "")).strip() for p in lock["pending_orders"] if p.get("cl_ord_id")}
        verified_set = {str(x).strip() for x in verified_order_ids if str(x).strip()}
        missing = sorted(required_ids - verified_set)
        if missing:
            return False, f"SIGNOFF_UNVERIFIED_ORDERS:{missing}"

        # 逐单核对柜台原单终态与逐笔成交一致性
        with self._conn() as con:
            intent_rows = {
                r["cl_ord_id"]: dict(r)
                for r in con.execute("SELECT * FROM order_intents").fetchall()
            }

        evidence_summary: list[dict[str, Any]] = []
        for oid in sorted(required_ids):
            intent = intent_rows.get(oid)
            if intent is None:
                return False, f"SIGNOFF_LOCAL_INTENT_MISSING:{oid}"
            matched_ord = next(
                (
                    o
                    for o in broker_orders
                    if (intent["order_sys_id"] and o.get("order_sys_id") == intent["order_sys_id"])
                    or (
                        intent["order_ref"]
                        and o.get("order_ref") == intent["order_ref"]
                        and int(o.get("front_id", 0)) == int(intent["front_id"])
                        and int(o.get("session_id", 0)) == int(intent["session_id"])
                    )
                ),
                None,
            )
            if matched_ord is None or not matched_ord.get("is_terminal") or matched_ord.get("is_working"):
                return False, f"SIGNOFF_BROKER_ORDER_NOT_TERMINAL:{oid}"
            matched_trades = [
                t
                for t in broker_trades
                if (matched_ord.get("order_sys_id") and t.get("order_sys_id") == matched_ord.get("order_sys_id"))
                or (matched_ord.get("order_ref") and t.get("order_ref") == matched_ord.get("order_ref"))
            ]
            trades_qty = sum(int(t.get("volume", 0)) for t in matched_trades)
            ord_traded = int(matched_ord.get("vol_traded", 0))
            if trades_qty != ord_traded:
                return False, f"SIGNOFF_TRADE_VOLUME_MISMATCH:{oid}:trades={trades_qty}!=order={ord_traded}"

            # 核对同账户、交易所、物理合约、方向与交易日的实仓证据
            intent_exch = str(intent["exchange_id"]).strip().upper()
            intent_inst = str(intent["instrument_id"]).strip().upper()
            intent_dir = int(intent["direction"])
            intent_off = str(intent["offset_flag"]).strip().upper()
            expected_pos_dir = intent_dir if intent_off == "OPEN" else -intent_dir
            matched_pos_rows = [
                p
                for p in broker_positions
                if str(p.get("instrument_id", "")).strip().upper() == intent_inst
                and str(p.get("exchange_id", "")).strip().upper() == intent_exch
                and _pos_direction(p) == expected_pos_dir
                and str(p.get("trading_day", "")).replace("-", "")[:8] == exp_day
            ]
            got_pos_qty = sum(int(p.get("position", 0)) for p in matched_pos_rows)
            if intent_off == "OPEN" and ord_traded > 0 and got_pos_qty < ord_traded:
                return False, f"SIGNOFF_POSITION_MISMATCH:{oid}:got={got_pos_qty}<filled={ord_traded}"

            evidence_summary.append(
                {
                    "cl_ord_id": oid,
                    "order_sys_id": matched_ord.get("order_sys_id", ""),
                    "order_status": matched_ord.get("order_status", ""),
                    "vol_traded": ord_traded,
                    "trades_qty": trades_qty,
                    "verified_position_qty": got_pos_qty,
                    "positions_count": len(broker_positions),
                    "captured_at": meta.get("captured_at", ""),
                }
            )

        now = datetime.now().astimezone().isoformat()
        with self._conn() as con:
            for oid in sorted(required_ids):
                con.execute(
                    "UPDATE order_intents SET state = 'RECONCILED_MANUAL', detail = ?, updated_at = ? WHERE cl_ord_id = ?",
                    (f"SIGNOFF:{op}:{nt}", now, oid),
                )
            con.execute(
                """
                UPDATE protection_lock
                SET locked = 0, pending_orders_json = ?, operator = ?, signed_at = ?, signoff_note = ?, updated_at = ?
                WHERE id = 1
                """,
                (json.dumps(evidence_summary, ensure_ascii=False), op, now, nt, now),
            )
        return True, "UNLOCKED_BY_OPERATOR_SIGNOFF"


@dataclass(frozen=True)
class SingleCloseGuard:
    """首笔计划内减仓硬门禁：强制仅允许指定物理合约与方向的单笔平仓、限手数（默认 1 手）、零开仓，并记录发单参考盘口。"""
    instrument_id: str
    direction: int          # +1 买平空仓, -1 卖平多仓
    max_lots: int = 1
    limit_price: float | None = None  # 若提供则覆盖被平旧合约的到时有效报价
    quote_snapshot: dict[str, Any] | None = None  # {"bid1", "ask1", "last_price", "quoted_at", ...}


@dataclass
class TargetSpec:
    instrument_id: str
    exchange_id: str
    signed_lots: int        # +N 多, -N 空, 0 有效空目标
    est_price: float
    est_commission: float = 0.0
    hedge_flag: str = "1"
    ref_price: float = 0.0


@dataclass
class OrderSubmitResult:
    cl_ord_id: str
    state: str              # ALL_TRADED | CANCELED | REJECTED | PARTIAL_UNKNOWN | CANCEL_UNCONFIRMED
    front_id: int = 0
    session_id: int = 0
    order_ref: str = ""
    order_sys_id: str = ""
    filled_qty: int = 0
    detail: str = ""


class BrokerExecutionAdapter(Protocol):
    def fetch_snapshot(self) -> dict[str, Any]: ...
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
    ) -> OrderSubmitResult: ...


def _pos_direction(row: dict[str, Any]) -> int:
    pdir = str(row.get("posi_direction", "")).strip().upper()
    return 1 if pdir in ("2", "LONG", "+1", "1") else -1


def _build_close_and_open_legs(
    positions: list[dict[str, Any]],
    targets: dict[str, TargetSpec] | None,
    *,
    signal_valid: bool,
    authorized_symbols: set[str],
) -> tuple[list[dict[str, Any]], list[TargetSpec], list[str]]:
    """
    按物理合约、方向与今昨可平桶生成串行两段式计划：
    - 无效信号（signal_valid=False 或 targets is None）：零委托；
    - 有效空目标（targets[sym].signed_lots == 0）：仅在授权范围内生成平仓腿；
    - 有旧仓且需减/反手/换合约：先拆 CLOSE_YD / CLOSE_TODAY 平仓腿，再留开仓腿到 Phase 3。
    """
    if not signal_valid or targets is None:
        return [], [], ["SIGNAL_INVALID_ZERO_ORDERS"]

    notes: list[str] = []
    close_legs: list[dict[str, Any]] = []
    open_specs: list[TargetSpec] = []

    for sym, spec in sorted(targets.items()):
        sym_key = str(sym).strip().upper()
        inst_sym = "".join(ch for ch in str(spec.instrument_id) if ch.isalpha()).upper()
        spec_sym = str(getattr(spec, "symbol", "") or "").strip().upper()
        if (spec_sym and spec_sym != sym_key) or (inst_sym and inst_sym != sym_key):
            notes.append(f"PLAN_SYMBOL_CONTRACT_MISMATCH:{sym_key}:{spec.instrument_id}")
            return [], [], notes

    # 按物理合约汇总当前持仓（不拿净手数掩盖双向或跨合约）
    held_by_sym: dict[str, list[dict[str, Any]]] = {}
    for row in positions:
        qty = int(row.get("position", 0))
        if qty <= 0:
            continue
        inst = str(row.get("instrument_id", "")).strip()
        sym = "".join(ch for ch in inst if ch.isalpha()).upper()
        held_by_sym.setdefault(sym, []).append(row)

    for sym, rows in sorted(held_by_sym.items()):
        if sym not in authorized_symbols:
            notes.append(f"UNAUTHORIZED_HOLDING_SKIPPED:{sym}")
            continue
        tgt = targets.get(sym)
        tgt_signed = tgt.signed_lots if tgt is not None else 0
        tgt_inst = tgt.instrument_id.upper() if tgt is not None else ""

        grouped: dict[tuple[str, str, int, str], dict[str, Any]] = {}
        for row in rows:
            exch = str(row.get("exchange_id", "")).strip().upper()
            inst = str(row.get("instrument_id", "")).strip()
            h_dir = _pos_direction(row)
            hedge_flag = str(row.get("hedge_flag", "SPECULATION") or "SPECULATION").strip().upper()
            gk = (exch, inst.upper(), h_dir, hedge_flag)
            entry = grouped.setdefault(
                gk,
                {
                    "exchange_id": exch,
                    "instrument_id": inst,
                    "direction": h_dir,
                    "hedge_flag": hedge_flag,
                    "position": 0,
                    "yd_position": 0,
                    "today_position": 0,
                },
            )
            entry["position"] += int(row.get("position", 0))
            entry["yd_position"] += int(row.get("yd_position", 0))
            entry["today_position"] += int(row.get("today_position", 0))

        for row in grouped.values():
            exch = row["exchange_id"]
            inst = row["instrument_id"]
            h_dir = row["direction"]
            h_qty = int(row["position"])
            yd_qty = int(row["yd_position"])
            td_qty = int(row["today_position"])
            close_dir = -h_dir

            # 情况1：有效空目标 / 反手 / 换月旧腿 → 全平该物理腿
            is_same_contract = bool(tgt_inst) and inst.upper() == tgt_inst
            same_leg = is_same_contract and (tgt_signed * h_dir > 0)
            is_roll = bool(tgt is not None and tgt_signed != 0 and (not is_same_contract) and (tgt_signed * h_dir > 0))
            close_est_price = tgt.est_price if (tgt is not None and is_same_contract) else 0.0
            if not same_leg:
                to_close = h_qty
            else:
                to_close = max(0, h_qty - abs(tgt_signed))

            if to_close > 0:
                close_yd = min(yd_qty, to_close)
                rem = to_close - close_yd
                close_td = min(td_qty, rem) if rem > 0 else 0
                if close_yd + close_td < to_close:
                    # 非上期/能源所若 yd+td 未拆满则走通用 CLOSE
                    close_legs.append(
                        {
                            "sym": sym,
                            "instrument_id": inst,
                            "exchange_id": exch,
                            "direction": close_dir,
                            "offset_flag": "CLOSE",
                            "qty": to_close,
                            "est_price": close_est_price,
                            "is_roll": is_roll,
                        }
                    )
                else:
                    if close_yd > 0:
                        close_legs.append(
                            {
                                "sym": sym,
                                "instrument_id": inst,
                                "exchange_id": exch,
                                "direction": close_dir,
                                "offset_flag": "CLOSE_YD" if exch in ("SHFE", "INE") else "CLOSE",
                                "qty": close_yd,
                                "est_price": close_est_price,
                                "is_roll": is_roll,
                            }
                        )
                    if close_td > 0:
                        close_legs.append(
                            {
                                "sym": sym,
                                "instrument_id": inst,
                                "exchange_id": exch,
                                "direction": close_dir,
                                "offset_flag": "CLOSE_TODAY" if exch in ("SHFE", "INE") else "CLOSE",
                                "qty": close_td,
                                "est_price": close_est_price,
                                "is_roll": is_roll,
                            }
                        )

    # 开仓腿（将在 Phase 2 重查实仓后按实仓差额最终确认）
    for sym, spec in sorted(targets.items()):
        if sym not in authorized_symbols or spec.signed_lots == 0:
            continue
        open_specs.append(spec)

    return close_legs, open_specs, notes


class NexusExecutionRunner:
    """
    隔离版带仓执行主入口：
    - mode="readonly"（默认）：只输出带仓计划与闸门判定，绝不发单；
    - mode="live"：要求显式 env_name + 账户唯一写入者锁，执行「重启核查 -> Phase1 先平 -> Phase2 重查 -> Phase3 闸门后开」。
    """

    def __init__(
        self,
        *,
        adapter: BrokerExecutionAdapter,
        state_store: ExecutionStateStore,
        lock_dir: Path,
        env_name: str,
        account: str,
        trading_day: str,
        authorized_symbols: set[str],
        limits: MarginGateLimits | None = None,
        quote_provider: Callable[[list[str]], dict[str, dict[str, float]]] | None = None,
        default_cross_ticks: int = 2,
        maker_taker_qty1: bool = False,
        maker_timeout_sec: float = 3.0,
    ):
        self.adapter = adapter
        self.store = state_store
        self.lock_dir = lock_dir
        self.env_name = str(env_name or "").strip()
        self.account = str(account or "").strip()
        self.trading_day = str(trading_day or "").replace("-", "")[:8]
        self.authorized_symbols = {s.upper() for s in authorized_symbols}
        self.limits = limits or MarginGateLimits()
        self.quote_provider = quote_provider
        self.default_cross_ticks = int(default_cross_ticks)
        self.maker_taker_qty1 = bool(maker_taker_qty1)
        self.maker_timeout_sec = float(maker_timeout_sec)

    @staticmethod
    def _lookup_quote(quotes: dict[str, dict[str, float]] | None, instrument_id: str) -> dict[str, float] | None:
        if not quotes:
            return None
        inst = str(instrument_id or "").strip()
        if inst in quotes:
            return quotes[inst]
        inst_u = inst.upper()
        for k, v in quotes.items():
            if str(k).strip().upper() == inst_u:
                return v
        return None

    def _reconcile_unresolved_on_startup(self, snap: dict[str, Any], events: list[dict[str, Any]]) -> dict[str, Any] | None:
        lock = self.store.get_lock()
        unresolved = self.store.list_unresolved_intents()
        if not lock["locked"] and not unresolved:
            return None

        orders = (snap.get("queries", {}).get("orders_after") or {}).get("payload") or []
        trades = (snap.get("queries", {}).get("trades") or {}).get("payload") or []
        positions = (snap.get("queries", {}).get("positions") or {}).get("payload") or []

        handoff_items: list[dict[str, Any]] = []
        for u in unresolved:
            matched_ord = next(
                (
                    o
                    for o in orders
                    if (u["order_sys_id"] and o.get("order_sys_id") == u["order_sys_id"])
                    or (
                        u["order_ref"]
                        and o.get("order_ref") == u["order_ref"]
                        and int(o.get("front_id", 0)) == int(u["front_id"])
                        and int(o.get("session_id", 0)) == int(u["session_id"])
                    )
                ),
                None,
            )
            matched_trades = [
                t
                for t in trades
                if (u["order_sys_id"] and t.get("order_sys_id") == u["order_sys_id"])
                or (u["order_ref"] and t.get("order_ref") == u["order_ref"])
            ]
            pos_now = [p for p in positions if str(p.get("instrument_id", "")).upper() == u["instrument_id"].upper()]
            handoff_items.append(
                {
                    "cl_ord_id": u["cl_ord_id"],
                    "instrument_id": u["instrument_id"],
                    "req_qty": u["req_qty"],
                    "local_state": u["state"],
                    "order_ref": u["order_ref"],
                    "order_sys_id": u["order_sys_id"],
                    "broker_order": matched_ord,
                    "broker_trades_qty": sum(int(t.get("volume", 0)) for t in matched_trades),
                    "broker_trades": matched_trades,
                    "broker_positions_now": pos_now,
                }
            )

        reason = lock["reason"] if lock["locked"] else "UNRESOLVED_INTENTS_ON_RESTART"
        pending_payload = handoff_items if handoff_items else lock["pending_orders"]
        self.store.set_lock(reason, pending_payload)
        events.append(
            {
                "phase": "STARTUP_RECONCILE",
                "action": "HALT_AND_HANDOFF",
                "status": "LOCKED_PENDING_RECONCILE",
                "detail": {"reason": reason, "handoff_count": len(pending_payload), "handoff_items": pending_payload},
            }
        )
        return {
            "status": "HALTED_PENDING_RECONCILE",
            "reason": reason,
            "handoff_items": pending_payload,
            "submitted_orders": 0,
            "events": events,
        }

    def run_batch(
        self,
        *,
        batch_id: str,
        mode: str = "readonly",
        targets: dict[str, TargetSpec] | None,
        signal_valid: bool,
        data_report: DataFreshnessReport | None = None,
        single_close_guard: SingleCloseGuard | None = None,
    ) -> dict[str, Any]:
        events: list[dict[str, Any]] = []
        if mode not in ("readonly", "live"):
            return {"status": "REJECTED", "reason": f"INVALID_MODE:{mode}", "events": events}
        if not self.env_name or not self.account or not self.trading_day:
            return {"status": "REJECTED", "reason": "EXPLICIT_ENV_ACCOUNT_DAY_REQUIRED", "events": events}

        writer_lock: AccountSingleWriterLock | None = None
        if mode == "live":
            writer_lock = AccountSingleWriterLock(self.lock_dir, self.env_name, self.account)
            if not writer_lock.acquire():
                events.append({"phase": "LOCK", "action": "ACQUIRE_WRITER_LOCK", "status": "REJECTED", "detail": "ACCOUNT_WRITER_LOCK_BUSY"})
                return {"status": "REJECTED", "reason": "ACCOUNT_WRITER_LOCK_BUSY", "submitted_orders": 0, "events": events}

        try:
            snap1 = self.adapter.fetch_snapshot()
            events.append({"phase": "SNAPSHOT_1", "action": "FETCH", "status": snap1.get("meta", {}).get("snapshot_status", "UNKNOWN"), "detail": {}})

            # 启动/重启门禁：已有保护锁或未终结原单 → 停发、查原单与成交、零重单交人
            halted = self._reconcile_unresolved_on_startup(snap1, events)
            if halted is not None:
                return halted

            gate1 = MarginGate(
                snap1,
                limits=self.limits,
                session_env=self.env_name,
                session_account=self.account,
                session_trading_day=self.trading_day,
            )
            if gate1.snapshot_errors:
                events.append({"phase": "SNAPSHOT_1", "action": "VALIDATE", "status": "REJECTED", "detail": gate1.snapshot_errors})
                return {"status": "REJECTED", "reason": "SNAPSHOT_INVALID", "phase": "SNAPSHOT_1", "errors": gate1.snapshot_errors, "submitted_orders": 0, "events": events}

            pos1 = (snap1.get("queries", {}).get("positions") or {}).get("payload") or []
            close_legs, open_specs, plan_notes = _build_close_and_open_legs(
                pos1, targets, signal_valid=signal_valid, authorized_symbols=self.authorized_symbols
            )
            if any(n.startswith("PLAN_SYMBOL_CONTRACT_MISMATCH:") for n in plan_notes):
                events.append({"phase": "PLAN", "action": "VALIDATE", "status": "REJECTED", "detail": plan_notes})
                return {"status": "REJECTED", "reason": "PLAN_SYMBOL_CONTRACT_MISMATCH", "phase": "PLAN", "errors": plan_notes, "submitted_orders": 0, "events": events}

            # 首笔计划内减仓硬门禁：强制单合约单方向最多 1 笔、<= max_lots 手、零开仓，并使用被平旧合约报价
            if single_close_guard is not None:
                if open_specs:
                    plan_notes.append(f"SINGLE_CLOSE_GUARD_DROPPED_OPENS:{len(open_specs)}")
                open_specs = []
                want_inst = single_close_guard.instrument_id.strip().upper()
                want_dir = int(single_close_guard.direction)
                max_lots = max(1, int(single_close_guard.max_lots))
                matched = [
                    dict(leg)
                    for leg in close_legs
                    if str(leg["instrument_id"]).strip().upper() == want_inst and int(leg["direction"]) == want_dir
                ]
                if not matched:
                    close_legs = []
                    plan_notes.append(f"SINGLE_CLOSE_GUARD_NO_MATCH:{want_inst}:dir={want_dir}")
                else:
                    picked = matched[0]
                    picked["qty"] = min(int(picked["qty"]), max_lots)
                    if single_close_guard.limit_price is not None:
                        picked["est_price"] = float(single_close_guard.limit_price)
                    if single_close_guard.quote_snapshot is not None:
                        picked["quote_snapshot"] = dict(single_close_guard.quote_snapshot)
                    close_legs = [picked]
                    plan_notes.append(
                        f"SINGLE_CLOSE_GUARD_ENFORCED:{picked['instrument_id']}:dir={picked['direction']}:qty={picked['qty']}:zero_opens"
                    )

            events.append(
                {
                    "phase": "PLAN",
                    "action": "BUILD",
                    "status": "OK",
                    "detail": {"close_legs": len(close_legs), "open_specs": len(open_specs), "notes": plan_notes},
                }
            )

            if mode == "readonly":
                return {
                    "status": "READONLY_PLAN_OK",
                    "close_legs": close_legs,
                    "open_specs": [asdict(s) for s in open_specs],
                    "notes": plan_notes,
                    "reconciliation": gate1.reconciliation_summary(),
                    "submitted_orders": 0,
                    "events": events,
                }

            submitted = 0
            # 记录平仓前实仓与计划平仓量，供 Phase 2 核实是否真正减仓
            initial_held: dict[tuple[str, int], int] = {}
            for r in pos1:
                k = (str(r.get("instrument_id", "")).upper(), _pos_direction(r))
                initial_held[k] = initial_held.get(k, 0) + int(r.get("position", 0))
            planned_close: dict[tuple[str, int], int] = {}
            close_shortfalls: list[str] = []

            roll_syms = {str(leg.get("sym") or "").upper() for leg in close_legs if leg.get("is_roll")}

            # ---- Phase 1: 先平（串行提交，提交前预分配并落盘 OrderRef/FrontID/SessionID 意图） ----
            for idx, leg in enumerate(close_legs, start=1):
                cl_id = f"{self.trading_day}-{batch_id}-C{idx}-{leg['instrument_id']}"
                leg_key = (str(leg["instrument_id"]).upper(), -int(leg["direction"]))
                planned_close[leg_key] = planned_close.get(leg_key, 0) + int(leg["qty"])

                # Phase B-1: 发单前 <=1s 刷新被平合约自身实时 L1（严禁拿换月新合约价平旧合约）
                guard_override = single_close_guard is not None and single_close_guard.limit_price is not None
                if self.quote_provider is not None and not guard_override:
                    q_map = self.quote_provider([leg["instrument_id"]])
                    q_leg = self._lookup_quote(q_map, leg["instrument_id"])
                    leg["est_price"] = 0.0
                    if q_leg is not None:
                        sym_norm = str(leg.get("sym") or "".join(ch for ch in leg["instrument_id"] if ch.isalpha())).upper()
                        leg_cross = resolve_cross_ticks(
                            sym_norm,
                            1,
                            0,
                            default_cross_ticks=self.default_cross_ticks,
                            tiered=True,
                            bid1=q_leg.get("bid1"),
                            ask1=q_leg.get("ask1"),
                            is_roll=bool(leg.get("is_roll", False)),
                        )
                        fresh_px = compute_l1_limit_price(sym_norm, int(leg["direction"]), q_leg, cross_ticks=leg_cross)
                        if fresh_px > 0.0:
                            leg["est_price"] = fresh_px
                            leg["quoted_at"] = datetime.now().astimezone().isoformat()
                            leg["cross_ticks_used"] = leg_cross

                if float(leg.get("est_price") or 0.0) <= 0.0:
                    close_shortfalls.append(f"{cl_id}:MISSING_VALID_LIMIT_PRICE")
                    events.append({"phase": "PHASE1_CLOSE", "action": "SKIP_INVALID_PRICE", "status": "REJECTED", "detail": {"cl_ord_id": cl_id, **leg}})
                    continue

                pre_fid, pre_sid, pre_ref = (
                    self.adapter.reserve_order_identity()
                    if hasattr(self.adapter, "reserve_order_identity")
                    else (0, 0, "")
                )
                ok_new = self.store.record_intent_before_submit(
                    {
                        "cl_ord_id": cl_id,
                        "batch_id": batch_id,
                        "env_name": self.env_name,
                        "account": self.account,
                        "trading_day": self.trading_day,
                        "instrument_id": leg["instrument_id"],
                        "exchange_id": leg["exchange_id"],
                        "direction": leg["direction"],
                        "offset_flag": leg["offset_flag"],
                        "req_qty": leg["qty"],
                        "limit_price": leg["est_price"],
                        "front_id": pre_fid,
                        "session_id": pre_sid,
                        "order_ref": pre_ref,
                    }
                )
                if not ok_new:
                    events.append({"phase": "PHASE1_CLOSE", "action": "SKIP_DUPLICATE", "status": "SKIPPED", "detail": cl_id})
                    continue

                events.append({"phase": "PHASE1_CLOSE", "action": "SUBMIT", "status": "SENT", "detail": {"cl_ord_id": cl_id, "order_ref": pre_ref, **leg}})
                submitted += 1
                submit_kwargs = dict(
                    cl_ord_id=cl_id,
                    instrument_id=leg["instrument_id"],
                    exchange_id=leg["exchange_id"],
                    direction=leg["direction"],
                    offset_flag=leg["offset_flag"],
                    qty=leg["qty"],
                    limit_price=leg["est_price"],
                )
                if pre_ref and hasattr(self.adapter, "reserve_order_identity"):
                    submit_kwargs["order_ref"] = pre_ref
                res = self.adapter.submit_order_and_wait(**submit_kwargs)
                self.store.update_intent(
                    cl_id,
                    state=res.state,
                    front_id=res.front_id or pre_fid,
                    session_id=res.session_id or pre_sid,
                    order_ref=res.order_ref or pre_ref,
                    order_sys_id=res.order_sys_id,
                    filled_qty=res.filled_qty,
                    detail=res.detail,
                )
                events.append({"phase": "PHASE1_CLOSE", "action": "RESULT", "status": res.state, "detail": asdict(res)})
                req_close_qty = int(leg["qty"])
                contradictory_close = (
                    res.state not in ("ALL_TRADED", "CANCELED", "REJECTED")
                    or (res.state == "ALL_TRADED" and int(res.filled_qty) != req_close_qty)
                    or (res.state == "REJECTED" and int(res.filled_qty) != 0)
                    or (res.state == "CANCELED" and not (0 <= int(res.filled_qty) < req_close_qty))
                )
                if contradictory_close:
                    self.store.set_lock(
                        f"CLOSE_UNKNOWN_TERMINAL:{cl_id}:{res.state}",
                        [{"cl_ord_id": cl_id, "instrument_id": leg["instrument_id"], "state": res.state, "filled_qty": res.filled_qty}],
                    )
                    return {
                        "status": "HALTED_PENDING_RECONCILE",
                        "reason": f"CLOSE_UNKNOWN_TERMINAL:{cl_id}:{res.state}",
                        "submitted_orders": submitted,
                        "events": events,
                    }
                if res.filled_qty < req_close_qty:
                    close_shortfalls.append(f"{cl_id}:{res.state}:filled={res.filled_qty}<req={leg['qty']}")

            # ---- Phase 2: 有平仓动作时必须重查柜台更新，并核实旧腿实仓按计划减少 ----
            snap_for_open = snap1
            if close_legs:
                snap_for_open = self.adapter.fetch_snapshot()
                gate2 = MarginGate(
                    snap_for_open,
                    limits=self.limits,
                    session_env=self.env_name,
                    session_account=self.account,
                    session_trading_day=self.trading_day,
                )
                if gate2.snapshot_errors:
                    events.append({"phase": "PHASE2_REQUERY", "action": "SNAPSHOT_VALIDATE", "status": "REJECTED", "detail": gate2.snapshot_errors})
                    return {"status": "HALTED_OPEN_SNAPSHOT_INVALID", "errors": gate2.snapshot_errors, "submitted_orders": submitted, "events": events}
                pos_after_close = (snap_for_open.get("queries", {}).get("positions") or {}).get("payload") or []
                held_after: dict[tuple[str, int], int] = {}
                for r in pos_after_close:
                    k = (str(r.get("instrument_id", "")).upper(), _pos_direction(r))
                    held_after[k] = held_after.get(k, 0) + int(r.get("position", 0))

                unreduced: list[str] = []
                for leg_key, req_close in planned_close.items():
                    max_allowed_rem = max(0, initial_held.get(leg_key, 0) - req_close)
                    got_rem = held_after.get(leg_key, 0)
                    if got_rem > max_allowed_rem:
                        unreduced.append(f"{leg_key[0]}:dir={leg_key[1]}:rem={got_rem}>expected_max={max_allowed_rem}")

                events.append(
                    {
                        "phase": "PHASE2_REQUERY",
                        "action": "FETCH_AFTER_CLOSE",
                        "status": snap_for_open.get("meta", {}).get("snapshot_status", "UNKNOWN"),
                        "detail": {
                            "available": (snap_for_open.get("queries", {}).get("account", {}).get("payload") or {}).get("available"),
                            "curr_margin": (snap_for_open.get("queries", {}).get("account", {}).get("payload") or {}).get("curr_margin"),
                            "positions_count": len(pos_after_close),
                            "close_shortfalls": close_shortfalls,
                            "unreduced_legs": unreduced,
                        },
                    }
                )
                if close_shortfalls or unreduced:
                    events.append(
                        {
                            "phase": "PHASE2_REQUERY",
                            "action": "CLOSE_INCOMPLETE_BLOCK_OPEN",
                            "status": "BLOCKED",
                            "detail": {"close_shortfalls": close_shortfalls, "unreduced_legs": unreduced},
                        }
                    )
                    return {
                        "status": "HALTED_CLOSE_INCOMPLETE",
                        "reason": "CLOSE_INCOMPLETE_BLOCK_OPEN",
                        "close_shortfalls": close_shortfalls,
                        "unreduced_legs": unreduced,
                        "submitted_orders": submitted,
                        "events": events,
                    }

            # ---- Phase 3: 数据闸门（缺裁决禁止新开） + 保证金闸门后开 ----
            if open_specs:
                if data_report is None or not data_report.allow_new_risk:
                    reason_detail = ["DATA_REPORT_MISSING"] if data_report is None else data_report.reasons
                    events.append({"phase": "PHASE3_OPEN", "action": "DATA_GATE_BLOCK", "status": "REJECTED", "detail": reason_detail})
                    return {"status": "COMPLETED_NO_NEW_RISK", "reason": "DATA_FRESHNESS_BLOCKED", "detail": reason_detail, "submitted_orders": submitted, "events": events}

                gate_open = MarginGate(
                    snap_for_open,
                    limits=self.limits,
                    session_env=self.env_name,
                    session_account=self.account,
                    session_trading_day=self.trading_day,
                )
                if gate_open.snapshot_errors:
                    events.append({"phase": "PHASE3_OPEN", "action": "SNAPSHOT_VALIDATE", "status": "REJECTED", "detail": gate_open.snapshot_errors})
                    return {"status": "HALTED_OPEN_SNAPSHOT_INVALID", "errors": gate_open.snapshot_errors, "submitted_orders": submitted, "events": events}

                pos_now = (snap_for_open.get("queries", {}).get("positions") or {}).get("payload") or []
                held_map: dict[tuple[str, int], int] = {}
                for r in pos_now:
                    k = (str(r.get("instrument_id", "")).upper(), _pos_direction(r))
                    held_map[k] = held_map.get(k, 0) + int(r.get("position", 0))

                def _execute_open_leg(
                    cl_id: str,
                    spec: TargetSpec,
                    want_dir: int,
                    need_open: int,
                    limit_px: float,
                    *,
                    timeout_sec: float | None = None,
                    extra_detail: dict[str, Any] | None = None,
                ) -> tuple[str, OrderSubmitResult | None, dict[str, Any] | None]:
                    nonlocal submitted
                    dec = gate_open.evaluate_open(
                        PlannedOpenOrder(
                            instrument_id=spec.instrument_id,
                            exchange_id=spec.exchange_id,
                            direction=want_dir,
                            lots=need_open,
                            est_price=limit_px,
                            est_commission=spec.est_commission,
                            hedge_flag=spec.hedge_flag,
                            trading_day=self.trading_day,
                            order_id=cl_id,
                            expected_env=self.env_name,
                            expected_account=self.account,
                        ),
                        commit_if_allowed=True,
                    )
                    events.append({"phase": "PHASE3_OPEN", "action": "MARGIN_GATE", "status": "ALLOWED" if dec.allowed else "REJECTED", "detail": dec.as_dict()})
                    if not dec.allowed:
                        return "GATE_REJECTED", None, None

                    pre_fid, pre_sid, pre_ref = (
                        self.adapter.reserve_order_identity()
                        if hasattr(self.adapter, "reserve_order_identity")
                        else (0, 0, "")
                    )
                    ok_new = self.store.record_intent_before_submit(
                        {
                            "cl_ord_id": cl_id,
                            "batch_id": batch_id,
                            "env_name": self.env_name,
                            "account": self.account,
                            "trading_day": self.trading_day,
                            "instrument_id": spec.instrument_id,
                            "exchange_id": spec.exchange_id,
                            "direction": want_dir,
                            "offset_flag": "OPEN",
                            "req_qty": need_open,
                            "limit_price": limit_px,
                            "front_id": pre_fid,
                            "session_id": pre_sid,
                            "order_ref": pre_ref,
                        }
                    )
                    if not ok_new:
                        gate_open.release_reservation(cl_id, terminal_zero_fill=True)
                        return "DUPLICATE_SKIPPED", None, None
                    sub_detail: dict[str, Any] = {"cl_ord_id": cl_id, "order_ref": pre_ref, "lots": need_open, "limit_price": limit_px}
                    if extra_detail:
                        sub_detail.update(extra_detail)
                    events.append({"phase": "PHASE3_OPEN", "action": "SUBMIT", "status": "SENT", "detail": sub_detail})
                    submitted += 1
                    open_kwargs: dict[str, Any] = dict(
                        cl_ord_id=cl_id,
                        instrument_id=spec.instrument_id,
                        exchange_id=spec.exchange_id,
                        direction=want_dir,
                        offset_flag="OPEN",
                        qty=need_open,
                        limit_price=limit_px,
                    )
                    if pre_ref and hasattr(self.adapter, "reserve_order_identity"):
                        open_kwargs["order_ref"] = pre_ref
                    if timeout_sec is not None:
                        open_kwargs["timeout"] = float(timeout_sec)
                    res = self.adapter.submit_order_and_wait(**open_kwargs)
                    self.store.update_intent(
                        cl_id,
                        state=res.state,
                        front_id=res.front_id or pre_fid,
                        session_id=res.session_id or pre_sid,
                        order_ref=res.order_ref or pre_ref,
                        order_sys_id=res.order_sys_id,
                        filled_qty=res.filled_qty,
                        detail=res.detail,
                    )
                    events.append({"phase": "PHASE3_OPEN", "action": "RESULT", "status": res.state, "detail": asdict(res)})
                    if res.state == "REJECTED" and res.filled_qty == 0:
                        gate_open.release_reservation(cl_id, terminal_zero_fill=True)
                        return "BROKER_REJECTED", res, None
                    if res.state == "CANCELED" and res.filled_qty == 0:
                        gate_open.release_reservation(cl_id, terminal_zero_fill=True)
                        return "TERMINAL_ZERO_FILL", res, None
                    if res.state != "ALL_TRADED" or int(res.filled_qty) != int(need_open):
                        gate_open.release_reservation(cl_id, terminal_zero_fill=False)
                        self.store.set_lock(
                            f"OPEN_UNKNOWN_TERMINAL:{cl_id}:{res.state}",
                            [{"cl_ord_id": cl_id, "instrument_id": spec.instrument_id, "state": res.state, "filled_qty": res.filled_qty}],
                        )
                        return "HALTED", res, {
                            "status": "HALTED_PENDING_RECONCILE",
                            "reason": f"OPEN_UNKNOWN_TERMINAL:{cl_id}:{res.state}",
                            "submitted_orders": submitted,
                            "events": events,
                        }
                    return "ALL_TRADED", res, None

                for idx, spec in enumerate(open_specs, start=1):
                    want_dir = 1 if spec.signed_lots > 0 else -1
                    already = held_map.get((spec.instrument_id.upper(), want_dir), 0)
                    need_open = abs(spec.signed_lots) - already
                    if need_open <= 0:
                        continue

                    sym_norm = "".join(ch for ch in spec.instrument_id if ch.isalpha()).upper()
                    is_roll_open = sym_norm in roll_syms
                    order_price = float(spec.est_price)
                    q_open: dict[str, float] | None = None
                    leg_cross = self.default_cross_ticks
                    quoted_at_str = ""

                    if self.quote_provider is not None:
                        q_map = self.quote_provider([spec.instrument_id])
                        q_open = self._lookup_quote(q_map, spec.instrument_id)
                        if q_open is not None:
                            leg_cross = resolve_cross_ticks(
                                sym_norm,
                                already * want_dir,
                                spec.signed_lots,
                                default_cross_ticks=self.default_cross_ticks,
                                tiered=True,
                                bid1=q_open.get("bid1"),
                                ask1=q_open.get("ask1"),
                                is_roll=is_roll_open,
                            )
                            fresh_px = compute_l1_limit_price(sym_norm, want_dir, q_open, cross_ticks=leg_cross)
                            if fresh_px > 0.0:
                                order_price = fresh_px
                                quoted_at_str = datetime.now().astimezone().isoformat()

                    if self.quote_provider is not None and not quoted_at_str:
                        events.append({"phase": "PHASE3_OPEN", "action": "SKIP_INVALID_PRICE", "status": "REJECTED",
                                       "detail": {"instrument_id": spec.instrument_id}})
                        continue

                    # Option C: Three-Zone Gap Guard on PHASE3_OPEN ONLY (PHASE1_CLOSE remains unconditional)
                    def _evaluate_option_c(q_check: dict[str, float] | None, ref_val: float, lots_req: int) -> tuple[str, float | None]:
                        if math.isnan(ref_val) or math.isinf(ref_val) or ref_val < 0.0:
                            events.append({
                                "phase": "PHASE3_OPEN", "action": "OPEN_GUARD_INPUT_INVALID", "status": "REJECTED",
                                "detail": {"sym": sym_norm, "instrument_id": spec.instrument_id, "ref_price": ref_val},
                            })
                            return "INVALID", None
                        if q_check is None:
                            return "ZONE_1", None
                        tick = get_symbol_tick(sym_norm)
                        bid1 = float(q_check.get("bid1") or q_check.get("last") or 0.0)
                        ask1 = float(q_check.get("ask1") or q_check.get("last") or 0.0)
                        up_lim = float(q_check.get("upper_limit") or 0.0)
                        lo_lim = float(q_check.get("lower_limit") or 0.0)
                        # 近停板判定独立于 ref_price > 0 执行
                        near_limit = (
                            (up_lim > 0.0 and ask1 > 0.0 and ask1 >= up_lim - 2.0 * tick)
                            if want_dir > 0
                            else (lo_lim > 0.0 and bid1 > 0.0 and bid1 <= lo_lim + 2.0 * tick)
                        )
                        adverse_gap = 0.0
                        if ref_val > 0.0:
                            adverse_gap = ((ask1 - ref_val) / ref_val) if (want_dir > 0 and ask1 > 0.0) else (
                                ((ref_val - bid1) / ref_val) if (want_dir < 0 and bid1 > 0.0) else 0.0
                            )
                        if math.isnan(adverse_gap) or math.isinf(adverse_gap):
                            events.append({
                                "phase": "PHASE3_OPEN", "action": "OPEN_GUARD_INPUT_INVALID", "status": "REJECTED",
                                "detail": {"sym": sym_norm, "instrument_id": spec.instrument_id, "ref_price": ref_val, "bid1": bid1, "ask1": ask1},
                            })
                            return "INVALID", None
                        if adverse_gap > 0.03 or near_limit:
                            events.append({
                                "phase": "PHASE3_OPEN", "action": "ADVERSE_GAP_SKIP", "status": "SKIPPED",
                                "detail": {
                                    "sym": sym_norm, "instrument_id": spec.instrument_id, "direction": want_dir,
                                    "need_open": lots_req, "ref_price": ref_val, "bid1": bid1, "ask1": ask1,
                                    "adverse_gap": round(adverse_gap, 6), "near_limit": near_limit, "zone": "ZONE_3",
                                },
                            })
                            return "ZONE_3", None
                        if ref_val > 0.0 and 0.015 < adverse_gap <= 0.03:
                            if lots_req > 1:
                                events.append({
                                    "phase": "PHASE3_OPEN", "action": "ADVERSE_GAP_SKIP", "status": "SKIPPED",
                                    "detail": {
                                        "sym": sym_norm, "instrument_id": spec.instrument_id, "direction": want_dir,
                                        "need_open": lots_req, "ref_price": ref_val, "bid1": bid1, "ask1": ask1,
                                        "adverse_gap": round(adverse_gap, 6), "near_limit": False, "zone": "ZONE_2_QTY_GT_1",
                                    },
                                })
                                return "ZONE_2_SKIP", None
                            # 先求交易所合法价区间与保护价区间的交集，再向安全方向取整
                            if want_dir > 0:
                                upper_bound = ref_val * 1.015
                                if up_lim > 0.0:
                                    upper_bound = min(upper_bound, up_lim)
                                capped_px = round(math.floor(upper_bound / tick + 1e-9) * tick, 6)
                                if (lo_lim > 0.0 and capped_px < lo_lim) or capped_px <= 0.0:
                                    events.append({
                                        "phase": "PHASE3_OPEN", "action": "ZONE_2_NO_VALID_PASSIVE_PRICE", "status": "SKIPPED",
                                        "detail": {"sym": sym_norm, "instrument_id": spec.instrument_id, "capped_px": capped_px, "lo_lim": lo_lim, "up_lim": up_lim},
                                    })
                                    return "ZONE_2_SKIP", None
                            else:
                                lower_bound = ref_val * 0.985
                                if lo_lim > 0.0:
                                    lower_bound = max(lower_bound, lo_lim)
                                capped_px = round(math.ceil(lower_bound / tick - 1e-9) * tick, 6)
                                if (up_lim > 0.0 and capped_px > up_lim) or capped_px <= 0.0:
                                    events.append({
                                        "phase": "PHASE3_OPEN", "action": "ZONE_2_NO_VALID_PASSIVE_PRICE", "status": "SKIPPED",
                                        "detail": {"sym": sym_norm, "instrument_id": spec.instrument_id, "capped_px": capped_px, "lo_lim": lo_lim, "up_lim": up_lim},
                                    })
                                    return "ZONE_2_SKIP", None
                            return "ZONE_2_CAP", capped_px
                        return "ZONE_1", None

                    ref_px = float(getattr(spec, "ref_price", 0.0) or 0.0)
                    zone_tag, capped_px = _evaluate_option_c(q_open, ref_px, need_open)
                    if zone_tag in ("INVALID", "ZONE_3", "ZONE_2_SKIP"):
                        continue
                    if zone_tag == "ZONE_2_CAP" and capped_px is not None:
                        cl_id_cap = f"{self.trading_day}-{batch_id}-O{idx}-{spec.instrument_id}"
                        st_cap, _, halt_cap = _execute_open_leg(
                            cl_id_cap,
                            spec,
                            want_dir,
                            need_open,
                            capped_px,
                            extra_detail={
                                "role": "ADVERSE_GAP_CAPPED",
                                "zone": "ZONE_2",
                                "ref_price": ref_px,
                                "capped_limit_price": capped_px,
                                "quoted_at": quoted_at_str,
                            },
                        )
                        if halt_cap is not None:
                            return halt_cap
                        if st_cap == "TERMINAL_ZERO_FILL":
                            events.append(
                                {
                                    "phase": "PHASE3_OPEN",
                                    "action": "ADVERSE_GAP_CAPPED_UNFILLED",
                                    "status": "SKIPPED",
                                    "detail": {
                                        "sym": sym_norm,
                                        "instrument_id": spec.instrument_id,
                                        "cl_ord_id": cl_id_cap,
                                        "capped_limit_price": capped_px,
                                        "ref_price": ref_px,
                                    },
                                }
                            )
                        elif st_cap == "BROKER_REJECTED":
                            events.append(
                                {
                                    "phase": "PHASE3_OPEN",
                                    "action": "ADVERSE_GAP_ORDER_REJECTED",
                                    "status": "REJECTED",
                                    "detail": {
                                        "sym": sym_norm,
                                        "instrument_id": spec.instrument_id,
                                        "cl_ord_id": cl_id_cap,
                                        "capped_limit_price": capped_px,
                                    },
                                }
                            )
                        continue

                    # Phase B-2: 仅对 qty == 1 且非换月的常规开仓启用 Maker-then-Taker，杜绝部分成交触发 protection_lock
                    if self.maker_taker_qty1 and need_open == 1 and (not is_roll_open) and q_open is not None:
                        assert need_open == 1
                        maker_px = float(q_open.get("bid1") or order_price) if want_dir > 0 else float(q_open.get("ask1") or order_price)
                        cl_id_m = f"{self.trading_day}-{batch_id}-O{idx}M-{spec.instrument_id}"
                        st_m, res_m, halt_m = _execute_open_leg(
                            cl_id_m,
                            spec,
                            want_dir,
                            need_open,
                            maker_px,
                            timeout_sec=self.maker_timeout_sec,
                            extra_detail={"role": "MAKER", "quoted_at": quoted_at_str},
                        )
                        if halt_m is not None:
                            return halt_m
                        if st_m != "TERMINAL_ZERO_FILL" or res_m is None or res_m.state != "CANCELED":
                            continue
                        # Maker 0 成交终态撤单 -> 刷新 L1 并重判 Option C，仅 Zone 1 允许 Taker
                        quoted_at_str = ""
                        q_taker: dict[str, float] | None = None
                        if self.quote_provider is not None:
                            q_map_t = self.quote_provider([spec.instrument_id])
                            q_taker = self._lookup_quote(q_map_t, spec.instrument_id)
                            if q_taker is not None:
                                leg_cross = resolve_cross_ticks(
                                    sym_norm,
                                    already * want_dir,
                                    spec.signed_lots,
                                    default_cross_ticks=self.default_cross_ticks,
                                    tiered=True,
                                    bid1=q_taker.get("bid1"),
                                    ask1=q_taker.get("ask1"),
                                    is_roll=is_roll_open,
                                )
                                fresh_t = compute_l1_limit_price(sym_norm, want_dir, q_taker, cross_ticks=leg_cross)
                                if fresh_t > 0.0:
                                    order_price = fresh_t
                                    quoted_at_str = datetime.now().astimezone().isoformat()
                        if not quoted_at_str:
                            continue
                        taker_zone, _ = _evaluate_option_c(q_taker, ref_px, need_open)
                        if taker_zone != "ZONE_1":
                            continue
                        cl_id_t = f"{self.trading_day}-{batch_id}-O{idx}T-{spec.instrument_id}"
                        _, _, halt_t = _execute_open_leg(
                            cl_id_t,
                            spec,
                            want_dir,
                            need_open,
                            order_price,
                            extra_detail={"role": "TAKER_FALLBACK", "cross_ticks_used": leg_cross, "quoted_at": quoted_at_str},
                        )
                        if halt_t is not None:
                            return halt_t
                        continue

                    cl_id = f"{self.trading_day}-{batch_id}-O{idx}-{spec.instrument_id}"
                    extra = {"cross_ticks_used": leg_cross, "quoted_at": quoted_at_str} if quoted_at_str else None
                    _, _, halt_res = _execute_open_leg(
                        cl_id,
                        spec,
                        want_dir,
                        need_open,
                        order_price,
                        extra_detail=extra,
                    )
                    if halt_res is not None:
                        return halt_res

            return {"status": "COMPLETED", "submitted_orders": submitted, "events": events}
        finally:
            if writer_lock is not None:
                writer_lock.release()


def run_exec_cli(argv: list[str] | None = None, *, adapter_factory: Any = None) -> int:
    """
    可运行带仓执行入口 CLI（默认 readonly，另提供显式 simnow-trial 试单入口）：
    - readonly（默认）：仅加载已验证快照 + --targets-json 输出带仓计划，绝不连柜台或发单；
    - simnow-trial：强制 --config、显式 --env、--legacy-executor-stopped、显式共享 --lock-dir、
      --targets-json 与数据新鲜度参数；连接前先核查保护锁与未核销原单，未核销或条件不全一律零连接拒绝。
    """
    parser = argparse.ArgumentParser(description="Nexus 隔离版带仓执行入口（默认只读计划；试单需显式参数）")
    parser.add_argument("--mode", choices=["readonly", "simnow-trial"], default="readonly", help="执行模式（默认 readonly）")
    parser.add_argument("--snapshot", type=Path, default=None, help="readonly 模式使用的已验证只读快照 JSON")
    parser.add_argument("--config", type=Path, default=None, help="simnow-trial 模式 CTP 配置文件")
    parser.add_argument("--env", type=str, default=None, help="simnow-trial 模式显式环境名（禁止回落默认）")
    parser.add_argument("--targets-json", type=Path, default=None, help="带仓目标 JSON（含 authorized_symbols, signal_valid, targets）")
    parser.add_argument("--basis-path", type=Path, default=None, help="基差主表路径（simnow-trial 必填）")
    parser.add_argument("--contracts-dir", type=Path, default=None, help="合约日线目录（simnow-trial 必填）")
    parser.add_argument("--expected-signal-date", type=str, default=None, help="到期应有信号日 YYYY-MM-DD（simnow-trial 必填）")
    parser.add_argument("--batch-id", type=str, default="cli_batch", help="批次标识")
    parser.add_argument("--db", type=Path, required=True, help="隔离 SQLite 状态库路径")
    parser.add_argument("--lock-dir", type=Path, default=None, help="账户唯一写入锁目录（simnow-trial 必填，须与现役共用互斥目录）")
    parser.add_argument("--legacy-executor-stopped", action="store_true", help="显式确认旧执行器已停止发单权限（simnow-trial 必填）")
    parser.add_argument("--only-close-instrument", type=str, default=None, help="首笔减仓硬门禁：仅允许平该物理合约（零开仓）")
    parser.add_argument("--only-close-direction", type=int, choices=[-1, 1], default=None, help="首笔减仓硬门禁：平仓方向 (+1 买平 / -1 卖平)")
    parser.add_argument("--max-close-lots", type=int, default=1, help="首笔减仓硬门禁：最大手数（默认 1）")
    parser.add_argument("--close-limit-price", type=float, default=None, help="被平旧合约到时有效报价（覆盖目标价）")
    parser.add_argument("--quote-json", type=Path, default=None, help="发单参考盘口 JSON（含 bid1/ask1/last_price/quoted_at，用于滑点留档）")
    parser.add_argument("--out", type=Path, required=True, help="结构化日志输出路径")
    parser.add_argument("--max-margin-ratio", type=float, default=0.65)
    parser.add_argument("--require-fresh-targets", action="store_true")
    args = parser.parse_args(argv)
    if not 0 < args.max_margin_ratio <= 0.65:
        parser.error("--max-margin-ratio must be > 0 and <= 0.65")

    single_guard: SingleCloseGuard | None = None
    if args.only_close_instrument is not None:
        if args.only_close_direction is None:
            print("--only-close-instrument 必须同时指定 --only-close-direction (+1 或 -1)")
            return 2
        q_snap = json.loads(args.quote_json.read_text(encoding="utf-8")) if args.quote_json is not None else None
        single_guard = SingleCloseGuard(
            instrument_id=args.only_close_instrument,
            direction=args.only_close_direction,
            max_lots=args.max_close_lots,
            limit_price=args.close_limit_price,
            quote_snapshot=q_snap,
        )

    auth_syms: set[str] = set()
    signal_valid = False
    parsed_targets: dict[str, TargetSpec] | None = None
    if args.targets_json is not None:
        raw_t = json.loads(args.targets_json.read_text(encoding="utf-8"))
        auth_syms = {str(s).strip().upper() for s in raw_t.get("authorized_symbols", []) if str(s).strip()}
        signal_valid = bool(raw_t.get("signal_valid", False))
        parsed_targets = {
            str(sym).strip().upper(): TargetSpec(
                instrument_id=str(item["instrument_id"]),
                exchange_id=str(item["exchange_id"]),
                signed_lots=int(item["signed_lots"]),
                est_price=float(item["est_price"]),
                est_commission=float(item.get("est_commission", 0.0)),
                hedge_flag=str(item.get("hedge_flag", "1")),
                ref_price=float(item.get("ref_price", 0.0) or 0.0),
            )
            for sym, item in (raw_t.get("targets") or {}).items()
        }

    store = ExecutionStateStore(args.db)

    if args.mode == "readonly":
        if args.snapshot is None:
            print("readonly 模式必须提供 --snapshot")
            return 2
        snap = json.loads(args.snapshot.read_text(encoding="utf-8"))
        meta = snap.get("meta") or {}

        class _SnapshotOnlyAdapter:
            def fetch_snapshot(self) -> dict[str, Any]:
                return snap

            def submit_order_and_wait(self, **kwargs: Any) -> OrderSubmitResult:
                raise RuntimeError("READONLY_ADAPTER_CANNOT_SUBMIT")

        lock_dir = args.lock_dir or args.db.parent
        runner = NexusExecutionRunner(
            adapter=_SnapshotOnlyAdapter(),
            state_store=store,
            lock_dir=lock_dir,
            env_name=str(meta.get("env_name") or ""),
            account=str(meta.get("expected_account") or ""),
            trading_day=str(meta.get("trading_day") or ""),
            authorized_symbols=auth_syms,
        )
        res = runner.run_batch(
            batch_id=args.batch_id,
            mode="readonly",
            targets=parsed_targets,
            signal_valid=signal_valid,
            single_close_guard=single_guard,
        )
        res["cli_context"] = {
            "mode": args.mode,
            "lock_dir": str(lock_dir),
            "legacy_executor_stopped": bool(args.legacy_executor_stopped),
            "authorized_symbols": sorted(auth_syms),
            "signal_valid": signal_valid,
        }
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"只读计划已写入: {args.out} | status={res['status']}")
        return 0 if res["status"] == "READONLY_PLAN_OK" else 2

    # ---- simnow-trial 显式试单前置门禁（全部在连接柜台前校验） ----
    pre_errors: list[str] = []
    if not args.legacy_executor_stopped:
        pre_errors.append("LEGACY_EXECUTOR_NOT_CONFIRMED_STOPPED")
    if args.lock_dir is None:
        pre_errors.append("SHARED_LOCK_DIR_REQUIRED")
    if args.config is None or not args.env:
        pre_errors.append("EXPLICIT_CONFIG_AND_ENV_REQUIRED")
    if args.targets_json is None or parsed_targets is None:
        pre_errors.append("TARGETS_JSON_REQUIRED")
    if args.basis_path is None or args.contracts_dir is None or not args.expected_signal_date:
        pre_errors.append("DATA_FRESHNESS_INPUTS_REQUIRED")
    if store.get_lock()["locked"] or store.list_unresolved_intents():
        pre_errors.append("TRIAL_BLOCKED_UNRESOLVED_LOCK_OR_INTENTS")

    if pre_errors:
        out_obj = {"status": "REJECTED_BEFORE_CONNECT", "errors": pre_errors, "submitted_orders": 0}
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(out_obj, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"试单前置门禁拒绝（零连接）: {pre_errors}")
        return 2

    from ctp_exec_adapter import CtpExecutionAdapter
    from probe_ctp_readonly import load_probe_config

    cfg = load_probe_config(args.config, env_override=args.env)
    inst_list = sorted({f"{t.exchange_id}:{t.instrument_id}" for t in parsed_targets.values() if t.instrument_id and int(t.signed_lots) != 0})
    if not inst_list:
        inst_list = sorted({f"{t.exchange_id}:{t.instrument_id}" for t in parsed_targets.values() if t.instrument_id})[:1]
    data_report = check_data_freshness_gate(
        args.basis_path,
        args.contracts_dir,
        expected_signal_date=args.expected_signal_date,
        required_symbols=sorted(auth_syms),
        held_contracts=[(sym, t.instrument_id) for sym, t in parsed_targets.items() if t.instrument_id],
    )

    if args.require_fresh_targets and (
        raw_t.get("signal_date") != args.expected_signal_date
        or raw_t.get("signal_valid") is not True
        or auth_syms != set(parsed_targets)
        or not data_report.ok
        or not data_report.allow_new_risk
    ):
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps({
            "status": "REJECTED_BEFORE_CONNECT", "reason": "TARGETS_NOT_READY", "submitted_orders": 0,
        }), encoding="utf-8")
        return 2

    adapter = (
        adapter_factory(cfg, inst_list)
        if adapter_factory is not None
        else CtpExecutionAdapter(cfg, instruments=inst_list, allow_live_order=True)
    )
    if not adapter.connect(timeout=15.0):
        out_obj = {"status": "CONNECT_FAILED", "error": getattr(adapter, "last_error", ""), "submitted_orders": 0}
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(out_obj, ensure_ascii=False, indent=2), encoding="utf-8")
        return 1
    try:
        runner = NexusExecutionRunner(
            adapter=adapter,
            state_store=store,
            lock_dir=args.lock_dir,
            env_name=cfg.env_name,
            account=cfg.expected_account,
            trading_day=str(getattr(adapter, "trading_day", "") or ""),
            authorized_symbols=auth_syms,
            limits=MarginGateLimits(max_portfolio_margin_ratio=args.max_margin_ratio),
            quote_provider=lambda insts: fetch_live_l1_quotes(args.config, args.env, insts, timeout_sec=5.0),
        )
        res = runner.run_batch(
            batch_id=args.batch_id,
            mode="live",
            targets=parsed_targets,
            signal_valid=signal_valid,
            data_report=data_report,
            single_close_guard=single_guard,
        )
        res["cli_context"] = {
            "mode": args.mode,
            "env_name": cfg.env_name,
            "lock_dir": str(args.lock_dir),
            "legacy_executor_stopped": True,
            "data_report_ok": data_report.ok,
            "max_portfolio_margin_ratio": runner.limits.max_portfolio_margin_ratio,
        }
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(res, ensure_ascii=False, indent=2), encoding="utf-8")
        summary_line = json.dumps(
            {
                "status": res.get("status"),
                "reason": res.get("reason", ""),
                "errors": res.get("errors", []),
            },
            ensure_ascii=False,
        )
        print(f"试单执行完成: {args.out} | {summary_line}")
        return 0 if res["status"] in ("COMPLETED", "COMPLETED_NO_NEW_RISK") else 2
    finally:
        if hasattr(adapter, "release"):
            adapter.release()


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(run_exec_cli())
