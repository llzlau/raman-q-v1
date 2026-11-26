"""
Module: monitor.collector
Business Role: 只读采集 RAMAN-Q 守护进程存活、心跳、调度槽位、权益净值、目标单差额、SQLite 流水与日志尾行
Input Dependencies: psutil, sqlite3, json, csv, monitor.config
Core Outputs: collect_snapshot
"""

from __future__ import annotations

from collections import deque
from contextlib import closing
import csv
from datetime import datetime
import json
from pathlib import Path
import sqlite3
from typing import Any

import psutil

from monitor.config import MonitorConfig

SCHEDULE_SLOTS = [
    ("DAY_EXEC_0901", "09:01 - 09:25", "白盘 4 品种 + 接续发单"),
    ("POSTCLOSE_DATA_1535", "15:35 - 17:30", "盘后抓数 + 净值 + 算目标"),
    ("PRE_NIGHT_FALLBACK_2035", "20:35 - 20:56", "夜盘前兜底抓数"),
    ("NIGHT_EXEC_2101", "21:01 - 21:25", "夜盘 33 品种 L1 发单"),
]


def _read_json(path: Path) -> dict[str, Any] | None:
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None


def find_daemon_processes(script_name: str) -> list[dict[str, Any]]:
    procs: list[dict[str, Any]] = []
    for p in psutil.process_iter(["pid", "name", "cmdline", "create_time", "memory_info"]):
        try:
            cmdline = " ".join(p.info.get("cmdline") or [])
            if script_name not in cmdline:
                continue
            mem_mb = round((p.info["memory_info"].rss / (1024 * 1024)), 1) if p.info.get("memory_info") else 0.0
            started = datetime.fromtimestamp(p.info["create_time"]).strftime("%Y-%m-%d %H:%M:%S")
            procs.append({"pid": p.info["pid"], "started_at": started, "memory_mb": mem_mb})
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            continue
    return procs


def _read_heartbeat(path: Path, now: datetime) -> dict[str, Any]:
    data = _read_json(path)
    if not data:
        return {"exists": False, "pid": None, "updated_at": None, "age_sec": None, "status": "MISSING"}
    updated_at = str(data.get("updated_at") or "")
    age_sec: float | None = None
    try:
        dt = datetime.strptime(updated_at, "%Y-%m-%d %H:%M:%S")
        age_sec = round((now - dt).total_seconds(), 1)
    except Exception:
        pass
    return {
        "exists": True,
        "pid": data.get("pid"),
        "updated_at": updated_at,
        "age_sec": age_sec,
        "status": data.get("status", "UNKNOWN"),
        "env": data.get("env"),
        "dry_run": data.get("dry_run"),
        "max_margin_ratio": data.get("max_margin_ratio"),
    }


def _read_slots(path: Path, day_str: str) -> list[dict[str, Any]]:
    raw = _read_json(path) or {}
    day_rec = raw.get(day_str) if isinstance(raw.get(day_str), dict) else {}
    out: list[dict[str, Any]] = []
    for name, window, desc in SCHEDULE_SLOTS:
        rec = raw.get(f"{day_str}|{name}") or (day_rec.get(name) if isinstance(day_rec, dict) else None)
        out.append({
            "name": name,
            "window": window,
            "desc": desc,
            "status": (rec or {}).get("status", "PENDING"),
            "at": (rec or {}).get("at"),
            "detail": (rec or {}).get("detail", ""),
        })
    return out


def _read_nav_history(path: Path, limit: int = 30) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    try:
        with path.open("r", encoding="utf-8", newline="") as f:
            return list(deque(csv.DictReader(f), maxlen=limit))
    except Exception:
        return []


def _read_latest_reconcile(logs_dir: Path) -> dict[str, Any]:
    if not logs_dir.exists():
        return {"exists": False}
    candidates: list[tuple[float, Path]] = []
    for p in logs_dir.glob("reconcile_live_session_*.json"):
        try:
            candidates.append((p.stat().st_mtime, p))
        except OSError:
            continue
    if not candidates:
        return {"exists": False}
    candidates.sort(key=lambda x: x[0], reverse=True)
    mtime, latest = candidates[0]
    data = _read_json(latest)
    if not isinstance(data, dict):
        return {"exists": False}
    pos_profit = None
    probe_ref = data.get("probe_json")
    if probe_ref:
        probe_data = _read_json(Path(probe_ref))
        if isinstance(probe_data, dict):
            acct_payload = ((probe_data.get("queries") or {}).get("account") or {}).get("payload") or {}
            pos_profit = acct_payload.get("position_profit")
    return {
        "exists": True,
        "file": latest.name,
        "captured_at": datetime.fromtimestamp(mtime).strftime("%Y-%m-%d %H:%M:%S"),
        "status": data.get("status", "UNKNOWN"),
        "account": data.get("account") or {},
        "position_profit": pos_profit,
        "nonzero_contracts": data.get("nonzero_contracts", 0),
        "total_abs_lots": data.get("total_abs_lots", 0),
        "mismatches": data.get("mismatches") or [],
    }


def _read_targets_summary(path: Path) -> dict[str, Any]:
    data = _read_json(path)
    if not data:
        return {"exists": False}
    return {
        "exists": True,
        "signal_date": data.get("signal_date"),
        "est_margin_pct": data.get("est_margin_pct"),
        "est_margin_rmb": data.get("est_margin_rmb"),
        "symbol_count": len(data.get("targets") or {}),
    }


def _read_exec_db_summary(db_path: Path) -> dict[str, Any]:
    if not db_path.exists():
        return {"exists": False, "total_intents": 0, "recent": []}
    try:
        with closing(sqlite3.connect(f"file:{db_path}?mode=ro", uri=True, timeout=2.0)) as conn:
            cur = conn.cursor()
            cols = {r[1] for r in cur.execute("PRAGMA table_info(order_intents)").fetchall()}
            qty_col = "req_qty" if "req_qty" in cols else "volume"
            total = cur.execute("SELECT COUNT(*) FROM order_intents").fetchone()[0]
            by_state = dict(cur.execute("SELECT state, COUNT(*) FROM order_intents GROUP BY state").fetchall())
            rows = cur.execute(
                f"SELECT trading_day, instrument_id, direction, offset_flag, {qty_col}, filled_qty, state, updated_at "
                "FROM order_intents ORDER BY rowid DESC LIMIT 12"
            ).fetchall()
        recent = [
            {
                "trading_day": r[0], "instrument_id": r[1], "direction": r[2],
                "offset": r[3], "volume": r[4], "filled_qty": r[5],
                "state": r[6], "updated_at": r[7],
            }
            for r in rows
        ]
        return {"exists": True, "total_intents": total, "by_state": by_state, "recent": recent}
    except Exception as exc:
        return {"exists": True, "error": str(exc), "total_intents": 0, "recent": []}


def _read_log_tail(log_path: Path, max_lines: int = 80) -> list[str]:
    if not log_path.exists():
        return []
    try:
        with log_path.open("r", encoding="utf-8", errors="replace") as f:
            return [line.rstrip("\r\n") for line in deque(f, maxlen=max_lines)]
    except Exception:
        return []


def collect_snapshot(cfg: MonitorConfig, now: datetime | None = None) -> dict[str, Any]:
    cur_now = now or datetime.now()
    procs = find_daemon_processes(cfg.daemon_script_name)
    hb = _read_heartbeat(cfg.heartbeat_path, cur_now)
    slots = _read_slots(cfg.slots_path, cur_now.strftime("%Y-%m-%d"))
    reconcile = _read_latest_reconcile(cfg.live_logs_dir)
    targets = _read_targets_summary(cfg.active_targets_path)
    nav_history = _read_nav_history(cfg.nav_csv_path)
    exec_db = _read_exec_db_summary(cfg.exec_db_path)
    log_tail = _read_log_tail(cfg.daemon_log_path)

    return {
        "captured_at": cur_now.strftime("%Y-%m-%d %H:%M:%S"),
        "daemon": {"alive": len(procs) > 0, "processes": procs, "heartbeat": hb},
        "slots": slots,
        "reconcile": reconcile,
        "targets": targets,
        "nav_history": nav_history,
        "exec_db": exec_db,
        "log_tail": log_tail,
    }
