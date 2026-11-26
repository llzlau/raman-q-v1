"""
Module: monitor.watchdog
Business Role: RAMAN-Monitor 异常看门狗（离线/心跳停滞/槽位失败/日志报错/持仓差额检测、告警去重、WMI 脱离 Job Object 拉起与只读对账封装）
Input Dependencies: subprocess, threading, json, time, monitor.config
Core Outputs: WatchdogEngine, launch_daemon_via_wmi, run_readonly_reconcile
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, asdict
from datetime import datetime
import json
import subprocess
import threading
import time
from typing import Any, Callable

from monitor.config import MonitorConfig


@dataclass
class AlertEvent:
    ts: str
    level: str  # P0 | P1 | INFO
    code: str
    message: str


def launch_daemon_via_wmi(cfg: MonitorConfig) -> tuple[bool, str]:
    """通过 Windows WMI Win32_Process.Create 脱离父进程 Job Object 独立拉起守护进程。"""
    cmd_inner = (
        f'"{cfg.python_exe}" -B "{cfg.daemon_script_path}" '
        f'--env {cfg.env_name} --max-margin-ratio {cfg.max_margin_ratio}'
    )
    ps_script = (
        f"$cmd = '{cmd_inner}'; "
        f"$res = Invoke-CimMethod -ClassName Win32_Process -MethodName Create "
        f"-Arguments @{{ CommandLine = $cmd; CurrentDirectory = '{cfg.raman_q_root}' }}; "
        f"Write-Output \"$($res.ReturnValue)|$($res.ProcessId)\""
    )
    proc = subprocess.run(
        ["powershell", "-NoProfile", "-Command", ps_script],
        capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=20,
    )
    out = (proc.stdout or "").strip()
    if proc.returncode == 0 and out.startswith("0|"):
        pid = out.split("|", 1)[1].strip()
        return True, f"WMI 启动成功 (PID={pid})"
    err = (proc.stderr or out or f"rc={proc.returncode}").strip()
    return False, f"WMI 启动失败: {err[:200]}"


def run_readonly_reconcile(cfg: MonitorConfig) -> tuple[bool, dict[str, Any]]:
    proc = subprocess.run(
        [cfg.python_exe, "-B", str(cfg.live_cli_path), "reconcile", "--env", cfg.env_name],
        cwd=str(cfg.raman_q_root),
        capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=45,
    )
    txt = (proc.stdout or "").strip()
    try:
        payload = json.loads(txt)
        return True, payload
    except Exception:
        return False, {"status": "ERROR", "raw": (txt or proc.stderr or "").strip()[:300], "rc": proc.returncode}


def evaluate_anomalies(snapshot: dict[str, Any], cfg: MonitorConfig) -> list[tuple[str, str, str]]:
    """纯函数：根据当前快照返回 [(level, code, message), ...]。"""
    findings: list[tuple[str, str, str]] = []
    daemon = snapshot.get("daemon") or {}
    hb = daemon.get("heartbeat") or {}

    if not daemon.get("alive"):
        findings.append(("P0", "DAEMON_OFFLINE", "RAMAN-Q 守护进程未运行！"))

    age = hb.get("age_sec")
    if hb.get("exists") and age is not None and age > cfg.heartbeat_stale_sec:
        findings.append(("P0", "HEARTBEAT_STALE", f"守护进程心跳已停滞 {int(age)} 秒（阈值 {int(cfg.heartbeat_stale_sec)}s）"))

    for slot in snapshot.get("slots") or []:
        if slot.get("status") == "FAILED":
            findings.append(("P0", f"SLOT_FAIL_{slot['name']}", f"调度槽位 {slot['name']} 失败: {slot.get('detail', '')[:120]}"))

    log_lines = snapshot.get("log_tail") or []
    start_idx = 0
    for idx, line in enumerate(log_lines):
        if "Autonomous Daemon STARTED" in line:
            start_idx = idx + 1
    for line in log_lines[start_idx:][-15:]:
        if any(tag in line for tag in ("[FAIL]", "[EXCEPTION]", "EXEC_RC_", "REJECTED")):
            findings.append(("P1", "LOG_ERROR_RECENT", f"近期日志异常: {line[-140:]}"))
            break

    rec = snapshot.get("reconcile") or {}
    if rec.get("exists") and rec.get("status") == "MISMATCH":
        n_mis = len(rec.get("mismatches") or [])
        findings.append(("P1", "POSITION_MISMATCH", f"最近对账存在 {n_mis} 个合约持仓与目标单不一致"))

    return findings


class WatchdogEngine:
    def __init__(
        self,
        cfg: MonitorConfig,
        on_alert: Callable[[AlertEvent], None] | None = None,
    ) -> None:
        self.cfg = cfg
        self.on_alert = on_alert
        self._lock = threading.Lock()
        self._heal_lock = threading.Lock()
        self._latest_snapshot: dict[str, Any] = {}
        self._alerts: deque[AlertEvent] = deque(maxlen=100)
        self._last_alert_ts: dict[str, float] = {}
        self._last_heal_ts: float = 0.0
        self._last_reconcile_ts: float = 0.0
        self._reconcile_in_flight: bool = False
        self._auto_heal_enabled: bool = cfg.auto_heal_daemon

    def _emit(self, level: str, code: str, message: str, *, bypass_cooldown: bool = False) -> bool:
        now_ts = time.monotonic()
        with self._lock:
            prev = self._last_alert_ts.get(code, 0.0)
            if not bypass_cooldown and prev > 0.0 and (now_ts - prev) < self.cfg.alert_cooldown_sec:
                return False
            self._last_alert_ts[code] = now_ts
            ev = AlertEvent(ts=datetime.now().strftime("%Y-%m-%d %H:%M:%S"), level=level, code=code, message=message)
            self._alerts.appendleft(ev)
        self._write_log(f"[{ev.level}] {ev.code}: {ev.message}")
        if self.on_alert is not None:
            try:
                self.on_alert(ev)
            except Exception:
                pass
        return True

    def _write_log(self, msg: str) -> None:
        try:
            self.cfg.monitor_log_path.parent.mkdir(parents=True, exist_ok=True)
            line = f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {msg}\n"
            with self.cfg.monitor_log_path.open("a", encoding="utf-8") as f:
                f.write(line)
        except Exception:
            pass

    def process_snapshot(self, snapshot: dict[str, Any]) -> list[tuple[str, str, str]]:
        with self._lock:
            self._latest_snapshot = snapshot
        findings = evaluate_anomalies(snapshot, self.cfg)
        for level, code, msg in findings:
            self._emit(level, code, msg)

        if not (snapshot.get("daemon") or {}).get("alive") and self._auto_heal_enabled:
            with self._heal_lock:
                now_ts = time.monotonic()
                if self._last_heal_ts == 0.0 or (now_ts - self._last_heal_ts) >= 60.0:
                    self._last_heal_ts = now_ts
                    ok, info = launch_daemon_via_wmi(self.cfg)
                    self._emit("INFO" if ok else "P0", "AUTO_HEAL_DAEMON", f"自动拉起结果: {info}", bypass_cooldown=True)
        return findings

    def manual_restart_daemon(self, collector_fn: Callable[[MonitorConfig], dict[str, Any]]) -> dict[str, Any]:
        with self._heal_lock:
            snap = collector_fn(self.cfg)
            if (snap.get("daemon") or {}).get("alive"):
                pids = [p["pid"] for p in snap["daemon"]["processes"]]
                return {"ok": True, "already_running": True, "message": f"守护进程已在运行中 (PID={pids})"}
            ok, info = launch_daemon_via_wmi(self.cfg)
            self._last_heal_ts = time.monotonic()
        self._emit("INFO" if ok else "P0", "MANUAL_RESTART_DAEMON", info, bypass_cooldown=True)
        return {"ok": ok, "already_running": False, "message": info}

    def manual_reconcile(self, collector_fn: Callable[[MonitorConfig], dict[str, Any]]) -> dict[str, Any]:
        now_ts = time.monotonic()
        with self._lock:
            if self._reconcile_in_flight:
                return {"ok": False, "message": "已有手动对账正在执行中，请稍候"}
            if self._last_reconcile_ts > 0.0:
                wait_sec = self.cfg.reconcile_cooldown_sec - (now_ts - self._last_reconcile_ts)
                if wait_sec > 0:
                    return {"ok": False, "cooldown_sec": round(wait_sec, 1), "message": f"SimNow 限流保护：请等待 {wait_sec:.0f} 秒后再对账"}
            self._reconcile_in_flight = True
        try:
            ok, payload = run_readonly_reconcile(self.cfg)
            snap = collector_fn(self.cfg)
            with self._lock:
                self._last_reconcile_ts = time.monotonic()
                self._latest_snapshot = snap
            status = payload.get("status", "UNKNOWN") if isinstance(payload, dict) else "UNKNOWN"
            self._emit("INFO" if status == "COMPLETE" else "P1", "MANUAL_RECONCILE", f"手动只读对账完成: status={status}", bypass_cooldown=True)
            return {"ok": ok, "reconcile": payload, "snapshot": snap}
        finally:
            with self._lock:
                self._reconcile_in_flight = False

    def get_state(self) -> dict[str, Any]:
        with self._lock:
            return {
                "snapshot": self._latest_snapshot,
                "alerts": [asdict(a) for a in self._alerts],
                "auto_heal_enabled": self._auto_heal_enabled,
            }
