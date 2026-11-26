"""
Module: monitor.tray_app
Business Role: Tkinter 轻量桌面状态窗与 Windows 原生异常弹窗告警器
Input Dependencies: tkinter, webbrowser, winsound, queue, monitor.config, monitor.watchdog
Core Outputs: MonitorTkApp
"""

from __future__ import annotations

import queue
import tkinter as tk
from tkinter import messagebox
import webbrowser
import winsound

from monitor.config import MonitorConfig
from monitor.watchdog import AlertEvent, WatchdogEngine


class MonitorTkApp:
    def __init__(self, cfg: MonitorConfig, engine: WatchdogEngine) -> None:
        self.cfg = cfg
        self.engine = engine
        self.alert_queue: queue.Queue[AlertEvent] = queue.Queue()

        self.root = tk.Tk()
        self.root.title("RAMAN-Monitor")
        self.root.geometry("320x145+40+40")
        self.root.resizable(False, False)
        self.root.configure(bg="#0f172a")

        self.status_lbl = tk.Label(
            self.root, text="初始化中...", font=("Microsoft YaHei", 11, "bold"),
            fg="#38bdf8", bg="#0f172a", pady=8,
        )
        self.status_lbl.pack(fill="x")

        self.detail_lbl = tk.Label(
            self.root, text="正在采集守护进程状态...", font=("Microsoft YaHei", 9),
            fg="#94a3b8", bg="#0f172a",
        )
        self.detail_lbl.pack(fill="x", pady=2)

        btn_frame = tk.Frame(self.root, bg="#0f172a", pady=10)
        btn_frame.pack()
        tk.Button(
            btn_frame, text="打开 Web 监控台", width=16, bg="#0284c7", fg="#ffffff",
            relief="flat", command=lambda: webbrowser.open(f"http://{cfg.host}:{cfg.port}/"),
        ).pack(side="left", padx=6)
        tk.Button(
            btn_frame, text="最小化", width=8, bg="#1e293b", fg="#e2e8f0",
            relief="flat", command=self.root.iconify,
        ).pack(side="left", padx=6)

        self.root.after(1000, self._tick_ui)

    def push_alert(self, ev: AlertEvent) -> None:
        self.alert_queue.put(ev)

    def _tick_ui(self) -> None:
        state = self.engine.get_state()
        snap = state.get("snapshot") or {}
        daemon = snap.get("daemon") or {}
        rec = snap.get("reconcile") or {}
        acct = rec.get("account") or {}

        if daemon.get("alive"):
            pid = daemon["processes"][0]["pid"]
            self.status_lbl.config(text=f"● 守护进程运行中 (PID {pid})", fg="#22c55e")
        else:
            self.status_lbl.config(text="● 守护进程已离线！", fg="#ef4444")

        try:
            eq = acct.get("balance")
            mg = acct.get("margin_ratio_pct")
            try:
                eq_txt = f"{float(eq):,.0f} 元 | 保证金 {mg}%" if eq is not None else "等待账单数据"
            except (TypeError, ValueError):
                eq_txt = f"{eq} | 保证金 {mg}%"
            self.detail_lbl.config(text=eq_txt)

            while not self.alert_queue.empty():
                ev = self.alert_queue.get_nowait()
                if ev.level == "P0":
                    try:
                        winsound.MessageBeep(winsound.MB_ICONHAND)
                    except Exception:
                        pass
                    self.root.deiconify()
                    self.root.attributes("-topmost", True)
                    messagebox.showwarning(f"RAMAN-Q 严重告警 [{ev.code}]", f"{ev.ts}\n\n{ev.message}", parent=self.root)
                    self.root.attributes("-topmost", False)
        finally:
            self.root.after(2000, self._tick_ui)

    def run(self) -> None:
        self.root.mainloop()
