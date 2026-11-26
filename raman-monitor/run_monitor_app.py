"""
Module: run_monitor_app
Business Role: RAMAN-Monitor 独立监控与看门狗主入口（采集线程 + 看门狗 + 本地 Web 监控台 + Tkinter 告警窗）
Input Dependencies: argparse, threading, time, webbrowser, monitor.{config,collector,watchdog,server,tray_app}
Core Outputs: 常驻监控服务 (http://127.0.0.1:8765)
"""

from __future__ import annotations

import argparse
import sys
import threading
import time
import webbrowser

from monitor.collector import collect_snapshot
from monitor.config import MonitorConfig
from monitor.server import start_http_server
from monitor.watchdog import WatchdogEngine


def _poll_loop(cfg: MonitorConfig, engine: WatchdogEngine, stop_ev: threading.Event) -> None:
    while not stop_ev.is_set():
        try:
            snap = collect_snapshot(cfg)
            engine.process_snapshot(snap)
        except Exception as exc:
            engine._emit("P1", "COLLECTOR_ERROR", f"采集异常: {exc}")
        stop_ev.wait(cfg.poll_interval_sec)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="RAMAN-Monitor 独立监控与看门狗")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--headless", action="store_true", help="仅运行看门狗与 Web 面板，不启动 Tkinter 窗口")
    parser.add_argument("--no-browser", action="store_true", help="启动时不自动打开浏览器")
    parser.add_argument("--no-auto-heal", action="store_true", help="禁用进程离线自动拉起")
    args = parser.parse_args(argv)

    cfg = MonitorConfig(port=args.port, auto_heal_daemon=not args.no_auto_heal)
    tk_app = None

    if args.headless:
        engine = WatchdogEngine(cfg)
    else:
        from monitor.tray_app import MonitorTkApp
        engine = WatchdogEngine(cfg)
        tk_app = MonitorTkApp(cfg, engine)
        engine.on_alert = tk_app.push_alert

    srv = start_http_server(cfg, engine)
    try:
        snap0 = collect_snapshot(cfg)
        engine.process_snapshot(snap0)
    except Exception as exc:
        engine._emit("P1", "COLLECTOR_ERROR", f"首轮采集异常: {exc}")

    stop_ev = threading.Event()
    t = threading.Thread(target=_poll_loop, args=(cfg, engine, stop_ev), daemon=True)
    t.start()

    url = f"http://{cfg.host}:{cfg.port}/"
    print(f"[RAMAN-Monitor] Web 监控台已启动: {url}", flush=True)
    if not args.no_browser and not args.headless:
        webbrowser.open(url)

    try:
        if tk_app is not None:
            tk_app.run()
        else:
            while True:
                time.sleep(1.0)
    except KeyboardInterrupt:
        pass
    finally:
        stop_ev.set()
        srv.shutdown()
        srv.server_close()
        t.join(timeout=2.0)
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
