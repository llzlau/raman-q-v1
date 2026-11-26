"""
Module: monitor.server
Business Role: 本地 ThreadingHTTPServer Web 监控台（暗色单页实时面板 + 只读对账/拉起进程 API）
Input Dependencies: http.server, json, os, threading, monitor.collector, monitor.watchdog
Core Outputs: start_http_server, DASHBOARD_HTML
"""

from __future__ import annotations

from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import threading
from typing import Any

from monitor.collector import collect_snapshot
from monitor.config import MonitorConfig
from monitor.watchdog import WatchdogEngine

DASHBOARD_HTML = """<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>RAMAN-Q v1 实时监控台</title>
<style>
  :root { --bg:#0b0f17; --card:#131a26; --border:#232f45; --text:#e5ecf6; --muted:#8b9bb4; --ok:#22c55e; --warn:#f59e0b; --bad:#ef4444; --accent:#38bdf8; }
  * { box-sizing:border-box; margin:0; padding:0; }
  body { background:var(--bg); color:var(--text); font-family:"Segoe UI","Microsoft YaHei",sans-serif; padding:18px; line-height:1.45; }
  .header { display:flex; flex-wrap:wrap; justify-content:space-between; align-items:center; gap:12px; margin-bottom:16px; padding-bottom:12px; border-bottom:1px solid var(--border); }
  .title { font-size:20px; font-weight:700; display:flex; align-items:center; gap:10px; }
  .dot { width:12px; height:12px; border-radius:50%; display:inline-block; }
  .dot.ok { background:var(--ok); box-shadow:0 0 10px var(--ok); }
  .dot.bad { background:var(--bad); box-shadow:0 0 10px var(--bad); }
  .actions { display:flex; gap:8px; flex-wrap:wrap; }
  button { background:#1e293b; color:var(--text); border:1px solid var(--border); border-radius:6px; padding:7px 14px; cursor:pointer; font-size:13px; font-weight:600; }
  button:hover { border-color:var(--accent); color:var(--accent); }
  button.primary { background:#0284c7; border-color:#0284c7; color:#fff; }
  button.primary:hover { background:#0369a1; }
  .grid { display:grid; grid-template-columns:repeat(auto-fit, minmax(220px, 1fr)); gap:12px; margin-bottom:16px; }
  .card { background:var(--card); border:1px solid var(--border); border-radius:10px; padding:14px; }
  .label { color:var(--muted); font-size:12px; margin-bottom:4px; }
  .val { font-size:22px; font-weight:700; }
  .sub { font-size:12px; color:var(--muted); margin-top:4px; }
  .two-col { display:grid; grid-template-columns:1.1fr 0.9fr; gap:14px; margin-bottom:14px; }
  @media (max-width: 960px) { .two-col { grid-template-columns:1fr; } }
  h2 { font-size:14px; color:var(--accent); margin-bottom:10px; text-transform:uppercase; letter-spacing:0.5px; }
  table { width:100%; border-collapse:collapse; font-size:13px; }
  th, td { text-align:left; padding:7px 8px; border-bottom:1px solid var(--border); }
  th { color:var(--muted); font-weight:600; }
  .badge { padding:2px 8px; border-radius:12px; font-size:11px; font-weight:700; display:inline-block; }
  .badge.ok { background:rgba(34,197,94,0.16); color:var(--ok); }
  .badge.warn { background:rgba(245,158,11,0.16); color:var(--warn); }
  .badge.bad { background:rgba(239,68,68,0.16); color:var(--bad); }
  .badge.muted { background:rgba(139,155,180,0.14); color:var(--muted); }
  pre { background:#070a10; border:1px solid var(--border); border-radius:8px; padding:10px; font-family:Consolas,monospace; font-size:12px; max-height:280px; overflow:auto; white-space:pre-wrap; color:#cbd5e1; }
  .alert-item { padding:8px 10px; border-left:3px solid var(--muted); background:#0f1520; margin-bottom:6px; border-radius:4px; font-size:12px; }
  .alert-item.P0 { border-left-color:var(--bad); }
  .alert-item.P1 { border-left-color:var(--warn); }
  .alert-item.INFO { border-left-color:var(--accent); }
  #toast { font-size:12px; color:var(--accent); margin-left:8px; }
</style>
</head>
<body>
  <div class="header">
    <div class="title">
      <span id="statusDot" class="dot bad"></span>
      <span>RAMAN-Q v1 实时监控与看门狗</span>
      <span id="toast"></span>
    </div>
    <div class="actions">
      <button class="primary" onclick="doAction('/api/reconcile', '正在执行只读对账...')">立即只读对账</button>
      <button onclick="doAction('/api/restart_daemon', '正在检查并拉起守护进程...')">拉起守护进程</button>
      <button onclick="doAction('/api/open_logs', '正在打开日志目录...')">打开日志目录</button>
      <button onclick="fetchState()">刷新</button>
    </div>
  </div>

  <div class="grid">
    <div class="card"><div class="label">守护进程状态</div><div id="daemonState" class="val">--</div><div id="daemonSub" class="sub">--</div></div>
    <div class="card"><div class="label">账户权益 (SimNow)</div><div id="equityVal" class="val">--</div><div id="equitySub" class="sub">--</div></div>
    <div class="card"><div class="label">保证金占用</div><div id="marginVal" class="val">--</div><div id="marginSub" class="sub">--</div></div>
    <div class="card"><div class="label">目标单 & 持仓对齐</div><div id="reconVal" class="val">--</div><div id="reconSub" class="sub">--</div></div>
  </div>

  <div class="two-col">
    <div class="card">
      <h2>今日调度槽位 (Mon-Fri)</h2>
      <table><thead><tr><th>槽位</th><th>窗口</th><th>状态</th><th>说明</th></tr></thead><tbody id="slotsBody"></tbody></table>
    </div>
    <div class="card">
      <h2>持仓 vs 目标单差额 (MISMATCH)</h2>
      <table><thead><tr><th>合约</th><th>目标</th><th>实盘</th><th>差额</th></tr></thead><tbody id="mismatchBody"></tbody></table>
    </div>
  </div>

  <div class="two-col">
    <div class="card">
      <h2>看门狗告警事件</h2>
      <div id="alertsBox" style="max-height:280px;overflow:auto;"></div>
    </div>
    <div class="card">
      <h2>守护进程实时日志 (daemon.log 末行)</h2>
      <pre id="logBox">加载中...</pre>
    </div>
  </div>

<script>
const fmtNum = (n, d=2) => (n === null || n === undefined) ? '--' : Number(n).toLocaleString('en-US', {minimumFractionDigits:d, maximumFractionDigits:d});
const esc = (s) => String(s ?? '').replace(/[&<>]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;'}[c]));
const badge = (st) => {
  const cls = (st === 'COMPLETED' || st === 'COMPLETE' || st === 'RUNNING') ? 'ok'
            : (st === 'FAILED' || st === 'REJECTED') ? 'bad'
            : (st === 'MISMATCH') ? 'warn' : 'muted';
  return `<span class="badge ${cls}">${esc(st)}</span>`;
};

async function doAction(url, msg) {
  document.getElementById('toast').textContent = msg;
  try {
    const r = await fetch(url, {method:'POST'});
    const d = await r.json();
    document.getElementById('toast').textContent = d.message || (d.ok ? '操作完成' : '操作失败');
    await fetchState();
  } catch (e) {
    document.getElementById('toast').textContent = '请求失败: ' + e;
  }
}

async function fetchState() {
  try {
    const r = await fetch('/api/status');
    const data = await r.json();
    const s = data.snapshot || {};
    const d = s.daemon || {};
    const hb = d.heartbeat || {};
    const rec = s.reconcile || {};
    const acct = rec.account || {};
    const tgt = s.targets || {};

    const dot = document.getElementById('statusDot');
    dot.className = 'dot ' + (d.alive ? 'ok' : 'bad');

    document.getElementById('daemonState').innerHTML = d.alive ? `<span style="color:var(--ok)">存活 (PID ${d.processes[0].pid})</span>` : `<span style="color:var(--bad)">已离线</span>`;
    document.getElementById('daemonSub').textContent = `心跳: ${hb.updated_at || '--'} (${hb.age_sec ?? '--'}s前) | 自动拉起: ${data.auto_heal_enabled ? '开' : '关'}`;

    document.getElementById('equityVal').textContent = acct.balance ? `${fmtNum(acct.balance)} 元` : '--';
    document.getElementById('equitySub').textContent = `可用: ${fmtNum(acct.available)} | 浮盈: ${rec.position_profit !== null && rec.position_profit !== undefined ? fmtNum(rec.position_profit) : '--'}`;

    document.getElementById('marginVal').textContent = acct.margin_ratio_pct !== undefined ? `${fmtNum(acct.margin_ratio_pct)}%` : '--';
    document.getElementById('marginSub').textContent = `占用: ${fmtNum(acct.curr_margin)} | 持仓: ${rec.nonzero_contracts ?? '--'}合约 / ${rec.total_abs_lots ?? '--'}手`;

    document.getElementById('reconVal').innerHTML = rec.exists ? badge(rec.status) : '--';
    document.getElementById('reconSub').textContent = `目标信号日: ${tgt.signal_date || '--'} (预估 ${tgt.est_margin_pct ?? '--'}%) | 对账: ${rec.captured_at || '--'}`;

    document.getElementById('slotsBody').innerHTML = (s.slots || []).map(sl =>
      `<tr><td><b>${esc(sl.name)}</b></td><td>${esc(sl.window)}</td><td>${badge(sl.status)}</td><td>${esc(sl.detail || sl.desc)}</td></tr>`
    ).join('');

    const mis = rec.mismatches || [];
    document.getElementById('mismatchBody').innerHTML = mis.length
      ? mis.map(m => {
          const dVal = Number(m.diff);
          const dStr = Number.isFinite(dVal) ? (dVal > 0 ? '+' + dVal : String(dVal)) : esc(m.diff);
          return `<tr><td><b>${esc(m.instrument_id)}</b></td><td>${esc(m.expected)}</td><td>${esc(m.actual)}</td><td style="color:var(--warn)">${esc(dStr)}</td></tr>`;
        }).join('')
      : `<tr><td colspan="4" style="color:var(--ok)">持仓与目标单完全一致 (0 差异)</td></tr>`;

    const alerts = data.alerts || [];
    document.getElementById('alertsBox').innerHTML = alerts.length
      ? alerts.map(a => `<div class="alert-item ${esc(a.level)}"><b>[${esc(a.level)}] ${esc(a.ts)}</b> ${esc(a.code)} — ${esc(a.message)}</div>`).join('')
      : `<div style="color:var(--muted);font-size:13px;">暂无告警事件，系统运行平稳。</div>`;

    document.getElementById('logBox').textContent = (s.log_tail || []).join('\\n') || '暂无日志';
  } catch (e) {
    document.getElementById('toast').textContent = '刷新失败: ' + e;
  }
}

fetchState();
setInterval(fetchState, 5000);
</script>
</body>
</html>
"""


def make_handler(cfg: MonitorConfig, engine: WatchdogEngine):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _send_json(self, code: int, payload: dict[str, Any]) -> None:
            raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            if self.path == "/" or self.path.startswith("/?"):
                raw = DASHBOARD_HTML.encode("utf-8")
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)
                return
            if self.path == "/api/status":
                self._send_json(HTTPStatus.OK, engine.get_state())
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})

        def do_POST(self) -> None:
            try:
                if self.path == "/api/reconcile":
                    res = engine.manual_reconcile(collect_snapshot)
                    self._send_json(HTTPStatus.OK, res)
                    return
                if self.path == "/api/restart_daemon":
                    res = engine.manual_restart_daemon(collect_snapshot)
                    self._send_json(HTTPStatus.OK, res)
                    return
                if self.path == "/api/open_logs":
                    os.startfile(str(cfg.live_logs_dir))
                    self._send_json(HTTPStatus.OK, {"ok": True, "message": "已打开日志目录"})
                    return
                self._send_json(HTTPStatus.NOT_FOUND, {"error": "not found"})
            except Exception as exc:
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"ok": False, "message": str(exc)})

    return Handler


def start_http_server(cfg: MonitorConfig, engine: WatchdogEngine) -> ThreadingHTTPServer:
    srv = ThreadingHTTPServer((cfg.host, cfg.port), make_handler(cfg, engine))
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv
