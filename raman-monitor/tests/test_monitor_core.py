"""
Module: tests.test_monitor_core
Business Role: RAMAN-Monitor 只读采集、告警判定、冷却去重与 SQLite 只读安全单元测试
Input Dependencies: unittest, tempfile, json, sqlite3, monitor.{config,collector,watchdog}
Core Outputs: TestMonitorCore
"""

from __future__ import annotations

from datetime import datetime, timedelta
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from monitor.collector import collect_snapshot  # noqa: E402
from monitor.config import MonitorConfig  # noqa: E402
from monitor.watchdog import WatchdogEngine, evaluate_anomalies  # noqa: E402


class TestMonitorCore(unittest.TestCase):
    def _make_cfg(self, tmp: Path) -> MonitorConfig:
        rq = tmp / "raman-q"
        (rq / "logs" / "live").mkdir(parents=True, exist_ok=True)
        (rq / "data" / "ledger").mkdir(parents=True, exist_ok=True)
        (rq / "data" / "targets").mkdir(parents=True, exist_ok=True)
        return MonitorConfig(
            raman_q_root=rq,
            monitor_root=tmp / "raman-monitor",
            auto_heal_daemon=False,
            heartbeat_stale_sec=600.0,
            alert_cooldown_sec=300.0,
        )

    def test_evaluate_anomalies_detects_offline_stale_slot_log_mismatch(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = self._make_cfg(Path(td))
            snap = {
                "daemon": {"alive": False, "processes": [], "heartbeat": {"exists": True, "age_sec": 720.0}},
                "slots": [{"name": "NIGHT_EXEC_2101", "status": "FAILED", "detail": "EXEC_RC_1"}],
                "log_tail": ["[2026-11-25 09:01:02] [FAIL] slot=DAY_EXEC_0901 -> REJECTED"],
                "reconcile": {"exists": True, "status": "MISMATCH", "mismatches": [{"instrument_id": "FG701"}]},
            }
            findings = evaluate_anomalies(snap, cfg)
            codes = {c for _, c, _ in findings}
            self.assertIn("DAEMON_OFFLINE", codes)
            self.assertIn("HEARTBEAT_STALE", codes)
            self.assertIn("SLOT_FAIL_NIGHT_EXEC_2101", codes)
            self.assertIn("LOG_ERROR_RECENT", codes)
            self.assertIn("POSITION_MISMATCH", codes)

    def test_alert_cooldown_deduplicates_identical_code(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = self._make_cfg(Path(td))
            seen: list[str] = []
            eng = WatchdogEngine(cfg, on_alert=lambda ev: seen.append(ev.code))
            snap = {"daemon": {"alive": False, "processes": [], "heartbeat": {"exists": False}}, "slots": [], "log_tail": [], "reconcile": {"exists": False}}
            eng.process_snapshot(snap)
            eng.process_snapshot(snap)
            self.assertEqual(seen, ["DAEMON_OFFLINE"])

    def test_collector_reads_telemetry_and_sqlite_readonly(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            cfg = self._make_cfg(Path(td))
            now = datetime(2026, 11, 25, 11, 30, 0)
            hb_time = (now - timedelta(seconds=30)).strftime("%Y-%m-%d %H:%M:%S")
            cfg.heartbeat_path.write_text(json.dumps({"pid": 99999, "updated_at": hb_time, "status": "RUNNING"}), encoding="utf-8")
            cfg.slots_path.write_text(json.dumps({"2026-11-25": {"DAY_EXEC_0901": {"status": "COMPLETED", "detail": "OK"}}}), encoding="utf-8")
            cfg.active_targets_path.write_text(json.dumps({"signal_date": "2026-11-24", "est_margin_pct": 44.95, "targets": {"RB": {}}}), encoding="utf-8")

            conn = sqlite3.connect(str(cfg.exec_db_path))
            conn.execute("CREATE TABLE order_intents (trading_day TEXT, instrument_id TEXT, direction INTEGER, offset_flag TEXT, volume INTEGER, filled_qty INTEGER, state TEXT, updated_at TEXT)")
            conn.execute("INSERT INTO order_intents VALUES ('20261124','rb2701',-1,'OPEN',1,1,'ALL_TRADED','2026-11-24T10:53:00')")
            conn.commit()
            conn.close()

            snap = collect_snapshot(cfg, now=now)
            self.assertAlmostEqual(snap["daemon"]["heartbeat"]["age_sec"], 30.0)
            self.assertEqual(snap["slots"][0]["status"], "COMPLETED")
            self.assertEqual(snap["targets"]["symbol_count"], 1)
            self.assertEqual(snap["exec_db"]["total_intents"], 1)


if __name__ == "__main__":
    unittest.main()
