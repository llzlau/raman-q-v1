from datetime import datetime
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import run_raman_q_v1_daemon as daemon


class TestDaemonReleaseGuards(unittest.TestCase):
    def test_stale_package_stops_before_probe(self):
        with tempfile.TemporaryDirectory() as td:
            target = Path(td) / "targets.json"
            target.write_text(json.dumps({"signal_date": "2026-11-24", "signal_valid": True}), encoding="utf-8")
            with patch.object(daemon, "_expected_signal_day", return_value="2026-11-25"), \
                 patch.object(daemon, "_probe_live") as probe:
                ok, reason = daemon._slot_session_exec(
                    {"active_targets_path": target}, "fixture", Path(td) / "log",
                    session="DAY", dry_run=False, max_mg=0.45,
                )
            self.assertFalse(ok)
            self.assertIn("TARGETS_NOT_READY", reason)
            probe.assert_not_called()

    def test_zero_fill_does_not_mark_complete_and_cap_is_forwarded(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            target = root / "targets.json"
            target.write_text(json.dumps({
                "signal_date": "2026-11-25", "signal_valid": True, "authorized_symbols": ["LH"],
                "targets": {"LH": {"exchange_id": "DCE", "instrument_id": "lh2703", "signed_lots": -3}},
            }), encoding="utf-8")
            probe = {"queries": {"orders_after": {"payload": []}, "positions": {"payload": [
                {"exchange_id": "DCE", "instrument_id": "lh2703", "position": 2, "posi_direction": "3"},
            ]}}}

            def run(_script, args, **_):
                self.assertEqual(args[args.index("--max-margin-ratio") + 1], "0.45")
                self.assertIn("--require-fresh-targets", args)
                Path(args[args.index("--out") + 1]).write_text('{"status":"COMPLETED"}', encoding="utf-8")
                return SimpleNamespace(returncode=0)

            paths = {"active_targets_path": target, "ctp_config_path": target, "live_logs_dir": root}
            with patch.object(daemon, "_expected_signal_day", return_value="2026-11-25"), \
                 patch.object(daemon, "_probe_live", side_effect=[probe, probe]), \
                 patch.object(daemon, "refresh_targets_l1_prices", return_value=(target, 1)), \
                 patch.object(daemon.time, "sleep"), patch.object(daemon, "_run_py", side_effect=run):
                ok, reason = daemon._slot_session_exec(
                    paths, "fixture", root / "log", session="DAY", dry_run=False, max_mg=0.45,
                )
            self.assertFalse(ok)
            self.assertIn("EXEC_INCOMPLETE", reason)
            self.assertIn("LH", reason)

    def test_retry_requires_initial_phase_and_zero_orders(self):
        result = {"phase": "SNAPSHOT_1", "submitted_orders": 0, "errors": ["SNAPSHOT_INCOMPLETE:test"]}
        self.assertTrue(daemon._can_retry_snapshot(result))
        self.assertFalse(daemon._can_retry_snapshot(dict(result, phase="PHASE3_OPEN")))
        self.assertFalse(daemon._can_retry_snapshot(dict(result, submitted_orders=1)))
        self.assertEqual(daemon._expected_signal_day(datetime(2026, 11, 30), "DAY"), "2026-11-27")

    def test_gap_guard_skip_marks_daemon_complete_without_p0_alert(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            target = root / "targets.json"
            target.write_text(json.dumps({
                "signal_date": "2026-11-25", "signal_valid": True, "authorized_symbols": ["LH"],
                "targets": {"LH": {"exchange_id": "DCE", "instrument_id": "lh2703", "signed_lots": -3, "ref_price": 9620.0}},
            }), encoding="utf-8")
            probe = {"queries": {"orders_after": {"payload": []}, "positions": {"payload": [
                {"exchange_id": "DCE", "instrument_id": "lh2703", "position": 2, "posi_direction": "3"},
            ]}}}

            def run(_script, args, **_):
                Path(args[args.index("--out") + 1]).write_text(json.dumps({
                    "status": "COMPLETED",
                    "events": [{"phase": "PHASE3_OPEN", "action": "ADVERSE_GAP_SKIP", "status": "SKIPPED", "detail": {"sym": "LH"}}],
                }), encoding="utf-8")
                return SimpleNamespace(returncode=0)

            paths = {"active_targets_path": target, "ctp_config_path": target, "live_logs_dir": root}
            with patch.object(daemon, "_expected_signal_day", return_value="2026-11-25"), \
                 patch.object(daemon, "_probe_live", side_effect=[probe, probe]), \
                 patch.object(daemon, "refresh_targets_l1_prices", return_value=(target, 1)), \
                 patch.object(daemon.time, "sleep"), patch.object(daemon, "_run_py", side_effect=run):
                ok, reason = daemon._slot_session_exec(
                    paths, "fixture", root / "log", session="DAY", dry_run=False, max_mg=0.45,
                )
            self.assertTrue(ok)
            self.assertIn("EXEC_OK_GAP_GUARD_SKIPPED", reason)
            self.assertIn("LH", reason)
