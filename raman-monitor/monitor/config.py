"""
Module: monitor.config
Business Role: RAMAN-Monitor 只读监控路径、告警阈值、冷却时间与本地 Web 服务配置
Input Dependencies: pathlib, dataclasses
Core Outputs: MonitorConfig, DEFAULT_CONFIG
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import sys


@dataclass(frozen=True)
class MonitorConfig:
    raman_q_root: Path = Path(__file__).resolve().parents[2]
    monitor_root: Path = Path(__file__).resolve().parents[1]
    python_exe: str = sys.executable
    daemon_script_name: str = "run_raman_q_v1_daemon.py"
    live_cli_name: str = "run_raman_q_v1_live.py"
    env_name: str = "live_session"
    max_margin_ratio: float = 0.65

    host: str = "127.0.0.1"
    port: int = 8765
    poll_interval_sec: float = 10.0
    heartbeat_stale_sec: float = 900.0
    alert_cooldown_sec: float = 300.0
    reconcile_cooldown_sec: float = 30.0
    auto_heal_daemon: bool = True

    @property
    def daemon_script_path(self) -> Path:
        return self.raman_q_root / "execution" / self.daemon_script_name

    @property
    def live_cli_path(self) -> Path:
        return self.raman_q_root / "execution" / self.live_cli_name

    @property
    def live_logs_dir(self) -> Path:
        return self.raman_q_root / "logs" / "live"

    @property
    def heartbeat_path(self) -> Path:
        return self.live_logs_dir / "daemon_heartbeat.json"

    @property
    def daemon_log_path(self) -> Path:
        return self.live_logs_dir / "daemon.log"

    @property
    def slots_path(self) -> Path:
        return self.raman_q_root / "data" / "ledger" / "daemon_slots.json"

    @property
    def nav_csv_path(self) -> Path:
        return self.raman_q_root / "data" / "ledger" / "live_nav_history.csv"

    @property
    def exec_db_path(self) -> Path:
        return self.raman_q_root / "data" / "ledger" / "raman_q_v1_exec.db"

    @property
    def active_targets_path(self) -> Path:
        return self.raman_q_root / "data" / "targets" / "active_stage1_targets.json"

    @property
    def monitor_log_path(self) -> Path:
        return self.monitor_root / "logs" / "monitor.log"


DEFAULT_CONFIG = MonitorConfig()
