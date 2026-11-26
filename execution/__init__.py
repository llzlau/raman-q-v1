"""
Module: execution.__init__
Business Role: RAMAN-Q v1 独立 CTP 柜台执行层包导出（全量自包含迁移，脱离 NEXUS_Execution_Next 外部路径依赖）
Input Dependencies: data/config/ctp_paths.json, execution/{probe_ctp_readonly,margin_gate,data_freshness_and_scheduler,ctp_exec_adapter,run_nexus_exec_next}.py
Core Outputs: RAMAN_Q_ROOT, DEFAULT_CONFIG_JSON, load_live_paths
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

EXEC_DIR = Path(__file__).resolve().parent
RAMAN_Q_ROOT = EXEC_DIR.parent
DEFAULT_CONFIG_JSON = RAMAN_Q_ROOT / "data" / "config" / "ctp_paths.json"


def load_live_paths(config_path: Path | None = None) -> dict[str, Any]:
    """加载 RAMAN-Q v1 统一实盘/SimNow 柜台路径配置。"""
    p = config_path or DEFAULT_CONFIG_JSON
    return json.loads(p.read_text(encoding="utf-8"))


__all__ = ["EXEC_DIR", "RAMAN_Q_ROOT", "DEFAULT_CONFIG_JSON", "load_live_paths"]
