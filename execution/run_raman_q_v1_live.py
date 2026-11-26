"""
Module: execution.run_raman_q_v1_live
Business Role: RAMAN-Q v1 唯一统一 CTP 柜台入口 CLI（probe 只读探测 / reconcile 独立持仓对账 / execute 防呆执行，默认 readonly 干跑）
Input Dependencies: execution/{probe_ctp_readonly,run_nexus_exec_next}.py, data/config/ctp_paths.json, data/ledger/raman_q_v1_exec.db
Core Outputs: logs/live/{probe,reconcile,exec}_*.json 及控制台结构化摘要
"""

from __future__ import annotations

import argparse
from datetime import datetime
import json
from pathlib import Path
import subprocess
import sys
from typing import Any

EXEC_DIR = Path(__file__).resolve().parent
RAMAN_Q_ROOT = EXEC_DIR.parent
if str(RAMAN_Q_ROOT) not in sys.path:
    sys.path.insert(0, str(RAMAN_Q_ROOT))
if str(EXEC_DIR) not in sys.path:
    sys.path.insert(0, str(EXEC_DIR))

from execution import DEFAULT_CONFIG_JSON, load_live_paths  # noqa: E402


def _ts() -> str:
    return datetime.now().strftime("%Y%m%d_%H%M%S")


def _run_py(script: Path, args: list[str]) -> subprocess.CompletedProcess[str]:
    cmd = [sys.executable, "-B", str(script), *args]
    return subprocess.run(cmd, capture_output=True, text=True, encoding="utf-8", errors="replace")


def _extract_positions(probe_data: dict[str, Any]) -> dict[str, int]:
    """从 probe_ctp_readonly.py 输出中汇总合约净持仓（多为正，空为负）。"""
    net: dict[str, int] = {}
    q = probe_data.get("queries", {})
    raw_pos = q.get("positions", {}).get("payload", []) if isinstance(q.get("positions"), dict) else []
    for row in raw_pos:
        inst = str(row.get("instrument_id", "")).strip()
        if not inst:
            continue
        lots = int(row.get("position", 0) or 0)
        if lots == 0:
            continue
        direction = str(row.get("posi_direction", row.get("direction", ""))).strip().upper()
        sign = 1 if direction in {"LONG", "2", "BUY", "+1"} else -1
        net[inst] = net.get(inst, 0) + sign * lots
    return {k: v for k, v in sorted(net.items()) if v != 0}


def _extract_account(probe_data: dict[str, Any]) -> dict[str, Any]:
    q = probe_data.get("queries", {})
    payload = q.get("account", {}).get("payload", []) if isinstance(q.get("account"), dict) else []
    row = payload[0] if isinstance(payload, list) and payload else (payload if isinstance(payload, dict) else {})
    bal = float(row.get("balance", 0.0) or 0.0)
    avail = float(row.get("available", 0.0) or 0.0)
    mg = float(row.get("curr_margin", 0.0) or 0.0)
    frozen = float(row.get("frozen_margin", 0.0) or 0.0)
    return {
        "balance": round(bal, 2),
        "available": round(avail, 2),
        "curr_margin": round(mg, 2),
        "frozen_margin": round(frozen, 2),
        "margin_ratio_pct": round((mg / bal) * 100.0, 2) if bal > 0 else 0.0,
    }


def _is_probe_complete(data: dict[str, Any]) -> bool:
    meta = data.get("meta")
    if isinstance(meta, dict) and "complete" in meta:
        return meta["complete"] is True
    val = data.get("complete", data.get("ok", False))
    return val is True


def cmd_probe(paths: dict[str, Any], args: argparse.Namespace) -> int:
    env_name = args.env or paths["default_env"]
    out_dir = Path(paths["live_logs_dir"])
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = Path(args.out) if args.out else out_dir / f"probe_{env_name}_{_ts()}.json"

    insts = list(args.instruments) if args.instruments else ["rb2701"]
    cli_args = ["--config", paths["ctp_config_path"], "--env", env_name, "--instruments", *insts, "--out", str(out_path)]
    if args.verify_margin:
        cli_args.append("--verify-margin")

    proc = _run_py(EXEC_DIR / "probe_ctp_readonly.py", cli_args)
    if not out_path.exists():
        print(f"[PROBE_FAILED] rc={proc.returncode} env={env_name}\n{proc.stdout}\n{proc.stderr}", flush=True)
        return proc.returncode or 1

    data = json.loads(out_path.read_text(encoding="utf-8"))
    ok = _is_probe_complete(data)
    acct = _extract_account(data)
    pos = _extract_positions(data)
    print(json.dumps({
        "ok": ok,
        "strategy_id": paths["strategy_id"],
        "env": env_name,
        "account": acct,
        "nonzero_contracts": len(pos),
        "total_abs_lots": sum(abs(v) for v in pos.values()),
        "out": str(out_path),
    }, ensure_ascii=False, indent=2), flush=True)
    return 0 if ok else 2


def cmd_reconcile(paths: dict[str, Any], args: argparse.Namespace) -> int:
    env_name = args.env or paths["default_env"]
    targets_path = Path(args.targets_json or paths["active_targets_path"])
    if not targets_path.exists():
        print(f"[ERROR] Targets file not found: {targets_path}", flush=True)
        return 1

    tgt_doc = json.loads(targets_path.read_text(encoding="utf-8"))
    expected: dict[str, int] = {}
    for _sym, info in (tgt_doc.get("targets") or {}).items():
        inst = str(info.get("instrument_id", "")).strip()
        lots = int(info.get("signed_lots", 0))
        if inst and lots != 0:
            expected[inst] = expected.get(inst, 0) + lots

    out_dir = Path(paths["live_logs_dir"])
    out_dir.mkdir(parents=True, exist_ok=True)
    probe_out = out_dir / f"reconcile_probe_{env_name}_{_ts()}.json"
    probe_insts = sorted(expected.keys())[:1] or ["rb2701"]
    proc = _run_py(EXEC_DIR / "probe_ctp_readonly.py", [
        "--config", paths["ctp_config_path"], "--env", env_name, "--instruments", *probe_insts, "--out", str(probe_out),
    ])
    if not probe_out.exists():
        print(f"[RECONCILE_PROBE_FAILED] rc={proc.returncode} env={env_name}\n{proc.stdout}\n{proc.stderr}", flush=True)
        return proc.returncode or 1

    probe_data = json.loads(probe_out.read_text(encoding="utf-8"))
    if not _is_probe_complete(probe_data):
        print(f"[RECONCILE_INCOMPLETE] probe complete=False -> {probe_out}", flush=True)
        return 2

    actual = _extract_positions(probe_data)
    acct = _extract_account(probe_data)

    mismatches = []
    for inst in sorted(set(expected) | set(actual)):
        e_l, a_l = expected.get(inst, 0), actual.get(inst, 0)
        if e_l != a_l:
            mismatches.append({"instrument_id": inst, "expected": e_l, "actual": a_l, "diff": a_l - e_l})

    report = {
        "status": "COMPLETE" if not mismatches else "MISMATCH",
        "strategy_id": paths["strategy_id"],
        "env": env_name,
        "targets_json": str(targets_path),
        "probe_json": str(probe_out),
        "account": acct,
        "nonzero_contracts": len(actual),
        "total_abs_lots": sum(abs(v) for v in actual.values()),
        "mismatches": mismatches,
    }
    rec_out = out_dir / f"reconcile_{env_name}_{_ts()}.json"
    rec_out.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
    return 0 if not mismatches else 3


def cmd_execute(paths: dict[str, Any], args: argparse.Namespace) -> int:
    env_name = args.env or paths["default_env"]
    targets_path = Path(args.targets_json or paths["active_targets_path"])
    out_dir = Path(paths["live_logs_dir"])
    out_dir.mkdir(parents=True, exist_ok=True)
    mode = "simnow-trial" if args.live else "readonly"
    out_path = Path(args.out) if args.out else out_dir / f"exec_{mode}_{args.batch_id}_{_ts()}.json"

    cli_args = [
        "--mode", mode,
        "--config", paths["ctp_config_path"],
        "--env", env_name,
        "--targets-json", str(targets_path),
        "--basis-path", paths["spot_basis_path"],
        "--contracts-dir", paths["contracts_dir"],
        "--db", paths["sqlite_ledger_path"],
        "--lock-dir", paths["shared_lock_dir"],
        "--batch-id", args.batch_id,
        "--out", str(out_path),
    ]
    cli_args.extend(["--max-margin-ratio", str(args.max_margin_ratio)])
    if args.require_fresh_targets:
        cli_args.append("--require-fresh-targets")
    if args.expected_signal_date:
        cli_args.extend(["--expected-signal-date", args.expected_signal_date])
    if args.live:
        cli_args.append("--legacy-executor-stopped")
    if args.extra:
        extra_args = args.extra[1:] if args.extra[0] == "--" else args.extra
        cli_args.extend(extra_args)

    proc = _run_py(EXEC_DIR / "run_nexus_exec_next.py", cli_args)
    print(proc.stdout, flush=True)
    if proc.stderr:
        print(proc.stderr, file=sys.stderr, flush=True)
    return proc.returncode


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="RAMAN-Q v1 独立 CTP 柜台总控 CLI")
    parser.add_argument("--paths-json", type=Path, default=DEFAULT_CONFIG_JSON)
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_probe = sub.add_parser("probe", help="只读连接 CTP 柜台查资金/持仓/保证金")
    p_probe.add_argument("--env", type=str, default=None)
    p_probe.add_argument("--instruments", nargs="*", default=None)
    p_probe.add_argument("--verify-margin", action="store_true")
    p_probe.add_argument("--out", type=str, default=None)

    p_rec = sub.add_parser("reconcile", help="只读连接 CTP 柜台并与 RAMAN-Q v1 目标单逐合约对账")
    p_rec.add_argument("--env", type=str, default=None)
    p_rec.add_argument("--targets-json", type=str, default=None)

    p_exec = sub.add_parser("execute", help="通过 RAMAN-Q v1 本地执行层执行目标单（默认 readonly 干跑，--live 才发单）")
    p_exec.add_argument("--live", action="store_true", help="显式解锁实盘/SimNow 发单（默认关闭，仅 readonly）")
    p_exec.add_argument("--env", type=str, default=None)
    p_exec.add_argument("--targets-json", type=str, default=None)
    p_exec.add_argument("--max-margin-ratio", type=float, default=0.65)
    p_exec.add_argument("--require-fresh-targets", action="store_true")
    p_exec.add_argument("--expected-signal-date", type=str, default=None)
    p_exec.add_argument("--batch-id", type=str, required=True)
    p_exec.add_argument("--out", type=str, default=None)
    p_exec.add_argument("extra", nargs=argparse.REMAINDER, help="透传给底层执行器的额外过滤参数")

    args = parser.parse_args(argv)
    paths = load_live_paths(args.paths_json)
    if args.cmd == "probe":
        return cmd_probe(paths, args)
    if args.cmd == "reconcile":
        return cmd_reconcile(paths, args)
    if args.cmd == "execute":
        return cmd_execute(paths, args)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
