"""
Module: execution.run_raman_q_v1_daemon
Business Role: RAMAN-Q v1 无人值守全自动实盘/SimNow 常驻守护进程（盘后抓数+记净值+算目标 -> 21:05夜盘33品种L1发单 -> 09:05白盘4品种+接续L1发单）
Input Dependencies: execution/{run_raman_q_v1_live,util_l1_and_plan,data_freshness_and_scheduler}.py, core.session
Core Outputs: logs/live/{daemon.log,daemon_heartbeat.json}, data/ledger/{daemon_slots.db,live_nav_history.csv}
"""

from __future__ import annotations

import argparse
from datetime import datetime, timedelta
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import traceback
from typing import Any

EXEC_DIR = Path(__file__).resolve().parent
RAMAN_Q_ROOT = EXEC_DIR.parent
for _p in (RAMAN_Q_ROOT, EXEC_DIR):
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

from core.session import is_night_symbol  # noqa: E402
from data_freshness_and_scheduler import DaemonSlotLedger, SlotStatus, check_data_freshness_gate  # noqa: E402
from execution import DEFAULT_CONFIG_JSON, load_live_paths  # noqa: E402
from execution.run_raman_q_v1_live import _extract_account, _is_probe_complete  # noqa: E402
from execution.util_l1_and_plan import (  # noqa: E402
    append_live_nav,
    build_latest_v1_targets,
    extract_alloc_positions,
    publish_targets,
    refresh_targets_l1_prices,
)

FETCH_DAILY_SCRIPT = Path(os.environ.get("RAMAN_FETCH_DAILY_SCRIPT", str(RAMAN_Q_ROOT / "scripts" / "fetch_daily_data.py")))


def _log(log_path: Path, msg: str) -> None:
    line = f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] {msg}"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("a", encoding="utf-8") as f:
        f.write(line + "\n")
    print(line, flush=True)


def _write_heartbeat(hb_path: Path, status: str, extra: dict[str, Any] | None = None) -> None:
    payload = {
        "pid": os.getpid(),
        "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "status": status,
        **(extra or {}),
    }
    hb_path.parent.mkdir(parents=True, exist_ok=True)
    hb_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def _run_py(script: Path, args: list[str], timeout: int = 300) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-B", str(script), *args],
        capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout,
    )


def _probe_live(paths: dict[str, Any], env_name: str, tag: str) -> dict[str, Any] | None:
    out_path = Path(paths["live_logs_dir"]) / f"daemon_probe_{tag}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    proc = _run_py(EXEC_DIR / "probe_ctp_readonly.py", [
        "--config", paths["ctp_config_path"], "--env", env_name, "--instruments", "rb2701", "--out", str(out_path),
    ], timeout=60)
    if not out_path.exists():
        return None
    data = json.loads(out_path.read_text(encoding="utf-8"))
    return data if _is_probe_complete(data) else None


def _expected_signal_day(now: datetime, session: str) -> str:
    day = now.date()
    if session == "DAY":
        day -= timedelta(days=1)
        while day.weekday() >= 5:
            day -= timedelta(days=1)
    return day.isoformat()


def _position_differences(targets: dict[str, Any], probe: dict[str, Any]) -> dict[str, Any]:
    actual: dict[str, dict[tuple[str, str, str], int]] = {sym: {} for sym in targets}
    for row in probe["queries"]["positions"]["payload"]:
        inst = str(row["instrument_id"]).strip().upper()
        sym = "".join(c for c in inst if c.isalpha())
        qty = int(row["position"])
        if sym not in actual or qty == 0:
            continue
        side = str(row.get("posi_direction", "")).strip().upper()
        side = {"2": "LONG", "3": "SHORT"}.get(side, side)
        key = (str(row.get("exchange_id", "")).upper(), inst, side)
        actual[sym][key] = actual[sym].get(key, 0) + qty
    differences = {}
    for sym, target in targets.items():
        lots = int(target["signed_lots"])
        key = (str(target["exchange_id"]).upper(), str(target["instrument_id"]).strip().upper(),
               "LONG" if lots > 0 else "SHORT")
        want = {key: abs(lots)} if lots else {}
        if actual[sym] != want:
            differences[sym] = {"expected_lots": lots, "actual": list(actual[sym].items())}
    return differences


def _can_retry_snapshot(result: dict[str, Any]) -> bool:
    return (
        result.get("phase") == "SNAPSHOT_1"
        and result.get("submitted_orders") == 0
        and any(str(err).startswith(("SNAPSHOT_INCOMPLETE", "ORDERS_AFTER_QUERY_FAILED"))
                for err in result.get("errors", []))
    )


def _slot_postclose_data_and_plan(paths: dict[str, Any], env_name: str, log_path: Path, *, max_mg: float) -> tuple[bool, str]:
    # 1. 一键增量更新全部 37 品种物理合约日线与现货基差
    _log(log_path, "Step 1/3: Refreshing all 37 symbols contracts & spot basis via fetch_nexus_daily_data.py...")
    p1 = _run_py(FETCH_DAILY_SCRIPT, [], timeout=480)
    _log(log_path, f"Data fetch rc={p1.returncode}")
    if p1.returncode != 0:
        out_tail = (p1.stdout or "").strip()[-400:]
        err_tail = (p1.stderr or "").strip()[-400:]
        if out_tail or err_tail:
            _log(log_path, f"Data fetch diag stdout={out_tail!r} stderr={err_tail!r}")
        return False, f"DATA_FETCH_RC_{p1.returncode}"

    # 2. 探测实盘净值并落盘 NAV
    probe = _probe_live(paths, env_name, "postclose")
    if probe is None:
        probe = _probe_live(paths, paths.get("fallback_readonly_env", "env_7x24"), "postclose_7x24")
    if probe is None:
        return False, "PROBE_FAILED_BOTH_ENVS"

    acct = _extract_account(probe)
    tday = str((probe.get("meta") or {}).get("trading_day") or datetime.now().strftime("%Y%m%d"))
    append_live_nav(RAMAN_Q_ROOT / "data" / "ledger" / "live_nav_history.csv", tday, acct)
    _log(log_path, f"NAV recorded: day={tday}, equity={acct['balance']}, margin={acct['margin_ratio_pct']}%")

    # 3. 生成最新 RAMAN-Q v1 Stage 1 目标单
    sig_date = _expected_signal_day(datetime.now(), "NIGHT")
    res = build_latest_v1_targets(paths, probe, max_port_margin_ratio=max_mg,
                                  expected_signal_date=sig_date, publish=False)
    rep = check_data_freshness_gate(
        Path(paths["spot_basis_path"]),
        Path(paths["contracts_dir"]),
        expected_signal_date=sig_date,
        required_symbols=res["authorized_symbols"],
        held_contracts=[(sym, target["instrument_id"]) for sym, target in res["targets"].items()],
    )
    _log(log_path, f"Targets generated: sig={sig_date}, est_mg={res['est_margin_pct']}%, freshness_ok={rep.ok}, allow_new={rep.allow_new_risk}")
    if not rep.ok or not rep.allow_new_risk:
        return False, "TARGETS_DATA_NOT_READY"
    publish_targets(paths, res)
    return True, f"sig={sig_date} est_mg={res['est_margin_pct']}% fresh={rep.ok}"


def _slot_session_exec(paths: dict[str, Any], env_name: str, log_path: Path, *, session: str, dry_run: bool, max_mg: float, paths_json: Path | None = None) -> tuple[bool, str]:
    targets_path = Path(paths["active_targets_path"])
    if not targets_path.exists():
        return False, "ACTIVE_TARGETS_MISSING"
    full_doc = json.loads(targets_path.read_text(encoding="utf-8"))
    sig_date = _expected_signal_day(datetime.now(), session)
    full_targets = full_doc.get("targets") or {}
    if (full_doc.get("signal_date") != sig_date or full_doc.get("signal_valid") is not True
            or not full_targets or set(full_doc.get("authorized_symbols", [])) != set(full_targets)):
        return False, f"TARGETS_NOT_READY:expected={sig_date}:actual={full_doc.get('signal_date')}"

    probe = _probe_live(paths, env_name, f"pre_{session.lower()}")
    if probe is None:
        return False, "PRE_EXEC_PROBE_FAILED"
    _, held_phys = extract_alloc_positions(probe)

    orders = probe["queries"]["orders_after"]["payload"]
    if any(o.get("is_terminal") is not True or o.get("is_working") for o in orders):
        return False, "ACTIVE_OR_UNKNOWN_ORDERS"
    session_targets = {s: v for s, v in full_targets.items() if session == "DAY" or is_night_symbol(s)}
    differences = _position_differences(session_targets, probe)
    scoped_targets = {s: session_targets[s] for s in differences}
    if not scoped_targets:
        return True, "NO_DIFF_COMPLETE"

    sub_doc = dict(full_doc)
    sub_doc["targets"] = scoped_targets
    sub_doc["authorized_symbols"] = sorted(scoped_targets.keys())

    # 等待 12s 规避 SimNow TD 连续登录限流（置于 _probe_live 之后、MD L1 刷新之前，避免行情陈旧）
    time.sleep(12.0)

    live_tgt_path = Path(paths["live_logs_dir"]) / f"targets_{session.lower()}_l1_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    live_tgt_path, n_ref = refresh_targets_l1_prices(
        sub_doc, Path(paths["ctp_config_path"]), env_name, live_tgt_path, cross_ticks=2, held_phys=held_phys,
    )
    _log(log_path, f"[{session}] L1 refreshed {n_ref}/{len(scoped_targets)} symbols -> {live_tgt_path.name}")

    day_tag = datetime.now().strftime("%Y%m%d")
    mode_flag = [] if dry_run else ["--live"]

    for attempt in (1, 2):
        if attempt == 2:
            probe = _probe_live(paths, env_name, f"{session.lower()}_retry_probe")
            if probe is None:
                return False, f"RETRY_PROBE_FAILED batch_attempt=2"
            held_phys = _extract_held_phys(probe)
            retry_tgt_path = Path(paths["live_logs_dir"]) / f"targets_{session.lower()}_l1_{datetime.now().strftime('%Y%m%d_%H%M%S')}_r2.json"
            live_tgt_path, refreshed = refresh_targets_l1_prices(
                tgt_doc, Path(paths["ctp_config_path"]), env_name, retry_tgt_path,
                cross_ticks=2, held_phys=held_phys,
            )
            _log(log_path, f"[{session}] Retry L1 refreshed {refreshed}/{len(session_targets)} symbols -> {live_tgt_path.name}")
        batch_id = f"daemon_{session.lower()}_{day_tag}_r{attempt}"
        result_path = live_tgt_path.with_name(f"{live_tgt_path.stem}_r{attempt}_result.json")
        global_opts = ["--paths-json", str(paths_json)] if paths_json is not None else []
        args = [*global_opts, "execute", *mode_flag, "--env", env_name, "--targets-json", str(live_tgt_path),
                "--batch-id", batch_id, "--expected-signal-date", sig_date, "--max-margin-ratio", str(max_mg),
                "--require-fresh-targets", "--out", str(result_path)]
        proc = _run_py(EXEC_DIR / "run_raman_q_v1_live.py", args, timeout=300)
        try:
            result = json.loads(result_path.read_text(encoding="utf-8")) if result_path.exists() else {}
        except Exception:
            result = {}
        _log(log_path, f"[{session}] exec attempt={attempt} rc={proc.returncode} batch={batch_id} status={result.get('status')}")
        if proc.returncode != 0 and not result:
            _log(log_path, f"[{session}] exec raw stderr={(proc.stderr or '')[-300:]!r} stdout={(proc.stdout or '')[-300:]!r}")
        if proc.returncode == 0:
            if dry_run:
                return True, f"PLAN_OK batch={batch_id}"
            after = _probe_live(paths, env_name, f"post_{session.lower()}")
            if after is None:
                return False, f"POST_EXEC_PROBE_FAILED batch={batch_id}"
            remaining = _position_differences(session_targets, after)
            active = any(o.get("is_terminal") is not True or o.get("is_working")
                         for o in after["queries"]["orders_after"]["payload"])
            if remaining or active:
                gap_skipped_syms = {
                    str((ev.get("detail") or {}).get("sym") or "").strip().upper()
                    for ev in (result.get("events") or [])
                    if ev.get("phase") == "PHASE3_OPEN"
                    and ev.get("action") in ("ADVERSE_GAP_SKIP", "ADVERSE_GAP_CAPPED_UNFILLED")
                }
                gap_skipped_syms.discard("")
                if (not active) and remaining and set(remaining.keys()).issubset(gap_skipped_syms):
                    msg = f"EXEC_OK_GAP_GUARD_SKIPPED batch={batch_id} skipped={sorted(remaining.keys())}"
                    _log(log_path, msg)
                    return True, msg
                detail = f"EXEC_INCOMPLETE batch={batch_id} active={active} remaining={remaining}"
                _log(log_path, detail)
                return False, detail
            return True, f"EXEC_RECONCILED batch={batch_id}"
        if attempt == 1 and _can_retry_snapshot(result):
            time.sleep(20.0)
            continue
        return False, f"EXEC_RC_{proc.returncode}: {result.get('status')} {result.get('reason', '')}"
    return False, "EXEC_RETRY_EXHAUSTED"


_DAEMON_LOCK_FH = None

def _acquire_daemon_lock(lock_path: Path) -> bool:
    global _DAEMON_LOCK_FH
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fh = None
    try:
        fh = open(lock_path, "a+", encoding="utf-8")
        if os.name == "nt":
            import msvcrt
            fh.seek(0)
            msvcrt.locking(fh.fileno(), msvcrt.LK_NBLCK, 1)
        fh.seek(0)
        fh.truncate()
        fh.write(str(os.getpid()))
        fh.flush()
        _DAEMON_LOCK_FH = fh
        return True
    except OSError:
        if fh is not None:
            try:
                fh.close()
            except OSError:
                pass
        return False


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="RAMAN-Q v1 无人值守全自动 CTP 守护进程")
    parser.add_argument("--paths-json", type=Path, default=DEFAULT_CONFIG_JSON)
    parser.add_argument("--env", type=str, default=None)
    parser.add_argument("--max-margin-ratio", type=float, default=0.65)
    parser.add_argument("--dry-run", action="store_true", help="仅干跑不发实盘单（测试用）")
    parser.add_argument("--once", action="store_true", help="仅执行一次时钟检查后退出（自检用）")
    args = parser.parse_args(argv)
    if not 0 < args.max_margin_ratio <= 0.65:
        parser.error("--max-margin-ratio must be > 0 and <= 0.65")

    paths = load_live_paths(args.paths_json)
    env_name = args.env or paths["default_env"]
    log_path = Path(paths["live_logs_dir"]) / "daemon.log"
    hb_path = Path(paths["live_logs_dir"]) / "daemon_heartbeat.json"
    lock_path = RAMAN_Q_ROOT / "data" / "ledger" / "daemon.lock"
    if not _acquire_daemon_lock(lock_path):
        _log(log_path, "[BLOCKED] Another RAMAN-Q v1 daemon instance is already running.")
        return 1

    ledger_name = "daemon_slots_dryrun.json" if args.dry_run else "daemon_slots.json"
    slot_ledger = DaemonSlotLedger(RAMAN_Q_ROOT / "data" / "ledger" / ledger_name)
    once_failed = False

    _log(log_path, f"=== RAMAN-Q v1 Autonomous Daemon STARTED (pid={os.getpid()}, env={env_name}, dry_run={args.dry_run}, cap={args.max_margin_ratio*100:.0f}%) ===")
    last_hb = 0.0

    # 交易日调度槽位：(slot_name, start_hhmm, end_hhmm)
    # 保持 DAY_EXEC_0901 / NIGHT_EXEC_2101 槽位键名不变以兼容 DaemonSlotLedger 历史账本，仅将开窗时间延后至 09:05 / 21:05
    schedule = [
        ("DAY_EXEC_0901", (9, 5), (9, 25)),
        ("POSTCLOSE_DATA_1535", (15, 35), (17, 30)),
        ("PRE_NIGHT_FALLBACK_2035", (20, 35), (20, 56)),
        ("NIGHT_EXEC_2101", (21, 5), (21, 25)),
    ]

    try:
        while True:
            now = datetime.now()
            day_str = now.strftime("%Y-%m-%d")
            hm = (now.hour, now.minute)

            if time.time() - last_hb >= 600.0 or args.once:
                _write_heartbeat(hb_path, "RUNNING", {"env": env_name, "dry_run": args.dry_run, "max_margin_ratio": args.max_margin_ratio})
                last_hb = time.time()

            if now.weekday() < 5:  # 周一至周五
                for slot_name, t_start, t_end in schedule:
                    if not (t_start <= hm <= t_end):
                        continue
                    cur_status = slot_ledger.get_status(day_str, slot_name)
                    if cur_status in {SlotStatus.COMPLETED, SlotStatus.FAILED}:
                        continue
                    now_iso = now.strftime("%Y-%m-%dT%H:%M:%S+08:00")
                    # 若 15:35 盘后槽位已经完成，20:35 兜底槽位跳过重抓直接标记完成
                    if slot_name == "PRE_NIGHT_FALLBACK_2035" and slot_ledger.get_status(day_str, "POSTCLOSE_DATA_1535") == SlotStatus.COMPLETED:
                        slot_ledger.set_record(day_str, slot_name, SlotStatus.COMPLETED, at=now_iso, detail="SKIPPED_POSTCLOSE_ALREADY_OK")
                        continue

                    _log(log_path, f"[TRIGGER] slot={slot_name} date={day_str}")
                    try:
                        if slot_name in {"POSTCLOSE_DATA_1535", "PRE_NIGHT_FALLBACK_2035"}:
                            ok, info = _slot_postclose_data_and_plan(paths, env_name, log_path, max_mg=args.max_margin_ratio)
                        elif slot_name == "NIGHT_EXEC_2101":
                            ok, info = _slot_session_exec(paths, env_name, log_path, session="NIGHT", dry_run=args.dry_run, max_mg=args.max_margin_ratio, paths_json=args.paths_json)
                        else:
                            ok, info = _slot_session_exec(paths, env_name, log_path, session="DAY", dry_run=args.dry_run, max_mg=args.max_margin_ratio, paths_json=args.paths_json)
                    except Exception as exc:
                        ok = False
                        info = f"{type(exc).__name__}: {exc}"
                        _log(log_path, f"[EXCEPTION] slot={slot_name} -> {info}\n{traceback.format_exc()}")

                    try:
                        slot_ledger.set_record(
                            day_str, slot_name,
                            SlotStatus.COMPLETED if ok else SlotStatus.FAILED,
                            at=now_iso, detail=info,
                        )
                    except Exception as persist_exc:
                        _log(log_path, f"[PERSIST_ERR] slot={slot_name} -> {persist_exc}")
                    if not ok:
                        once_failed = True
                    _log(log_path, f"[{'DONE' if ok else 'FAIL'}] slot={slot_name} -> {info}")

            if args.once:
                break
            time.sleep(30.0)
    finally:
        if _DAEMON_LOCK_FH is not None:
            try:
                if os.name == "nt":
                    import msvcrt
                    _DAEMON_LOCK_FH.seek(0)
                    msvcrt.locking(_DAEMON_LOCK_FH.fileno(), msvcrt.LK_UNLCK, 1)
                _DAEMON_LOCK_FH.close()
            except OSError:
                pass
        if lock_path.exists():
            try:
                if lock_path.read_text(encoding="utf-8").strip() == str(os.getpid()):
                    lock_path.unlink(missing_ok=True)
            except OSError:
                pass
    return 1 if (args.once and once_failed) else 0


if __name__ == "__main__":
    raise SystemExit(main())
