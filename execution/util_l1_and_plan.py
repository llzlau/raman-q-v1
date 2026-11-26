"""
Module: execution.util_l1_and_plan
Business Role: RAMAN-Q v1 无人值守实盘辅助管线（实时 L1 盘口刷新 + RamanQV1Engine 目标生成 + 每日真实净值 NAV 落盘）
Input Dependencies: core.engine, core.session, openctp_ctp.mdapi, util_data_hygiene, util_alpha_portfolio, util_specs
Core Outputs: append_live_nav, load_nav_history, fetch_live_l1_quotes, refresh_targets_l1_prices, build_latest_v1_targets
"""

from __future__ import annotations

import csv
from datetime import datetime, timedelta, timezone
import json
import math
import os
from pathlib import Path
import re
import statistics
import sys
import tempfile
import threading
import time
from typing import Any

EXEC_DIR = Path(__file__).resolve().parent
RAMAN_Q_ROOT = EXEC_DIR.parent
PLAT_DIR = Path(os.environ.get("RAMAN_PLATFORM_DIR", str(RAMAN_Q_ROOT / "external_platform")))
V3_DIR = Path(os.environ.get("RAMAN_V3_DIR", str(RAMAN_Q_ROOT / "external_v3")))
V4_DIR = Path(os.environ.get("RAMAN_V4_DIR", str(RAMAN_Q_ROOT / "external_v4")))
for _p in (RAMAN_Q_ROOT, EXEC_DIR, V4_DIR, V3_DIR, PLAT_DIR):
    if _p.exists() and str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

try:
    import util_alpha_portfolio as port_mod  # noqa: E402
    import util_data_hygiene as dh  # noqa: E402
    import util_specs as sp  # noqa: E402
except ImportError:  # pragma: no cover
    port_mod = None
    dh = None

    class _FallbackSpecs:
        COMMODITY_SPECS: dict[str, dict[str, Any]] = {}

    sp = _FallbackSpecs()
from core.engine import RamanQV1Engine  # noqa: E402


def _sym_from_inst(inst: str) -> str:
    m = re.match(r"^([A-Za-z]+)", str(inst or "").strip())
    return m.group(1).upper() if m else ""


def append_live_nav(nav_csv: Path, trading_day: str, account: dict[str, Any]) -> None:
    """按交易日去重记录每日真实实盘权益到 CSV，自动积累 25 天 REAL_NAV。"""
    nav_csv.parent.mkdir(parents=True, exist_ok=True)
    rows: dict[str, dict[str, str]] = {}
    if nav_csv.exists():
        with nav_csv.open("r", encoding="utf-8", newline="") as f:
            for r in csv.DictReader(f):
                if r.get("trading_day"):
                    rows[r["trading_day"]] = r
    rows[trading_day] = {
        "trading_day": trading_day,
        "recorded_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "equity": f"{float(account.get('balance', 0.0)):.2f}",
        "available": f"{float(account.get('available', 0.0)):.2f}",
        "curr_margin": f"{float(account.get('curr_margin', 0.0)):.2f}",
        "margin_ratio_pct": f"{float(account.get('margin_ratio_pct', 0.0)):.2f}",
    }
    cols = ["trading_day", "recorded_at", "equity", "available", "curr_margin", "margin_ratio_pct"]
    with nav_csv.open("w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for k in sorted(rows.keys()):
            w.writerow(rows[k])


def load_nav_history(nav_csv: Path) -> list[float]:
    if not nav_csv.exists():
        return []
    out: list[float] = []
    with nav_csv.open("r", encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f):
            try:
                v = float(r.get("equity", 0.0))
                if math.isfinite(v) and v > 0.0:
                    out.append(v)
            except Exception:
                continue
    return out


def load_broker_margin_ratios(verified_margin_path: Path) -> tuple[dict[str, float], float]:
    per_sym: dict[str, float] = {}
    ratios: list[float] = []
    if verified_margin_path.exists():
        raw = json.loads(verified_margin_path.read_text(encoding="utf-8"))
        for item in raw.get("queries", {}).get("margin_rates", []):
            payload = item.get("payload") or []
            if not payload:
                continue
            p = payload[0]
            sym = _sym_from_inst(p.get("instrument_id", ""))
            if sym not in sp.COMMODITY_SPECS:
                continue
            rm = max(float(p.get("long_margin_ratio_by_money", 0.0) or 0.0), float(p.get("short_margin_ratio_by_money", 0.0) or 0.0))
            if 0.0 < rm <= 1.0:
                per_sym[sym] = rm
                ratios.append(rm / float(sp.COMMODITY_SPECS[sym]["margin"]))
    fallback_mult = statistics.mean(ratios) if ratios else 1.7238
    return per_sym, fallback_mult


def extract_alloc_positions(probe_data: dict[str, Any]) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, int]]]:
    """返回 (供 allocator 使用的持仓字典, 供白盘接续使用的物理合约持仓 {sym: {inst: signed_lots}})。"""
    phys: dict[str, dict[str, int]] = {}
    q_pos = probe_data.get("queries", {}).get("positions", {})
    for row in (q_pos.get("payload") or []) if isinstance(q_pos, dict) else []:
        inst = str(row.get("instrument_id", "")).strip()
        lots = int(row.get("position", 0) or 0)
        if not inst or lots == 0:
            continue
        sym = _sym_from_inst(inst)
        if not sym:
            continue
        d_raw = str(row.get("posi_direction", row.get("direction", ""))).strip().upper()
        sign = 1 if d_raw in {"LONG", "2", "BUY", "+1"} else -1
        phys.setdefault(sym, {})
        phys[sym][inst] = phys[sym].get(inst, 0) + sign * lots
    alloc_pos: dict[str, dict[str, Any]] = {}
    for sym, inst_map in phys.items():
        net = sum(inst_map.values())
        if net != 0:
            alloc_pos[sym] = {"lots": abs(net), "direction": 1 if net > 0 else -1}
    return alloc_pos, phys


def build_latest_v1_targets(
    paths: dict[str, Any],
    probe_data: dict[str, Any],
    *,
    max_port_margin_ratio: float = 0.65,
    expected_signal_date: str | None = None,
    publish: bool = True,
) -> dict[str, Any]:
    """调用封板 core.engine.RamanQV1Engine 生成最新目标单并落盘 active_stage1_targets.json。"""
    q_acct = probe_data.get("queries", {}).get("account", {})
    payload = q_acct.get("payload", []) if isinstance(q_acct, dict) else []
    acct_row = payload[0] if isinstance(payload, list) and payload else (payload if isinstance(payload, dict) else {})
    equity = float(acct_row.get("balance", 0.0) or 0.0)
    if not (math.isfinite(equity) and equity > 0.0):
        raise ValueError(f"Invalid live equity from probe: {equity!r}")

    alloc_pos, _ = extract_alloc_positions(probe_data)
    broker_margins, fallback_mult = load_broker_margin_ratios(Path(paths["verified_margin_path"]))
    nav_hist = load_nav_history(RAMAN_Q_ROOT / "data" / "ledger" / "live_nav_history.csv")

    basis = dh.load_basis()
    bars, _ = dh.load_contract_bars()
    market, _, _ = dh.build_market(basis, bars)
    features_spot = port_mod.prepare_portfolio_features(market, atr_trail_mult=3.5, soft_spot_gate=True)

    eng = RamanQV1Engine()
    res = eng.generate_targets(
        market,
        features_spot,
        equity=equity,
        alloc_positions=alloc_pos,
        req_syms=sorted(sp.COMMODITY_SPECS.keys()),
        broker_margin_ratios=broker_margins,
        fallback_margin_mult=fallback_mult,
        expected_signal_date=expected_signal_date,
        max_port_margin_ratio=max_port_margin_ratio,
        nav_history=nav_hist if len(nav_hist) >= 25 else None,
        peak_equity=max(nav_hist) if nav_hist else None,
    )
    if not res.get("ok", False):
        raise RuntimeError(f"RamanQV1Engine.generate_targets failed: {res}")

    res["generated_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    res["equity_used"] = round(equity, 2)
    if publish:
        publish_targets(paths, res)
    return res


def publish_targets(paths: dict[str, Any], res: dict[str, Any]) -> None:
    active_path = Path(paths["active_targets_path"])
    active_path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(res, ensure_ascii=False, indent=2)
    arch_path = active_path.parent / f"targets_{res['signal_date']}.json"
    arch_path.write_text(payload, encoding="utf-8")
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=active_path.parent, delete=False) as f:
        pending = Path(f.name)
        f.write(payload)
    try:
        pending.replace(active_path)
    finally:
        pending.unlink(missing_ok=True)


def fetch_live_l1_quotes(ctp_config_path: Path, env_name: str, instruments: list[str], timeout_sec: float = 12.0) -> dict[str, dict[str, float]]:
    """通过 openctp_ctp.mdapi 订阅并抓取一组物理合约的实时 L1 盘口。"""
    insts = sorted({str(x).strip() for x in instruments if str(x).strip()})
    if not insts:
        return {}
    from openctp_ctp import mdapi  # noqa: E402

    cfg = json.loads(ctp_config_path.read_text(encoding="utf-8"))
    env_cfg = cfg["envs"][env_name]
    md_front = env_cfg["md_front"]
    quotes: dict[str, dict[str, float]] = {}
    done_ev = threading.Event()

    class _MdSpi(mdapi.CThostFtdcMdSpi):
        def __init__(self, api: Any):
            super().__init__()
            self.api = api

        def OnFrontConnected(self):
            req = mdapi.CThostFtdcReqUserLoginField()
            req.BrokerID = str(cfg.get("broker_id", ""))
            req.UserID = str(cfg.get("user_id", ""))
            req.Password = str(cfg.get("password", ""))
            self.api.ReqUserLogin(req, 1)

        def OnRspUserLogin(self, pRspUserLogin, pRspInfo, nRequestID, bIsLast):
            self.api.SubscribeMarketData([i.encode("utf-8") for i in insts], len(insts))

        def OnRtnDepthMarketData(self, pData):
            if pData is None:
                return
            inst = str(pData.InstrumentID).strip()
            bid1 = float(pData.BidPrice1)
            ask1 = float(pData.AskPrice1)
            last_p = float(pData.LastPrice)
            up_lim = float(pData.UpperLimitPrice)
            lo_lim = float(pData.LowerLimitPrice)
            valid_b = bid1 if (math.isfinite(bid1) and 0.0 < bid1 < 1e15) else 0.0
            valid_a = ask1 if (math.isfinite(ask1) and 0.0 < ask1 < 1e15) else 0.0
            valid_l = last_p if (math.isfinite(last_p) and 0.0 < last_p < 1e15) else 0.0
            try:
                ms = int(pData.UpdateMillisec)
                if not (0 <= ms <= 999):
                    return
                source = datetime.strptime(
                    f"{pData.ActionDay} {pData.UpdateTime}", "%Y%m%d %H:%M:%S",
                ).replace(microsecond=ms * 1000, tzinfo=timezone(timedelta(hours=8))).timestamp()
            except (AttributeError, TypeError, ValueError, OverflowError):
                return
            prev_q = quotes.get(inst)
            if prev_q is not None and source < float(prev_q.get("source_epoch", 0.0)):
                return
            bid_vol_ok = getattr(pData, "BidVolume1", 1)
            ask_vol_ok = getattr(pData, "AskVolume1", 1)
            two_sided = (
                0 < valid_b <= valid_a
                and int(bid_vol_ok) > 0
                and int(ask_vol_ok) > 0
                and 0 <= time.time() - source <= 1.0
            )
            if two_sided:
                quotes[inst] = {
                    "bid1": valid_b,
                    "ask1": valid_a,
                    "source_epoch": source,
                    "last": valid_l or valid_b or valid_a,
                    "upper_limit": up_lim if (math.isfinite(up_lim) and 0.0 < up_lim < 1e15) else 0.0,
                    "lower_limit": lo_lim if (math.isfinite(lo_lim) and 0.0 < lo_lim < 1e15) else 0.0,
                }
                if len(quotes) >= len(insts):
                    done_ev.set()
            else:
                # 较新的单边/无量/交叉盘口到达时，撤销旧缓存避免复用过期双边盘口
                quotes.pop(inst, None)

    with tempfile.TemporaryDirectory(prefix="raman_md_") as td:
        api = mdapi.CThostFtdcMdApi.CreateFtdcMdApi(str(Path(td) / "md_"))
        spi = _MdSpi(api)
        api.RegisterSpi(spi)
        api.RegisterFront(md_front)
        api.Init()
        done_ev.wait(timeout=timeout_sec)
        if len(quotes) < len(insts):
            time.sleep(0.15)
        api.RegisterSpi(None)
        api.Release()
    return {inst: q for inst, q in quotes.items() if 0 <= time.time() - q["source_epoch"] <= 1.0}


TIER2_CROSS_SYMBOLS: frozenset[str] = frozenset({"LH", "LC", "SI", "JD", "J", "JM", "SN", "SS", "PB"})


def get_symbol_tick(sym: str) -> float:
    """获取品种最小变动价位 tick（默认 1.0）。"""
    sym_norm = str(sym or "").strip().upper()
    return float(sp.COMMODITY_SPECS.get(sym_norm, {}).get("tick", 1.0))


def resolve_cross_ticks(
    sym: str,
    cur_lots: int,
    tgt_lots: int,
    *,
    default_cross_ticks: int = 2,
    tiered: bool = True,
    bid1: float | None = None,
    ask1: float | None = None,
    tick: float | None = None,
    is_roll: bool = False,
) -> int:
    """分层穿价跳数：Tier-2 或宽点差(>1.5*tick)保留 2t；非换月紧急平/减/反手保留 2t；Tier-1 窄点差开/加仓及换月腿降为 1t。"""
    base = int(default_cross_ticks)
    if not tiered or base <= 0:
        return base
    sym_norm = str(sym or "").strip().upper()
    wide_spread = False
    if bid1 is not None and ask1 is not None and float(bid1) > 0.0 and float(ask1) > 0.0:
        eff_tick = float(tick) if (tick is not None and float(tick) > 0.0) else float(sp.COMMODITY_SPECS.get(sym_norm, {}).get("tick", 1.0))
        wide_spread = (float(ask1) - float(bid1)) > (1.5 * eff_tick + 1e-9)
    if sym_norm in TIER2_CROSS_SYMBOLS or wide_spread:
        return max(base, 2)
    if is_roll:
        return 1
    is_close_or_flip = (cur_lots != 0) and ((cur_lots * tgt_lots <= 0) or (abs(tgt_lots) < abs(cur_lots)))
    if is_close_or_flip:
        return max(base, 2)
    return 1


def compute_l1_limit_price(
    sym: str,
    direction: int,
    quote: dict[str, float],
    *,
    cross_ticks: int,
    tick: float | None = None,
) -> float:
    """根据最新 L1 盘口与穿价跳数计算限价委托价格（自动受涨跌停板约束）。"""
    sym_norm = str(sym or "").strip().upper()
    eff_tick = float(tick) if (tick is not None and float(tick) > 0.0) else float(sp.COMMODITY_SPECS.get(sym_norm, {}).get("tick", 1.0))
    last_p = float(quote.get("last") or quote.get("last_price") or 0.0)
    bid1 = float(quote.get("bid1") or last_p or 0.0)
    ask1 = float(quote.get("ask1") or last_p or 0.0)
    up_lim = float(quote.get("upper_limit") or 0.0)
    lo_lim = float(quote.get("lower_limit") or 0.0)
    eff_cross = max(0, int(cross_ticks))
    if direction > 0:
        if ask1 <= 0.0:
            return 0.0
        px = ask1 + eff_cross * eff_tick
        if up_lim > 0.0:
            px = min(px, math.floor(up_lim / eff_tick + 1e-9) * eff_tick)
        if lo_lim > 0.0:
            px = max(px, math.ceil(lo_lim / eff_tick - 1e-9) * eff_tick)
    else:
        if bid1 <= 0.0:
            return 0.0
        px = bid1 - eff_cross * eff_tick
        if lo_lim > 0.0:
            px = max(px, math.ceil(lo_lim / eff_tick - 1e-9) * eff_tick)
        if up_lim > 0.0:
            px = min(px, math.floor(up_lim / eff_tick + 1e-9) * eff_tick)
    return round(px, 6) if (math.isfinite(px) and px > 0.0) else 0.0


def refresh_targets_l1_prices(
    targets_doc: dict[str, Any],
    ctp_config_path: Path,
    env_name: str,
    out_path: Path,
    *,
    cross_ticks: int = 2,
    held_phys: dict[str, dict[str, int]] | None = None,
    tiered_cross: bool = True,
) -> tuple[Path, int]:
    """用实时 L1 盘口刷新目标单的 est_price（默认启用分层穿价：平/减/反手及 Tier-2 品种用 cross_ticks=2，Tier-1 纯开/加仓用 1 tick；传 tiered_cross=False 可退回统一 cross_ticks），返回 (新目标路径, 成功刷新数)。"""
    doc = json.loads(json.dumps(targets_doc))
    t_map = doc.get("targets") or {}
    insts = [str(v.get("instrument_id", "")).strip() for v in t_map.values() if v.get("instrument_id")]
    quotes = fetch_live_l1_quotes(ctp_config_path, env_name, insts)
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    refreshed = 0
    for sym, info in t_map.items():
        inst = str(info.get("instrument_id", "")).strip()
        q = quotes.get(inst)
        if not q:
            continue
        sym_norm = str(sym or "").strip().upper()
        tick = float(sp.COMMODITY_SPECS.get(sym_norm, {}).get("tick", 1.0))
        held_map = (held_phys or {}).get(sym)
        if held_map is None and sym_norm != sym:
            held_map = (held_phys or {}).get(sym_norm)
        held_map = held_map or {}
        cur_lots = sum(held_map.values())
        cur_inst_lots = sum(v for k, v in held_map.items() if str(k).strip().upper() == inst.upper())
        tgt_lots = int(info.get("signed_lots", 0))
        is_roll = bool(tgt_lots != 0 and cur_lots != 0 and cur_inst_lots != cur_lots and (tgt_lots * cur_lots > 0))
        delta = (tgt_lots - cur_inst_lots) if is_roll else (tgt_lots - cur_lots)
        leg_cross = resolve_cross_ticks(
            sym_norm,
            cur_inst_lots if is_roll else cur_lots,
            tgt_lots,
            default_cross_ticks=cross_ticks,
            tiered=tiered_cross,
            bid1=q["bid1"],
            ask1=q["ask1"],
            tick=tick,
            is_roll=is_roll,
        )
        if delta > 0:
            px = q["ask1"] + leg_cross * tick
            if q["upper_limit"] > 0:
                px = min(px, q["upper_limit"])
        elif delta < 0:
            px = q["bid1"] - leg_cross * tick
            if q["lower_limit"] > 0:
                px = max(px, q["lower_limit"])
        else:
            px = q["last"]
        if math.isfinite(px) and px > 0:
            info["est_price"] = round(px, 6)
            info["live_bid1"] = q["bid1"]
            info["live_ask1"] = q["ask1"]
            info["quoted_at"] = now_str
            refreshed += 1
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(doc, ensure_ascii=False, indent=2), encoding="utf-8")
    return out_path, refreshed
