"""
Module: run_demo_e2e.py
Business Role: Zero-config end-to-end execution + risk gate + monitor demo using a Mock CTP adapter.
Input Dependencies: signal_protocol, run_nexus_exec_next, margin_gate, data_freshness_and_scheduler, monitor.collector
Core Outputs: End-to-end console report covering signal -> reconcile -> Phase 1 -> Phase 2 -> Phase 3 -> monitor snapshot
"""

from __future__ import annotations

from datetime import datetime, timedelta
import json
from pathlib import Path
import sys
import tempfile
from typing import Any

_EXEC_DIR = Path(__file__).resolve().parent
_REPO_ROOT = _EXEC_DIR.parent
_MONITOR_DIR = _REPO_ROOT / "raman-monitor"

for _p in (str(_EXEC_DIR), str(_MONITOR_DIR)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from data_freshness_and_scheduler import DataFreshnessReport
from margin_gate import MarginGateLimits
from monitor.collector import collect_snapshot
from monitor.config import MonitorConfig
from run_nexus_exec_next import (
    ExecutionStateStore,
    NexusExecutionRunner,
    OrderSubmitResult,
    TargetSpec,
)
from signal_protocol import (
    BaselineBreakoutSignalProvider,
    InstrumentMeta,
    SignalProvider,
)


def _build_synthetic_market_data() -> tuple[dict[str, list[dict[str, float]]], dict[str, InstrumentMeta]]:
    """
    Create 45-bar synthetic OHLCV series for 3 symbols:
    - RB (rb2701): consolidates inside 40d range -> flat (0), triggering Phase 1 close of held 4 lots.
    - AU (au2706): breaks out above 40d high -> +1 lot long, normal quote -> passes MarginGate + Option C Zone 1.
    - CU (cu2701): breaks out above 40d high -> +1 lot long, +4.5% gap quote -> blocked by Option C Zone 3 guard.
    """
    instruments = {
        "RB": InstrumentMeta("RB", "rb2701", "SHFE", contract_multiplier=10.0, est_commission_per_lot=6.0),
        "AU": InstrumentMeta("AU", "au2706", "SHFE", contract_multiplier=1000.0, est_commission_per_lot=20.0),
        "CU": InstrumentMeta("CU", "cu2701", "SHFE", contract_multiplier=5.0, est_commission_per_lot=15.0),
    }

    rb_bars = [
        {"high": 3550.0, "low": 3450.0, "close": 3500.0 + ((i % 5) - 2) * 5.0}
        for i in range(44)
    ]
    rb_bars.append({"high": 3510.0, "low": 3485.0, "close": 3500.0})

    au_bars = [
        {"high": 595.0, "low": 575.0, "close": 585.0 + (i % 4) * 1.5}
        for i in range(44)
    ]
    au_bars.append({"high": 602.0, "low": 592.0, "close": 600.0})

    cu_bars = [
        {"high": 74500.0, "low": 72500.0, "close": 73500.0 + (i % 4) * 150.0}
        for i in range(44)
    ]
    cu_bars.append({"high": 75200.0, "low": 74200.0, "close": 75000.0})

    return {"RB": rb_bars, "AU": au_bars, "CU": cu_bars}, instruments


class MockCtpBrokerAdapter:
    """In-memory Mock CTP adapter implementing BrokerExecutionAdapter for zero-config E2E demos."""

    def __init__(self, *, env_name: str, account: str, trading_day: str) -> None:
        self.env_name = env_name
        self.account = account
        self.trading_day = trading_day
        self.fetch_count = 0
        self.submitted_orders: list[dict[str, Any]] = []
        self._order_seq = 0
        self._rb_yd_lots = 3
        self._rb_today_lots = 1
        self._au_long_lots = 0

    def _positions_payload(self) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        rb_total = self._rb_yd_lots + self._rb_today_lots
        if rb_total > 0:
            rows.append(
                {
                    "exchange_id": "SHFE",
                    "instrument_id": "rb2701",
                    "posi_direction": "2",
                    "hedge_flag": "1",
                    "position": rb_total,
                    "yd_position": self._rb_yd_lots,
                    "today_position": self._rb_today_lots,
                    "use_margin": rb_total * 3500.0 * 10.0 * 0.16,
                    "trading_day": self.trading_day,
                }
            )
        if self._au_long_lots > 0:
            rows.append(
                {
                    "exchange_id": "SHFE",
                    "instrument_id": "au2706",
                    "posi_direction": "2",
                    "hedge_flag": "1",
                    "position": self._au_long_lots,
                    "yd_position": 0,
                    "today_position": self._au_long_lots,
                    "use_margin": self._au_long_lots * 600.0 * 1000.0 * 0.14,
                    "trading_day": self.trading_day,
                }
            )
        return rows

    def fetch_snapshot(self) -> dict[str, Any]:
        self.fetch_count += 1
        positions = self._positions_payload()
        curr_margin = sum(float(p["use_margin"]) for p in positions)
        balance = 1_000_000.0
        available = balance - curr_margin
        env = {"ok": True, "expected_account": self.account, "trading_day": self.trading_day}
        captured_at = datetime.now().astimezone().isoformat(timespec="seconds")

        def _rate_row(inst: str, mult: int, ratio: float) -> dict[str, Any]:
            return {
                "envelope": dict(env),
                "instrument_metadata": {"envelope": dict(env)},
                "payload": [
                    {
                        "exchange_id": "",
                        "instrument_id": inst,
                        "hedge_flag": "1",
                        "is_relative": 0,
                        "verified_exchange_id": "SHFE",
                        "volume_multiple": mult,
                        "long_margin_ratio_by_money": ratio,
                        "long_margin_ratio_by_volume": 0.0,
                        "short_margin_ratio_by_money": ratio,
                        "short_margin_ratio_by_volume": 0.0,
                    }
                ],
            }

        return {
            "meta": {
                "env_name": self.env_name,
                "expected_account": self.account,
                "trading_day": self.trading_day,
                "captured_at": captured_at,
                "snapshot_dirty": False,
                "complete": True,
                "incomplete_reasons": [],
            },
            "queries": {
                "account": {
                    "envelope": dict(env),
                    "payload": {
                        "account": self.account,
                        "balance": balance,
                        "available": available,
                        "curr_margin": curr_margin,
                        "frozen_margin": 0.0,
                        "frozen_cash": 0.0,
                        "frozen_commission": 0.0,
                        "trading_day": self.trading_day,
                    },
                },
                "positions": {"envelope": dict(env), "payload": positions},
                "orders_before": {"envelope": dict(env), "payload": []},
                "orders_after": {"envelope": dict(env), "payload": []},
                "trades": {"envelope": dict(env), "payload": []},
                "margin_rates": [
                    _rate_row("rb2701", 10, 0.16),
                    _rate_row("au2706", 1000, 0.14),
                    _rate_row("cu2701", 5, 0.12),
                ],
            },
        }

    def submit_order_and_wait(
        self,
        *,
        cl_ord_id: str,
        instrument_id: str,
        exchange_id: str,
        direction: int,
        offset_flag: str,
        qty: int,
        limit_price: float,
    ) -> OrderSubmitResult:
        self._order_seq += 1
        self.submitted_orders.append(
            {
                "cl_ord_id": cl_ord_id,
                "instrument_id": instrument_id,
                "exchange_id": exchange_id,
                "direction": direction,
                "offset_flag": offset_flag,
                "qty": qty,
                "limit_price": limit_price,
            }
        )
        if instrument_id == "rb2701" and offset_flag == "CLOSE_YD":
            self._rb_yd_lots = max(0, self._rb_yd_lots - qty)
        elif instrument_id == "rb2701" and offset_flag == "CLOSE_TODAY":
            self._rb_today_lots = max(0, self._rb_today_lots - qty)
        elif instrument_id == "au2706" and offset_flag == "OPEN":
            self._au_long_lots += qty

        return OrderSubmitResult(
            cl_ord_id=cl_ord_id,
            state="ALL_TRADED",
            front_id=1,
            session_id=1001,
            order_ref=f"{self._order_seq:06d}",
            order_sys_id=f"MOCK_SYS_{self._order_seq:04d}",
            filled_qty=qty,
            detail="MOCK_FILLED",
        )


def run_demo() -> dict[str, Any]:
    """Run the complete zero-config E2E pipeline in an isolated temporary workspace."""
    env_name = "mock_simnow_demo"
    account = "DEMO_ACCT_001"
    now = datetime.now().astimezone()
    trading_day = now.strftime("%Y%m%d")
    signal_day = now.strftime("%Y-%m-%d")

    # 1. Target Generation via SignalProvider Protocol
    market_data, instruments = _build_synthetic_market_data()
    provider: SignalProvider = BaselineBreakoutSignalProvider(lookback=40, risk_budget_per_symbol=0.10, max_lots_per_symbol=2)
    assert isinstance(provider, SignalProvider)
    targets: dict[str, TargetSpec] = provider.generate_targets(market_data, instruments, capital=1_000_000.0)

    # 2. Mock L1 Quotes (AU normal within 1.5%; CU +4.5% adverse gap -> Option C Zone 3 skip)
    quoted_at = now.isoformat(timespec="seconds")
    mock_quotes = {
        "rb2701": {"bid1": 3499.0, "ask1": 3501.0, "last": 3500.0, "upper_limit": 3780.0, "lower_limit": 3220.0, "quoted_at": quoted_at},
        "au2706": {"bid1": 599.8, "ask1": 600.2, "last": 600.0, "upper_limit": 648.0, "lower_limit": 552.0, "quoted_at": quoted_at},
        "cu2701": {"bid1": 78360.0, "ask1": 78375.0, "last": 78370.0, "upper_limit": 81000.0, "lower_limit": 69000.0, "quoted_at": quoted_at},
    }

    def quote_provider(inst_list: list[str]) -> dict[str, dict[str, Any]]:
        return {inst: mock_quotes[inst] for inst in inst_list if inst in mock_quotes}

    with tempfile.TemporaryDirectory() as td:
        td_path = Path(td)
        ledger_dir = td_path / "data" / "ledger"
        targets_dir = td_path / "data" / "targets"
        logs_dir = td_path / "logs" / "live"
        for d in (ledger_dir, targets_dir, logs_dir):
            d.mkdir(parents=True, exist_ok=True)

        db_path = ledger_dir / "raman_q_v1_exec.db"
        adapter = MockCtpBrokerAdapter(env_name=env_name, account=account, trading_day=trading_day)
        store = ExecutionStateStore(db_path)
        runner = NexusExecutionRunner(
            adapter=adapter,
            state_store=store,
            lock_dir=td_path,
            env_name=env_name,
            account=account,
            trading_day=trading_day,
            authorized_symbols={"RB", "AU", "CU"},
            limits=MarginGateLimits(max_portfolio_margin_ratio=0.50, max_symbol_margin_ratio=0.20),
            quote_provider=quote_provider,
        )

        # 3. Reconcile -> Phase 1 Close -> Phase 2 Requery -> Phase 3 MarginGate & Option C Gap Guard
        fresh_ok = DataFreshnessReport(True, True, signal_day, signal_day, [], [], [])
        exec_result = runner.run_batch(
            batch_id="DEMO_E2E_001",
            mode="live",
            targets=targets,
            signal_valid=True,
            data_report=fresh_ok,
        )

        # 4. Write minimal telemetry and run raman-monitor collector snapshot
        (logs_dir / "daemon_heartbeat.json").write_text(
            json.dumps({"updated_at": now.strftime("%Y-%m-%d %H:%M:%S"), "status": "DEMO_OK"}),
            encoding="utf-8",
        )
        (targets_dir / "active_stage1_targets.json").write_text(
            json.dumps(
                {
                    "signal_date": signal_day,
                    "targets": {
                        sym: {"instrument_id": t.instrument_id, "signed_lots": t.signed_lots, "est_price": t.est_price}
                        for sym, t in targets.items()
                    },
                }
            ),
            encoding="utf-8",
        )
        (ledger_dir / "daemon_slots.json").write_text(
            json.dumps({f"{signal_day}|DEMO_E2E_001": {"status": "COMPLETED", "at": now.strftime("%Y-%m-%d %H:%M:%S")}}),
            encoding="utf-8",
        )

        cfg = MonitorConfig(raman_q_root=td_path, monitor_root=td_path / "monitor")
        monitor_snap = collect_snapshot(cfg, now=now.replace(tzinfo=None) + timedelta(seconds=1))
        hb = monitor_snap["daemon"]["heartbeat"]

        return {
            "provider": provider.name,
            "targets": {s: {"inst": t.instrument_id, "lots": t.signed_lots, "ref_price": t.ref_price} for s, t in targets.items()},
            "exec_status": exec_result["status"],
            "submitted_orders": adapter.submitted_orders,
            "broker_fetches": adapter.fetch_count,
            "events": exec_result["events"],
            "monitor_snapshot": {
                "captured_at": monitor_snap["captured_at"],
                "heartbeat_status": hb.get("status"),
                "heartbeat_age_sec": hb.get("age_sec"),
                "targets_count": monitor_snap["targets"].get("symbol_count"),
                "exec_db_intents": monitor_snap["exec_db"].get("total_intents"),
                "exec_db_by_state": monitor_snap["exec_db"].get("by_state"),
            },
        }


def main() -> int:
    summary = run_demo()
    events = summary["events"]
    gap_skips = [e["detail"] for e in events if e.get("action") == "ADVERSE_GAP_SKIP"]
    margin_gates = [e for e in events if e.get("action") == "MARGIN_GATE"]

    print("=== RAMAN-Q v1 Zero-Config End-to-End Demo ===")
    print(f"[1] SignalProvider : {summary['provider']}")
    print(f"    Targets        : {json.dumps(summary['targets'])}")
    print(f"[2] Reconcile      : Initial snapshot fetched (total broker queries={summary['broker_fetches']})")
    print(f"[3] Phase 1 Close  : {[o for o in summary['submitted_orders'] if o['offset_flag'] != 'OPEN']}")
    print("[4] Phase 2 Requery: Post-close broker snapshot verified; margin released")
    print(f"[5] Phase 3 Open   : MarginGate checks={len(margin_gates)} | Submitted={[o for o in summary['submitted_orders'] if o['offset_flag'] == 'OPEN']}")
    print(f"    Option C Guard : Skipped adverse-gap opens={gap_skips}")
    print(f"[6] Monitor Snap   : {json.dumps(summary['monitor_snapshot'])}")
    print(f"Status             : {summary['exec_status']}")
    return 0 if summary["exec_status"] == "COMPLETED" else 1


if __name__ == "__main__":
    raise SystemExit(main())
