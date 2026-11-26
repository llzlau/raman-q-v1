"""
Module: test_signal_protocol_and_demo.py
Business Role: Unit tests for public SignalProvider protocol, BaselineBreakoutSignalProvider, and zero-config E2E demo.
Input Dependencies: unittest, signal_protocol, run_demo_e2e
Core Outputs: TestSignalProtocolAndDemo
"""

from __future__ import annotations

import unittest

from run_demo_e2e import main as demo_main, run_demo
from signal_protocol import (
    BaselineBreakoutSignalProvider,
    InstrumentMeta,
    SignalProvider,
)


class TestSignalProtocolAndDemo(unittest.TestCase):
    def test_baseline_breakout_signal_provider_long_short_flat(self) -> None:
        provider = BaselineBreakoutSignalProvider(lookback=40, risk_budget_per_symbol=0.10, max_lots_per_symbol=3)
        self.assertIsInstance(provider, SignalProvider)

        instruments = {
            "LONG_SYM": InstrumentMeta("LONG_SYM", "au2706", "SHFE", contract_multiplier=1000.0),
            "SHORT_SYM": InstrumentMeta("SHORT_SYM", "rb2701", "SHFE", contract_multiplier=10.0),
            "FLAT_SYM": InstrumentMeta("FLAT_SYM", "cu2701", "SHFE", contract_multiplier=5.0),
        }
        base_bars = [{"high": 110.0, "low": 90.0, "close": 100.0} for _ in range(44)]
        market_data = {
            "LONG_SYM": base_bars + [{"high": 115.0, "low": 105.0, "close": 112.0}],
            "SHORT_SYM": base_bars + [{"high": 95.0, "low": 85.0, "close": 88.0}],
            "FLAT_SYM": base_bars + [{"high": 105.0, "low": 95.0, "close": 100.0}],
        }
        targets = provider.generate_targets(market_data, instruments, capital=1_000_000.0)
        self.assertGreater(targets["LONG_SYM"].signed_lots, 0)
        self.assertLess(targets["SHORT_SYM"].signed_lots, 0)
        self.assertEqual(targets["FLAT_SYM"].signed_lots, 0)

    def test_zero_config_e2e_demo_completes_all_phases(self) -> None:
        summary = run_demo()
        self.assertEqual(summary["exec_status"], "COMPLETED")
        self.assertEqual(summary["broker_fetches"], 2)
        offsets = [o["offset_flag"] for o in summary["submitted_orders"]]
        self.assertEqual(offsets, ["CLOSE_YD", "CLOSE_TODAY", "OPEN"])
        gap_skips = [e for e in summary["events"] if e.get("action") == "ADVERSE_GAP_SKIP"]
        self.assertEqual(len(gap_skips), 1)
        self.assertEqual(gap_skips[0]["detail"]["sym"], "CU")
        self.assertEqual(summary["monitor_snapshot"]["exec_db_intents"], 3)
        self.assertIsNotNone(summary["monitor_snapshot"]["heartbeat_age_sec"])
        self.assertLess(summary["monitor_snapshot"]["heartbeat_age_sec"], 10.0)
        self.assertEqual(demo_main(), 0)


if __name__ == "__main__":
    unittest.main()
