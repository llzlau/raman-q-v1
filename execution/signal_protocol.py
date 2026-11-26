"""
Module: signal_protocol.py
Business Role: Public SignalProvider protocol and educational 40-day breakout baseline (no proprietary alpha).
Input Dependencies: typing, dataclasses, run_nexus_exec_next.TargetSpec
Core Outputs: InstrumentMeta, SignalProvider, BaselineBreakoutSignalProvider
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping, Protocol, Sequence, runtime_checkable

try:
    from run_nexus_exec_next import TargetSpec
except ImportError:  # pragma: no cover
    from execution.run_nexus_exec_next import TargetSpec


@dataclass(frozen=True)
class InstrumentMeta:
    """Static contract metadata required to map a signal into a broker TargetSpec."""

    symbol: str
    instrument_id: str
    exchange_id: str
    contract_multiplier: float = 10.0
    est_commission_per_lot: float = 0.0
    hedge_flag: str = "1"


@runtime_checkable
class SignalProvider(Protocol):
    """
    Protocol for pluggable target generators feeding the execution layer.

    Implementations may wrap proprietary kernels (e.g. protected `core/`) or
    public educational baselines without changing any downstream execution logic.
    """

    name: str

    def generate_targets(
        self,
        market_data: Mapping[str, Sequence[Mapping[str, Any]]],
        instruments: Mapping[str, InstrumentMeta],
        *,
        capital: float = 1_000_000.0,
    ) -> dict[str, TargetSpec]: ...


def _extract_ohlc(bars: Any) -> tuple[list[float], list[float], list[float]]:
    """Extract (highs, lows, closes) from a sequence of bar dicts or a DataFrame."""
    if hasattr(bars, "to_dict") and callable(bars.to_dict):
        records = bars.to_dict("records")
    else:
        records = list(bars)
    highs = [float(b["high"]) for b in records]
    lows = [float(b["low"]) for b in records]
    closes = [float(b["close"]) for b in records]
    return highs, lows, closes


class BaselineBreakoutSignalProvider:
    """
    Educational 40-day Donchian channel breakout baseline.

    Strictly a public reference implementation for end-to-end execution demos:
    - Close > max(high[-lookback-1:-1]) -> long (+lots)
    - Close < min(low[-lookback-1:-1])  -> short (-lots)
    - Otherwise                         -> flat (0)
    """

    name: str = "baseline_40d_breakout"

    def __init__(
        self,
        *,
        lookback: int = 40,
        risk_budget_per_symbol: float = 0.10,
        max_lots_per_symbol: int = 5,
    ) -> None:
        if lookback < 2:
            raise ValueError("lookback must be >= 2")
        if risk_budget_per_symbol <= 0:
            raise ValueError("risk_budget_per_symbol must be > 0")
        if max_lots_per_symbol < 1:
            raise ValueError("max_lots_per_symbol must be >= 1")
        self.lookback = int(lookback)
        self.risk_budget_per_symbol = float(risk_budget_per_symbol)
        self.max_lots_per_symbol = int(max_lots_per_symbol)

    def generate_targets(
        self,
        market_data: Mapping[str, Sequence[Mapping[str, Any]]],
        instruments: Mapping[str, InstrumentMeta],
        *,
        capital: float = 1_000_000.0,
    ) -> dict[str, TargetSpec]:
        targets: dict[str, TargetSpec] = {}
        for sym, meta in instruments.items():
            sym_u = sym.strip().upper()
            bars = market_data.get(sym_u) or market_data.get(sym) or []
            highs, lows, closes = _extract_ohlc(bars)
            if not closes:
                continue

            last_close = closes[-1]
            if len(closes) < self.lookback + 1:
                direction = 0
            else:
                upper_channel = max(highs[-self.lookback - 1 : -1])
                lower_channel = min(lows[-self.lookback - 1 : -1])
                if last_close > upper_channel:
                    direction = 1
                elif last_close < lower_channel:
                    direction = -1
                else:
                    direction = 0

            notional_per_lot = last_close * float(meta.contract_multiplier)
            if direction != 0 and notional_per_lot > 0.0:
                raw_lots = int((float(capital) * self.risk_budget_per_symbol) // notional_per_lot)
                lots = min(self.max_lots_per_symbol, max(1, raw_lots))
            else:
                lots = 0

            targets[sym_u] = TargetSpec(
                instrument_id=meta.instrument_id,
                exchange_id=meta.exchange_id,
                signed_lots=direction * lots,
                est_price=round(last_close, 4),
                est_commission=round(lots * float(meta.est_commission_per_lot), 2),
                hedge_flag=meta.hedge_flag,
                ref_price=round(last_close, 4),
            )
        return targets


__all__ = ["InstrumentMeta", "SignalProvider", "BaselineBreakoutSignalProvider"]
