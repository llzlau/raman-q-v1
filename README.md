# RAMAN-Q v1 — Quantitative Execution, Margin-Gate & Watchdog System

A production-grade multi-asset futures execution engine, real-time CTP risk/margin gate, and independent watchdog monitoring console.

> **Note on Intellectual Property**: The proprietary alpha & signal generation kernel under `core/` is packaged as a protected runtime module (`PyArmor`). All execution orchestration, pre-trade risk controls, state-machine recovery, and monitoring infrastructure are open for engineering review.

---

## Architecture Overview

```mermaid
flowchart LR
    A["core/ SignalKernel (Protected)"] --> B["execution/ Target Planner & L1 Refresher"]
    B --> C["Phase 1: Close / Roll Execution"]
    C --> D["Phase 2: Re-Query & Position Reconciliation"]
    D --> E["Phase 3: Data Gate + MarginGate + Gap Guard"]
    E --> F["CtpExecutionAdapter (WAL Intents + Single-Writer Lock)"]
    F --> G["raman-monitor/ Watchdog & Web Console"]
```

### Core Engineering Highlights

1. **Deterministic 3-Phase Execution Pipeline (`execution/run_nexus_exec_next.py`)**
   - **Startup Recovery**: Inspects SQLite WAL `order_intents` and `protection_lock` before any broker connection; halts automatically with zero duplicate orders when unresolved terminal states exist.
   - **Phase 1 -> Phase 2 -> Phase 3**: Strictly separates closing/rolling legs, post-close broker re-query reconciliation, and new risk allocation.
   - **Three-Zone Adverse-Gap Guard**: Protects opening orders against extreme market gaps and near-limit price bands without blocking unconditional risk-reducing exits.
2. **Pre-Trade Risk & Margin Gate (`execution/margin_gate.py`)**
   - Enforces portfolio-level and single-instrument margin caps, available cash floor, broker rate verification (no static fallback), and cross-snapshot session identity matching.
   - Tracks unreflected intra-batch margin reservations with zero-fill release semantics.
3. **Read-Only CTP Probe & Live L1 Pricing (`execution/probe_ctp_readonly.py`, `execution/util_l1_and_plan.py`)**
   - Strict read-only broker query surface (`complete` / `dirty` tear detection across `orders_before` / `orders_after`).
   - Source-timestamp & two-sided depth validation for pre-submit L1 pricing.
4. **Independent Watchdog & Web Console (`raman-monitor/`)**
   - Process liveness watchdog with thread-safe auto-heal, SimNow rate-limit cooldown, read-only SQLite telemetry, and local HTTP dashboard (`127.0.0.1:8765`).

---

## Environment Requirements

| Environment | Support Level | Notes |
| :--- | :--- | :--- |
| **Windows x64 + Python 3.11** (Recommended) | **Full Support** | Runs all unit tests, the E2E demo, and the protected `core/` runtime (`windows.amd64` + Python 3.11 `.pyd`). |
| **Linux / macOS (Python 3.11+)** | **Demo & Core Execution** | Runs `python execution/run_demo_e2e.py`, `margin_gate`, `run_nexus_exec_next`, and `raman-monitor` tests out of the box. Tests importing protected `core/` require Windows x64 + Python 3.11. |

- **Python Download**: [Python 3.11.x (Windows 64-bit installer)](https://www.python.org/downloads/release/python-3119/) — remember to check **"Add python.exe to PATH"** during installation.
- **Dependencies**: Only **`pandas`** is required for offline verification & demo (`openctp-ctp` is NOT needed unless connecting to a live broker).

---

## Download & Quick Start (No Git Required)

### Option A: Download ZIP directly from GitHub (Windows Explorer + CMD)
1. Click the green **`<> Code`** button on GitHub -> **`Download ZIP`**.
2. Extract the archive and open the extracted folder (where you can see `README.md`).
3. Click the **File Explorer address bar**, type **`cmd`**, and press **Enter** (both **CMD** and **PowerShell** work identically for the commands below).

### Option B: Clone with Git
```bash
git clone https://github.com/llzlau/raman-q-v1.git
cd raman-q-v1
```

### Install Dependency & Run Verification (Copy & Paste)

1. **Install `pandas`**:
```bash
pip install pandas
```

2. **Run the full unit test suite** (`execution/tests` + `raman-monitor/tests`):
```bash
python -c "import subprocess, sys; [subprocess.check_call([sys.executable, '-m', 'unittest', 'discover', '-s', 'tests', '-v'], cwd=d) for d in ('execution', 'raman-monitor')]"
```

3. **Run the zero-config end-to-end demo** (`BaselineBreakoutSignalProvider` -> reconcile -> Phase 1 close -> Phase 2 requery -> Phase 3 MarginGate & Option C gap guard -> `raman-monitor` snapshot):
```bash
python execution/run_demo_e2e.py
```

### Pluggable Signal Protocol

`execution/signal_protocol.py` defines the open `SignalProvider` `Protocol` and an educational `BaselineBreakoutSignalProvider` (40-day Donchian breakout demo). The proprietary `core/` alpha kernel implements the same target contract without exposing alpha IP.

---

## Historical Backtest Benchmarks (Reference)

All benchmarks below use **real broker margin rates**, **65% portfolio margin cap**, **2% per-trade equity stop-loss budget**, **1.0x exchange fees + `impact_k=0.10` market impact**, and **Option C adverse-gap limit protection** on `1,000,000 RMB` initial capital.

### 1. Production Universe: 2020–2026 (37 Symbols + Spot Basis, `2020-01-02` to `2026-11-17`)

- **4-tick Slippage (`slip_ticks=4`)**: **CAGR `28.97%`** | MDD `-24.97%` | Sharpe `1.402` | Calmar `1.16` | End Equity `5.748M RMB` | `805` trades
- **0-tick Slippage (`slip_ticks=0`)**: **CAGR `39.82%`** | MDD `-22.87%` | Sharpe `1.780` | Calmar `1.74` | End Equity `10.016M RMB` | `805` trades

| Year | 0-Tick Return | 0-Tick MDD | 4-Tick Return | 4-Tick MDD | Trades (0t / 4t) |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **2020** | `+83.05%` | `-17.50%` | `+71.82%` | `-17.66%` | 114 / 114 |
| **2021** | `+42.10%` | `-12.74%` | `+32.86%` | `-14.79%` | 119 / 120 |
| **2022** | `+48.71%` | `-16.88%` | `+41.64%` | `-14.18%` | 107 / 111 |
| **2023** | `+13.63%` | `-22.87%` | `+0.39%` | `-24.97%` | 113 / 112 |
| **2024** | `+23.53%` | `-14.19%` | `+13.12%` | `-14.97%` | 111 / 111 |
| **2025** | `+27.85%` | `-4.81%` | `+11.58%` | `-6.66%` | 125 / 123 |
| **2026** *(to 11-17)* | `+44.27%` | `-9.49%` | `+40.29%` | `-9.79%` | 116 / 114 |

### 2. Extended Legacy Cache: 2015–2026 (24 Symbols, Roll-Yield Carry Only, `2015-01-05` to `2026-11-13`)

> Note: The 2015–2026 legacy cache covers 24 earlier-listed symbols and lacks historical spot-basis data (Carry falls back to futures roll yield only), serving as a conservative lower-bound stress test.

- **4-tick Slippage + Option C**: **CAGR `5.79%`** | MDD `-35.31%` | Sharpe `0.424` | End Equity `1.949M RMB` | `806` trades
- **0-tick Slippage + Option A**: **CAGR `14.82%`** | MDD `-26.96%` | Sharpe `0.884` | End Equity `5.146M RMB` | `812` trades

| Year | 4-Tick Return | 4-Tick MDD | 0-Tick Return | 0-Tick MDD | 4-Tick Trades |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **2015** | `-7.05%` | `-17.09%` | `+1.25%` | `-15.84%` | 71 |
| **2016** | `+3.33%` | `-19.88%` | `+11.05%` | `-16.95%` | 65 |
| **2017** | `+1.78%` | `-10.93%` | `+17.54%` | `-6.30%` | 59 |
| **2018** | `-14.38%` | `-23.68%` | `-6.13%` | `-18.80%` | 63 |
| **2019** | `-6.17%` | `-14.17%` | `+5.65%` | `-10.43%` | 60 |
| **2020** | `+40.16%` | `-14.53%` | `+45.02%` | `-17.43%` | 62 |
| **2021** | `+7.89%` | `-12.09%` | `+7.22%` | `-13.20%` | 67 |
| **2022** | `+35.09%` | `-7.94%` | `+36.45%` | `-7.98%` | 68 |
| **2023** | `-16.39%` | `-27.15%` | `-11.15%` | `-26.96%` | 68 |
| **2024** | `+6.78%` | `-14.55%` | `+20.56%` | `-11.51%` | 82 |
| **2025** | `-4.55%` | `-10.14%` | `+5.84%` | `-9.44%` | 70 |
| **2026** *(to 11-13)* | `+42.53%` | `-9.07%` | `+63.19%` | `-9.67%` | 71 |
