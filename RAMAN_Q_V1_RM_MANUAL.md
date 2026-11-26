# RAMAN-Q v1 — Blackbox Operations & Risk Manual (Public Redacted Edition)

> **Scope**: This public manual describes environment setup, operational boundaries, safety interlocks, and CLI interfaces only. Proprietary strategy formulas, universe definitions, signal parameters, and empirical performance figures are intentionally omitted.

## 1. Environment & Quick Verification

- **Recommended Runtime**: **Windows x64 + Python 3.11** (required to load the protected `core/` `pyarmor_runtime.pyd` extension).
- **Linux / macOS**: Supports `execution/run_demo_e2e.py` and pure-Python execution/monitor modules; `core/` runtime loading is Windows-only.
- **Dependency**: `pip install pandas` (no broker SDK required for offline tests or mock E2E demo).
- **Windows Quick Launch (No Git)**: Download ZIP -> Unzip -> Open folder -> Type `cmd` in the Explorer address bar & press Enter -> Run:
  ```bash
  pip install pandas
  python execution/run_demo_e2e.py
  ```

## 2. Operational Boundaries

- **Session Routing**: Instruments are partitioned by the protected `core.session` module into night-session and day-only execution windows.
- **Hard Risk Interlocks**:
  1. **Single-Writer Account Lock** (`AccountSingleWriterLock`) prevents concurrent order batches on the same account.
  2. **WAL Intent Store & Protection Lock** (`ExecutionStateStore`) halts automated execution upon unknown/partial terminal states until manual reconciliation sign-off.
  3. **Data Freshness Gate** (`check_data_freshness_gate`) blocks new risk when daily bar or basis feeds are stale.
  4. **Broker Margin Gate** (`MarginGate`) validates live account equity, frozen cash, and broker-reported margin rates prior to any open order.
  5. **Adverse-Gap Guard** throttles or skips new entries during extreme adverse price gaps or near limit-up/limit-down bands.

## 3. CLI Entrypoints

- **Read-Only Plan Inspection**:
  ```bash
  python execution/run_raman_q_v1_live.py probe --env <ENV_NAME>
  ```
- **Autonomous Daemon**:
  ```bash
  python execution/run_raman_q_v1_daemon.py --env <ENV_NAME> --max-margin-ratio 0.65
  ```
- **Watchdog Console**:
  ```bash
  python raman-monitor/run_monitor_app.py --headless --no-browser
  ```
