# Polymarket Arena — Self-Evolving Multi-Strategy Trading System

A fully automated trading system for Polymarket prediction markets that runs **2,500 strategies simultaneously in simulation**, identifies the best-performing ones in real time, and deploys them with real capital — adapting automatically as market conditions change.

Supports **BTC, ETH, SOL, and XRP** 5-minute binary markets running in parallel.

---

## How It Works

The system has three layers working together:

```
┌─────────────────────────────────────────────────────┐
│  bot_arena.py  — 2,500 strategies racing in paper   │
│  (real prices, simulated trades, no risk)           │
└────────────────────┬────────────────────────────────┘
                     │ writes active_strategy.json
                     ▼
┌─────────────────────────────────────────────────────┐
│  bot_adaptativo.py — executes the winning strategy  │
│  with real funds ($20 capital, ~$1.15/trade)        │
└────────────────────┬────────────────────────────────┘
                     │ writes status.json + brain_state.json
                     ▼
┌─────────────────────────────────────────────────────┐
│  dashboard.py — real-time terminal monitor          │
│  (P&L, win rate, active strategy, prices)           │
└─────────────────────────────────────────────────────┘
```

`arrancar.py` orchestrates everything — launches all processes with a single command and manages their lifecycle.

---

## Key Features

### Arena (Strategy Tournament)
- **2,500 strategies** running in parallel on real market prices, zero capital at risk
- Strategies span: momentum, mean reversion, RSI divergence, Bollinger Bands, MACD, Donchian Channels, Parabolic SAR, ZigZag, Triple Confirm, DCA variants, and more
- Every 5-minute window, strategies are ranked by capital, win rate, and a **solidez (reliability) score** (0–100)
- Outputs: full ranking, hot top-10/20/30, and a deployment recommendation list (`IMPLEMENT / WAIT / DISCARD`)
- Atomic JSON writes to prevent file corruption

### Adaptive Bot (Real Trading)
- Reads `active_strategy.json` at the start of each window and switches strategy automatically
- **Two-layer strategy change logic:**
  - >20% edge over current strategy → immediate switch
  - 5–20% edge → requires 3 consecutive confirming windows
  - <5% edge → ignored as statistical noise
- **Walk-forward validation** (5 folds) before adopting any strategy — must be positive in ≥4/5 folds
- **Warmup period** (30 simulated windows) before any real money is deployed
- **DCA support** — up to 3 buys per window if price drops

### Risk Management
- Circuit breaker: 3 consecutive losses → automatic pause
- Drawdown protection: pauses if live drawdown exceeds 20% of capital
- Smart pause/resume: stops real trading when win rate falls below 45%, resumes when simulated signals improve
- Price filter: no entry if price is already at extreme (>0.98)
- New strategy observation period before resuming from a pause

### Dashboard
- Real-time terminal UI refreshing every second
- Shows per-asset: active strategy, current prices, win rate, P&L, streak, bot status
- Stale detection: flags bots that haven't updated in >15 seconds
- Color-coded output (green/red/yellow)

### Launcher
- Single command to start all 8 processes (4 arenas + 4 adaptive bots) across all assets
- PID tracking for clean shutdown (`python arrancar.py --parar`)
- Per-asset log files in `logs_btc/`, `logs_eth/`, etc.
- Configurable: run specific assets, arena-only mode, skip dashboard

---

## Tech Stack

| Technology | Purpose |
|---|---|
| Python 3 | Core language |
| py-clob-client | Polymarket CLOB API — order placement and market data |
| eth-account | Ethereum wallet signing for Polymarket authentication |
| numpy | Statistical calculations (momentum, slope, RSI, Kelly criterion) |
| requests | HTTP polling for price data |
| WebSocket | Real-time price feed from Polymarket |
| JSON (atomic writes) | Inter-process communication between arena and adaptive bot |

---

## Project Structure

```
polymarket-arena/
├── arrancar.py          # Launcher — starts/stops all processes
├── bot_arena.py         # Strategy tournament (2,500 paper strategies)
├── bot_adaptativo.py    # Adaptive bot (real trading)
├── dashboard.py         # Real-time terminal monitor
│
├── logs_btc/            # Per-asset logs (auto-created)
│   ├── arena_log_btc.txt
│   ├── active_strategy.json
│   ├── arena_solidez.txt
│   ├── arena_hot10.txt
│   ├── brain_state_btc.json
│   └── real_trades_btc.log
├── logs_eth/
├── logs_sol/
└── logs_xrp/
```

---

## Requirements

```bash
pip install py-clob-client eth-account numpy requests websocket-client
```

---

## Usage

### Launch everything (all 4 assets)
```bash
python arrancar.py
```

### Launch specific assets only
```bash
python arrancar.py --assets btc eth
```

### Run arena only (no real trading)
```bash
python arrancar.py --solo-arena
```

### Stop all processes
```bash
python arrancar.py --parar
```

### Open dashboard manually
```bash
python dashboard.py --assets btc eth
```

---

## Output Files

| File | Description |
|---|---|
| `active_strategy.json` | Current winning strategy (arena → adaptive bot interface) |
| `arena_solidez.txt` | Strategy reliability ranking with IMPLEMENT/WAIT/DISCARD verdicts |
| `arena_hot10/20/30.txt` | Top performing strategies in the current window |
| `arena_comparativa_1500.txt` | Full strategy ranking by total capital |
| `brain_state_{asset}.json` | Adaptive bot state: WR, P&L, streak, strategy history |
| `real_trades_{asset}.log` | Every real trade with outcome and running stats |
| `status_{asset}.json` | Live status snapshot read by dashboard |
| `polymarket_pids.json` | Process IDs for clean shutdown |

---

## Disclaimer

This project is for educational purposes. Trading on prediction markets involves financial risk. Use at your own discretion.
