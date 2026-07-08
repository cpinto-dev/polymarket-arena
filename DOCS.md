# Script Documentation

---

## bot_arena.py — Strategy Tournament Engine

### Purpose
Runs 2,500 trading strategies simultaneously on real Polymarket prices with zero capital at risk. Every 5-minute market window, all strategies receive the same price feed and make independent simulated trading decisions. The best performers are ranked and published for the adaptive bot to consume.

### How It Works
1. Connects to Polymarket's WebSocket feed for real-time prices
2. On each price tick, broadcasts the data to all 2,500 strategy instances in memory
3. Each strategy independently decides whether to buy, hold, or sell based on its own parameters
4. At the end of each 5-minute window, all strategies are scored and ranked
5. The top strategy is written to `active_strategy.json` for the adaptive bot to read
6. Rankings, hot lists, and reliability scores are written to disk

### Strategy Categories
The arena includes strategies across multiple families:

| Family | Examples |
|---|---|
| Momentum | MomSlope, MomSlopeAdaptive, TripleConfirm |
| Mean Reversion | MeanReversionBand, BollingerBand |
| Trend Following | DonchianChannel, ParabolicSAR, ZigZag |
| Oscillators | RSI, RSIDivergence, MACD |
| DCA Variants | DCA_DN_B, DCA_UP_B, DCA_adaptive |
| Hybrid | Combined momentum + reversion filters |

Each strategy family has dozens of parameter variants (e.g. different lookback windows, thresholds, confirmation requirements) all competing simultaneously.

### Ranking System
Strategies are scored every window on:
- **Total capital** accumulated from a fixed starting point ($5.00)
- **Win rate** across all windows
- **Solidez (reliability) score** (0–100): composite of consistency, drawdown, and out-of-sample performance

The solidez file outputs a verdict for each strategy:
- `IMPLEMENT` — strong, consistent performance, ready for real deployment
- `WAIT` — promising but needs more data
- `DISCARD` — underperforming, removed from consideration

### Key Parameters
| Parameter | Default | Description |
|---|---|---|
| `CAPITAL_INICIAL` | $5.00 | Starting capital per strategy |
| `BASE_STAKE_USD` | $1.15 | Base trade size |
| `POLL_INTERVAL` | 0.25s | Price read frequency |
| `ASSETS` | btc/eth/sol/xrp | Markets to monitor |

### Output Files
- `active_strategy.json` — current best strategy (read by adaptive bot)
- `arena_solidez.txt` — full reliability ranking
- `arena_hot10/20/30.txt` — top strategies this window
- `arena_comparativa_1500.txt` — all-time ranking
- `arena_state_{asset}.json` — full arena state (persisted across restarts)

---

## bot_adaptativo.py — Adaptive Real-Money Bot

### Purpose
Executes real trades on Polymarket using the winning strategy identified by the arena. Reads `active_strategy.json` at the start of each 5-minute window and switches strategies automatically when a significantly better one is found.

### How It Works
1. On startup, loads historical trade logs and runs walk-forward validation
2. Waits for the arena to publish a strategy recommendation
3. Completes a 30-window warmup period (observation only, no real trades)
4. Begins trading with real funds using the active strategy
5. After each window, re-evaluates whether to keep or switch the strategy
6. Persists full state to `brain_state_{asset}.json` for dashboard and recovery

### Strategy Switching Logic
```
New strategy vs current:
  Edge > 20%  → switch immediately
  Edge 5-20%  → require 3 consecutive confirming windows
  Edge < 5%   → ignore (statistical noise)
```

Before adopting any strategy, a **walk-forward validation** (5 folds) is run on historical logs. The strategy must be profitable in at least 4 of 5 folds, with a win rate between 54% and 90% (above 90% with few trades signals overfitting).

### DCA (Dollar Cost Averaging)
If the price moves against an open position, the bot can add up to 3 additional buys at increasingly favorable prices. Each DCA level uses a fixed stake calibrated to keep total exposure within safe limits.

### Risk Management Layers
1. **Warmup** — 30 simulated windows before any real money
2. **Walk-forward validation** — historical out-of-sample check before strategy adoption
3. **Circuit breaker** — 3 consecutive losses triggers a pause of 3 windows
4. **Drawdown protection** — pauses if live drawdown exceeds 20% of capital
5. **Smart pause** — stops real trading if win rate drops below 45% or P&L below -$3
6. **Smart resume** — requires arena to show ≥5 winning windows out of last 8 before resuming
7. **Price filter** — skips entry if price already at extreme (>0.98)
8. **New strategy observation** — after a pause caused by a bad strategy, observes the new strategy for N windows before resuming real trades

### Key Parameters
| Parameter | Default | Description |
|---|---|---|
| `USE_REAL_MONEY` | `True` | False = full simulation mode |
| `BASE_STAKE_USD` | $1.15 | Base trade size |
| `WARMUP_SESSIONS` | 30 | Windows before first real trade |
| `MAX_CONSECUTIVE_LOSSES` | 3 | Losses before circuit breaker |
| `DRAWDOWN_THRESHOLD_PCT` | 20% | Max drawdown before pause |
| `SMART_PAUSE_WR_THRESHOLD` | 45% | Win rate floor |
| `DCA_MAX_BUYS` | 3 | Max additional buys per window |

---

## dashboard.py — Real-Time Terminal Monitor

### Purpose
Displays a live terminal dashboard showing the status of all running bots and arenas across all configured assets, refreshing every second.

### Display
For each asset (BTC, ETH, SOL, XRP), the dashboard shows:
- Current UP and DOWN prices
- Active strategy name
- Live win rate and total P&L
- Current streak (wins/losses)
- Bot status (RUNNING / PAUSED / STALE)
- Last update timestamp

Stale detection: if a bot hasn't written a status update in >15 seconds, it's flagged in yellow as potentially hung.

### Usage
```bash
python dashboard.py                        # all assets
python dashboard.py --assets btc eth      # specific assets
python dashboard.py --interval 2          # refresh every 2s
```

---

## arrancar.py — Process Launcher & Manager

### Purpose
Single-command launcher that starts, monitors, and stops all system processes. Handles process lifecycle across Windows and Linux.

### What It Launches
For each asset: one `bot_arena.py` instance + one `bot_adaptativo.py` instance, then opens `dashboard.py` in the foreground.

Total processes for all 4 assets: **8 background processes + 1 dashboard**.

### Process Management
- All PIDs saved to `polymarket_pids.json` after launch
- Each process writes stdout/stderr to its own log file (`logs_{asset}/arena_{asset}.out`)
- Compatible with Windows (taskkill) and Linux (SIGTERM)
- 0.5s stagger between launches to avoid API rate limits
- 5s delay between arena launch and adaptive bot launch (arenas need time to initialize)

### Commands
```bash
python arrancar.py                          # launch all (btc/eth/sol/xrp)
python arrancar.py --assets btc eth         # specific assets
python arrancar.py --solo-arena             # arenas only, no real trading
python arrancar.py --parar                  # stop all processes
python arrancar.py --sin-dashboard          # launch without opening dashboard
```
