"""
╔══════════════════════════════════════════════════════════════════════════════════╗
║         POLYMARKET ARENA 2500 — TORNEO COMPLETO DE ESTRATEGIAS EN PAPEL         ║
╠══════════════════════════════════════════════════════════════════════════════════╣
║                                                                                  ║
║  2500 estrategias en paralelo, en papel, sobre el mismo mercado de Bitcoin 5m.  ║
║  Precios reales del SDK. Operaciones 100%% simuladas. Nadie pierde dinero.       ║
║  Capital inicial: $1.04 por agente (alineado con el bot real).           ║
║                                                                                  ║
║  NOVEDADES v2500 (+500 estrategias + sistema de solidez):                        ║
║  ▸ ZigZagStrategy: pivotes mínimos/máximos en secuencia — tendencia fractal     ║
║  ▸ DonchianChannelStrategy: canal min/max N períodos — Turtle Trading           ║
║  ▸ RSIDivergenceStrategy: divergencia RSI-precio — señal contrarian fuerte      ║
║  ▸ ParabolicSARStrategy: SAR con aceleración exponencial — trailing automático  ║
║  ▸ MeanReversionBandStrategy: reversión con confirmación de velocidad           ║
║  ▸ NUEVO: arena_solidez.txt — ranking de fiabilidad para implementar en real    ║
║    Score 0-100 | Veredicto IMPLEMENTAR/ESPERAR/DESCARTAR | Trend 📈📉➡️           ║
║  ▸ FIX: JSON corrupto al arrancar → ahora usa escritura atómica (.tmp→rename)  ║
║                                                                                  ║
║  RANKINGS:                                                                       ║
║    arena_comparativa_1500.txt → ranking completo por capital total               ║
║    arena_hot10/20/30.txt      → TOP estrategias en caliente                     ║
║    arena_solidez.txt          → 🆕 ranking de solidez — para implementar en real║
║                                                                                  ║
║  BOTS REALES (2518-2520):                                                        ║
║  2518 [BOT REAL] bot2.py  — MomSlope adaptive k=25 m=0.005 s=0.0001            ║
║  2519 [BOT REAL] bot3.py  — Triple Confirm adaptive k=20 m=0.008 ema20>0.01    ║
║  2520 [BOT REAL] bot_brain — Auto-optimizado rolling + Kelly + circuit breaker  ║
║                                                                                  ║
║  USO:                                                                            ║
║    python bot_arena_2500.py --logs ./logs                                        ║
╚══════════════════════════════════════════════════════════════════════════════════╝
"""

import time
import json
import os
import re
import sys
import argparse
import numpy as np
import requests
from datetime import datetime, timedelta
from typing import Optional, Tuple, Dict, List, Any
from pathlib import Path
from collections import deque, defaultdict
from eth_account import Account
from py_clob_client.client import ClobClient
from py_clob_client.clob_types import OrderArgs, OrderType
from py_clob_client.order_builder.constants import BUY, SELL

# ── Fix encoding Windows: forzar UTF-8 en stdout/stderr ──────────────────────
if sys.stdout.encoding and sys.stdout.encoding.lower() != 'utf-8':
    sys.stdout = open(sys.stdout.fileno(), mode='w', encoding='utf-8', buffering=1)
if sys.stderr.encoding and sys.stderr.encoding.lower() != 'utf-8':
    sys.stderr = open(sys.stderr.fileno(), mode='w', encoding='utf-8', buffering=1)

# ══════════════════════════════════════════════════════════════════════════════
#  CONFIGURACIÓN
# ══════════════════════════════════════════════════════════════════════════════

PRIVATE_KEY    = ""
PROXY_WALLET   = ""
SIGNATURE_TYPE = 2
CHAIN_ID       = 137
HOST           = "https://clob.polymarket.com"

CAPITAL_INICIAL      = 5.00
BASE_STAKE_USD       = 1.15
MIN_STAKE_USD        = 1.10
MAX_STAKE_USD        = 1.20
KELLY_FRACTION       = 0.20

POLL_INTERVAL        = 0.25   # lectura desde memoria — sin coste HTTP
LOGS_DIR             = "./logs"

# ── URL WebSocket de Polymarket ──────────────────────────────────────────────
WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"

# ── Nombres de fichero: se configuran en init_asset_files(asset) ────────────
ARENA_LOG_FILE       = "arena_log.txt"
ARENA_STATE_FILE     = "arena_state_1500.json"
COMPARATIVA_FILE     = "arena_comparativa_1500.txt"
HOT10_FILE           = "arena_hot10.txt"
HOT20_FILE           = "arena_hot20.txt"
HOT30_FILE           = "arena_hot30.txt"
SOLIDEZ_FILE          = "arena_solidez.txt"
ERROR_LOG_FILE        = "arena_errors.log"
ACTIVE_STRATEGY_FILE  = "active_strategy.json"   # ← interfaz con el bot real
STATUS_FILE           = "status.json"             # ← leído por el dashboard

def init_asset_files(asset: str):
    """Configura los nombres de fichero según el activo (btc/eth/sol/xrp)."""
    global ARENA_LOG_FILE, ARENA_STATE_FILE, COMPARATIVA_FILE
    global HOT10_FILE, HOT20_FILE, HOT30_FILE, SOLIDEZ_FILE
    global ERROR_LOG_FILE, ACTIVE_STRATEGY_FILE, STATUS_FILE, LOGS_DIR
    a = asset.lower()
    LOGS_DIR             = f"./logs_{a}"
    ARENA_LOG_FILE       = f"arena_log_{a}.txt"
    ARENA_STATE_FILE     = f"arena_state_{a}.json"
    COMPARATIVA_FILE     = f"arena_comparativa_{a}.txt"
    HOT10_FILE           = f"arena_hot10_{a}.txt"
    HOT20_FILE           = f"arena_hot20_{a}.txt"
    HOT30_FILE           = f"arena_hot30_{a}.txt"
    SOLIDEZ_FILE         = f"arena_solidez_{a}.txt"
    ERROR_LOG_FILE       = f"arena_errors_{a}.log"
    ACTIVE_STRATEGY_FILE = f"active_strategy_{a}.json"
    STATUS_FILE          = f"status_{a}.json"

ROLLING_WINDOW       = 400
VALIDATE_SPLIT       = 0.20
MIN_TRADES_TO_SCORE  = 10
MIN_VAL_WIN_RATE     = 0.52
MAX_VAL_WIN_RATE     = 0.92
REOPTIMIZE_EVERY_N   = 5

MAX_CONSECUTIVE_LOSSES  = 5
CIRCUIT_BREAK_SESSIONS  = 2
DRAWDOWN_THRESHOLD_PCT  = 20

BUY_SLIPPAGE    = 0.01
SELL_LOSS_PCT   = 0.02
SELL_TOKENS     = 0.97

KNN_PATTERN_LEN = 20
KNN_K           = 15
KNN_MIN_SAMPLES = 30
MIN_VOTES       = 3

N_AGENTS = 5040

# Parámetros especiales para estrategias avanzadas
MAX_POSITIONS_PER_AGENT = 3      # máximo de posiciones abiertas simultáneas
DCA_DROP_TRIGGER        = 0.020  # caída del precio que activa DCA (2%)
DCA_MAX_BUYS            = 3      # máximo de compras DCA por ventana
EARLY_EXIT_TARGET       = 0.025  # beneficio mínimo para exit anticipado (2.5%)
EARLY_EXIT_SELL_PCT     = 0.85   # cierra el 85% de la posición en exit anticipado
ARB_TOTAL_MAX           = 0.94   # si UP + DOWN < 0.94, hay arbitraje
ARB_MIN_BENEFIT         = 0.02   # beneficio mínimo esperado del arbitraje

# ══════════════════════════════════════════════════════════════════════════════
#  PRICE STREAM — WebSocket en background, 0 peticiones HTTP para precios
# ══════════════════════════════════════════════════════════════════════════════
import threading

class PriceStream:
    """
    Mantiene una conexión WebSocket persistente con Polymarket.
    Los precios UP/DOWN se actualizan en tiempo real en self.prices.
    El bot principal solo lee self.prices — nunca hace HTTP para precios.

    Lógica de precio: usa best_bid cuando el spread es ajustado,
    equivalente al midpoint que usaba get_midpoint() antes.
    Reconexión automática si se cae la conexión.
    """

    WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
    PING_INTERVAL = 20   # segundos entre pings para mantener viva la conexión
    RECONNECT_DELAY = 3  # segundos antes de reconectar tras un error

    def __init__(self):
        self.prices: Dict[str, Optional[float]] = {"UP": None, "DOWN": None}
        self.token_ids: Dict[str, str] = {}
        self._lock    = threading.Lock()
        self._thread  = None
        self._running = False
        self._ws      = None
        self._last_ts: Dict[str, float] = {}

    def start(self, token_ids: Dict[str, str]):
        """Arranca el thread de WebSocket con los token_ids actuales."""
        self.token_ids = dict(token_ids)
        with self._lock:
            self.prices = {"UP": None, "DOWN": None}
        self._running = True
        self._thread  = threading.Thread(target=self._run_loop, daemon=True)
        self._thread.start()

    def stop(self):
        """Para el thread y cierra la conexión."""
        self._running = False
        if self._ws:
            try: self._ws.close()
            except: pass

    def get_prices(self) -> Tuple[Optional[float], Optional[float]]:
        """Devuelve (up_price, down_price) desde la caché en memoria."""
        with self._lock:
            return self.prices.get("UP"), self.prices.get("DOWN")

    def _token_to_side(self, asset_id: str) -> Optional[str]:
        for side, tid in self.token_ids.items():
            if tid == asset_id:
                return side
        return None

    def _mid_from_event(self, event: dict) -> Optional[float]:
        """
        Calcula el midpoint a partir de best_bid / best_ask del evento.
        Si solo hay un lado disponible, usa ese valor directamente.
        """
        bid = event.get("best_bid")
        ask = event.get("best_ask")
        try:
            if bid and ask:
                b, a = float(bid), float(ask)
                if b > 0 and a > 0:
                    return round((b + a) / 2.0, 6)
                return b if b > 0 else a
            if bid: return float(bid)
            if ask: return float(ask)
        except (ValueError, TypeError):
            pass
        return None

    def _process_message(self, raw: str):
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            return

        # El WS puede enviar una lista o un dict
        events = data if isinstance(data, list) else [data]

        for event in events:
            etype = event.get("event_type")

            # ── book: snapshot inicial del libro ─────────────────────────────
            if etype == "book":
                asset_id = event.get("asset_id", "")
                side     = self._token_to_side(asset_id)
                if not side:
                    continue
                bids = event.get("bids", [])
                asks = event.get("asks", [])
                try:
                    best_bid = max((float(b["price"]) for b in bids), default=0.0)
                    best_ask = min((float(a["price"]) for a in asks), default=0.0)
                    if best_bid > 0 and best_ask > 0:
                        price = round((best_bid + best_ask) / 2.0, 6)
                    elif best_bid > 0:
                        price = best_bid
                    elif best_ask > 0:
                        price = best_ask
                    else:
                        continue
                    price = min(max(price, 0.0), 1.0)
                    with self._lock:
                        self.prices[side] = price
                except (ValueError, KeyError):
                    pass

            # ── price_change: actualización incremental ───────────────────────
            elif etype == "price_change":
                for pc in event.get("price_changes", []):
                    asset_id = pc.get("asset_id", "")
                    side     = self._token_to_side(asset_id)
                    if not side:
                        continue
                    price = self._mid_from_event(pc)
                    if price is not None:
                        price = min(max(price, 0.0), 1.0)
                        with self._lock:
                            self.prices[side] = price

            # ── best_bid_ask: más directo cuando está disponible ──────────────
            elif etype == "best_bid_ask":
                asset_id = event.get("asset_id", "")
                side     = self._token_to_side(asset_id)
                if not side:
                    continue
                price = self._mid_from_event(event)
                if price is not None:
                    price = min(max(price, 0.0), 1.0)
                    with self._lock:
                        self.prices[side] = price

            # ── last_trade_price: precio del último trade real ────────────────
            elif etype == "last_trade_price":
                asset_id = event.get("asset_id", "")
                side     = self._token_to_side(asset_id)
                if not side:
                    continue
                try:
                    price = float(event["price"])
                    price = min(max(price, 0.0), 1.0)
                    # Solo actualizamos si no tenemos mejor dato reciente
                    with self._lock:
                        if self.prices[side] is None:
                            self.prices[side] = price
                except (ValueError, KeyError):
                    pass

    def _run_loop(self):
        """Loop con reconexión automática."""
        try:
            import websocket  # pip install websocket-client
        except ImportError:
            print("  ⚠️  websocket-client no instalado. Ejecuta: pip install websocket-client")
            self._running = False
            return

        while self._running:
            try:
                self._connect(websocket)
            except Exception as e:
                if self._running:
                    try: log_error(f"PriceStream WS error: {e}", e)
                    except: pass
                    time.sleep(self.RECONNECT_DELAY)

    def _connect(self, websocket_module):
        asset_ids = list(self.token_ids.values())
        if not asset_ids:
            time.sleep(1)
            return

        ws = websocket_module.WebSocketApp(
            self.WS_URL,
            on_open    = lambda ws: self._on_open(ws, asset_ids),
            on_message = lambda ws, msg: self._process_message(msg),
            on_error   = lambda ws, err: None,
            on_close   = lambda ws, code, msg: None,
        )
        self._ws = ws
        ws.run_forever(ping_interval=self.PING_INTERVAL, ping_timeout=10)

    def _on_open(self, ws, asset_ids: list):
        sub = {
            "assets_ids":            asset_ids,
            "type":                  "market",
            "custom_feature_enabled": True,   # activa best_bid_ask
        }
        ws.send(json.dumps(sub))


# ══════════════════════════════════════════════════════════════════════════════
#  LOGGING
# ══════════════════════════════════════════════════════════════════════════════

def log_error(msg: str, exc=None):
    ts = datetime.now().isoformat()
    with open(ERROR_LOG_FILE, 'a', encoding='utf-8') as f:
        f.write(f"[{ts}] {msg}\n")
        if exc:
            import traceback
            f.write(traceback.format_exc() + "\n")

def alog(msg: str):
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    with open(ARENA_LOG_FILE, 'a', encoding='utf-8') as f:
        f.write(f"[{ts}] {msg}\n")

def alog_sep(title=""):
    with open(ARENA_LOG_FILE, 'a', encoding='utf-8') as f:
        if title:
            f.write(f"\n{'═'*70}\n  {title}\n{'═'*70}\n")
        else:
            f.write(f"{'─'*70}\n")


# ══════════════════════════════════════════════════════════════════════════════
#  FEATURES
# ══════════════════════════════════════════════════════════════════════════════

def get_features(ph: list, hour_utc: int = -1) -> dict:
    ups = [p['up'] for p in ph]
    dns = [p['down'] for p in ph]
    n   = len(ups)
    t1  = max(n // 3, 1)

    def slope(s):
        if len(s) < 2: return 0.0
        x = np.arange(len(s), dtype=float)
        return float(np.polyfit(x, s, 1)[0])

    def curvature(s):
        if len(s) < 3: return 0.0
        x = np.arange(len(s), dtype=float)
        return float(np.polyfit(x, s, 2)[0])

    def autocorr(s, lag=1):
        if len(s) < lag + 2: return 0.0
        s1, s2 = np.array(s[:-lag]), np.array(s[lag:])
        if np.std(s1) < 1e-9 or np.std(s2) < 1e-9: return 0.0
        return float(np.corrcoef(s1, s2)[0, 1])

    feat = {
        'ups': ups, 'dns': dns, 'n': n, 'up0': ups[0], 'hour_utc': hour_utc,
        'slope_early':  slope(ups[:t1]),
        'slope_mid':    slope(ups[t1:max(2*t1, t1+2)]),
        'slope_full':   slope(ups),
        'curv_early':   curvature(ups[:t1]),
        'curv_full':    curvature(ups),
        'up_std_early': float(np.std(ups[:t1])) if t1 > 1 else 0.0,
        'up_std_full':  float(np.std(ups)),
        'range_early':  max(ups[:t1]) - min(ups[:t1]) if t1 > 1 else 0.0,
        'range_full':   max(ups) - min(ups),
        'autocorr_1':   autocorr(ups[:t1], 1),
        'up_max_early': max(ups[:max(t1,1)]),
        'up_min_early': min(ups[:max(t1,1)]),
        'up_range_early': max(ups[:max(t1,1)]) - min(ups[:max(t1,1)]),
        # Precios actuales (último tick)
        'up_cur':  ups[-1],
        'dn_cur':  dns[-1],
        # Suma total (para arbitraje)
        'total_cur': ups[-1] + dns[-1],
        'total_min': min(ups[i] + dns[i] for i in range(n)),
        'total_max': max(ups[i] + dns[i] for i in range(n)),
        # Desbalance entre lados
        'imbalance': ups[-1] - dns[-1],
    }

    # Slope aceleración
    if t1 >= 4:
        half = t1 // 2
        s1 = slope(ups[:half])
        s2 = slope(ups[half:t1])
        feat['slope_accel'] = s2 - s1
    else:
        feat['slope_accel'] = 0.0

    feat['slope_diff'] = feat['slope_mid'] - feat['slope_early']

    for k in [5, 8, 10, 12, 13, 15, 20, 25, 30]:
        feat[f'mom_{k}'] = ups[min(k, n-1)] - ups[0]

    for p in [5, 8, 10, 15, 20, 25]:
        alpha = 2 / (p + 1)
        ema = ups[0]
        for i in range(1, min(p, n)):
            ema = alpha * ups[i] + (1 - alpha) * ema
        feat[f'ema_{p}_diff'] = ups[min(p, n-1)] - ema

    feat['ema_cross_8_20']  = feat.get('ema_8_diff',  0) - feat.get('ema_20_diff', 0)
    feat['ema_cross_5_15']  = feat.get('ema_5_diff',  0) - feat.get('ema_15_diff', 0)
    feat['ema_cross_10_25'] = feat.get('ema_10_diff', 0) - feat.get('ema_25_diff', 0)

    seg = ups[:max(t1, 2)]
    mu  = float(np.mean(seg))
    std = max(float(np.std(seg)), 1e-9)
    feat['zscore']   = (ups[min(13, n-1)] - mu) / std
    feat['mu_early'] = mu

    # RSI-like
    ups_arr = np.array(ups[:min(15, n)])
    diffs_rsi = np.diff(ups_arr)
    gains  = diffs_rsi[diffs_rsi > 0]
    losses = -diffs_rsi[diffs_rsi < 0]
    avg_gain = float(np.mean(gains))  if len(gains)  > 0 else 0.0
    avg_loss = float(np.mean(losses)) if len(losses) > 0 else 1e-9
    rs = avg_gain / max(avg_loss, 1e-9)
    feat['rsi_like'] = 100 - (100 / (1 + rs))

    if n > 1:
        diffs = [ups[i+1] - ups[i] for i in range(min(t1, n-1))]
        feat['pct_up_moves_early'] = sum(1 for d in diffs if d > 0) / len(diffs) if diffs else 0.5
        feat['pct_up_moves']       = feat['pct_up_moves_early']
        diffs_all = [ups[i+1] - ups[i] for i in range(n-1)]
        feat['pct_up_moves_full']  = sum(1 for d in diffs_all if d > 0) / len(diffs_all) if diffs_all else 0.5
    else:
        feat['pct_up_moves_early'] = 0.5
        feat['pct_up_moves']       = 0.5
        feat['pct_up_moves_full']  = 0.5

    ups_seg = ups[:t1]
    diffs_v = [abs(ups_seg[i+1] - ups_seg[i]) for i in range(len(ups_seg)-1)]
    feat['velocity'] = float(np.mean(diffs_v)) if diffs_v else 0.0

    feat['early_trend'] = ups[min(5, n-1)] - ups[0]

    # Simetría
    half = n // 2
    if half >= 3:
        first  = ups[:half]
        second = list(reversed(ups[half:half*2]))
        if len(first) == len(second):
            arr1, arr2 = np.array(first), np.array(second)
            if np.std(arr1) > 1e-9 and np.std(arr2) > 1e-9:
                feat['symmetry'] = float(np.corrcoef(arr1, arr2)[0, 1])
            else: feat['symmetry'] = 0.0
        else: feat['symmetry'] = 0.0
    else: feat['symmetry'] = 0.0

    # Caída / rebote reciente (últimos 5 ticks)
    if n >= 6:
        recent = ups[max(0,n-6):]
        feat['recent_drop']   = recent[0] - min(recent)
        feat['recent_bounce'] = ups[-1] - min(recent)
        feat['recent_mom']    = ups[-1] - recent[0]
    else:
        feat['recent_drop']   = 0.0
        feat['recent_bounce'] = 0.0
        feat['recent_mom']    = 0.0

    # Nivel de precio relativo (¿estamos cerca de 0.5 o en extremo?)
    feat['price_level'] = ups[-1]  # precio actual de UP
    feat['price_dist_50'] = abs(ups[-1] - 0.50)  # distancia al 50%

    if n >= KNN_PATTERN_LEN:
        raw = ups[:KNN_PATTERN_LEN]
        mn, mx = min(raw), max(raw)
        rng = mx - mn if mx - mn > 1e-9 else 1e-9
        feat['pattern'] = [(v - mn) / rng for v in raw]
    else:
        feat['pattern'] = None

    ups_arr2  = np.array(ups)
    diffs_all2 = np.diff(ups_arr2)
    feat['max_single_jump'] = float(np.max(np.abs(diffs_all2))) if len(diffs_all2) else 0.0
    feat['is_erratic'] = (feat['up_std_full'] > 0.08
                          or feat['max_single_jump'] > 0.05
                          or feat['range_full'] > 0.25)
    return feat


# ══════════════════════════════════════════════════════════════════════════════
#  CARGA DE LOGS
# ══════════════════════════════════════════════════════════════════════════════

def load_windows(logs_dir: str, last_n: int = 99999) -> list:
    p = Path(logs_dir)
    if not p.exists(): return []
    files = sorted(p.glob('*.json'))
    if last_n < len(files):
        files = files[-last_n:]
    windows = []
    for fp in files:
        try:
            with open(fp, 'r', encoding='utf-8') as f:
                d = json.load(f)
            fr = d.get('final_result', {})
            ph = d.get('price_history', [])
            if not fr or fr.get('winner') not in ('UP', 'DOWN') or len(ph) < 15:
                continue
            try:
                hour = datetime.fromisoformat(d['start_time']).hour
            except Exception:
                hour = -1
            feat = get_features(ph, hour)
            windows.append({
                'slug':   d.get('slug', fp.stem),
                'ph':     ph,
                'winner': fr['winner'],
                'fu':     fr.get('final_up', 0.5),
                'fd':     fr.get('final_down', 0.5),
                'feat':   feat,
                'ts':     d.get('start_time', ''),
            })
        except Exception:
            pass
    return windows


# ══════════════════════════════════════════════════════════════════════════════
#  SIMULACIÓN PnL
# ══════════════════════════════════════════════════════════════════════════════

def calc_pnl(side, entry_price, winner, fu, fd, stake,
             sold=False, sell_price=0.0):
    eff    = min(entry_price + BUY_SLIPPAGE, 0.97)
    tokens = stake / eff
    if sold:
        main = tokens * SELL_TOKENS * sell_price * (1 - SELL_LOSS_PCT)
        lft  = tokens * (1 - SELL_TOKENS) * (1.0 if winner == side
               else (fu if side == 'UP' else fd))
        return main + lft - stake
    if winner == side:
        return tokens * 1.0 - stake
    fp = fu if side == 'UP' else fd
    return tokens * fp - stake


def calc_pnl_partial(side, entry_price, sell_price, stake, sold_fraction=0.85):
    """
    Cierra sold_fraction de la posición al sell_price,
    y deja el resto para resolver al final de la ventana.
    Retorna el PnL realizado de la parte cerrada.
    """
    eff    = min(entry_price + BUY_SLIPPAGE, 0.97)
    tokens = stake / eff
    sold_tokens = tokens * sold_fraction
    realized = sold_tokens * SELL_TOKENS * sell_price * (1 - SELL_LOSS_PCT) - stake * sold_fraction
    return realized, tokens * (1 - sold_fraction), stake * (1 - sold_fraction)


def compute_metrics(pnls: list, n_windows: int, base_stake: float) -> Optional[dict]:
    if not pnls: return None
    total = sum(pnls)
    wins  = sum(1 for p in pnls if p > 0)
    wr    = wins / len(pnls)
    avg   = total / len(pnls)
    std   = float(np.std(pnls)) if len(pnls) > 1 else 1e-9
    sharpe = avg / std
    equity   = np.cumsum([0.0] + pnls)
    roll_max = np.maximum.accumulate(equity)
    max_dd   = float(np.max(roll_max - equity))
    worst_streak = cur_streak = 0
    for p in pnls:
        if p <= 0: cur_streak += 1; worst_streak = max(worst_streak, cur_streak)
        else:      cur_streak = 0
    dd_penalty = max_dd + 1
    score = total * wr / (dd_penalty ** 0.5)
    return {
        'total_pnl': total, 'n_trades': len(pnls), 'win_rate': wr,
        'avg_pnl': avg, 'sharpe': sharpe, 'max_dd': max_dd,
        'worst_streak': worst_streak, 'score': score,
    }


# ══════════════════════════════════════════════════════════════════════════════
#  CLASES BASE DE ESTRATEGIAS (simples — 1 posición por ventana)
# ══════════════════════════════════════════════════════════════════════════════

class Strategy:
    """Estrategia simple: devuelve (side, entry_index, stake) o None."""
    multi_position = False  # False = una sola posición por ventana
    def decide(self, feat: dict, ph: list) -> Optional[Tuple]:
        raise NotImplementedError
    @property
    def name(self) -> str:
        raise NotImplementedError
    def get_trail_pct(self): return None


class AdvancedStrategy:
    """
    Estrategia avanzada: puede devolver múltiples acciones en una ventana.
    decide_live() recibe el estado actual y devuelve lista de acciones.
    """
    multi_position = True

    def decide_live(self, feat: dict, ph: list, agent_state: dict) -> List[dict]:
        """
        agent_state contiene:
          - positions: lista de posiciones abiertas [{side, entry_price, stake, tokens, ...}]
          - n_buys: número de compras hechas esta ventana
          - window_pnl: PnL realizado esta ventana
          - secs_rem: segundos restantes
        Retorna lista de acciones: [{action: 'BUY'|'SELL_PARTIAL'|'SELL_ALL', ...}]
        """
        raise NotImplementedError

    @property
    def name(self) -> str:
        raise NotImplementedError

    def get_trail_pct(self): return None


# ─── ESTRATEGIAS SIMPLES (del bot_arena_120) ─────────────────────────────────

class MomSlopeStrategy(Strategy):
    def __init__(self, mom_k, mom_thr, slope_min, stake, mode='flat',
                 cons_min=0.0, std_max=99.0):
        self.mom_k=mom_k; self.mom_thr=mom_thr; self.slope_min=slope_min
        self.stake=stake; self.mode=mode; self.cons_min=cons_min; self.std_max=std_max
    @property
    def name(self): return f"MomSlp k={self.mom_k} m={self.mom_thr} {self.mode}"
    def decide(self, feat, ph):
        m = feat.get(f'mom_{self.mom_k}', 0)
        s = feat['slope_early']
        if abs(m) < self.mom_thr or abs(s) < self.slope_min: return None
        sm = 'UP' if m > 0 else 'DOWN'
        if ('UP' if s > 0 else 'DOWN') != sm: return None
        if feat['up_std_early'] > self.std_max: return None
        cons = feat['pct_up_moves_early']
        if sm == 'UP'   and cons < self.cons_min: return None
        if sm == 'DOWN' and (1-cons) < self.cons_min: return None
        ei = min(self.mom_k, len(ph)-1)
        if ei < 5: return None
        if self.mode == 'adaptive':
            stk = self.stake * (0.5 + 1.5 * (min(abs(m)/0.05,1.0) + min(abs(s)/0.003,1.0)) / 2)
        else:
            stk = self.stake
        return sm, ei, stk

class TripleConfirmStrategy(Strategy):
    def __init__(self, mom_thr, slope_min, ema_p, ema_thr, stake, mode='flat'):
        self.mom_thr=mom_thr; self.slope_min=slope_min; self.ema_p=ema_p
        self.ema_thr=ema_thr; self.stake=stake; self.mode=mode
    @property
    def name(self): return f"Triple m={self.mom_thr} ema{self.ema_p} {self.mode}"
    def decide(self, feat, ph):
        m, s, diff = feat.get('mom_20',0), feat['slope_early'], feat.get(f'ema_{self.ema_p}_diff',0)
        if abs(m)<self.mom_thr or abs(s)<self.slope_min or abs(diff)<self.ema_thr: return None
        sm = 'UP' if m>0 else 'DOWN'
        if not (sm == ('UP' if s>0 else 'DOWN') == ('UP' if diff>0 else 'DOWN')): return None
        ei = min(20, len(ph)-1)
        if ei < 15: return None
        if self.mode == 'adaptive':
            stk = self.stake * (0.5 + 1.5*(min(abs(m)/0.05,1.0)+min(abs(s)/0.003,1.0)+min(abs(diff)/0.04,1.0))/3)
        else:
            stk = self.stake
        return sm, ei, stk

class MeanRevStrategy(Strategy):
    def __init__(self, z_min, z_max, slope_max, stake):
        self.z_min=z_min; self.z_max=z_max; self.slope_max=slope_max; self.stake=stake
    @property
    def name(self): return f"MeanRev z={self.z_min}-{self.z_max}"
    def decide(self, feat, ph):
        z, sl = feat['zscore'], feat['slope_early']
        if abs(z)<self.z_min or abs(z)>self.z_max: return None
        if z > 0:
            side='DOWN'
            if sl > self.slope_max: return None
        else:
            side='UP'
            if sl < -self.slope_max: return None
        ei = min(13, len(ph)-1)
        if ei < 5: return None
        return side, ei, self.stake

class TrailingStopStrategy(Strategy):
    def __init__(self, mom_thr, slope_min, trail_pct, stake):
        self.mom_thr=mom_thr; self.slope_min=slope_min; self.trail_pct=trail_pct; self.stake=stake
    @property
    def name(self): return f"Trail m={self.mom_thr} t={self.trail_pct}"
    def get_trail_pct(self): return self.trail_pct
    def decide(self, feat, ph):
        m, s = feat.get('mom_20',0), feat['slope_early']
        if abs(m)<self.mom_thr or abs(s)<self.slope_min: return None
        sm = 'UP' if m>0 else 'DOWN'
        if ('UP' if s>0 else 'DOWN') != sm: return None
        ei = min(20, len(ph)-1)
        if ei < 15: return None
        return sm, ei, self.stake

class BreakoutStrategy(Strategy):
    def __init__(self, range_min, range_max, breakout_mult, stake):
        self.range_min=range_min; self.range_max=range_max
        self.breakout_mult=breakout_mult; self.stake=stake
    @property
    def name(self): return f"Breakout rng={self.range_min:.3f}-{self.range_max:.3f}"
    def decide(self, feat, ph):
        if len(ph) < 20: return None
        rng = feat['range_early']
        if rng < self.range_min or rng > self.range_max: return None
        ups = feat['ups']; t1 = max(feat['n'] // 3, 1)
        high = max(ups[:t1]); low = min(ups[:t1])
        cur  = ups[min(t1, feat['n']-1)]
        threshold = rng * self.breakout_mult
        if cur > high + threshold: side = 'UP'
        elif cur < low - threshold: side = 'DOWN'
        else: return None
        if feat['up_std_early'] > 0.06: return None
        ei = min(t1, len(ph)-1)
        if ei < 5: return None
        return side, ei, self.stake

class ContrarianStrategy(Strategy):
    def __init__(self, mom_min, mom_max, slope_min, stake):
        self.mom_min=mom_min; self.mom_max=mom_max; self.slope_min=slope_min; self.stake=stake
    @property
    def name(self): return f"Contra m={self.mom_min}-{self.mom_max}"
    def decide(self, feat, ph):
        m, s = feat.get('mom_20', 0), feat['slope_early']
        if abs(m) < self.mom_min or abs(m) > self.mom_max: return None
        if abs(s) < self.slope_min: return None
        side = 'DOWN' if m > 0 else 'UP'
        z = feat['zscore']
        if abs(z) < 0.5: return None
        if side == 'DOWN' and z < 0: return None
        if side == 'UP'   and z > 0: return None
        ei = min(20, len(ph)-1)
        if ei < 15: return None
        return side, ei, self.stake

class EMAcrossStrategy(Strategy):
    def __init__(self, fast_p, slow_p, min_cross, stake):
        self.fast_p=fast_p; self.slow_p=slow_p; self.min_cross=min_cross; self.stake=stake
    @property
    def name(self): return f"EMA {self.fast_p}x{self.slow_p}"
    def decide(self, feat, ph):
        fast = feat.get(f'ema_{self.fast_p}_diff', 0)
        slow = feat.get(f'ema_{self.slow_p}_diff', 0)
        if abs(fast - slow) < self.min_cross: return None
        side = 'UP' if fast > slow else 'DOWN'
        if feat['slope_early'] * (1 if side=='UP' else -1) < 0: return None
        ei = min(self.slow_p, len(ph)-1)
        if ei < 8: return None
        return side, ei, self.stake

class CurvatureStrategy(Strategy):
    def __init__(self, curv_min, mom_min, stake):
        self.curv_min=curv_min; self.mom_min=mom_min; self.stake=stake
    @property
    def name(self): return f"Curv c={self.curv_min}"
    def decide(self, feat, ph):
        curv = feat['curv_early']; m = feat.get('mom_15', 0)
        if abs(curv) < self.curv_min or abs(m) < self.mom_min: return None
        sm = 'UP' if m > 0 else 'DOWN'
        if sm == 'UP'   and curv < 0: return None
        if sm == 'DOWN' and curv > 0: return None
        ei = min(15, len(ph)-1)
        if ei < 8: return None
        return sm, ei, self.stake

class ConsistencyStrategy(Strategy):
    def __init__(self, cons_min, mom_min, stake):
        self.cons_min=cons_min; self.mom_min=mom_min; self.stake=stake
    @property
    def name(self): return f"Consist c={self.cons_min}"
    def decide(self, feat, ph):
        m = feat.get('mom_20', 0); pct = feat['pct_up_moves_early']
        if abs(m) < self.mom_min: return None
        sm = 'UP' if m > 0 else 'DOWN'
        cons = pct if sm == 'UP' else (1 - pct)
        if cons < self.cons_min: return None
        ei = min(20, len(ph)-1)
        if ei < 10: return None
        return sm, ei, self.stake * (0.8 + cons * 0.4)

class MomRangeStrategy(Strategy):
    def __init__(self, mom_k, mom_thr, range_min, range_max, stake):
        self.mom_k=mom_k; self.mom_thr=mom_thr
        self.range_min=range_min; self.range_max=range_max; self.stake=stake
    @property
    def name(self): return f"MomRng k={self.mom_k} r={self.range_min:.3f}"
    def decide(self, feat, ph):
        m = feat.get(f'mom_{self.mom_k}', 0); rng = feat['range_early']
        if abs(m) < self.mom_thr: return None
        if rng < self.range_min or rng > self.range_max: return None
        sm = 'UP' if m > 0 else 'DOWN'
        if feat['slope_early'] * (1 if sm=='UP' else -1) <= 0: return None
        ei = min(self.mom_k, len(ph)-1)
        if ei < 8: return None
        return sm, ei, self.stake

class ZscoreRevStrategy(Strategy):
    def __init__(self, z_min, z_max, cons_max, vel_max, stake):
        self.z_min=z_min; self.z_max=z_max; self.cons_max=cons_max; self.vel_max=vel_max; self.stake=stake
    @property
    def name(self): return f"ZscRev z={self.z_min:.1f}"
    def decide(self, feat, ph):
        z = feat['zscore']; vel = feat['velocity']; pct = feat['pct_up_moves_early']
        if abs(z) < self.z_min or abs(z) > self.z_max: return None
        if vel > self.vel_max: return None
        if z > 0:
            side = 'DOWN'
            if pct > self.cons_max: return None
        else:
            side = 'UP'
            if (1-pct) > self.cons_max: return None
        ei = min(13, len(ph)-1)
        if ei < 6: return None
        return side, ei, self.stake

class DualMomStrategy(Strategy):
    def __init__(self, k_fast, k_slow, thr_fast, thr_slow, stake):
        self.k_fast=k_fast; self.k_slow=k_slow
        self.thr_fast=thr_fast; self.thr_slow=thr_slow; self.stake=stake
    @property
    def name(self): return f"DualMom {self.k_fast}/{self.k_slow}"
    def decide(self, feat, ph):
        mf = feat.get(f'mom_{self.k_fast}', 0); ms = feat.get(f'mom_{self.k_slow}', 0)
        if abs(mf) < self.thr_fast or abs(ms) < self.thr_slow: return None
        sf = 'UP' if mf > 0 else 'DOWN'; ss = 'UP' if ms > 0 else 'DOWN'
        if sf != ss: return None
        if abs(mf) < abs(ms) * 0.8: return None
        ei = min(self.k_slow, len(ph)-1)
        if ei < 10: return None
        return sf, ei, self.stake

class VelocityBreakStrategy(Strategy):
    def __init__(self, vel_min, mom_thr, slope_min, stake):
        self.vel_min=vel_min; self.mom_thr=mom_thr; self.slope_min=slope_min; self.stake=stake
    @property
    def name(self): return f"VelBreak v={self.vel_min:.3f}"
    def decide(self, feat, ph):
        vel = feat['velocity']; m = feat.get('mom_20', 0); s = feat['slope_early']
        if vel < self.vel_min or abs(m) < self.mom_thr or abs(s) < self.slope_min: return None
        sm = 'UP' if m > 0 else 'DOWN'
        if ('UP' if s > 0 else 'DOWN') != sm: return None
        if feat['is_erratic']: return None
        ei = min(20, len(ph)-1)
        if ei < 12: return None
        return sm, ei, self.stake * (1.0 + min(vel / 0.01, 0.5))

class PullbackStrategy(Strategy):
    def __init__(self, trend_mom, retrace_slope, stake):
        self.trend_mom=trend_mom; self.retrace_slope=retrace_slope; self.stake=stake
    @property
    def name(self): return f"Pullback tm={self.trend_mom}"
    def decide(self, feat, ph):
        m_full = feat.get('mom_30', feat.get('mom_20', 0))
        s_early = feat['slope_early']
        if abs(m_full) < self.trend_mom: return None
        side_trend = 'UP' if m_full > 0 else 'DOWN'
        if side_trend == 'UP'   and s_early > -self.retrace_slope: return None
        if side_trend == 'DOWN' and s_early < self.retrace_slope:  return None
        ei = min(15, len(ph)-1)
        if ei < 8: return None
        return side_trend, ei, self.stake

class MomAccelStrategy(Strategy):
    def __init__(self, mom_thr, accel_min, stake):
        self.mom_thr=mom_thr; self.accel_min=accel_min; self.stake=stake
    @property
    def name(self): return f"MomAccel m={self.mom_thr}"
    def decide(self, feat, ph):
        m = feat.get('mom_20', 0); accel = feat['slope_accel']; s = feat['slope_early']
        if abs(m) < self.mom_thr: return None
        sm = 'UP' if m > 0 else 'DOWN'
        if ('UP' if s > 0 else 'DOWN') != sm: return None
        if sm == 'UP'   and accel < self.accel_min: return None
        if sm == 'DOWN' and accel > -self.accel_min: return None
        ei = min(20, len(ph)-1)
        if ei < 12: return None
        return sm, ei, self.stake

class EarlyTrendStrategy(Strategy):
    def __init__(self, early_min, slope_min, cons_min, stake):
        self.early_min=early_min; self.slope_min=slope_min; self.cons_min=cons_min; self.stake=stake
    @property
    def name(self): return f"EarlyTrend et={self.early_min}"
    def decide(self, feat, ph):
        et = feat['early_trend']; s = feat['slope_early']; pct = feat['pct_up_moves_early']
        if abs(et) < self.early_min: return None
        sm = 'UP' if et > 0 else 'DOWN'
        if ('UP' if s > 0 else 'DOWN') != sm: return None
        cons = pct if sm == 'UP' else (1 - pct)
        if cons < self.cons_min: return None
        if feat['is_erratic']: return None
        ei = min(12, len(ph)-1)
        if ei < 5: return None
        return sm, ei, self.stake

class MomConsistCurvStrategy(Strategy):
    def __init__(self, mom_thr, cons_min, curv_min, stake):
        self.mom_thr=mom_thr; self.cons_min=cons_min; self.curv_min=curv_min; self.stake=stake
    @property
    def name(self): return f"MCC m={self.mom_thr} c={self.cons_min}"
    def decide(self, feat, ph):
        m = feat.get('mom_20', 0); pct = feat['pct_up_moves_early']; curv = feat['curv_early']
        if abs(m) < self.mom_thr: return None
        sm = 'UP' if m > 0 else 'DOWN'
        cons = pct if sm == 'UP' else (1 - pct)
        if cons < self.cons_min: return None
        if sm == 'UP'   and curv < self.curv_min: return None
        if sm == 'DOWN' and curv > -self.curv_min: return None
        ei = min(20, len(ph)-1)
        if ei < 12: return None
        return sm, ei, self.stake

class RSIlikeStrategy(Strategy):
    def __init__(self, rsi_low, rsi_high, mode, stake):
        self.rsi_low=rsi_low; self.rsi_high=rsi_high; self.mode=mode; self.stake=stake
    @property
    def name(self): return f"RSI {self.mode} {self.rsi_low}/{self.rsi_high}"
    def decide(self, feat, ph):
        rsi = feat['rsi_like']; s = feat['slope_early']
        if self.mode == 'trend':
            if rsi > self.rsi_high: side = 'UP'
            elif rsi < self.rsi_low: side = 'DOWN'
            else: return None
            if side == 'UP'   and s < 0: return None
            if side == 'DOWN' and s > 0: return None
        else:
            if rsi > self.rsi_high: side = 'DOWN'
            elif rsi < self.rsi_low: side = 'UP'
            else: return None
        ei = min(15, len(ph)-1)
        if ei < 8: return None
        return side, ei, self.stake

class TrendStrengthStrategy(Strategy):
    def __init__(self, slope_full_min, slope_early_min, mom_thr, stake):
        self.slope_full_min=slope_full_min; self.slope_early_min=slope_early_min
        self.mom_thr=mom_thr; self.stake=stake
    @property
    def name(self): return f"TrendStr sf={self.slope_full_min:.5f}"
    def decide(self, feat, ph):
        sf = feat['slope_full']; se = feat['slope_early']; m = feat.get('mom_20', 0)
        if abs(sf) < self.slope_full_min or abs(se) < self.slope_early_min: return None
        if abs(m) < self.mom_thr: return None
        d_sf = 'UP' if sf>0 else 'DOWN'; d_se = 'UP' if se>0 else 'DOWN'; d_m = 'UP' if m>0 else 'DOWN'
        if not (d_sf == d_se == d_m): return None
        ei = min(20, len(ph)-1)
        if ei < 12: return None
        return d_m, ei, self.stake * (1.0 + min((abs(sf)+abs(se))/(self.slope_full_min*3), 0.5))

class SlopeAccelStrategy(Strategy):
    def __init__(self, slope_min, accel_min, mom_thr, stake):
        self.slope_min=slope_min; self.accel_min=accel_min; self.mom_thr=mom_thr; self.stake=stake
    @property
    def name(self): return f"SlopeAccel s={self.slope_min:.5f}"
    def decide(self, feat, ph):
        s = feat['slope_early']; accel = feat['slope_accel']; m = feat.get('mom_15', 0)
        if abs(s) < self.slope_min or abs(m) < self.mom_thr: return None
        sm = 'UP' if s > 0 else 'DOWN'
        if sm == 'UP'   and accel < self.accel_min:  return None
        if sm == 'DOWN' and accel > -self.accel_min: return None
        if ('UP' if m > 0 else 'DOWN') != sm: return None
        ei = min(15, len(ph)-1)
        if ei < 8: return None
        return sm, ei, self.stake

class HighMomStrategy(Strategy):
    def __init__(self, mom_k, mom_thr_high, slope_min, stake):
        self.mom_k=mom_k; self.mom_thr_high=mom_thr_high; self.slope_min=slope_min; self.stake=stake
    @property
    def name(self): return f"HighMom k={self.mom_k} m={self.mom_thr_high}"
    def decide(self, feat, ph):
        m = feat.get(f'mom_{self.mom_k}', 0); s = feat['slope_early']
        if abs(m) < self.mom_thr_high or abs(s) < self.slope_min: return None
        sm = 'UP' if m > 0 else 'DOWN'
        if ('UP' if s > 0 else 'DOWN') != sm: return None
        if feat['is_erratic']: return None
        ei = min(self.mom_k, len(ph)-1)
        if ei < 5: return None
        return sm, ei, self.stake * min(1.0 + abs(m)/0.04, MAX_STAKE_USD/self.stake)

class PatternSymmetryStrategy(Strategy):
    def __init__(self, sym_min, mom_thr, stake):
        self.sym_min=sym_min; self.mom_thr=mom_thr; self.stake=stake
    @property
    def name(self): return f"PattSym s={self.sym_min}"
    def decide(self, feat, ph):
        sym = feat['symmetry']; m = feat.get('mom_20', 0)
        if abs(m) < self.mom_thr: return None
        sm = 'UP' if m > 0 else 'DOWN'
        if sym > self.sym_min: return None
        if feat['slope_early'] * (1 if sm=='UP' else -1) <= 0: return None
        ei = min(20, len(ph)-1)
        if ei < 10: return None
        return sm, ei, self.stake

class MegaFilterStrategy(Strategy):
    def __init__(self, stake):
        self.stake=stake
    @property
    def name(self): return "MegaFilter"
    def decide(self, feat, ph):
        m = feat.get('mom_20', 0); s = feat['slope_early']
        curv = feat['curv_early']; pct = feat['pct_up_moves_early']
        vel = feat['velocity']; z = feat['zscore']; rsi = feat['rsi_like']
        if abs(m) < 0.010 or abs(s) < 0.00025: return None
        sm = 'UP' if m > 0 else 'DOWN'
        if ('UP' if s > 0 else 'DOWN') != sm: return None
        if sm == 'UP'   and curv < 0.0003: return None
        if sm == 'DOWN' and curv > -0.0003: return None
        cons = pct if sm == 'UP' else (1 - pct)
        if cons < 0.60: return None
        if vel < 0.001 or vel > 0.015: return None
        if sm == 'UP'   and rsi < 55: return None
        if sm == 'DOWN' and rsi > 45: return None
        if abs(z) > 2.5: return None
        if feat['is_erratic']: return None
        ei = min(20, len(ph)-1)
        if ei < 15: return None
        return sm, ei, self.stake


# ══════════════════════════════════════════════════════════════════════════════
#  ESTRATEGIAS AVANZADAS (multi-posición, DCA, arbitraje, venta anticipada)
# ══════════════════════════════════════════════════════════════════════════════

class DCAStrategy(AdvancedStrategy):
    """
    Dollar-Cost Averaging: entra con una posición inicial cuando hay señal,
    y compra más (hasta max_buys veces) si el precio cae drop_pct desde
    el precio de entrada, promediando el coste.
    Solo opera en un lado (side_bias = 'UP' o 'DOWN').
    """
    def __init__(self, side_bias, mom_thr, slope_min, drop_pct, max_buys,
                 stake_init, stake_dca, name_suffix=""):
        self.side_bias = side_bias
        self.mom_thr   = mom_thr
        self.slope_min = slope_min
        self.drop_pct  = drop_pct
        self.max_buys  = max_buys
        self.stake_init= stake_init
        self.stake_dca = stake_dca
        self._name     = f"DCA_{side_bias}{name_suffix} drop={drop_pct:.3f} x{max_buys}"

    @property
    def name(self): return self._name

    def decide_live(self, feat, ph, agent_state):
        actions = []
        positions  = agent_state.get('positions', [])
        n_buys     = agent_state.get('n_buys', 0)
        secs_rem   = agent_state.get('secs_rem', 300)
        up_cur     = feat['up_cur']
        dn_cur     = feat['dn_cur']
        cur_price  = up_cur if self.side_bias == 'UP' else dn_cur

        # ── Entrada inicial ──────────────────────────────────────────────────
        if n_buys == 0:
            m = feat.get('mom_20', 0)
            s = feat['slope_early']
            if abs(m) < self.mom_thr or abs(s) < self.slope_min:
                return actions
            sm = 'UP' if m > 0 else 'DOWN'
            if sm != self.side_bias:
                return actions
            if ('UP' if s > 0 else 'DOWN') != self.side_bias:
                return actions
            if feat['is_erratic']:
                return actions
            if secs_rem < 60:
                return actions
            actions.append({
                'action': 'BUY',
                'side':   self.side_bias,
                'price':  cur_price,
                'stake':  self.stake_init,
                'reason': 'initial_entry',
            })
            return actions

        # ── DCA: comprar más si bajó lo suficiente ───────────────────────────
        if n_buys >= self.max_buys:
            return actions
        if secs_rem < 45:  # no DCA si queda poco tiempo
            return actions
        if not positions:
            return actions

        # Precio promedio de entrada actual
        total_stake  = sum(p['stake'] for p in positions)
        total_cost   = sum(p['stake'] for p in positions)  # simplificado
        avg_entry    = sum(p['entry_price'] * p['stake'] for p in positions) / total_cost

        # ¿El precio actual está drop_pct por debajo del promedio?
        if self.side_bias == 'UP':
            drop = avg_entry - cur_price
        else:
            drop = avg_entry - cur_price  # para DOWN, el precio de DOWN sube cuando BTC cae

        if drop >= avg_entry * self.drop_pct:
            # Aumentamos el stake para promediar más agresivo
            dca_stake = self.stake_dca * (1.0 + (n_buys - 1) * 0.5)
            dca_stake = min(dca_stake, MAX_STAKE_USD)
            actions.append({
                'action': 'BUY',
                'side':   self.side_bias,
                'price':  cur_price,
                'stake':  dca_stake,
                'reason': f'dca_buy_{n_buys}',
            })

        return actions


class EarlyExitStrategy(AdvancedStrategy):
    """
    Entra con señal normal, pero vende anticipadamente si el precio
    sube lo suficiente (target_pct de ganancia). Vende una fracción
    grande (sell_fraction) para asegurar beneficio, dejando el resto.
    """
    def __init__(self, side_bias, mom_thr, slope_min, target_pct,
                 sell_fraction, stake, name_suffix=""):
        self.side_bias    = side_bias
        self.mom_thr      = mom_thr
        self.slope_min    = slope_min
        self.target_pct   = target_pct
        self.sell_fraction= sell_fraction
        self.stake        = stake
        self._name        = f"EarlyExit_{side_bias}{name_suffix} tgt={target_pct:.3f}"

    @property
    def name(self): return self._name

    def decide_live(self, feat, ph, agent_state):
        actions    = []
        positions  = agent_state.get('positions', [])
        n_buys     = agent_state.get('n_buys', 0)
        secs_rem   = agent_state.get('secs_rem', 300)
        up_cur     = feat['up_cur']
        dn_cur     = feat['dn_cur']
        cur_price  = up_cur if self.side_bias == 'UP' else dn_cur

        # Entrada inicial
        if n_buys == 0:
            m = feat.get('mom_20', 0)
            s = feat['slope_early']
            if abs(m) < self.mom_thr or abs(s) < self.slope_min:
                return actions
            sm = 'UP' if m > 0 else 'DOWN'
            if sm != self.side_bias:
                return actions
            if ('UP' if s > 0 else 'DOWN') != self.side_bias:
                return actions
            if feat['is_erratic']:
                return actions
            if secs_rem < 90:
                return actions
            actions.append({
                'action': 'BUY',
                'side':   self.side_bias,
                'price':  cur_price,
                'stake':  self.stake,
                'reason': 'initial_entry',
            })
            return actions

        # ── Venta anticipada si hay beneficio suficiente ─────────────────────
        if not positions:
            return actions

        for pos in positions:
            if pos.get('partial_sold'):
                continue
            entry = pos['entry_price']
            # Ganancia actual
            if self.side_bias == 'UP':
                gain = (cur_price - entry) / max(entry, 1e-9)
            else:
                gain = (cur_price - entry) / max(entry, 1e-9)

            if gain >= self.target_pct and secs_rem > 20:
                actions.append({
                    'action':        'SELL_PARTIAL',
                    'side':          self.side_bias,
                    'sell_price':    cur_price,
                    'sell_fraction': self.sell_fraction,
                    'pos_id':        pos['id'],
                    'reason':        f'early_exit_gain={gain:.3f}',
                })

        return actions


class ArbitrageStrategy(AdvancedStrategy):
    """
    Si en algún momento UP + DOWN < arb_threshold (ej: 0.94),
    compra ambos lados. La ganancia viene de que la suma resuelve a 1.0.
    Esperamos: (1/0.47 + 1/0.47) > costo_total.
    Solo opera si el beneficio esperado supera min_benefit.
    """
    def __init__(self, arb_threshold, min_benefit, stake_each, name_suffix=""):
        self.arb_threshold = arb_threshold
        self.min_benefit   = min_benefit
        self.stake_each    = stake_each
        self._name         = f"Arb thr={arb_threshold} b={min_benefit}{name_suffix}"

    @property
    def name(self): return self._name

    def decide_live(self, feat, ph, agent_state):
        actions  = []
        n_buys   = agent_state.get('n_buys', 0)
        secs_rem = agent_state.get('secs_rem', 300)

        if n_buys > 0:  # Solo una vez por ventana
            return actions
        if secs_rem < 60:
            return actions

        up_cur = feat['up_cur']
        dn_cur = feat['dn_cur']
        total  = up_cur + dn_cur

        if total > self.arb_threshold:
            return actions

        # Calcular beneficio esperado
        # Si UP gana: up_tokens * 1.0 = stake_up / (up_cur + slip)
        # Si DOWN gana: dn_tokens * 1.0 = stake_dn / (dn_cur + slip)
        eff_up = min(up_cur + BUY_SLIPPAGE, 0.97)
        eff_dn = min(dn_cur + BUY_SLIPPAGE, 0.97)
        cost = self.stake_each * 2

        # En ambos casos uno de los lados gana (siempre)
        # Valor esperado = tokens_up * p_up_wins + tokens_dn * p_dn_wins
        # Como uno SIEMPRE gana: valor = min(tokens_up, tokens_dn) * 1.0 - cost
        tokens_up = self.stake_each / eff_up
        tokens_dn = self.stake_each / eff_dn
        # El ganador siempre da 1.0 por token
        # El perdedor da el precio final (≈ 0)
        # Beneficio esperado = stake_ganador/eff_ganador - costo_total
        # En arbitraje puro: tokens_up * 1.0 - stake_up (si UP gana) + tokens_dn * 0 - stake_dn
        # Mejor escenario: siempre gana uno de los dos
        # Beneficio = max(tokens_up, tokens_dn) - cost... no es correcto
        # Correcto: si UP gana: tokens_up - stake_each (ganancia UP) - stake_each (pérdida DOWN)
        #            = stake_each/eff_up - 2*stake_each
        # Para arbitraje rentable: 1/eff_up + 1/eff_dn > 2... imposible con eff > 0.5
        # La ganancia real es: los dos tokens valen 1.0 al cierre si up+dn < 1.0 al comprar
        # Valor combinado al cierre: tokens_up*p_up + tokens_dn*p_dn donde p_up+p_dn = 1
        # Mínimo: min(tokens_up, tokens_dn) garantizado
        min_return = min(tokens_up, tokens_dn)
        expected_benefit = min_return - cost

        if expected_benefit < self.min_benefit:
            return actions

        actions.append({
            'action': 'BUY',
            'side':   'UP',
            'price':  up_cur,
            'stake':  self.stake_each,
            'reason': f'arb_up total={total:.4f}',
        })
        actions.append({
            'action': 'BUY',
            'side':   'DOWN',
            'price':  dn_cur,
            'stake':  self.stake_each,
            'reason': f'arb_dn total={total:.4f}',
        })

        return actions


class GridIntraStrategy(AdvancedStrategy):
    """
    Abre posiciones escalonadas dentro de la ventana.
    Primera entrada: cuando hay señal inicial.
    Segunda entrada: si el precio mejora n_ticks_wait ticks después.
    Tercera: igual.
    Así captura mejores precios promediando CON el mercado (no DCA contra).
    """
    def __init__(self, side_bias, mom_thr, n_levels, tick_gap_min,
                 stake_per_level, name_suffix=""):
        self.side_bias      = side_bias
        self.mom_thr        = mom_thr
        self.n_levels       = n_levels
        self.tick_gap_min   = tick_gap_min  # precio mínimo que debe mejorar para entrar
        self.stake_per_level= stake_per_level
        self._name          = f"Grid_{side_bias}{name_suffix} lvl={n_levels}"

    @property
    def name(self): return self._name

    def decide_live(self, feat, ph, agent_state):
        actions  = []
        positions = agent_state.get('positions', [])
        n_buys   = agent_state.get('n_buys', 0)
        secs_rem = agent_state.get('secs_rem', 300)
        up_cur   = feat['up_cur']
        dn_cur   = feat['dn_cur']
        cur_price = up_cur if self.side_bias == 'UP' else dn_cur

        # Entrada inicial
        if n_buys == 0:
            m = feat.get('mom_20', 0)
            s = feat['slope_early']
            if abs(m) < self.mom_thr: return actions
            sm = 'UP' if m > 0 else 'DOWN'
            if sm != self.side_bias: return actions
            if feat['is_erratic']: return actions
            if secs_rem < 90: return actions
            actions.append({
                'action': 'BUY',
                'side':   self.side_bias,
                'price':  cur_price,
                'stake':  self.stake_per_level,
                'reason': 'grid_level_1',
            })
            return actions

        # Entradas adicionales si el precio ha mejorado (precio más bajo = mejor para comprar)
        if n_buys >= self.n_levels: return actions
        if secs_rem < 45: return actions
        if not positions: return actions

        last_entry = positions[-1]['entry_price']
        # Para ambos lados, queremos comprar más bajo (precio de token más barato)
        price_improvement = last_entry - cur_price
        if price_improvement >= self.tick_gap_min:
            actions.append({
                'action': 'BUY',
                'side':   self.side_bias,
                'price':  cur_price,
                'stake':  self.stake_per_level,
                'reason': f'grid_level_{n_buys+1}',
            })

        return actions


class ScalpStrategy(AdvancedStrategy):
    """
    Scalping rápido: entra muy pronto si hay señal, y vende cuando
    gana un porcentaje pequeño (ej: 1.5%). Si no llegó al target,
    mantiene hasta el cierre.
    """
    def __init__(self, side_bias, mom_thr_low, target_pct, stake, name_suffix=""):
        self.side_bias   = side_bias
        self.mom_thr_low = mom_thr_low
        self.target_pct  = target_pct
        self.stake       = stake
        self._name       = f"Scalp_{side_bias}{name_suffix} tgt={target_pct:.3f}"

    @property
    def name(self): return self._name

    def decide_live(self, feat, ph, agent_state):
        actions  = []
        positions = agent_state.get('positions', [])
        n_buys   = agent_state.get('n_buys', 0)
        secs_rem = agent_state.get('secs_rem', 300)
        up_cur   = feat['up_cur']
        dn_cur   = feat['dn_cur']
        cur_price = up_cur if self.side_bias == 'UP' else dn_cur

        # Solo entra en los primeros 60 segundos (scalp temprano)
        if n_buys == 0:
            if secs_rem < 240:  # entrada solo si quedan más de 4 min
                return actions
            m = feat.get('mom_10', feat.get('mom_8', 0))
            if abs(m) < self.mom_thr_low: return actions
            sm = 'UP' if m > 0 else 'DOWN'
            if sm != self.side_bias: return actions
            actions.append({
                'action': 'BUY',
                'side':   self.side_bias,
                'price':  cur_price,
                'stake':  self.stake,
                'reason': 'scalp_entry',
            })
            return actions

        # Venta si hay ganancia suficiente
        if not positions: return actions
        for pos in positions:
            if pos.get('partial_sold') or pos.get('sold'): continue
            entry = pos['entry_price']
            gain  = (cur_price - entry) / max(entry, 1e-9)
            if gain >= self.target_pct and secs_rem > 15:
                actions.append({
                    'action':        'SELL_PARTIAL',
                    'side':          self.side_bias,
                    'sell_price':    cur_price,
                    'sell_fraction': 0.90,
                    'pos_id':        pos['id'],
                    'reason':        f'scalp_profit={gain:.3f}',
                })

        return actions


class MomRevEntryStrategy(AdvancedStrategy):
    """
    Momentum Reversal con re-entrada:
    1. Entra cuando hay momentum fuerte
    2. Si el precio sube mucho y luego baja (posible inversión), abre
       posición en el lado contrario
    """
    def __init__(self, mom_thr, reversal_drop, stake, name_suffix=""):
        self.mom_thr      = mom_thr
        self.reversal_drop= reversal_drop
        self.stake        = stake
        self._name        = f"MomRev rev={reversal_drop:.3f}{name_suffix}"

    @property
    def name(self): return self._name

    def decide_live(self, feat, ph, agent_state):
        actions   = []
        positions = agent_state.get('positions', [])
        n_buys    = agent_state.get('n_buys', 0)
        secs_rem  = agent_state.get('secs_rem', 300)
        up_cur    = feat['up_cur']
        dn_cur    = feat['dn_cur']

        if n_buys == 0:
            m = feat.get('mom_20', 0)
            s = feat['slope_early']
            if abs(m) < self.mom_thr: return actions
            sm = 'UP' if m > 0 else 'DOWN'
            if ('UP' if s > 0 else 'DOWN') != sm: return actions
            if feat['is_erratic']: return actions
            if secs_rem < 90: return actions
            cur = up_cur if sm == 'UP' else dn_cur
            actions.append({
                'action': 'BUY', 'side': sm,
                'price': cur, 'stake': self.stake,
                'reason': 'momrev_initial',
            })
            return actions

        # Si ya tenemos posición UP y el precio bajó mucho → entrada DOWN
        if n_buys == 1 and positions and secs_rem > 60:
            pos = positions[0]
            original_side = pos['side']
            entry = pos['entry_price']
            up_cur_p = up_cur

            if original_side == 'UP':
                # Si UP subió y luego bajó reversal_drop desde el máximo
                peak_up = agent_state.get('peak_up', entry)
                drop = peak_up - up_cur_p
                if drop >= self.reversal_drop and up_cur_p < 0.55:
                    # Abrir DOWN
                    actions.append({
                        'action': 'BUY', 'side': 'DOWN',
                        'price': dn_cur, 'stake': self.stake * 0.8,
                        'reason': f'momrev_hedge drop={drop:.3f}',
                    })
            elif original_side == 'DOWN':
                peak_dn = agent_state.get('peak_dn', entry)
                drop = peak_dn - dn_cur
                if drop >= self.reversal_drop and dn_cur < 0.55:
                    actions.append({
                        'action': 'BUY', 'side': 'UP',
                        'price': up_cur_p, 'stake': self.stake * 0.8,
                        'reason': f'momrev_hedge drop={drop:.3f}',
                    })

        return actions


class SmartDCAStrategy(AdvancedStrategy):
    """
    DCA Inteligente: promedia hacia abajo SOLO si la tendencia macro
    sigue siendo favorable. Si el mercado se volvió erático, no promedia.
    """
    def __init__(self, side_bias, mom_thr, trend_confirm_thr,
                 drop_pct, max_buys, stake_init, stake_dca, name_suffix=""):
        self.side_bias         = side_bias
        self.mom_thr           = mom_thr
        self.trend_confirm_thr = trend_confirm_thr
        self.drop_pct          = drop_pct
        self.max_buys          = max_buys
        self.stake_init        = stake_init
        self.stake_dca         = stake_dca
        self._name             = f"SmartDCA_{side_bias}{name_suffix}"

    @property
    def name(self): return self._name

    def decide_live(self, feat, ph, agent_state):
        actions  = []
        positions = agent_state.get('positions', [])
        n_buys   = agent_state.get('n_buys', 0)
        secs_rem = agent_state.get('secs_rem', 300)
        up_cur   = feat['up_cur']
        dn_cur   = feat['dn_cur']
        cur_price = up_cur if self.side_bias == 'UP' else dn_cur

        if n_buys == 0:
            m = feat.get('mom_20', 0)
            s = feat['slope_early']
            if abs(m) < self.mom_thr: return actions
            sm = 'UP' if m > 0 else 'DOWN'
            if sm != self.side_bias: return actions
            if ('UP' if s > 0 else 'DOWN') != self.side_bias: return actions
            if feat['is_erratic']: return actions
            if secs_rem < 90: return actions
            actions.append({
                'action': 'BUY', 'side': self.side_bias,
                'price': cur_price, 'stake': self.stake_init,
                'reason': 'sdca_initial',
            })
            return actions

        if n_buys >= self.max_buys or not positions or secs_rem < 45:
            return actions

        # VERIFICAR que la tendencia macro sigue siendo favorable
        m_full = feat.get('mom_30', feat.get('mom_20', 0))
        trend_ok = (self.side_bias == 'UP' and m_full > self.trend_confirm_thr) or \
                   (self.side_bias == 'DOWN' and m_full < -self.trend_confirm_thr)
        if not trend_ok: return actions

        # No DCA si erático
        if feat['is_erratic']: return actions

        # Verificar caída suficiente
        avg_entry = sum(p['entry_price'] * p['stake'] for p in positions) / \
                    max(sum(p['stake'] for p in positions), 1e-9)
        drop = avg_entry - cur_price
        if drop >= avg_entry * self.drop_pct:
            dca_stake = min(self.stake_dca * (1 + (n_buys - 1) * 0.3), MAX_STAKE_USD)
            actions.append({
                'action': 'BUY', 'side': self.side_bias,
                'price': cur_price, 'stake': dca_stake,
                'reason': f'sdca_buy_{n_buys}',
            })

        return actions


class TimedEntryStrategy(Strategy):
    """Solo entra en una ventana temporal específica dentro de la ventana."""
    def __init__(self, secs_min, secs_max, mom_thr, slope_min, stake, name_suffix=""):
        self.secs_min = secs_min  # segundos restantes mínimos para entrar
        self.secs_max = secs_max  # segundos restantes máximos para entrar
        self.mom_thr  = mom_thr
        self.slope_min= slope_min
        self.stake    = stake
        self._name    = f"Timed {secs_min}-{secs_max}s{name_suffix}"

    @property
    def name(self): return self._name

    def decide(self, feat, ph):
        # Este hint lo recoge el runner desde el contexto
        m = feat.get('mom_20', 0)
        s = feat['slope_early']
        if abs(m) < self.mom_thr or abs(s) < self.slope_min: return None
        sm = 'UP' if m > 0 else 'DOWN'
        if ('UP' if s > 0 else 'DOWN') != sm: return None
        ei = min(20, len(ph)-1)
        if ei < 10: return None
        return sm, ei, self.stake

    def secs_ok(self, secs_rem):
        return self.secs_min <= secs_rem <= self.secs_max


class PriceLevelStrategy(Strategy):
    """Entra cuando el precio de UP llega a un nivel específico (barato o caro)."""
    def __init__(self, price_low, price_high, side, mom_thr, stake, name_suffix=""):
        self.price_low = price_low
        self.price_high= price_high
        self.side_play = side
        self.mom_thr   = mom_thr
        self.stake     = stake
        self._name     = f"PriceLevel {side} {price_low:.2f}-{price_high:.2f}{name_suffix}"

    @property
    def name(self): return self._name

    def decide(self, feat, ph):
        up_cur = feat['up_cur']
        if not (self.price_low <= up_cur <= self.price_high): return None
        m = feat.get('mom_20', 0)
        if abs(m) < self.mom_thr: return None
        # Confirmar que el momentum apoya el lado que queremos
        sm = 'UP' if m > 0 else 'DOWN'
        if sm != self.side_play: return None
        ei = min(15, len(ph)-1)
        if ei < 8: return None
        return self.side_play, ei, self.stake


class VolatilityRegimeStrategy(Strategy):
    """
    Adapta la estrategia según el régimen de volatilidad:
    - Baja volatilidad: MeanReversion (el precio vuelve al centro)
    - Alta volatilidad: Momentum (sigue el movimiento)
    """
    def __init__(self, vol_threshold, stake, name_suffix=""):
        self.vol_threshold = vol_threshold
        self.stake         = stake
        self._name         = f"VolRegime thr={vol_threshold:.4f}{name_suffix}"

    @property
    def name(self): return self._name

    def decide(self, feat, ph):
        vol = feat['up_std_full']
        z   = feat['zscore']
        m   = feat.get('mom_20', 0)
        s   = feat['slope_early']

        if vol < self.vol_threshold:
            # Baja vol → reversión
            if abs(z) < 0.8 or abs(z) > 4.0: return None
            side = 'DOWN' if z > 0 else 'UP'
            if side == 'DOWN' and s > 0.0003: return None
            if side == 'UP'   and s < -0.0003: return None
            ei = min(13, len(ph)-1)
            if ei < 5: return None
            return side, ei, self.stake
        else:
            # Alta vol → momentum
            if abs(m) < 0.008 or abs(s) < 0.00018: return None
            sm = 'UP' if m > 0 else 'DOWN'
            if ('UP' if s > 0 else 'DOWN') != sm: return None
            ei = min(20, len(ph)-1)
            if ei < 12: return None
            return sm, ei, self.stake * 1.1


class MomBounceStrategy(Strategy):
    """Rebote: tras caída rápida, apuesta la subida de vuelta."""
    def __init__(self, drop_min, bounce_min, stake, name_suffix=""):
        self.drop_min   = drop_min
        self.bounce_min = bounce_min
        self.stake      = stake
        self._name      = f"MomBounce d={drop_min:.3f} b={bounce_min:.4f}{name_suffix}"

    @property
    def name(self): return self._name

    def decide(self, feat, ph):
        rd = feat['recent_drop']
        rb = feat['recent_bounce']
        if rd < self.drop_min: return None
        # Hay una caída reciente significativa
        # El rebote ya está empezando
        if rb < self.bounce_min: return None
        # El precio actual está rebotando
        if feat['slope_early'] < 0: return None  # debe estar subiendo
        m = feat.get('mom_5', feat.get('mom_8', 0))
        if m < 0: return None  # momentum positivo confirma rebote
        ei = min(10, len(ph)-1)
        if ei < 5: return None
        return 'UP', ei, self.stake


class CrossSideStrategy(Strategy):
    """
    Si un lado ha subido mucho más que el otro, apuesta el lado más barato
    (el que tiene menos probabilidad asignada pero debería tener más).
    Detecta desequilibrio entre UP y DOWN.
    """
    def __init__(self, imbalance_min, side_cheap, stake, name_suffix=""):
        self.imbalance_min = imbalance_min
        self.side_cheap    = side_cheap  # 'UP' o 'DOWN'
        self.stake         = stake
        self._name         = f"CrossSide {side_cheap} imb={imbalance_min:.3f}{name_suffix}"

    @property
    def name(self): return self._name

    def decide(self, feat, ph):
        imbalance = feat['imbalance']  # up_cur - dn_cur
        # Si side_cheap es DOWN, queremos que UP sea mucho más alto que DOWN
        if self.side_cheap == 'DOWN':
            if imbalance < self.imbalance_min: return None
            # UP está muy caro → apostar DOWN
            side = 'DOWN'
        else:
            if imbalance > -self.imbalance_min: return None
            # DOWN está muy caro → apostar UP
            side = 'UP'

        # Confirmar con zscore
        z = feat['zscore']
        if side == 'DOWN' and z < 0.3: return None
        if side == 'UP'   and z > -0.3: return None

        ei = min(15, len(ph)-1)
        if ei < 8: return None
        return side, ei, self.stake


class TrendFollowStrategy(Strategy):
    """Sigue la tendencia con confirmaciones múltiples. Apuesta más en tendencias fuertes."""
    def __init__(self, n_confirms, stake, name_suffix=""):
        self.n_confirms = n_confirms
        self.stake      = stake
        self._name      = f"TrendFollow c={n_confirms}{name_suffix}"

    @property
    def name(self): return self._name

    def decide(self, feat, ph):
        m20  = feat.get('mom_20', 0)
        m15  = feat.get('mom_15', 0)
        m10  = feat.get('mom_10', 0)
        m8   = feat.get('mom_8',  0)
        s    = feat['slope_early']
        sf   = feat['slope_full']
        curv = feat['curv_early']
        pct  = feat['pct_up_moves_early']
        rsi  = feat['rsi_like']
        ema8 = feat.get('ema_8_diff',  0)
        ema20= feat.get('ema_20_diff', 0)

        confirms = 0
        direction_votes = []

        # Señales con dirección
        signals = [
            (m20,  0.007),
            (m15,  0.006),
            (m10,  0.005),
            (m8,   0.004),
            (s,    0.00015),
            (sf,   0.00012),
        ]
        for val, thr in signals:
            if abs(val) >= thr:
                confirms += 1
                direction_votes.append('UP' if val > 0 else 'DOWN')

        if confirms < self.n_confirms: return None

        up_v  = direction_votes.count('UP')
        dn_v  = direction_votes.count('DOWN')
        if up_v == dn_v: return None
        sm = 'UP' if up_v > dn_v else 'DOWN'

        if feat['is_erratic']: return None
        ei = min(20, len(ph)-1)
        if ei < 12: return None

        # Stake proporcional a la convicción
        conviction = max(up_v, dn_v) / len(direction_votes)
        stk = self.stake * (0.8 + conviction * 0.4)
        return sm, ei, stk


class ConfluenceXStrategy(Strategy):
    """4 indicadores distintos deben confirmar exactamente la misma dirección."""
    def __init__(self, stake, name_suffix=""):
        self.stake  = stake
        self._name  = f"ConfluenceX{name_suffix}"

    @property
    def name(self): return self._name

    def decide(self, feat, ph):
        m    = feat.get('mom_20', 0)
        s    = feat['slope_early']
        curv = feat['curv_early']
        pct  = feat['pct_up_moves_early']
        z    = feat['zscore']
        rsi  = feat['rsi_like']
        vel  = feat['velocity']
        ema  = feat.get('ema_15_diff', 0)

        # Necesitamos exactamente 4 confirmaciones en la misma dirección
        sigs = []
        if abs(m)   >= 0.008:             sigs.append('UP' if m   > 0 else 'DOWN')
        if abs(s)   >= 0.00020:           sigs.append('UP' if s   > 0 else 'DOWN')
        if abs(curv)>= 0.0003:            sigs.append('UP' if curv> 0 else 'DOWN')
        if abs(ema) >= 0.010:             sigs.append('UP' if ema > 0 else 'DOWN')
        if abs(z)   >= 1.0 and abs(z) < 3.0:
            # z positivo → precio arriba → en tendencia, DOWN en reversión
            # aquí usamos para tendencia
            pass  # skip zscore para no sesgar
        if vel >= 0.002:
            sm_vel = 'UP' if m > 0 else 'DOWN'
            sigs.append(sm_vel)

        if len(sigs) < 4: return None
        up_v = sigs.count('UP')
        dn_v = sigs.count('DOWN')
        if up_v < 4 and dn_v < 4: return None

        sm = 'UP' if up_v > dn_v else 'DOWN'
        if feat['is_erratic']: return None
        ei = min(20, len(ph)-1)
        if ei < 12: return None
        return sm, ei, self.stake


# ══════════════════════════════════════════════════════════════════════════════
#  ENSEMBLE DE VOTACIÓN
# ══════════════════════════════════════════════════════════════════════════════

class MomentumVoter:
    name = "Momentum"
    def vote(self, feat):
        m, s, ac = feat.get('mom_20',0), feat['slope_early'], feat['autocorr_1']
        if abs(m)<0.004 or abs(s)<0.00010: return None, 0.0
        sm = 'UP' if m>0 else 'DOWN'
        if ('UP' if s>0 else 'DOWN') != sm: return None, 0.0
        conv = min(abs(m)/0.03,1.0)*0.5 + min(abs(s)/0.002,1.0)*0.3 + max(0.0,ac)*0.2
        return sm, conv

class TripleConfirmVoter:
    name = "Triple"
    def vote(self, feat):
        m, s, diff = feat.get('mom_20',0), feat['slope_early'], feat.get('ema_15_diff',0)
        if abs(m)<0.006 or abs(s)<0.00012 or abs(diff)<0.008: return None, 0.0
        sm = 'UP' if m>0 else 'DOWN'
        if not (sm==('UP' if s>0 else 'DOWN')==('UP' if diff>0 else 'DOWN')): return None, 0.0
        conv = (min(abs(m)/0.04,1.0)+min(abs(s)/0.002,1.0)+min(abs(diff)/0.03,1.0))/3
        return sm, conv

class CurvatureVoter:
    name = "Curvatura"
    def vote(self, feat):
        m, curv = feat.get('mom_15',0), feat['curv_early']
        if abs(m)<0.003: return None, 0.0
        sm = 'UP' if m>0 else 'DOWN'
        if sm=='UP' and curv<0: return None, 0.0
        if sm=='DOWN' and curv>0: return None, 0.0
        conv = min(abs(curv)/0.0005 + abs(m)/0.04, 1.0) * 0.8
        return sm, conv

class ConsistencyVoter:
    name = "Consistencia"
    def vote(self, feat):
        m, pct = feat.get('mom_20',0), feat['pct_up_moves']
        if abs(m)<0.004: return None, 0.0
        sm = 'UP' if m>0 else 'DOWN'
        cons = pct if sm=='UP' else (1-pct)
        if cons<0.55: return None, 0.0
        conv = (cons-0.5)*2 * min(abs(m)/0.03,1.0)
        return sm, conv

class MeanRevVoter:
    name = "Reversión"
    def vote(self, feat):
        z, s = feat['zscore'], feat['slope_early']
        if abs(z)<0.8 or abs(z)>4.5: return None, 0.0
        if z>0:
            side='DOWN'
            if s>0.0003: return None, 0.0
        else:
            side='UP'
            if s<-0.0003: return None, 0.0
        conv = min((abs(z)-0.8)/2.5,1.0)*0.75
        return side, conv

class VelocityVoter:
    name = "Velocidad"
    def vote(self, feat):
        vel = feat['velocity']; m = feat.get('mom_20', 0)
        if vel < 0.002 or abs(m) < 0.004: return None, 0.0
        sm = 'UP' if m > 0 else 'DOWN'
        if feat['slope_early'] * (1 if sm=='UP' else -1) <= 0: return None, 0.0
        conv = min(vel / 0.008, 1.0) * 0.6
        return sm, conv

class RSIVoter:
    name = "RSI"
    def vote(self, feat):
        rsi = feat['rsi_like']; m = feat.get('mom_20', 0)
        if abs(m) < 0.004: return None, 0.0
        sm = 'UP' if m > 0 else 'DOWN'
        if sm == 'UP'   and rsi < 55: return None, 0.0
        if sm == 'DOWN' and rsi > 45: return None, 0.0
        conv = abs(rsi - 50) / 50
        return sm, conv

VOTERS_BASE = [MomentumVoter(), TripleConfirmVoter(), CurvatureVoter(),
               ConsistencyVoter(), MeanRevVoter()]
VOTERS_EXT  = [MomentumVoter(), TripleConfirmVoter(), CurvatureVoter(),
               ConsistencyVoter(), MeanRevVoter(), VelocityVoter(), RSIVoter()]


def _run_ensemble(ph, voters, min_votes, agent) -> Optional[dict]:
    if len(ph) < 15: return None
    feat = get_features(ph)
    if feat['is_erratic']: return None
    votes_up = votes_dn = 0
    conv_up  = conv_dn  = 0.0
    for voter in voters:
        side, conv = voter.vote(feat)
        if side is None: continue
        if side == 'UP':  votes_up += 1; conv_up += conv
        else:             votes_dn += 1; conv_dn += conv
    if votes_up >= min_votes:
        side, conv, nv = 'UP',   conv_up/votes_up, votes_up
    elif votes_dn >= min_votes:
        side, conv, nv = 'DOWN', conv_dn/votes_dn, votes_dn
    else:
        return None
    score = min(100.0, conv * 60 + (nv - min_votes) * 8)
    if score < 55: return None
    stake = agent.kelly_stake(agent.wr_20 if agent.n_trades >= 10 else 0.55)
    ei    = min(20, len(ph)-1)
    if ei < 10: return None
    price = ph[ei]['up'] if side == 'UP' else ph[ei]['down']
    return {'side': side, 'price': price, 'stake': stake, 'trail': None,
            'score': round(score, 1), 'votes': f"{nv}/{len(voters)}"}

def decide_ensemble(ph, agent, min_votes=MIN_VOTES):
    return _run_ensemble(ph, VOTERS_BASE, min_votes, agent)


# ══════════════════════════════════════════════════════════════════════════════
#  k-NN RECONOCIMIENTO DE PATRONES
# ══════════════════════════════════════════════════════════════════════════════

class PatternMemory:
    def __init__(self):
        self.patterns = []

    def add(self, pattern, winner):
        if pattern and len(pattern) == KNN_PATTERN_LEN:
            self.patterns.append((np.array(pattern, dtype=float), winner))

    def load_from_windows(self, windows):
        self.patterns = []
        for w in windows:
            p = w['feat'].get('pattern')
            if p: self.add(p, w['winner'])

    def predict(self, pattern) -> Tuple[Optional[str], float, int]:
        if len(self.patterns) < KNN_MIN_SAMPLES or not pattern:
            return None, 0.0, 0
        query = np.array(pattern, dtype=float)
        if len(query) != KNN_PATTERN_LEN: return None, 0.0, 0
        dists = sorted(
            [(float(np.linalg.norm(query - sp)), w) for sp, w in self.patterns],
            key=lambda x: x[0]
        )[:KNN_K]
        up_w = dn_w = 0.0
        for dist, winner in dists:
            w = 1.0 / (dist + 1e-9)
            if winner == 'UP': up_w += w
            else:              dn_w += w
        total = up_w + dn_w
        if total < 1e-9: return None, 0.0, 0
        if up_w > dn_w: return 'UP',   (up_w/total - 0.5) * 2, len(dists)
        else:           return 'DOWN', (dn_w/total - 0.5) * 2, len(dists)


def decide_knn(ph: list, agent) -> Optional[dict]:
    if len(ph) < KNN_PATTERN_LEN: return None
    feat = get_features(ph)
    if feat['is_erratic']: return None
    knn_side, knn_conf, knn_n = agent.pattern_memory.predict(feat.get('pattern'))
    if knn_side is None or knn_conf < 0.15: return None
    stake = agent.kelly_stake(agent.wr_20 if agent.n_trades >= 10 else 0.52)
    ei    = min(KNN_PATTERN_LEN, len(ph)-1)
    price = ph[ei]['up'] if knn_side == 'UP' else ph[ei]['down']
    return {'side': knn_side, 'price': price, 'stake': stake, 'trail': None,
            'knn_conf': round(knn_conf, 3), 'knn_n': knn_n}


# ══════════════════════════════════════════════════════════════════════════════
#  BRAIN AUTO-OPTIMIZADO
# ══════════════════════════════════════════════════════════════════════════════

def build_candidates_lite(base_stake: float) -> List[Strategy]:
    cands = []
    for mk in [10, 15, 20]:
        for mt in [0.006, 0.009, 0.012]:
            for sl in [0.00015, 0.00025]:
                cands.append(MomSlopeStrategy(mk, mt, sl, base_stake))
                cands.append(MomSlopeStrategy(mk, mt, sl, base_stake, mode='adaptive'))
    for mt in [0.008, 0.012]:
        for ep in [10, 15]:
            cands.append(TripleConfirmStrategy(mt, 0.00020, ep, 0.012, base_stake))
    for z_min in [0.7, 1.0, 1.3]:
        for sm in [0.0003, 0.0005]:
            cands.append(MeanRevStrategy(z_min, 3.5, sm, base_stake))
    for mt in [0.008, 0.012]:
        for trail in [0.04, 0.06]:
            cands.append(TrailingStopStrategy(mt, 0.00020, trail, base_stake))
    for rm in [0.005, 0.010]:
        cands.append(BreakoutStrategy(rm, 0.035, 1.5, base_stake))
    for cm in [0.60, 0.70]:
        cands.append(ConsistencyStrategy(cm, 0.007, base_stake))
    for mk, thr in [(10, 0.006), (15, 0.008), (20, 0.010)]:
        for rmin, rmax in [(0.005, 0.030), (0.010, 0.050)]:
            cands.append(MomRangeStrategy(mk, thr, rmin, rmax, base_stake))
    for kf, ks in [(8, 20), (10, 25)]:
        cands.append(DualMomStrategy(kf, ks, 0.005, 0.008, base_stake))
    return cands


def run_strategy_backtest(windows: list, strategy: Strategy, base_stake: float) -> list:
    pnls = []
    for w in windows:
        feat = w['feat']; ph = w['ph']
        dec = strategy.decide(feat, ph)
        if dec is None: continue
        side, ei, stake = dec[0], dec[1], dec[2]
        if ei >= len(ph) or stake <= 0: continue
        raw = ph[ei]['up'] if side=='UP' else ph[ei]['down']
        if raw > 0.95 or raw < 0.02: continue
        if isinstance(strategy, TrailingStopStrategy):
            trail = strategy.get_trail_pct()
            ups = feat['ups']; nn = feat['n']; sell_idx = None
            peak = ups[ei] if side=='UP' else (1-ups[ei])
            for i in range(ei+1, nn):
                cur = ups[i] if side=='UP' else (1-ups[i])
                peak = max(peak, cur)
                if cur < peak - trail:
                    sell_idx = i; break
            if sell_idx and sell_idx < len(ph):
                sp = ph[sell_idx]['up'] if side=='UP' else ph[sell_idx]['down']
                pnl = calc_pnl(side, raw, w['winner'], w['fu'], w['fd'], stake, sold=True, sell_price=sp)
            else:
                pnl = calc_pnl(side, raw, w['winner'], w['fu'], w['fd'], stake)
        else:
            pnl = calc_pnl(side, raw, w['winner'], w['fu'], w['fd'], stake)
        pnls.append(pnl)
    return pnls


def optimize_brain(agent, windows: list) -> bool:
    if len(windows) < 25: return False
    n_val   = max(int(len(windows) * VALIDATE_SPLIT), 8)
    train_w = windows[:-n_val]
    val_w   = windows[-n_val:]
    candidates = build_candidates_lite(BASE_STAKE_USD)
    best_score = -9999; best_cand = None; best_m_val = None
    for cand in candidates:
        pnls_t = run_strategy_backtest(train_w, cand, BASE_STAKE_USD)
        if len(pnls_t) < 4: continue
        m_t = compute_metrics(pnls_t, len(train_w), BASE_STAKE_USD)
        if m_t is None or m_t['total_pnl'] <= 0: continue
        pnls_v = run_strategy_backtest(val_w, cand, BASE_STAKE_USD)
        if len(pnls_v) < MIN_TRADES_TO_SCORE: continue
        m_v = compute_metrics(pnls_v, len(val_w), BASE_STAKE_USD)
        if m_v is None or m_v['win_rate'] < MIN_VAL_WIN_RATE: continue
        if m_v['win_rate'] > MAX_VAL_WIN_RATE and m_v['n_trades'] < 15: continue
        sc = m_t['score'] * 0.4 + m_v['score'] * 0.6
        if sc > best_score:
            best_score = sc; best_cand = cand; best_m_val = m_v
    if best_cand is None: return False
    agent.best_strategy = best_cand; agent.best_metrics = best_m_val
    return True


def decide_brain(ph: list, agent) -> Optional[dict]:
    if agent.best_strategy is None or len(ph) < 15: return None
    feat = get_features(ph)
    dec  = agent.best_strategy.decide(feat, ph)
    if dec is None: return None
    side, ei, _ = dec[0], dec[1], dec[2]
    if ei >= len(ph): return None
    wr    = agent.best_metrics.get('win_rate', 0.55)
    stake = agent.kelly_stake(wr)
    price = ph[ei]['up'] if side == 'UP' else ph[ei]['down']
    trail = agent.best_strategy.get_trail_pct()
    return {'side': side, 'price': price, 'stake': stake, 'trail': trail}


def decide_hybrid(ph: list, agent) -> Optional[dict]:
    ens = decide_ensemble(ph, agent, min_votes=2)
    feat = get_features(ph)
    knn_side, knn_conf, _ = agent.pattern_memory.predict(
        feat.get('pattern') if len(ph) >= KNN_PATTERN_LEN else None)
    if ens is None: return None
    if knn_side is not None and knn_side != ens['side']: return None
    if knn_side is not None and knn_side == ens['side']:
        ens['stake'] = min(ens['stake'] * 1.1, MAX_STAKE_USD)
    return ens


def decide_adaptive_kelly(ph: list, agent) -> Optional[dict]:
    if len(ph) < 15: return None
    feat = get_features(ph)
    m = feat.get('mom_20', 0); s = feat['slope_early']
    if abs(m) < 0.007 or abs(s) < 0.00018: return None
    sm = 'UP' if m > 0 else 'DOWN'
    if ('UP' if s > 0 else 'DOWN') != sm: return None
    m_n  = min(abs(m)/0.04, 1.0); s_n = min(abs(s)/0.003, 1.0)
    cons = feat['pct_up_moves_early']
    c_n  = (cons if sm == 'UP' else 1-cons) - 0.5
    conf = (m_n * 0.4 + s_n * 0.3 + max(0, c_n) * 0.3)
    if conf < 0.25: return None
    stake = agent.kelly_stake(0.52 + conf * 0.20)
    ei    = min(20, len(ph)-1)
    if ei < 12: return None
    price = ph[ei]['up'] if sm == 'UP' else ph[ei]['down']
    return {'side': sm, 'price': price, 'stake': stake, 'trail': None, 'conf': round(conf, 3)}


def decide_meta_voter(ph: list, agent) -> Optional[dict]:
    if len(ph) < 20: return None
    feat = get_features(ph)
    if feat['is_erratic']: return None
    votes = []
    m20 = feat.get('mom_20', 0); s = feat['slope_early']
    if abs(m20) >= 0.007 and abs(s) >= 0.00015:
        sm_v = 'UP' if m20 > 0 else 'DOWN'
        if ('UP' if s > 0 else 'DOWN') == sm_v: votes.append(sm_v)
    diff15 = feat.get('ema_15_diff', 0)
    if abs(m20) >= 0.008 and abs(s) >= 0.00015 and abs(diff15) >= 0.010:
        sm_v = 'UP' if m20 > 0 else 'DOWN'
        if sm_v == ('UP' if s > 0 else 'DOWN') == ('UP' if diff15 > 0 else 'DOWN'):
            votes.append(sm_v)
    rng = feat['range_early']; m15 = feat.get('mom_15', 0)
    if abs(m15) >= 0.007 and 0.005 <= rng <= 0.040:
        sm_v = 'UP' if m15 > 0 else 'DOWN'
        if ('UP' if s > 0 else 'DOWN') == sm_v: votes.append(sm_v)
    pct = feat['pct_up_moves_early']
    if abs(m20) >= 0.006:
        sm_v = 'UP' if m20 > 0 else 'DOWN'
        cons = pct if sm_v == 'UP' else (1 - pct)
        if cons >= 0.62: votes.append(sm_v)
    curv = feat['curv_early']
    if abs(curv) >= 0.0003 and abs(m15) >= 0.005:
        sm_v = 'UP' if m15 > 0 else 'DOWN'
        if (sm_v == 'UP' and curv > 0) or (sm_v == 'DOWN' and curv < 0):
            votes.append(sm_v)
    rsi = feat['rsi_like']
    if abs(m20) >= 0.005:
        sm_v = 'UP' if m20 > 0 else 'DOWN'
        if (sm_v == 'UP' and rsi > 58) or (sm_v == 'DOWN' and rsi < 42):
            votes.append(sm_v)
    if len(votes) < 4: return None
    up_v = votes.count('UP'); dn_v = votes.count('DOWN')
    if up_v < 4 and dn_v < 4: return None
    side = 'UP' if up_v > dn_v else 'DOWN'
    score = max(up_v, dn_v) / len(votes)
    stake = agent.kelly_stake(0.52 + score * 0.15)
    ei    = min(20, len(ph)-1)
    if ei < 12: return None
    price = ph[ei]['up'] if side == 'UP' else ph[ei]['down']
    return {'side': side, 'price': price, 'stake': stake, 'trail': None,
            'score': round(score * 100, 1), 'votes': f"{max(up_v,dn_v)}/{len(votes)}"}


def decide_dynamic_selector(ph: list, agent) -> Optional[dict]:
    if len(ph) < 20: return None
    feat = get_features(ph)
    if feat['is_erratic']: return None
    rng = feat['range_full']; vel = feat['velocity']
    m20 = feat.get('mom_20', 0); s = feat['slope_early']; z = feat['zscore']
    is_trending = abs(m20) >= 0.010 and abs(s) >= 0.00025
    is_ranging  = rng < 0.020 and abs(m20) < 0.008
    is_breakout = rng >= 0.010 and rng <= 0.045 and abs(m20) >= 0.008
    is_high_vel = vel >= 0.004 and abs(m20) >= 0.012
    dec = None
    if is_high_vel:
        strat = HighMomStrategy(20, 0.012, 0.00025, BASE_STAKE_USD)
        dec = strat.decide(feat, ph)
    elif is_trending:
        strat = MomSlopeStrategy(20, 0.010, 0.00025, BASE_STAKE_USD, mode='adaptive')
        dec = strat.decide(feat, ph)
    elif is_breakout:
        strat = BreakoutStrategy(0.010, 0.045, 1.5, BASE_STAKE_USD)
        dec = strat.decide(feat, ph)
    elif is_ranging and abs(z) >= 1.0:
        strat = MeanRevStrategy(1.0, 3.0, 0.0004, BASE_STAKE_USD)
        dec = strat.decide(feat, ph)
    if dec is None: return None
    side, ei, raw_stake = dec[0], dec[1], dec[2]
    if ei >= len(ph): return None
    stake = max(MIN_STAKE_USD, min(raw_stake, MAX_STAKE_USD))
    price = ph[ei]['up'] if side == 'UP' else ph[ei]['down']
    regime = "HiVel" if is_high_vel else ("Trend" if is_trending else ("Break" if is_breakout else "Range"))
    return {'side': side, 'price': price, 'stake': stake, 'trail': None, 'conf': regime}


# ══════════════════════════════════════════════════════════════════════════════
#  NUEVAS CLASES DE ESTRATEGIAS (v500)
# ══════════════════════════════════════════════════════════════════════════════

class HourOfDayStrategy(Strategy):
    """Solo opera en ciertas horas UTC (para capturar sesiones con más movimiento)."""
    def __init__(self, hour_from, hour_to, mom_thr, slope_min, stake, name_suffix=""):
        self.hour_from = hour_from; self.hour_to = hour_to
        self.mom_thr = mom_thr; self.slope_min = slope_min; self.stake = stake
        self._name = f"HourDay {hour_from:02d}-{hour_to:02d}h{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        h = feat.get('hour_utc', -1)
        if h < 0: return None
        in_window = (self.hour_from <= self.hour_to and self.hour_from <= h < self.hour_to) or \
                    (self.hour_from > self.hour_to and (h >= self.hour_from or h < self.hour_to))
        if not in_window: return None
        m = feat.get('mom_20', 0); s = feat['slope_early']
        if abs(m) < self.mom_thr or abs(s) < self.slope_min: return None
        sm = 'UP' if m > 0 else 'DOWN'
        if ('UP' if s > 0 else 'DOWN') != sm: return None
        ei = min(20, len(ph)-1)
        if ei < 10: return None
        return sm, ei, self.stake


class AntiErraticStrategy(Strategy):
    """Opera solo cuando la volatilidad es muy baja (mercado tranquilo)."""
    def __init__(self, std_max, mom_thr, slope_min, stake, name_suffix=""):
        self.std_max = std_max; self.mom_thr = mom_thr
        self.slope_min = slope_min; self.stake = stake
        self._name = f"AntiErr std<{std_max:.3f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        if feat['up_std_full'] > self.std_max: return None
        if feat['is_erratic']: return None
        m = feat.get('mom_20', 0); s = feat['slope_early']
        if abs(m) < self.mom_thr or abs(s) < self.slope_min: return None
        sm = 'UP' if m > 0 else 'DOWN'
        if ('UP' if s > 0 else 'DOWN') != sm: return None
        ei = min(20, len(ph)-1)
        if ei < 12: return None
        return sm, ei, self.stake * 1.1


class LateReversalStrategy(Strategy):
    """Entra tarde en la ventana apostando la reversión del movimiento actual."""
    def __init__(self, mom_min, mom_max, rsi_thresh, stake, name_suffix=""):
        self.mom_min = mom_min; self.mom_max = mom_max
        self.rsi_thresh = rsi_thresh; self.stake = stake
        self._name = f"LateRev m={mom_min:.3f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        m = feat.get('mom_20', 0); rsi = feat['rsi_like']
        if abs(m) < self.mom_min or abs(m) > self.mom_max: return None
        if feat['is_erratic']: return None
        # Apuestamos reversión
        if m > 0:
            if rsi < self.rsi_thresh: return None  # necesitamos sobrecompra
            side = 'DOWN'
        else:
            if rsi > (100 - self.rsi_thresh): return None
            side = 'UP'
        # Preferimos entrar tarde (índice alto)
        ei = min(len(ph)-1, max(len(ph)-6, 10))
        if ei < 8: return None
        return side, ei, self.stake


class DoubleMomFilterStrategy(Strategy):
    """Dos períodos de momentum deben superar umbrales diferentes y coincidir."""
    def __init__(self, k1, k2, thr1, thr2, stake, name_suffix=""):
        self.k1 = k1; self.k2 = k2; self.thr1 = thr1; self.thr2 = thr2; self.stake = stake
        self._name = f"DblMom {k1}/{k2} t={thr1:.3f}/{thr2:.3f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        m1 = feat.get(f'mom_{self.k1}', 0); m2 = feat.get(f'mom_{self.k2}', 0)
        if abs(m1) < self.thr1 or abs(m2) < self.thr2: return None
        s1 = 'UP' if m1 > 0 else 'DOWN'; s2 = 'UP' if m2 > 0 else 'DOWN'
        if s1 != s2: return None
        s = feat['slope_early']
        if ('UP' if s > 0 else 'DOWN') != s1: return None
        ei = min(max(self.k1, self.k2), len(ph)-1)
        if ei < 8: return None
        return s1, ei, self.stake


class AutoCorrStrategy(Strategy):
    """Opera cuando la autocorrelación del precio es significativa (tendencia persistente)."""
    def __init__(self, ac_min, mom_thr, stake, name_suffix=""):
        self.ac_min = ac_min; self.mom_thr = mom_thr; self.stake = stake
        self._name = f"AutoCorr ac>{ac_min:.2f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ac = feat['autocorr_1']; m = feat.get('mom_20', 0)
        if abs(ac) < self.ac_min: return None
        if abs(m) < self.mom_thr: return None
        sm = 'UP' if m > 0 else 'DOWN'
        # Si autocorr positiva → tendencia continúa; negativa → reversión
        if ac > 0:
            side = sm  # sigue la tendencia
        else:
            side = 'DOWN' if sm == 'UP' else 'UP'  # revierte
        ei = min(15, len(ph)-1)
        if ei < 8: return None
        return side, ei, self.stake


class SlopeChangeDetectStrategy(Strategy):
    """Detecta cambio brusco de pendiente (giro de mercado)."""
    def __init__(self, slope_diff_min, mom_thr, stake, name_suffix=""):
        self.slope_diff_min = slope_diff_min; self.mom_thr = mom_thr; self.stake = stake
        self._name = f"SlopeChg sd>{slope_diff_min:.5f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        sd = feat['slope_diff']  # slope_mid - slope_early
        m = feat.get('mom_20', 0)
        if abs(sd) < self.slope_diff_min or abs(m) < self.mom_thr: return None
        # sd positivo: la pendiente está acelerando → seguir tendencia
        sm_m = 'UP' if m > 0 else 'DOWN'
        if sd > 0:
            side = sm_m
        else:
            # Pendiente desacelerando → posible reversión
            side = 'DOWN' if sm_m == 'UP' else 'UP'
        ei = min(18, len(ph)-1)
        if ei < 10: return None
        return side, ei, self.stake


class EMABounceStrategy(Strategy):
    """Rebote desde EMA como soporte/resistencia dinámico."""
    def __init__(self, ema_p, bounce_tol, mom_thr, stake, name_suffix=""):
        self.ema_p = ema_p; self.bounce_tol = bounce_tol
        self.mom_thr = mom_thr; self.stake = stake
        self._name = f"EMABounce ema{ema_p} tol={bounce_tol:.3f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        diff = feat.get(f'ema_{self.ema_p}_diff', 0)
        m = feat.get('mom_20', 0)
        # Precio cerca de EMA (posible rebote desde soporte/resistencia)
        if abs(diff) > self.bounce_tol: return None
        if abs(m) < self.mom_thr: return None
        sm = 'UP' if m > 0 else 'DOWN'
        s = feat['slope_early']
        if ('UP' if s > 0 else 'DOWN') != sm: return None
        ei = min(self.ema_p, len(ph)-1)
        if ei < 8: return None
        return sm, ei, self.stake


class PriceDist50Strategy(Strategy):
    """Opera cuando el precio está alejado del equilibrio (0.50) para capturar reversión."""
    def __init__(self, dist_min, dist_max, mode, stake, name_suffix=""):
        self.dist_min = dist_min; self.dist_max = dist_max
        self.mode = mode  # 'reversal' o 'trend'
        self.stake = stake
        self._name = f"PriceDist50 {mode} {dist_min:.2f}-{dist_max:.2f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        dist = feat['price_dist_50']; up_cur = feat['up_cur']
        if dist < self.dist_min or dist > self.dist_max: return None
        m = feat.get('mom_20', 0)
        if abs(m) < 0.004: return None
        if self.mode == 'reversal':
            # Precio lejos del 50 → apostamos vuelta al equilibrio
            side = 'DOWN' if up_cur > 0.50 else 'UP'
        else:
            # Precio lejos del 50 → seguimos el momentum (precio sigue alejándose)
            side = 'UP' if up_cur > 0.50 else 'DOWN'
            sm_m = 'UP' if m > 0 else 'DOWN'
            if sm_m != side: return None
        ei = min(15, len(ph)-1)
        if ei < 8: return None
        return side, ei, self.stake


class MaxJumpMomStrategy(Strategy):
    """Entra después de detectar el salto máximo más grande en el histórico reciente."""
    def __init__(self, jump_min, mom_thr, stake, name_suffix=""):
        self.jump_min = jump_min; self.mom_thr = mom_thr; self.stake = stake
        self._name = f"MaxJump j>{jump_min:.3f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        mj = feat['max_single_jump']
        m = feat.get('mom_20', 0)
        if mj < self.jump_min: return None
        if abs(m) < self.mom_thr: return None
        if feat['is_erratic']: return None
        sm = 'UP' if m > 0 else 'DOWN'
        s = feat['slope_early']
        if ('UP' if s > 0 else 'DOWN') != sm: return None
        ei = min(20, len(ph)-1)
        if ei < 12: return None
        return sm, ei, self.stake


class WeightedSignalStrategy(Strategy):
    """Suma ponderada de señales normalizadas como score continuo."""
    def __init__(self, score_min, w_mom, w_slope, w_cons, w_rsi, stake, name_suffix=""):
        self.score_min = score_min
        self.w_mom = w_mom; self.w_slope = w_slope
        self.w_cons = w_cons; self.w_rsi = w_rsi; self.stake = stake
        self._name = f"WgtSig sc>{score_min:.2f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        m = feat.get('mom_20', 0); s = feat['slope_early']
        pct = feat['pct_up_moves_early']; rsi = feat['rsi_like']
        if abs(m) < 0.003: return None
        sm = 'UP' if m > 0 else 'DOWN'
        # Score ponderado normalizado
        m_n = min(abs(m) / 0.05, 1.0) * self.w_mom
        s_n = min(abs(s) / 0.003, 1.0) * self.w_slope if ('UP' if s > 0 else 'DOWN') == sm else -self.w_slope * 0.5
        cons = pct if sm == 'UP' else (1 - pct)
        c_n = (cons - 0.5) * 2 * self.w_cons
        rsi_n = ((rsi - 50) / 50) * self.w_rsi if sm == 'UP' else (-(rsi - 50) / 50) * self.w_rsi
        score = m_n + s_n + max(0, c_n) + max(0, rsi_n)
        if score < self.score_min: return None
        if feat['is_erratic']: return None
        ei = min(20, len(ph)-1)
        if ei < 12: return None
        return sm, ei, self.stake * (0.8 + score * 0.3)


class SpreadCaptureStrategy(Strategy):
    """Opera basándose en el spread entre UP y DOWN y su tendencia."""
    def __init__(self, spread_min, spread_max, side_spread, stake, name_suffix=""):
        self.spread_min = spread_min; self.spread_max = spread_max
        self.side_spread = side_spread  # 'tight' o 'wide'
        self.stake = stake
        self._name = f"Spread {side_spread} {spread_min:.2f}-{spread_max:.2f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        total = feat['total_cur']
        spread = abs(feat['imbalance'])
        if spread < self.spread_min or spread > self.spread_max: return None
        m = feat.get('mom_20', 0)
        if abs(m) < 0.005: return None
        sm = 'UP' if m > 0 else 'DOWN'
        # Si spread es wide (uno muy por encima del otro), opera el más barato
        if self.side_spread == 'wide':
            if feat['imbalance'] > self.spread_min:
                side = 'DOWN'  # UP caro → DOWN barato
            else:
                side = 'UP'    # DOWN caro → UP barato
        else:  # tight: ambos cerca de 0.50 → sigue momentum
            side = sm
        ei = min(15, len(ph)-1)
        if ei < 8: return None
        return side, ei, self.stake


class RegimeSwitcherStrategy(Strategy):
    """Detecta el régimen de mercado y aplica la sub-estrategia más adecuada."""
    def __init__(self, vol_thr, range_thr, stake, name_suffix=""):
        self.vol_thr = vol_thr; self.range_thr = range_thr; self.stake = stake
        self._name = f"RegimeSwitch v={vol_thr:.3f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        vol = feat['up_std_full']; rng = feat['range_full']
        m = feat.get('mom_20', 0); s = feat['slope_early']
        z = feat['zscore']; vel = feat['velocity']
        if feat['is_erratic']: return None
        is_high_vol = vol > self.vol_thr
        is_ranging = rng < self.range_thr and abs(m) < 0.006
        is_trending = abs(m) >= 0.008 and abs(s) >= 0.00018
        if is_ranging:
            # MeanReversion
            if abs(z) < 0.8 or abs(z) > 3.5: return None
            side = 'DOWN' if z > 0 else 'UP'
            if side == 'DOWN' and s > 0.0004: return None
            if side == 'UP'   and s < -0.0004: return None
            ei = min(13, len(ph)-1)
            if ei < 5: return None
            return side, ei, self.stake * 0.9
        elif is_trending:
            sm = 'UP' if m > 0 else 'DOWN'
            if ('UP' if s > 0 else 'DOWN') != sm: return None
            ei = min(20, len(ph)-1)
            if ei < 12: return None
            return sm, ei, self.stake * (1.1 if not is_high_vol else 0.8)
        return None


class PatternLockStrategy(Strategy):
    """Entra solo si el inicio de la ventana coincide con un patrón conocido ganador."""
    def __init__(self, min_trend_start, slope_early_min, cons_min, stake, name_suffix=""):
        self.min_trend_start = min_trend_start
        self.slope_early_min = slope_early_min
        self.cons_min = cons_min; self.stake = stake
        self._name = f"PattLock ts={min_trend_start:.3f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        # El patrón inicial debe ser claro: primeros ticks con tendencia consistente
        early_trend = feat['early_trend']
        slope_e = feat['slope_early']
        pct = feat['pct_up_moves_early']
        if abs(early_trend) < self.min_trend_start: return None
        if abs(slope_e) < self.slope_early_min: return None
        sm = 'UP' if early_trend > 0 else 'DOWN'
        cons = pct if sm == 'UP' else (1 - pct)
        if cons < self.cons_min: return None
        m = feat.get('mom_20', 0)
        if abs(m) < 0.005 or ('UP' if m > 0 else 'DOWN') != sm: return None
        if feat['is_erratic']: return None
        ei = min(18, len(ph)-1)
        if ei < 8: return None
        return sm, ei, self.stake


class KellyPureStrategy(Strategy):
    """Stake 100% determinado por Kelly dinámico según win rate reciente."""
    def __init__(self, mom_thr, slope_min, kelly_frac, stake_base, name_suffix=""):
        self.mom_thr = mom_thr; self.slope_min = slope_min
        self.kelly_frac = kelly_frac; self.stake_base = stake_base
        self._name = f"KellyPure kf={kelly_frac:.2f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        m = feat.get('mom_20', 0); s = feat['slope_early']
        if abs(m) < self.mom_thr or abs(s) < self.slope_min: return None
        sm = 'UP' if m > 0 else 'DOWN'
        if ('UP' if s > 0 else 'DOWN') != sm: return None
        pct = feat['pct_up_moves_early']; cons = pct if sm == 'UP' else (1 - pct)
        if cons < 0.55: return None
        if feat['is_erratic']: return None
        ei = min(20, len(ph)-1)
        if ei < 10: return None
        # Kelly basado en consistencia como proxy de win_rate
        wr_est = 0.50 + (cons - 0.55) * 1.5
        b = 0.90
        f_star = max(0.0, (wr_est * (b+1) - 1) / b)
        stake = max(MIN_STAKE_USD, min(self.stake_base * f_star / self.kelly_frac, MAX_STAKE_USD))
        return sm, ei, stake


class ConservadorKellyStrategy(Strategy):
    """Muy selectivo: muchos filtros + Kelly muy reducido para preservar capital."""
    def __init__(self, stake, name_suffix=""):
        self.stake = stake
        self._name = f"Conserv Kelly{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        m = feat.get('mom_20', 0); s = feat['slope_early']
        curv = feat['curv_early']; pct = feat['pct_up_moves_early']
        rsi = feat['rsi_like']; vel = feat['velocity']; z = feat['zscore']
        sf = feat['slope_full']
        # Muchos filtros estrictos
        if abs(m)  < 0.012: return None
        if abs(s)  < 0.00028: return None
        if abs(sf) < 0.00015: return None
        if feat['is_erratic']: return None
        sm = 'UP' if m > 0 else 'DOWN'
        if ('UP' if s  > 0 else 'DOWN') != sm: return None
        if ('UP' if sf > 0 else 'DOWN') != sm: return None
        if sm == 'UP'   and curv < 0.0002: return None
        if sm == 'DOWN' and curv > -0.0002: return None
        cons = pct if sm == 'UP' else (1 - pct)
        if cons < 0.68: return None
        if vel < 0.0015 or vel > 0.012: return None
        if sm == 'UP'   and rsi < 58: return None
        if sm == 'DOWN' and rsi > 42: return None
        if abs(z) > 2.8: return None
        ei = min(20, len(ph)-1)
        if ei < 15: return None
        return sm, ei, self.stake * 0.75  # Kelly reducido


class VelRangeStrategy(Strategy):
    """Combina velocidad con rango esperado para calibrar la fuerza del movimiento."""
    def __init__(self, vel_min, vel_max, range_min, range_max, mom_thr, stake, name_suffix=""):
        self.vel_min = vel_min; self.vel_max = vel_max
        self.range_min = range_min; self.range_max = range_max
        self.mom_thr = mom_thr; self.stake = stake
        self._name = f"VelRange v={vel_min:.3f}-{vel_max:.3f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        vel = feat['velocity']; rng = feat['range_early']
        m = feat.get('mom_20', 0)
        if vel < self.vel_min or vel > self.vel_max: return None
        if rng < self.range_min or rng > self.range_max: return None
        if abs(m) < self.mom_thr: return None
        sm = 'UP' if m > 0 else 'DOWN'
        s = feat['slope_early']
        if ('UP' if s > 0 else 'DOWN') != sm: return None
        ei = min(20, len(ph)-1)
        if ei < 10: return None
        return sm, ei, self.stake


class StdNormStrategy(Strategy):
    """Opera cuando el precio normalizado por std está en zona de oportunidad."""
    def __init__(self, z_band_low, z_band_high, follow_trend, stake, name_suffix=""):
        self.z_band_low = z_band_low; self.z_band_high = z_band_high
        self.follow_trend = follow_trend; self.stake = stake
        self._name = f"StdNorm z={z_band_low:.1f}-{z_band_high:.1f} {'trend' if follow_trend else 'rev'}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        z = feat['zscore']; m = feat.get('mom_20', 0)
        if abs(z) < self.z_band_low or abs(z) > self.z_band_high: return None
        if abs(m) < 0.004: return None
        if self.follow_trend:
            sm = 'UP' if m > 0 else 'DOWN'
            # Confirmar que z apoya la tendencia
            if sm == 'UP'   and z < 0: return None
            if sm == 'DOWN' and z > 0: return None
        else:
            # Reversión: z dice dónde está el precio extremo
            sm = 'DOWN' if z > 0 else 'UP'
        s = feat['slope_early']
        if self.follow_trend and ('UP' if s > 0 else 'DOWN') != sm: return None
        ei = min(18, len(ph)-1)
        if ei < 8: return None
        return sm, ei, self.stake


class MomFlattenerStrategy(Strategy):
    """Detecta cuando el momentum se aplana (posible consolidación/reversión inminente)."""
    def __init__(self, mom_hi, slope_accel_max, stake, name_suffix=""):
        self.mom_hi = mom_hi; self.slope_accel_max = slope_accel_max; self.stake = stake
        self._name = f"MomFlat m>{mom_hi:.3f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        m = feat.get('mom_20', 0); accel = feat['slope_accel']
        if abs(m) < self.mom_hi: return None
        # Aceleración muy pequeña → momentum aplanándose
        if abs(accel) > self.slope_accel_max: return None
        # Apostamos reversión suave
        sm = 'DOWN' if m > 0 else 'UP'
        z = feat['zscore']
        # Confirmar con zscore en zona extrema
        if sm == 'DOWN' and z < 0.5: return None
        if sm == 'UP'   and z > -0.5: return None
        ei = min(18, len(ph)-1)
        if ei < 10: return None
        return sm, ei, self.stake


class RangeBreakStrategy(Strategy):
    """Espera consolidación en rango estrecho y opera el breakout."""
    def __init__(self, range_tight_max, breakout_min, mom_thr, stake, name_suffix=""):
        self.range_tight_max = range_tight_max
        self.breakout_min = breakout_min
        self.mom_thr = mom_thr; self.stake = stake
        self._name = f"RangeBreak rt={range_tight_max:.3f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        rng_e = feat['range_early']; rng_f = feat['range_full']
        if rng_e > self.range_tight_max: return None  # rango early debe ser estrecho
        # El rango total debe ser mayor (indica que hubo breakout)
        if (rng_f - rng_e) < self.breakout_min: return None
        m = feat.get('mom_20', 0)
        if abs(m) < self.mom_thr: return None
        sm = 'UP' if m > 0 else 'DOWN'
        s = feat['slope_early']
        if ('UP' if s > 0 else 'DOWN') != sm: return None
        ei = min(20, len(ph)-1)
        if ei < 12: return None
        return sm, ei, self.stake * 1.15


class ConsistencyStreakStrategy(Strategy):
    """Opera solo cuando la consistencia de movimientos es extremadamente alta."""
    def __init__(self, cons_min, mom_thr, vel_min, stake, name_suffix=""):
        self.cons_min = cons_min; self.mom_thr = mom_thr; self.vel_min = vel_min; self.stake = stake
        self._name = f"ConsStreak c>{cons_min:.2f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        pct_e = feat['pct_up_moves_early']; pct_f = feat['pct_up_moves_full']
        m = feat.get('mom_20', 0); vel = feat['velocity']
        if abs(m) < self.mom_thr: return None
        if vel < self.vel_min: return None
        sm = 'UP' if m > 0 else 'DOWN'
        cons_e = pct_e if sm == 'UP' else (1 - pct_e)
        cons_f = pct_f if sm == 'UP' else (1 - pct_f)
        if cons_e < self.cons_min or cons_f < self.cons_min * 0.9: return None
        if feat['is_erratic']: return None
        ei = min(20, len(ph)-1)
        if ei < 12: return None
        return sm, ei, self.stake


class SymmetryBreakStrategy(Strategy):
    """Opera cuando la simetría temporal es baja (asimetría = hay tendencia)."""
    def __init__(self, sym_max, mom_thr, stake, name_suffix=""):
        self.sym_max = sym_max; self.mom_thr = mom_thr; self.stake = stake
        self._name = f"SymBreak s<{sym_max:.2f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        sym = feat['symmetry']; m = feat.get('mom_20', 0)
        if sym > self.sym_max: return None
        if abs(m) < self.mom_thr: return None
        sm = 'UP' if m > 0 else 'DOWN'
        s = feat['slope_early']
        if ('UP' if s > 0 else 'DOWN') != sm: return None
        ei = min(20, len(ph)-1)
        if ei < 12: return None
        return sm, ei, self.stake


class MultiEMATrendStrategy(Strategy):
    """Tres EMAs deben estar alineadas en cascada para confirmar tendencia."""
    def __init__(self, p1, p2, p3, cross_min, mom_thr, stake, name_suffix=""):
        self.p1 = p1; self.p2 = p2; self.p3 = p3
        self.cross_min = cross_min; self.mom_thr = mom_thr; self.stake = stake
        self._name = f"3EMA {p1}/{p2}/{p3}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        d1 = feat.get(f'ema_{self.p1}_diff', 0)
        d2 = feat.get(f'ema_{self.p2}_diff', 0)
        d3 = feat.get(f'ema_{self.p3}_diff', 0)
        m = feat.get('mom_20', 0)
        if abs(m) < self.mom_thr: return None
        sm = 'UP' if m > 0 else 'DOWN'
        # Las tres EMAs deben apoyar la dirección
        if sm == 'UP':
            if not (d1 > self.cross_min and d2 > self.cross_min and d3 > self.cross_min): return None
            if not (d1 > d2 > d3): return None  # cascada alcista
        else:
            if not (d1 < -self.cross_min and d2 < -self.cross_min and d3 < -self.cross_min): return None
            if not (d1 < d2 < d3): return None  # cascada bajista
        if feat['is_erratic']: return None
        ei = min(self.p3, len(ph)-1)
        if ei < 12: return None
        return sm, ei, self.stake


class RecentMomStrategy(Strategy):
    """Opera basándose en el momentum muy reciente (últimos pocos ticks)."""
    def __init__(self, k_recent, thr_recent, slope_min, stake, name_suffix=""):
        self.k_recent = k_recent; self.thr_recent = thr_recent
        self.slope_min = slope_min; self.stake = stake
        self._name = f"RecentMom k={k_recent} t={thr_recent:.3f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        n = len(ph)
        if n < self.k_recent + 2: return None
        ups = feat['ups']
        mom_r = ups[-1] - ups[max(0, n - 1 - self.k_recent)]
        if abs(mom_r) < self.thr_recent: return None
        sm = 'UP' if mom_r > 0 else 'DOWN'
        s = feat['slope_early']
        if abs(s) < self.slope_min: return None
        m_full = feat.get('mom_20', 0)
        if abs(m_full) > 0.001 and ('UP' if m_full > 0 else 'DOWN') != sm: return None
        ei = n - 1
        if ei < 5: return None
        return sm, ei, self.stake


class BounceFromExtreme(Strategy):
    """Rebote cuando el precio alcanzó un extremo muy alto/bajo."""
    def __init__(self, extreme_dist, bounce_size, stake, name_suffix=""):
        self.extreme_dist = extreme_dist; self.bounce_size = bounce_size; self.stake = stake
        self._name = f"BounceExt d={extreme_dist:.2f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        up_cur = feat['up_cur']
        # Extremo muy bajo → rebote hacia arriba
        if up_cur < (0.50 - self.extreme_dist):
            rb = feat['recent_bounce']
            if rb < self.bounce_size: return None
            if feat['slope_early'] < 0: return None
            side = 'UP'
        # Extremo muy alto → rebote hacia abajo
        elif up_cur > (0.50 + self.extreme_dist):
            rd = feat['recent_drop']
            if rd < self.bounce_size: return None
            if feat['slope_early'] > 0: return None
            side = 'DOWN'
        else:
            return None
        ei = min(10, len(ph)-1)
        if ei < 5: return None
        return side, ei, self.stake


class TotalSumStrategy(Strategy):
    """Opera cuando la suma UP+DOWN es muy diferente de 1.0 (ineficiencia)."""
    def __init__(self, total_low, total_high, mom_thr, stake, name_suffix=""):
        self.total_low = total_low; self.total_high = total_high
        self.mom_thr = mom_thr; self.stake = stake
        self._name = f"TotalSum {total_low:.2f}-{total_high:.2f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        tot = feat['total_cur']
        if tot < self.total_low or tot > self.total_high: return None
        m = feat.get('mom_20', 0)
        if abs(m) < self.mom_thr: return None
        sm = 'UP' if m > 0 else 'DOWN'
        s = feat['slope_early']
        if ('UP' if s > 0 else 'DOWN') != sm: return None
        ei = min(15, len(ph)-1)
        if ei < 8: return None
        # Mercado ineficiente: stake algo más alto
        return sm, ei, self.stake * 1.05


# ══════════════════════════════════════════════════════════════════════════════
#  TABLA DE ESTRATEGIAS FIJAS (1-193) + 7 especiales (194-200)
# ══════════════════════════════════════════════════════════════════════════════

S = BASE_STAKE_USD

FIXED_STRATEGIES: List[Tuple[str, Any]] = [
    # ── FAMILIA 1: MomSlope (1-8) ──────────────────────────────────────────
    ("MomSlp_Clsco",   MomSlopeStrategy(20, 0.008, 0.00020, S)),
    ("MomSlp_Rapido",  MomSlopeStrategy(10, 0.005, 0.00015, S)),
    ("MomSlp_Conserv", MomSlopeStrategy(15, 0.012, 0.00030, S, cons_min=0.60)),
    ("MomSlp_Med",     MomSlopeStrategy(12, 0.007, 0.00018, S)),
    ("MomSlp_Lento",   MomSlopeStrategy(25, 0.010, 0.00022, S)),
    ("MomSlp_Micro",   MomSlopeStrategy(8,  0.004, 0.00012, S)),
    ("MomSlp_HiCons",  MomSlopeStrategy(20, 0.009, 0.00025, S, cons_min=0.65)),
    ("MomSlp_LowStd",  MomSlopeStrategy(15, 0.008, 0.00020, S, std_max=0.04)),
    # ── FAMILIA 2: MomSlope Adaptativo (9-12) ─────────────────────────────
    ("MomAdpt_Clsco",  MomSlopeStrategy(20, 0.006, 0.00015, S, mode='adaptive')),
    ("MomAdpt_Rapido", MomSlopeStrategy(10, 0.005, 0.00013, S, mode='adaptive')),
    ("MomAdpt_Fuerte", MomSlopeStrategy(15, 0.009, 0.00022, S, mode='adaptive')),
    ("MomAdpt_Cons",   MomSlopeStrategy(20, 0.007, 0.00018, S, mode='adaptive', cons_min=0.58)),
    # ── FAMILIA 3: TripleConfirm (13-18) ──────────────────────────────────
    ("Triple_Clsco",   TripleConfirmStrategy(0.008, 0.00015, 15, 0.010, S)),
    ("Triple_Adpt",    TripleConfirmStrategy(0.010, 0.00020, 20, 0.015, S, mode='adaptive')),
    ("Triple_Rapido",  TripleConfirmStrategy(0.006, 0.00012, 10, 0.008, S)),
    ("Triple_Estrcto", TripleConfirmStrategy(0.012, 0.00028, 20, 0.018, S)),
    ("Triple_Ema8",    TripleConfirmStrategy(0.007, 0.00015,  8, 0.009, S)),
    ("Triple_Ema25",   TripleConfirmStrategy(0.010, 0.00022, 25, 0.014, S)),
    # ── FAMILIA 4: MeanReversion (19-22) ──────────────────────────────────
    ("MeanRev_Mod",    MeanRevStrategy(0.8, 3.0, 0.0004, S)),
    ("MeanRev_Estrcto",MeanRevStrategy(1.2, 2.5, 0.0003, S)),
    ("MeanRev_Suave",  MeanRevStrategy(0.6, 2.8, 0.0005, S)),
    ("MeanRev_Extremo",MeanRevStrategy(1.5, 4.0, 0.0003, S)),
    # ── FAMILIA 5: TrailingStop (23-26) ───────────────────────────────────
    ("Trail_Clsco",    TrailingStopStrategy(0.008, 0.00020, 0.05, S)),
    ("Trail_Agresiv",  TrailingStopStrategy(0.007, 0.00015, 0.04, S)),
    ("Trail_Ancho",    TrailingStopStrategy(0.009, 0.00022, 0.07, S)),
    ("Trail_Estrcto",  TrailingStopStrategy(0.012, 0.00028, 0.04, S)),
    # ── FAMILIA 6: Breakout (27-30) ───────────────────────────────────────
    ("Break_Clsco",    BreakoutStrategy(0.004, 0.040, 1.5, S)),
    ("Break_Micro",    BreakoutStrategy(0.003, 0.025, 1.3, S)),
    ("Break_Grande",   BreakoutStrategy(0.008, 0.060, 1.8, S)),
    ("Break_Estrcto",  BreakoutStrategy(0.005, 0.035, 2.0, S)),
    # ── FAMILIA 7: Contrarian (31-34) ─────────────────────────────────────
    ("Contra_Mod",     ContrarianStrategy(0.012, 0.035, 0.00020, S)),
    ("Contra_Suave",   ContrarianStrategy(0.009, 0.030, 0.00015, S)),
    ("Contra_Estrcto", ContrarianStrategy(0.015, 0.045, 0.00025, S)),
    ("Contra_Extreme", ContrarianStrategy(0.020, 0.060, 0.00030, S)),
    # ── FAMILIA 8: EMACross (35-38) ───────────────────────────────────────
    ("EMA_8x20",       EMAcrossStrategy(8,  20, 0.008, S)),
    ("EMA_5x15",       EMAcrossStrategy(5,  15, 0.006, S)),
    ("EMA_10x25",      EMAcrossStrategy(10, 25, 0.009, S)),
    ("EMA_8x15",       EMAcrossStrategy(8,  15, 0.012, S)),
    # ── FAMILIA 9: Curvatura (39-42) ──────────────────────────────────────
    ("Curv_Mod",       CurvatureStrategy(0.0004, 0.004, S)),
    ("Curv_Suave",     CurvatureStrategy(0.0002, 0.003, S)),
    ("Curv_Estrcto",   CurvatureStrategy(0.0006, 0.006, S)),
    ("Curv_Fuerte",    CurvatureStrategy(0.0008, 0.008, S)),
    # ── FAMILIA 10: Consistency (43-46) ───────────────────────────────────
    ("Consist_65",     ConsistencyStrategy(0.65, 0.006, S)),
    ("Consist_70",     ConsistencyStrategy(0.70, 0.007, S)),
    ("Consist_60",     ConsistencyStrategy(0.60, 0.005, S)),
    ("Consist_75",     ConsistencyStrategy(0.75, 0.009, S)),
    # ── FAMILIA 11: MomRange (47-52) ──────────────────────────────────────
    ("MomRng_A",       MomRangeStrategy(15, 0.007, 0.005, 0.030, S)),
    ("MomRng_B",       MomRangeStrategy(20, 0.008, 0.008, 0.040, S)),
    ("MomRng_C",       MomRangeStrategy(10, 0.006, 0.004, 0.025, S)),
    ("MomRng_D",       MomRangeStrategy(20, 0.010, 0.010, 0.045, S)),
    ("MomRng_E",       MomRangeStrategy(12, 0.007, 0.006, 0.035, S)),
    ("MomRng_F",       MomRangeStrategy(25, 0.009, 0.007, 0.050, S)),
    # ── FAMILIA 12: ZscoreRev (53-57) ─────────────────────────────────────
    ("ZscRev_A",       ZscoreRevStrategy(0.8, 2.8, 0.75, 0.008, S)),
    ("ZscRev_B",       ZscoreRevStrategy(1.0, 3.2, 0.72, 0.007, S)),
    ("ZscRev_C",       ZscoreRevStrategy(1.2, 3.5, 0.70, 0.006, S)),
    ("ZscRev_D",       ZscoreRevStrategy(0.7, 2.5, 0.78, 0.010, S)),
    ("ZscRev_E",       ZscoreRevStrategy(1.5, 4.0, 0.68, 0.005, S)),
    # ── FAMILIA 13: DualMom (58-62) ───────────────────────────────────────
    ("DualMom_A",      DualMomStrategy( 8, 20, 0.004, 0.007, S)),
    ("DualMom_B",      DualMomStrategy(10, 25, 0.005, 0.008, S)),
    ("DualMom_C",      DualMomStrategy( 5, 15, 0.003, 0.006, S)),
    ("DualMom_D",      DualMomStrategy(12, 30, 0.006, 0.009, S)),
    ("DualMom_E",      DualMomStrategy( 8, 15, 0.005, 0.008, S)),
    # ── FAMILIA 14: VelocityBreak (63-67) ─────────────────────────────────
    ("VelBreak_A",     VelocityBreakStrategy(0.002, 0.007, 0.00018, S)),
    ("VelBreak_B",     VelocityBreakStrategy(0.003, 0.008, 0.00020, S)),
    ("VelBreak_C",     VelocityBreakStrategy(0.004, 0.010, 0.00025, S)),
    ("VelBreak_D",     VelocityBreakStrategy(0.002, 0.006, 0.00015, S)),
    ("VelBreak_E",     VelocityBreakStrategy(0.005, 0.012, 0.00028, S)),
    # ── FAMILIA 15: Pullback (68-72) ──────────────────────────────────────
    ("Pullback_A",     PullbackStrategy(0.012, 0.00015, S)),
    ("Pullback_B",     PullbackStrategy(0.015, 0.00020, S)),
    ("Pullback_C",     PullbackStrategy(0.010, 0.00012, S)),
    ("Pullback_D",     PullbackStrategy(0.018, 0.00025, S)),
    ("Pullback_E",     PullbackStrategy(0.020, 0.00030, S)),
    # ── FAMILIA 16: MomAccel (73-77) ──────────────────────────────────────
    ("MomAccel_A",     MomAccelStrategy(0.008, 0.00008, S)),
    ("MomAccel_B",     MomAccelStrategy(0.010, 0.00010, S)),
    ("MomAccel_C",     MomAccelStrategy(0.012, 0.00012, S)),
    ("MomAccel_D",     MomAccelStrategy(0.007, 0.00006, S)),
    ("MomAccel_E",     MomAccelStrategy(0.015, 0.00015, S)),
    # ── FAMILIA 17: EarlyTrend (78-82) ────────────────────────────────────
    ("EarlyTrend_A",   EarlyTrendStrategy(0.006, 0.00015, 0.58, S)),
    ("EarlyTrend_B",   EarlyTrendStrategy(0.008, 0.00020, 0.62, S)),
    ("EarlyTrend_C",   EarlyTrendStrategy(0.005, 0.00012, 0.55, S)),
    ("EarlyTrend_D",   EarlyTrendStrategy(0.010, 0.00025, 0.65, S)),
    ("EarlyTrend_E",   EarlyTrendStrategy(0.007, 0.00018, 0.60, S)),
    # ── FAMILIA 18: MomConsistCurv (83-87) ────────────────────────────────
    ("MCC_A",          MomConsistCurvStrategy(0.008, 0.60, 0.0002, S)),
    ("MCC_B",          MomConsistCurvStrategy(0.010, 0.62, 0.0003, S)),
    ("MCC_C",          MomConsistCurvStrategy(0.007, 0.58, 0.0002, S)),
    ("MCC_D",          MomConsistCurvStrategy(0.012, 0.65, 0.0004, S)),
    ("MCC_E",          MomConsistCurvStrategy(0.009, 0.63, 0.0003, S)),
    # ── FAMILIA 19: RSIlike (88-92) ───────────────────────────────────────
    ("RSI_Trend60",    RSIlikeStrategy(40, 60, 'trend',    S)),
    ("RSI_Trend65",    RSIlikeStrategy(35, 65, 'trend',    S)),
    ("RSI_Rev70",      RSIlikeStrategy(30, 70, 'reversal', S)),
    ("RSI_Rev75",      RSIlikeStrategy(25, 75, 'reversal', S)),
    ("RSI_Trend55",    RSIlikeStrategy(45, 55, 'trend',    S)),
    # ── FAMILIA 20: TrendStrength (93-97) ─────────────────────────────────
    ("TrendStr_A",     TrendStrengthStrategy(0.00015, 0.00020, 0.007, S)),
    ("TrendStr_B",     TrendStrengthStrategy(0.00020, 0.00025, 0.009, S)),
    ("TrendStr_C",     TrendStrengthStrategy(0.00012, 0.00015, 0.006, S)),
    ("TrendStr_D",     TrendStrengthStrategy(0.00025, 0.00030, 0.010, S)),
    ("TrendStr_E",     TrendStrengthStrategy(0.00018, 0.00022, 0.008, S)),
    # ── FAMILIA 21: SlopeAccel (98-102) ───────────────────────────────────
    ("SlopeAccel_A",   SlopeAccelStrategy(0.00020, 0.00008, 0.007, S)),
    ("SlopeAccel_B",   SlopeAccelStrategy(0.00025, 0.00010, 0.009, S)),
    ("SlopeAccel_C",   SlopeAccelStrategy(0.00015, 0.00006, 0.006, S)),
    ("SlopeAccel_D",   SlopeAccelStrategy(0.00030, 0.00012, 0.010, S)),
    ("SlopeAccel_E",   SlopeAccelStrategy(0.00022, 0.00009, 0.008, S)),
    # ── FAMILIA 22: HighMomentum (103-107) ────────────────────────────────
    ("HighMom_k20",    HighMomStrategy(20, 0.018, 0.00025, S)),
    ("HighMom_k15",    HighMomStrategy(15, 0.016, 0.00022, S)),
    ("HighMom_k10",    HighMomStrategy(10, 0.014, 0.00020, S)),
    ("HighMom_k25",    HighMomStrategy(25, 0.020, 0.00028, S)),
    ("HighMom_Xtreme", HighMomStrategy(20, 0.025, 0.00030, S)),
    # ── FAMILIA 23: PatternSymmetry (108-112) ─────────────────────────────
    ("PattSym_A",      PatternSymmetryStrategy(-0.3, 0.007, S)),
    ("PattSym_B",      PatternSymmetryStrategy(-0.5, 0.008, S)),
    ("PattSym_C",      PatternSymmetryStrategy(-0.1, 0.006, S)),
    ("PattSym_D",      PatternSymmetryStrategy(-0.4, 0.009, S)),
    ("PattSym_E",      PatternSymmetryStrategy( 0.0, 0.007, S)),
    # ── FAMILIA 24: MegaFilter (113) ──────────────────────────────────────
    ("MegaFilter",     MegaFilterStrategy(S)),
    # ════════════════════════════════════════════════════════════════════════
    # ── NUEVAS FAMILIAS (114-193) ─────────────────────────────────────────
    # ════════════════════════════════════════════════════════════════════════
    # ── FAMILIA 25: DCA_UP — DCA en lado UP (114-118) ─────────────────────
    ("DCA_UP_A",       DCAStrategy('UP', 0.008, 0.00018, 0.025, 2, S,      S*0.7, "_A")),
    ("DCA_UP_B",       DCAStrategy('UP', 0.007, 0.00015, 0.020, 3, S*0.8,  S*0.6, "_B")),
    ("DCA_UP_C",       DCAStrategy('UP', 0.010, 0.00022, 0.030, 2, S,      S*0.8, "_C")),
    ("DCA_UP_D",       DCAStrategy('UP', 0.009, 0.00020, 0.022, 3, S*0.9,  S*0.5, "_D")),
    ("DCA_UP_E",       DCAStrategy('UP', 0.012, 0.00025, 0.035, 2, S,      S,     "_E")),
    # ── FAMILIA 26: DCA_DOWN — DCA en lado DOWN (119-123) ─────────────────
    ("DCA_DN_A",       DCAStrategy('DOWN', 0.008, 0.00018, 0.025, 2, S,      S*0.7, "_A")),
    ("DCA_DN_B",       DCAStrategy('DOWN', 0.007, 0.00015, 0.020, 3, S*0.8,  S*0.6, "_B")),
    ("DCA_DN_C",       DCAStrategy('DOWN', 0.010, 0.00022, 0.030, 2, S,      S*0.8, "_C")),
    ("DCA_DN_D",       DCAStrategy('DOWN', 0.009, 0.00020, 0.022, 3, S*0.9,  S*0.5, "_D")),
    ("DCA_DN_E",       DCAStrategy('DOWN', 0.012, 0.00025, 0.035, 2, S,      S,     "_E")),
    # ── FAMILIA 27: EarlyExit_UP (124-128) ────────────────────────────────
    ("ExitUP_A",       EarlyExitStrategy('UP', 0.008, 0.00018, 0.025, 0.85, S, "_A")),
    ("ExitUP_B",       EarlyExitStrategy('UP', 0.007, 0.00015, 0.020, 0.80, S, "_B")),
    ("ExitUP_C",       EarlyExitStrategy('UP', 0.010, 0.00022, 0.035, 0.90, S, "_C")),
    ("ExitUP_D",       EarlyExitStrategy('UP', 0.009, 0.00020, 0.030, 0.75, S, "_D")),
    ("ExitUP_E",       EarlyExitStrategy('UP', 0.012, 0.00025, 0.040, 0.85, S, "_E")),
    # ── FAMILIA 28: EarlyExit_DOWN (129-133) ──────────────────────────────
    ("ExitDN_A",       EarlyExitStrategy('DOWN', 0.008, 0.00018, 0.025, 0.85, S, "_A")),
    ("ExitDN_B",       EarlyExitStrategy('DOWN', 0.007, 0.00015, 0.020, 0.80, S, "_B")),
    ("ExitDN_C",       EarlyExitStrategy('DOWN', 0.010, 0.00022, 0.035, 0.90, S, "_C")),
    ("ExitDN_D",       EarlyExitStrategy('DOWN', 0.009, 0.00020, 0.030, 0.75, S, "_D")),
    ("ExitDN_E",       EarlyExitStrategy('DOWN', 0.012, 0.00025, 0.040, 0.85, S, "_E")),
    # ── FAMILIA 29: Arbitraje (134-137) ───────────────────────────────────
    ("Arb_Estrcto",    ArbitrageStrategy(0.92, 0.030, S*0.6,  "_Strict")),
    ("Arb_Normal",     ArbitrageStrategy(0.94, 0.020, S*0.7,  "_Normal")),
    ("Arb_Suave",      ArbitrageStrategy(0.95, 0.015, S*0.75, "_Soft")),
    ("Arb_Mini",       ArbitrageStrategy(0.93, 0.025, S*0.5,  "_Mini")),
    # ── FAMILIA 30: GridIntra_UP (138-141) ────────────────────────────────
    ("GridUP_2L",      GridIntraStrategy('UP', 0.007, 2, 0.008, S*0.7,  "_2L")),
    ("GridUP_3L",      GridIntraStrategy('UP', 0.008, 3, 0.010, S*0.6,  "_3L")),
    ("GridUP_2Lx",     GridIntraStrategy('UP', 0.009, 2, 0.012, S*0.75, "_2Lx")),
    ("GridUP_3Lx",     GridIntraStrategy('UP', 0.010, 3, 0.015, S*0.5,  "_3Lx")),
    # ── FAMILIA 31: GridIntra_DOWN (142-145) ──────────────────────────────
    ("GridDN_2L",      GridIntraStrategy('DOWN', 0.007, 2, 0.008, S*0.7,  "_2L")),
    ("GridDN_3L",      GridIntraStrategy('DOWN', 0.008, 3, 0.010, S*0.6,  "_3L")),
    ("GridDN_2Lx",     GridIntraStrategy('DOWN', 0.009, 2, 0.012, S*0.75, "_2Lx")),
    ("GridDN_3Lx",     GridIntraStrategy('DOWN', 0.010, 3, 0.015, S*0.5,  "_3Lx")),
    # ── FAMILIA 32: Scalp_UP (146-149) ────────────────────────────────────
    ("ScalpUP_A",      ScalpStrategy('UP', 0.005, 0.018, S, "_A")),
    ("ScalpUP_B",      ScalpStrategy('UP', 0.004, 0.015, S, "_B")),
    ("ScalpUP_C",      ScalpStrategy('UP', 0.006, 0.022, S, "_C")),
    ("ScalpUP_D",      ScalpStrategy('UP', 0.007, 0.025, S, "_D")),
    # ── FAMILIA 33: Scalp_DOWN (150-153) ──────────────────────────────────
    ("ScalpDN_A",      ScalpStrategy('DOWN', 0.005, 0.018, S, "_A")),
    ("ScalpDN_B",      ScalpStrategy('DOWN', 0.004, 0.015, S, "_B")),
    ("ScalpDN_C",      ScalpStrategy('DOWN', 0.006, 0.022, S, "_C")),
    ("ScalpDN_D",      ScalpStrategy('DOWN', 0.007, 0.025, S, "_D")),
    # ── FAMILIA 34: MomRevEntry (154-157) ─────────────────────────────────
    ("MomRev_A",       MomRevEntryStrategy(0.010, 0.020, S, "_A")),
    ("MomRev_B",       MomRevEntryStrategy(0.012, 0.025, S, "_B")),
    ("MomRev_C",       MomRevEntryStrategy(0.008, 0.018, S, "_C")),
    ("MomRev_D",       MomRevEntryStrategy(0.015, 0.030, S, "_D")),
    # ── FAMILIA 35: SmartDCA_UP (158-161) ─────────────────────────────────
    ("SmDCA_UP_A",     SmartDCAStrategy('UP',   0.008, 0.006, 0.025, 2, S,     S*0.7, "_A")),
    ("SmDCA_UP_B",     SmartDCAStrategy('UP',   0.010, 0.008, 0.030, 3, S*0.8, S*0.5, "_B")),
    ("SmDCA_UP_C",     SmartDCAStrategy('UP',   0.007, 0.005, 0.022, 2, S,     S*0.8, "_C")),
    ("SmDCA_UP_D",     SmartDCAStrategy('UP',   0.012, 0.010, 0.035, 2, S,     S,     "_D")),
    # ── FAMILIA 36: SmartDCA_DOWN (162-165) ───────────────────────────────
    ("SmDCA_DN_A",     SmartDCAStrategy('DOWN', 0.008, 0.006, 0.025, 2, S,     S*0.7, "_A")),
    ("SmDCA_DN_B",     SmartDCAStrategy('DOWN', 0.010, 0.008, 0.030, 3, S*0.8, S*0.5, "_B")),
    ("SmDCA_DN_C",     SmartDCAStrategy('DOWN', 0.007, 0.005, 0.022, 2, S,     S*0.8, "_C")),
    ("SmDCA_DN_D",     SmartDCAStrategy('DOWN', 0.012, 0.010, 0.035, 2, S,     S,     "_D")),
    # ── FAMILIA 37: TimedEntry (166-170) ──────────────────────────────────
    ("Timed_Early",    TimedEntryStrategy(180, 300, 0.008, 0.00018, S, "_Early")),
    ("Timed_Mid",      TimedEntryStrategy( 90, 210, 0.007, 0.00015, S, "_Mid")),
    ("Timed_Late",     TimedEntryStrategy( 30,  90, 0.009, 0.00020, S, "_Late")),
    ("Timed_VEarly",   TimedEntryStrategy(240, 300, 0.010, 0.00022, S, "_VEarly")),
    ("Timed_MLate",    TimedEntryStrategy( 45, 120, 0.008, 0.00018, S, "_MLate")),
    # ── FAMILIA 38: PriceLevel (171-175) ──────────────────────────────────
    ("PriceLvl_LowUP", PriceLevelStrategy(0.30, 0.45, 'UP',   0.005, S, "_LowUP")),
    ("PriceLvl_HighDN",PriceLevelStrategy(0.55, 0.70, 'DOWN', 0.005, S, "_HiDN")),
    ("PriceLvl_MidUP", PriceLevelStrategy(0.45, 0.52, 'UP',   0.007, S, "_MidUP")),
    ("PriceLvl_MidDN", PriceLevelStrategy(0.48, 0.55, 'DOWN', 0.007, S, "_MidDN")),
    ("PriceLvl_ExtUP", PriceLevelStrategy(0.25, 0.38, 'UP',   0.004, S, "_ExtUP")),
    # ── FAMILIA 39: VolatilityRegime (176-180) ────────────────────────────
    ("VolReg_A",       VolatilityRegimeStrategy(0.020, S, "_A")),
    ("VolReg_B",       VolatilityRegimeStrategy(0.030, S, "_B")),
    ("VolReg_C",       VolatilityRegimeStrategy(0.015, S, "_C")),
    ("VolReg_D",       VolatilityRegimeStrategy(0.025, S, "_D")),
    ("VolReg_E",       VolatilityRegimeStrategy(0.035, S, "_E")),
    # ── FAMILIA 40: MomBounce (181-185) ───────────────────────────────────
    ("Bounce_A",       MomBounceStrategy(0.020, 0.003, S, "_A")),
    ("Bounce_B",       MomBounceStrategy(0.015, 0.002, S, "_B")),
    ("Bounce_C",       MomBounceStrategy(0.025, 0.004, S, "_C")),
    ("Bounce_D",       MomBounceStrategy(0.018, 0.003, S, "_D")),
    ("Bounce_E",       MomBounceStrategy(0.030, 0.005, S, "_E")),
    # ── FAMILIA 41: CrossSide (186-189) ───────────────────────────────────
    ("Cross_DNmod",    CrossSideStrategy(0.10, 'DOWN', S, "_DNmod")),
    ("Cross_DNfrt",    CrossSideStrategy(0.15, 'DOWN', S, "_DNfrt")),
    ("Cross_UPmod",    CrossSideStrategy(0.10, 'UP',   S, "_UPmod")),
    ("Cross_UPfrt",    CrossSideStrategy(0.15, 'UP',   S, "_UPfrt")),
    # ── FAMILIA 42: TrendFollow (190-193) ─────────────────────────────────
    ("TFollow_4",      TrendFollowStrategy(4, S, "_4")),
    ("TFollow_5",      TrendFollowStrategy(5, S, "_5")),
    ("TFollow_3",      TrendFollowStrategy(3, S, "_3")),
    ("ConfX_Main",     ConfluenceXStrategy(S, "_Main")),
    ("TFollow_6",      TrendFollowStrategy(6, S, "_6")),
    ("TFollow_7",      TrendFollowStrategy(7, S, "_7")),
    ("TFollow_8",      TrendFollowStrategy(8, S, "_8")),
]

# Verificar count
assert len(FIXED_STRATEGIES) == 196, f"Expected 196, got {len(FIXED_STRATEGIES)}"

# ════════════════════════════════════════════════════════════════════════
# ── NUEVAS FAMILIAS v500 (194 a ~490) ────────────────────────────────
# ════════════════════════════════════════════════════════════════════════

NEW_STRATEGIES: List[Tuple[str, Any]] = [
    # ── FAMILIA 43: HourOfDay — opera en horas de alta actividad (194-201) ──
    ("Hour_AsiaOpen",   HourOfDayStrategy( 0,  4, 0.007, 0.00015, S, "_AsiaOpen")),
    ("Hour_EuroOpen",   HourOfDayStrategy( 7, 11, 0.007, 0.00015, S, "_EuroOpen")),
    ("Hour_NYOpen",     HourOfDayStrategy(13, 17, 0.007, 0.00015, S, "_NYOpen")),
    ("Hour_Overlap",    HourOfDayStrategy(12, 16, 0.009, 0.00018, S, "_Overlap")),
    ("Hour_LowVol",     HourOfDayStrategy( 4,  7, 0.005, 0.00012, S, "_LowVol")),
    ("Hour_AsiaClose",  HourOfDayStrategy( 5,  9, 0.006, 0.00014, S, "_AsiaClose")),
    ("Hour_EuroClose",  HourOfDayStrategy(14, 18, 0.008, 0.00018, S, "_EuroClose")),
    ("Hour_NightUSA",   HourOfDayStrategy(20, 24, 0.006, 0.00013, S, "_NightUSA")),
    # ── FAMILIA 44: AntiErratic — solo en mercados tranquilos (202-206) ────
    ("AntiErr_VeryLow", AntiErraticStrategy(0.012, 0.006, 0.00015, S, "_VeryLow")),
    ("AntiErr_Low",     AntiErraticStrategy(0.018, 0.007, 0.00018, S, "_Low")),
    ("AntiErr_Mid",     AntiErraticStrategy(0.025, 0.008, 0.00020, S, "_Mid")),
    ("AntiErr_Lax",     AntiErraticStrategy(0.030, 0.006, 0.00014, S, "_Lax")),
    ("AntiErr_Strict",  AntiErraticStrategy(0.015, 0.010, 0.00022, S, "_Strict")),
    # ── FAMILIA 45: LateReversal — reversión tarde en ventana (207-211) ────
    ("LateRev_A",       LateReversalStrategy(0.010, 0.035, 65, S, "_A")),
    ("LateRev_B",       LateReversalStrategy(0.008, 0.030, 68, S, "_B")),
    ("LateRev_C",       LateReversalStrategy(0.012, 0.040, 62, S, "_C")),
    ("LateRev_D",       LateReversalStrategy(0.015, 0.050, 70, S, "_D")),
    ("LateRev_E",       LateReversalStrategy(0.009, 0.028, 60, S, "_E")),
    # ── FAMILIA 46: DoubleMomFilter (212-218) ───────────────────────────────
    ("DblMom_5_20",     DoubleMomFilterStrategy( 5, 20, 0.003, 0.007, S, "_5_20")),
    ("DblMom_8_25",     DoubleMomFilterStrategy( 8, 25, 0.004, 0.008, S, "_8_25")),
    ("DblMom_10_30",    DoubleMomFilterStrategy(10, 30, 0.005, 0.009, S, "_10_30")),
    ("DblMom_5_15",     DoubleMomFilterStrategy( 5, 15, 0.004, 0.007, S, "_5_15")),
    ("DblMom_8_20",     DoubleMomFilterStrategy( 8, 20, 0.005, 0.009, S, "_8_20")),
    ("DblMom_12_25",    DoubleMomFilterStrategy(12, 25, 0.006, 0.010, S, "_12_25")),
    ("DblMom_10_20",    DoubleMomFilterStrategy(10, 20, 0.006, 0.010, S, "_10_20")),
    # ── FAMILIA 47: AutoCorr (219-224) ──────────────────────────────────────
    ("AC_TrendHi",      AutoCorrStrategy(0.3, 0.007, S, "_TrendHi")),
    ("AC_TrendMid",     AutoCorrStrategy(0.2, 0.005, S, "_TrendMid")),
    ("AC_RevHi",        AutoCorrStrategy(0.3, 0.006, S*0.9, "_RevHi")),   # negativa → reversión
    ("AC_RevMid",       AutoCorrStrategy(0.2, 0.005, S*0.9, "_RevMid")),
    ("AC_Strict",       AutoCorrStrategy(0.4, 0.009, S, "_Strict")),
    ("AC_Lax",          AutoCorrStrategy(0.15, 0.004, S*0.85, "_Lax")),
    # ── FAMILIA 48: SlopeChangeDetect (225-229) ─────────────────────────────
    ("SlopeChg_A",      SlopeChangeDetectStrategy(0.0002, 0.006, S, "_A")),
    ("SlopeChg_B",      SlopeChangeDetectStrategy(0.0003, 0.008, S, "_B")),
    ("SlopeChg_C",      SlopeChangeDetectStrategy(0.0001, 0.005, S, "_C")),
    ("SlopeChg_D",      SlopeChangeDetectStrategy(0.0004, 0.010, S, "_D")),
    ("SlopeChg_E",      SlopeChangeDetectStrategy(0.0002, 0.007, S, "_E")),
    # ── FAMILIA 49: EMABounce (230-235) ─────────────────────────────────────
    ("EMABnce_8",       EMABounceStrategy( 8, 0.006, 0.005, S, "_8")),
    ("EMABnce_10",      EMABounceStrategy(10, 0.007, 0.006, S, "_10")),
    ("EMABnce_15",      EMABounceStrategy(15, 0.008, 0.007, S, "_15")),
    ("EMABnce_20",      EMABounceStrategy(20, 0.010, 0.007, S, "_20")),
    ("EMABnce_8x",      EMABounceStrategy( 8, 0.004, 0.004, S, "_8x")),
    ("EMABnce_25",      EMABounceStrategy(25, 0.012, 0.008, S, "_25")),
    # ── FAMILIA 50: PriceDist50 (236-241) ───────────────────────────────────
    ("Dist50_RevFar",   PriceDist50Strategy(0.12, 0.30, 'reversal', S, "_RevFar")),
    ("Dist50_RevMid",   PriceDist50Strategy(0.08, 0.20, 'reversal', S, "_RevMid")),
    ("Dist50_TrendFar", PriceDist50Strategy(0.12, 0.30, 'trend',    S, "_TrendFar")),
    ("Dist50_TrendMid", PriceDist50Strategy(0.08, 0.20, 'trend',    S, "_TrendMid")),
    ("Dist50_RevClose", PriceDist50Strategy(0.05, 0.12, 'reversal', S, "_RevClose")),
    ("Dist50_TrendCls", PriceDist50Strategy(0.05, 0.12, 'trend',    S, "_TrendCls")),
    # ── FAMILIA 51: MaxJumpMom (242-246) ────────────────────────────────────
    ("MaxJump_A",       MaxJumpMomStrategy(0.015, 0.007, S, "_A")),
    ("MaxJump_B",       MaxJumpMomStrategy(0.020, 0.009, S, "_B")),
    ("MaxJump_C",       MaxJumpMomStrategy(0.012, 0.006, S, "_C")),
    ("MaxJump_D",       MaxJumpMomStrategy(0.025, 0.010, S, "_D")),
    ("MaxJump_E",       MaxJumpMomStrategy(0.010, 0.005, S, "_E")),
    # ── FAMILIA 52: WeightedSignal (247-253) ────────────────────────────────
    ("WgtSig_A",        WeightedSignalStrategy(0.45, 0.4, 0.3, 0.2, 0.1, S, "_A")),
    ("WgtSig_B",        WeightedSignalStrategy(0.50, 0.5, 0.25, 0.15, 0.1, S, "_B")),
    ("WgtSig_C",        WeightedSignalStrategy(0.40, 0.35, 0.35, 0.2, 0.1, S, "_C")),
    ("WgtSig_D",        WeightedSignalStrategy(0.55, 0.4, 0.3, 0.2, 0.1, S, "_D")),
    ("WgtSig_E",        WeightedSignalStrategy(0.45, 0.3, 0.3, 0.3, 0.1, S, "_E")),
    ("WgtSig_F",        WeightedSignalStrategy(0.42, 0.4, 0.2, 0.25, 0.15, S, "_F")),
    ("WgtSig_G",        WeightedSignalStrategy(0.48, 0.45, 0.25, 0.2, 0.1, S, "_G")),
    # ── FAMILIA 53: SpreadCapture (254-258) ─────────────────────────────────
    ("Spread_WideDN",   SpreadCaptureStrategy(0.08, 0.25, 'wide', S, "_WideDN")),
    ("Spread_WideUP",   SpreadCaptureStrategy(0.08, 0.25, 'wide', S, "_WideUP")),
    ("Spread_Tight",    SpreadCaptureStrategy(0.02, 0.07, 'tight', S, "_Tight")),
    ("Spread_TightX",   SpreadCaptureStrategy(0.03, 0.09, 'tight', S, "_TightX")),
    ("Spread_WideLg",   SpreadCaptureStrategy(0.15, 0.35, 'wide', S, "_WideLg")),
    # ── FAMILIA 54: RegimeSwitcher (259-263) ────────────────────────────────
    ("Regime_A",        RegimeSwitcherStrategy(0.020, 0.015, S, "_A")),
    ("Regime_B",        RegimeSwitcherStrategy(0.025, 0.018, S, "_B")),
    ("Regime_C",        RegimeSwitcherStrategy(0.015, 0.012, S, "_C")),
    ("Regime_D",        RegimeSwitcherStrategy(0.030, 0.020, S, "_D")),
    ("Regime_E",        RegimeSwitcherStrategy(0.022, 0.016, S, "_E")),
    # ── FAMILIA 55: PatternLock (264-268) ───────────────────────────────────
    ("PattLock_A",      PatternLockStrategy(0.005, 0.00015, 0.60, S, "_A")),
    ("PattLock_B",      PatternLockStrategy(0.007, 0.00018, 0.62, S, "_B")),
    ("PattLock_C",      PatternLockStrategy(0.004, 0.00012, 0.58, S, "_C")),
    ("PattLock_D",      PatternLockStrategy(0.009, 0.00022, 0.65, S, "_D")),
    ("PattLock_E",      PatternLockStrategy(0.006, 0.00016, 0.63, S, "_E")),
    # ── FAMILIA 56: KellyPure (269-273) ─────────────────────────────────────
    ("KellyP_A",        KellyPureStrategy(0.007, 0.00015, 0.25, S, "_A")),
    ("KellyP_B",        KellyPureStrategy(0.009, 0.00020, 0.20, S, "_B")),
    ("KellyP_C",        KellyPureStrategy(0.006, 0.00013, 0.30, S, "_C")),
    ("KellyP_D",        KellyPureStrategy(0.010, 0.00022, 0.18, S, "_D")),
    ("KellyP_E",        KellyPureStrategy(0.008, 0.00018, 0.22, S, "_E")),
    # ── FAMILIA 57: ConservadorKelly (274-276) ───────────────────────────────
    ("ConsvKelly_A",    ConservadorKellyStrategy(S, "_A")),
    ("ConsvKelly_B",    ConservadorKellyStrategy(S*0.9, "_B")),
    ("ConsvKelly_C",    ConservadorKellyStrategy(S*1.1, "_C")),
    # ── FAMILIA 58: VelRange (277-282) ──────────────────────────────────────
    ("VelRng_A",        VelRangeStrategy(0.001, 0.008, 0.004, 0.030, 0.006, S, "_A")),
    ("VelRng_B",        VelRangeStrategy(0.002, 0.010, 0.006, 0.040, 0.008, S, "_B")),
    ("VelRng_C",        VelRangeStrategy(0.003, 0.012, 0.008, 0.050, 0.009, S, "_C")),
    ("VelRng_D",        VelRangeStrategy(0.001, 0.006, 0.003, 0.025, 0.005, S, "_D")),
    ("VelRng_E",        VelRangeStrategy(0.002, 0.009, 0.005, 0.035, 0.007, S, "_E")),
    ("VelRng_F",        VelRangeStrategy(0.004, 0.014, 0.010, 0.055, 0.010, S, "_F")),
    # ── FAMILIA 59: StdNorm (283-288) ───────────────────────────────────────
    ("StdN_TrendLo",    StdNormStrategy(0.5, 2.0, True,  S, "_TrendLo")),
    ("StdN_TrendMid",   StdNormStrategy(1.0, 2.5, True,  S, "_TrendMid")),
    ("StdN_RevLo",      StdNormStrategy(0.8, 2.2, False, S, "_RevLo")),
    ("StdN_RevMid",     StdNormStrategy(1.2, 3.0, False, S, "_RevMid")),
    ("StdN_TrendHi",    StdNormStrategy(1.5, 3.5, True,  S, "_TrendHi")),
    ("StdN_RevHi",      StdNormStrategy(1.8, 4.0, False, S, "_RevHi")),
    # ── FAMILIA 60: MomFlattener (289-293) ──────────────────────────────────
    ("MomFlat_A",       MomFlattenerStrategy(0.010, 0.00005, S, "_A")),
    ("MomFlat_B",       MomFlattenerStrategy(0.012, 0.00007, S, "_B")),
    ("MomFlat_C",       MomFlattenerStrategy(0.008, 0.00004, S, "_C")),
    ("MomFlat_D",       MomFlattenerStrategy(0.015, 0.00008, S, "_D")),
    ("MomFlat_E",       MomFlattenerStrategy(0.010, 0.00006, S, "_E")),
    # ── FAMILIA 61: RangeBreak (294-298) ────────────────────────────────────
    ("RngBreak_A",      RangeBreakStrategy(0.008, 0.010, 0.007, S, "_A")),
    ("RngBreak_B",      RangeBreakStrategy(0.010, 0.012, 0.008, S, "_B")),
    ("RngBreak_C",      RangeBreakStrategy(0.006, 0.008, 0.006, S, "_C")),
    ("RngBreak_D",      RangeBreakStrategy(0.012, 0.015, 0.009, S, "_D")),
    ("RngBreak_E",      RangeBreakStrategy(0.008, 0.009, 0.007, S, "_E")),
    # ── FAMILIA 62: ConsistencyStreak (299-303) ──────────────────────────────
    ("ConsStrk_A",      ConsistencyStreakStrategy(0.72, 0.007, 0.001, S, "_A")),
    ("ConsStrk_B",      ConsistencyStreakStrategy(0.75, 0.008, 0.0015, S, "_B")),
    ("ConsStrk_C",      ConsistencyStreakStrategy(0.68, 0.006, 0.001, S, "_C")),
    ("ConsStrk_D",      ConsistencyStreakStrategy(0.80, 0.009, 0.002, S, "_D")),
    ("ConsStrk_E",      ConsistencyStreakStrategy(0.70, 0.007, 0.001, S, "_E")),
    # ── FAMILIA 63: SymmetryBreak (304-308) ──────────────────────────────────
    ("SymBrk_A",        SymmetryBreakStrategy(-0.2, 0.007, S, "_A")),
    ("SymBrk_B",        SymmetryBreakStrategy(-0.4, 0.008, S, "_B")),
    ("SymBrk_C",        SymmetryBreakStrategy( 0.0, 0.006, S, "_C")),
    ("SymBrk_D",        SymmetryBreakStrategy(-0.3, 0.009, S, "_D")),
    ("SymBrk_E",        SymmetryBreakStrategy(-0.1, 0.007, S, "_E")),
    # ── FAMILIA 64: MultiEMATrend 3 EMAs en cascada (309-313) ────────────────
    ("3EMA_5_10_20",    MultiEMATrendStrategy( 5, 10, 20, 0.004, 0.006, S, "_5_10_20")),
    ("3EMA_5_15_25",    MultiEMATrendStrategy( 5, 15, 25, 0.005, 0.007, S, "_5_15_25")),
    ("3EMA_8_15_25",    MultiEMATrendStrategy( 8, 15, 25, 0.006, 0.008, S, "_8_15_25")),
    ("3EMA_8_20_30",    MultiEMATrendStrategy( 8, 20, 30, 0.007, 0.009, S, "_8_20_30")),
    ("3EMA_10_20_30",   MultiEMATrendStrategy(10, 20, 30, 0.008, 0.010, S, "_10_20_30")),
    # ── FAMILIA 65: RecentMom (314-318) ─────────────────────────────────────
    ("RcntMom_3",       RecentMomStrategy( 3, 0.004, 0.00012, S, "_3")),
    ("RcntMom_5",       RecentMomStrategy( 5, 0.005, 0.00015, S, "_5")),
    ("RcntMom_7",       RecentMomStrategy( 7, 0.006, 0.00018, S, "_7")),
    ("RcntMom_4",       RecentMomStrategy( 4, 0.005, 0.00014, S, "_4")),
    ("RcntMom_6",       RecentMomStrategy( 6, 0.006, 0.00016, S, "_6")),
    # ── FAMILIA 66: BounceFromExtreme (319-323) ───────────────────────────────
    ("BncExt_A",        BounceFromExtreme(0.08, 0.005, S, "_A")),
    ("BncExt_B",        BounceFromExtreme(0.10, 0.006, S, "_B")),
    ("BncExt_C",        BounceFromExtreme(0.12, 0.008, S, "_C")),
    ("BncExt_D",        BounceFromExtreme(0.06, 0.004, S, "_D")),
    ("BncExt_E",        BounceFromExtreme(0.15, 0.010, S, "_E")),
    # ── FAMILIA 67: TotalSum (suma UP+DOWN) (324-328) ─────────────────────────
    ("TotalSm_Low",     TotalSumStrategy(0.88, 0.95, 0.006, S, "_Low")),
    ("TotalSm_High",    TotalSumStrategy(1.00, 1.08, 0.006, S, "_High")),
    ("TotalSm_Norm",    TotalSumStrategy(0.95, 1.00, 0.007, S, "_Norm")),
    ("TotalSm_VLow",    TotalSumStrategy(0.85, 0.92, 0.005, S, "_VLow")),
    ("TotalSm_VHigh",   TotalSumStrategy(1.02, 1.10, 0.006, S, "_VHigh")),
    # ── FAMILIA 68: MomSlope con ConsMin extra (329-336) ─────────────────────
    ("MSlpCons_A",      MomSlopeStrategy(20, 0.008, 0.00020, S, cons_min=0.62)),
    ("MSlpCons_B",      MomSlopeStrategy(15, 0.007, 0.00018, S, cons_min=0.64)),
    ("MSlpCons_C",      MomSlopeStrategy(12, 0.006, 0.00015, S, cons_min=0.60)),
    ("MSlpCons_D",      MomSlopeStrategy(25, 0.010, 0.00022, S, cons_min=0.66)),
    ("MSlpCons_E",      MomSlopeStrategy(10, 0.005, 0.00013, S, cons_min=0.63)),
    ("MSlpCons_F",      MomSlopeStrategy(20, 0.009, 0.00025, S, mode='adaptive', cons_min=0.62)),
    ("MSlpCons_G",      MomSlopeStrategy(15, 0.008, 0.00020, S, mode='adaptive', cons_min=0.65)),
    ("MSlpCons_H",      MomSlopeStrategy(12, 0.007, 0.00018, S, mode='adaptive', cons_min=0.60)),
    # ── FAMILIA 69: TripleConfirm variantes extra (337-343) ───────────────────
    ("TriplX_A",        TripleConfirmStrategy(0.007, 0.00015, 10, 0.009, S)),
    ("TriplX_B",        TripleConfirmStrategy(0.009, 0.00018, 12, 0.011, S)),
    ("TriplX_C",        TripleConfirmStrategy(0.011, 0.00024, 18, 0.016, S)),
    ("TriplX_D",        TripleConfirmStrategy(0.008, 0.00016, 15, 0.012, S, mode='adaptive')),
    ("TriplX_E",        TripleConfirmStrategy(0.010, 0.00020, 20, 0.014, S, mode='adaptive')),
    ("TriplX_F",        TripleConfirmStrategy(0.013, 0.00030, 25, 0.020, S)),
    ("TriplX_G",        TripleConfirmStrategy(0.006, 0.00013,  8, 0.008, S, mode='adaptive')),
    # ── FAMILIA 70: MeanRev extra variantes (344-348) ─────────────────────────
    ("MRevX_A",         MeanRevStrategy(0.9, 3.2, 0.00035, S)),
    ("MRevX_B",         MeanRevStrategy(1.1, 2.8, 0.00030, S)),
    ("MRevX_C",         MeanRevStrategy(0.7, 2.3, 0.00045, S)),
    ("MRevX_D",         MeanRevStrategy(1.3, 3.8, 0.00025, S)),
    ("MRevX_E",         MeanRevStrategy(0.8, 2.6, 0.00040, S)),
    # ── FAMILIA 71: Breakout extra variantes (349-353) ────────────────────────
    ("BrkX_A",          BreakoutStrategy(0.003, 0.030, 1.4, S)),
    ("BrkX_B",          BreakoutStrategy(0.005, 0.045, 1.7, S)),
    ("BrkX_C",          BreakoutStrategy(0.007, 0.055, 1.9, S)),
    ("BrkX_D",          BreakoutStrategy(0.006, 0.035, 2.2, S)),
    ("BrkX_E",          BreakoutStrategy(0.004, 0.042, 1.6, S)),
    # ── FAMILIA 72: Contrarian extra variantes (354-358) ──────────────────────
    ("ContraX_A",       ContrarianStrategy(0.010, 0.028, 0.00018, S)),
    ("ContraX_B",       ContrarianStrategy(0.013, 0.038, 0.00022, S)),
    ("ContraX_C",       ContrarianStrategy(0.018, 0.050, 0.00028, S)),
    ("ContraX_D",       ContrarianStrategy(0.008, 0.025, 0.00015, S)),
    ("ContraX_E",       ContrarianStrategy(0.022, 0.065, 0.00032, S)),
    # ── FAMILIA 73: RSIlike extra variantes (359-363) ─────────────────────────
    ("RSIX_Trend58",    RSIlikeStrategy(42, 58, 'trend',    S)),
    ("RSIX_Trend70",    RSIlikeStrategy(30, 70, 'trend',    S)),
    ("RSIX_Rev65",      RSIlikeStrategy(35, 65, 'reversal', S)),
    ("RSIX_Rev80",      RSIlikeStrategy(20, 80, 'reversal', S)),
    ("RSIX_Trend62",    RSIlikeStrategy(38, 62, 'trend',    S)),
    # ── FAMILIA 74: EMAcross extra variantes (364-368) ────────────────────────
    ("EMAX_5x20",       EMAcrossStrategy( 5, 20, 0.007, S)),
    ("EMAX_5x25",       EMAcrossStrategy( 5, 25, 0.008, S)),
    ("EMAX_10x20",      EMAcrossStrategy(10, 20, 0.010, S)),
    ("EMAX_8x25",       EMAcrossStrategy( 8, 25, 0.009, S)),
    ("EMAX_5x10",       EMAcrossStrategy( 5, 10, 0.005, S)),
    # ── FAMILIA 75: TrendStrength extra variantes (369-373) ───────────────────
    ("TStrX_A",         TrendStrengthStrategy(0.00022, 0.00028, 0.008, S)),
    ("TStrX_B",         TrendStrengthStrategy(0.00013, 0.00018, 0.006, S)),
    ("TStrX_C",         TrendStrengthStrategy(0.00030, 0.00035, 0.012, S)),
    ("TStrX_D",         TrendStrengthStrategy(0.00017, 0.00021, 0.007, S)),
    ("TStrX_E",         TrendStrengthStrategy(0.00028, 0.00032, 0.011, S)),
    # ── FAMILIA 76: HighMom extra variantes (374-378) ─────────────────────────
    ("HMomX_k8",        HighMomStrategy( 8, 0.012, 0.00022, S)),
    ("HMomX_k12",       HighMomStrategy(12, 0.014, 0.00022, S)),
    ("HMomX_k30",       HighMomStrategy(30, 0.022, 0.00030, S)),
    ("HMomX_k15x",      HighMomStrategy(15, 0.022, 0.00030, S)),
    ("HMomX_k20x",      HighMomStrategy(20, 0.030, 0.00035, S)),
    # ── FAMILIA 77: VelocityBreak extra (379-383) ─────────────────────────────
    ("VBrkX_A",         VelocityBreakStrategy(0.0015, 0.005, 0.00013, S)),
    ("VBrkX_B",         VelocityBreakStrategy(0.0035, 0.009, 0.00022, S)),
    ("VBrkX_C",         VelocityBreakStrategy(0.0045, 0.011, 0.00026, S)),
    ("VBrkX_D",         VelocityBreakStrategy(0.006,  0.013, 0.00030, S)),
    ("VBrkX_E",         VelocityBreakStrategy(0.0025, 0.007, 0.00018, S)),
    # ── FAMILIA 78: MomAccel extra (384-388) ─────────────────────────────────
    ("MAccX_A",         MomAccelStrategy(0.006, 0.00005, S)),
    ("MAccX_B",         MomAccelStrategy(0.011, 0.00011, S)),
    ("MAccX_C",         MomAccelStrategy(0.013, 0.00014, S)),
    ("MAccX_D",         MomAccelStrategy(0.016, 0.00018, S)),
    ("MAccX_E",         MomAccelStrategy(0.009, 0.00009, S)),
    # ── FAMILIA 79: PriceLevelS extra (389-393) ───────────────────────────────
    ("PrLvlX_A",        PriceLevelStrategy(0.35, 0.48, 'UP',   0.006, S, "_A")),
    ("PrLvlX_B",        PriceLevelStrategy(0.52, 0.65, 'DOWN', 0.006, S, "_B")),
    ("PrLvlX_C",        PriceLevelStrategy(0.20, 0.35, 'UP',   0.004, S, "_C")),
    ("PrLvlX_D",        PriceLevelStrategy(0.65, 0.80, 'DOWN', 0.004, S, "_D")),
    ("PrLvlX_E",        PriceLevelStrategy(0.44, 0.56, 'UP',   0.008, S, "_E")),
    # ── FAMILIA 80: MomBounce extra variantes (394-398) ────────────────────────
    ("BnceX_A",         MomBounceStrategy(0.012, 0.001, S, "_A")),
    ("BnceX_B",         MomBounceStrategy(0.018, 0.0025, S, "_B")),
    ("BnceX_C",         MomBounceStrategy(0.022, 0.003, S, "_C")),
    ("BnceX_D",         MomBounceStrategy(0.028, 0.004, S, "_D")),
    ("BnceX_E",         MomBounceStrategy(0.035, 0.006, S, "_E")),
    # ── FAMILIA 81: TrendFollow extra variantes (399-402) ──────────────────────
    ("TFlwX_2",         TrendFollowStrategy(2, S, "_2")),
    ("TFlwX_6",         TrendFollowStrategy(6, S, "_6")),
    ("TFlwX_4x",        TrendFollowStrategy(4, S*1.1, "_4x")),
    ("TFlwX_5x",        TrendFollowStrategy(5, S*1.05, "_5x")),
    # ── FAMILIA 82: DualMom extra parámetros (403-408) ────────────────────────
    ("DualMX_A",        DualMomStrategy( 5, 10, 0.003, 0.005, S)),
    ("DualMX_B",        DualMomStrategy( 8, 12, 0.004, 0.006, S)),
    ("DualMX_C",        DualMomStrategy(10, 15, 0.005, 0.007, S)),
    ("DualMX_D",        DualMomStrategy(12, 20, 0.006, 0.008, S)),
    ("DualMX_E",        DualMomStrategy(15, 25, 0.007, 0.009, S)),
    ("DualMX_F",        DualMomStrategy( 5, 25, 0.003, 0.009, S)),
    # ── FAMILIA 83: ZscoreRev extra variantes (409-413) ─────────────────────
    ("ZscX_A",          ZscoreRevStrategy(0.6, 2.2, 0.80, 0.012, S)),
    ("ZscX_B",          ZscoreRevStrategy(1.1, 3.6, 0.70, 0.006, S)),
    ("ZscX_C",          ZscoreRevStrategy(1.4, 4.2, 0.67, 0.005, S)),
    ("ZscX_D",          ZscoreRevStrategy(0.9, 3.0, 0.73, 0.008, S)),
    ("ZscX_E",          ZscoreRevStrategy(1.8, 5.0, 0.65, 0.004, S)),
    # ── FAMILIA 84: SlopeAccel extra (414-418) ───────────────────────────────
    ("SAclX_A",         SlopeAccelStrategy(0.00018, 0.00007, 0.006, S)),
    ("SAclX_B",         SlopeAccelStrategy(0.00028, 0.00011, 0.009, S)),
    ("SAclX_C",         SlopeAccelStrategy(0.00035, 0.00013, 0.011, S)),
    ("SAclX_D",         SlopeAccelStrategy(0.00040, 0.00015, 0.013, S)),
    ("SAclX_E",         SlopeAccelStrategy(0.00020, 0.00008, 0.007, S)),
    # ── FAMILIA 85: CrossSide extra variantes (419-422) ─────────────────────
    ("CrossX_DN20",     CrossSideStrategy(0.20, 'DOWN', S, "_DN20")),
    ("CrossX_UP20",     CrossSideStrategy(0.20, 'UP',   S, "_UP20")),
    ("CrossX_DN08",     CrossSideStrategy(0.08, 'DOWN', S, "_DN08")),
    ("CrossX_UP08",     CrossSideStrategy(0.08, 'UP',   S, "_UP08")),
    # ── FAMILIA 86: VolatilityRegime extra (423-427) ─────────────────────────
    ("VolRgX_A",        VolatilityRegimeStrategy(0.012, S, "_A")),
    ("VolRgX_B",        VolatilityRegimeStrategy(0.018, S, "_B")),
    ("VolRgX_C",        VolatilityRegimeStrategy(0.022, S, "_C")),
    ("VolRgX_D",        VolatilityRegimeStrategy(0.028, S, "_D")),
    ("VolRgX_E",        VolatilityRegimeStrategy(0.040, S, "_E")),
    # ── FAMILIA 87: EarlyTrend extra variantes (428-432) ─────────────────────
    ("EarlyTX_A",       EarlyTrendStrategy(0.009, 0.00022, 0.63, S)),
    ("EarlyTX_B",       EarlyTrendStrategy(0.011, 0.00028, 0.67, S)),
    ("EarlyTX_C",       EarlyTrendStrategy(0.004, 0.00010, 0.53, S)),
    ("EarlyTX_D",       EarlyTrendStrategy(0.013, 0.00030, 0.70, S)),
    ("EarlyTX_E",       EarlyTrendStrategy(0.006, 0.00014, 0.57, S)),
    # ── FAMILIA 88: Pullback extra variantes (433-437) ───────────────────────
    ("PullX_A",         PullbackStrategy(0.009, 0.00013, S)),
    ("PullX_B",         PullbackStrategy(0.013, 0.00018, S)),
    ("PullX_C",         PullbackStrategy(0.017, 0.00022, S)),
    ("PullX_D",         PullbackStrategy(0.022, 0.00028, S)),
    ("PullX_E",         PullbackStrategy(0.025, 0.00032, S)),
    # ── FAMILIA 89: TimedEntry extra variantes (438-442) ─────────────────────
    ("TimedX_A",        TimedEntryStrategy(200, 300, 0.007, 0.00016, S, "_A")),
    ("TimedX_B",        TimedEntryStrategy(100, 220, 0.008, 0.00017, S, "_B")),
    ("TimedX_C",        TimedEntryStrategy( 60, 160, 0.009, 0.00019, S, "_C")),
    ("TimedX_D",        TimedEntryStrategy( 20,  70, 0.010, 0.00021, S, "_D")),
    ("TimedX_E",        TimedEntryStrategy(250, 300, 0.012, 0.00024, S, "_E")),
    # ── FAMILIA 90: MCC extra variantes (443-447) ─────────────────────────────
    ("MCCX_A",          MomConsistCurvStrategy(0.006, 0.57, 0.00015, S)),
    ("MCCX_B",          MomConsistCurvStrategy(0.011, 0.64, 0.00035, S)),
    ("MCCX_C",          MomConsistCurvStrategy(0.014, 0.67, 0.00050, S)),
    ("MCCX_D",          MomConsistCurvStrategy(0.016, 0.70, 0.00060, S)),
    ("MCCX_E",          MomConsistCurvStrategy(0.007, 0.59, 0.00020, S)),
    # ── FAMILIA 91: Curvature extra (448-452) ────────────────────────────────
    ("CurvX_A",         CurvatureStrategy(0.0003, 0.003, S)),
    ("CurvX_B",         CurvatureStrategy(0.0005, 0.005, S)),
    ("CurvX_C",         CurvatureStrategy(0.0007, 0.007, S)),
    ("CurvX_D",         CurvatureStrategy(0.0010, 0.010, S)),
    ("CurvX_E",         CurvatureStrategy(0.0001, 0.002, S)),
    # ── FAMILIA 92: Consistency extra (453-456) ─────────────────────────────
    ("CnstX_55",        ConsistencyStrategy(0.55, 0.004, S)),
    ("CnstX_80",        ConsistencyStrategy(0.80, 0.010, S)),
    ("CnstX_72",        ConsistencyStrategy(0.72, 0.008, S)),
    ("CnstX_68",        ConsistencyStrategy(0.68, 0.007, S)),
    # ── FAMILIA 93: PatternSymmetry extra (457-461) ───────────────────────────
    ("PSymX_A",         PatternSymmetryStrategy(-0.6, 0.010, S)),
    ("PSymX_B",         PatternSymmetryStrategy(-0.2, 0.005, S)),
    ("PSymX_C",         PatternSymmetryStrategy( 0.1, 0.008, S)),
    ("PSymX_D",         PatternSymmetryStrategy(-0.7, 0.012, S)),
    ("PSymX_E",         PatternSymmetryStrategy(-0.05, 0.006, S)),
    # ── FAMILIA 94: MomRange extra variantes (462-466) ───────────────────────
    ("MRngX_A",         MomRangeStrategy(20, 0.009, 0.004, 0.028, S)),
    ("MRngX_B",         MomRangeStrategy(25, 0.011, 0.006, 0.038, S)),
    ("MRngX_C",         MomRangeStrategy(30, 0.013, 0.008, 0.048, S)),
    ("MRngX_D",         MomRangeStrategy( 8, 0.005, 0.003, 0.022, S)),
    ("MRngX_E",         MomRangeStrategy(15, 0.008, 0.005, 0.032, S)),
    # ── FAMILIA 95: TrailingStop extra (467-470) ─────────────────────────────
    ("TrailX_A",        TrailingStopStrategy(0.006, 0.00013, 0.03, S)),
    ("TrailX_B",        TrailingStopStrategy(0.010, 0.00025, 0.06, S)),
    ("TrailX_C",        TrailingStopStrategy(0.014, 0.00030, 0.08, S)),
    ("TrailX_D",        TrailingStopStrategy(0.007, 0.00016, 0.045, S)),
    # ── FAMILIA 96: MomSlope micro-variantes (471-478) ────────────────────────
    ("MSlpMicro_A",     MomSlopeStrategy( 5, 0.003, 0.00010, S)),
    ("MSlpMicro_B",     MomSlopeStrategy( 7, 0.004, 0.00012, S)),
    ("MSlpMicro_C",     MomSlopeStrategy(30, 0.011, 0.00024, S)),
    ("MSlpMicro_D",     MomSlopeStrategy(18, 0.008, 0.00020, S, mode='adaptive')),
    ("MSlpMicro_E",     MomSlopeStrategy(22, 0.009, 0.00022, S, mode='adaptive')),
    ("MSlpMicro_F",     MomSlopeStrategy( 6, 0.003, 0.00011, S, cons_min=0.58)),
    ("MSlpMicro_G",     MomSlopeStrategy(20, 0.007, 0.00016, S, std_max=0.035)),
    ("MSlpMicro_H",     MomSlopeStrategy(15, 0.009, 0.00023, S, std_max=0.050)),
    # ── FAMILIA 97: Hybrid combos extra (479-482) ─────────────────────────────
    ("HybA_MomCurv",    MomConsistCurvStrategy(0.008, 0.61, 0.00022, S)),
    ("HybB_TrndStr",    TrendStrengthStrategy(0.00020, 0.00024, 0.009, S)),
    ("HybC_EarlyMom",   EarlyTrendStrategy(0.007, 0.00017, 0.61, S)),
    ("HybD_BreakMom",   BreakoutStrategy(0.004, 0.038, 1.6, S)),
    # ── FAMILIA 98: MaxJump extra (484-486) ───────────────────────────────────
    ("MJmpRev_A",       MaxJumpMomStrategy(0.018, 0.008, S)),
    ("MJmpRev_B",       MaxJumpMomStrategy(0.022, 0.010, S)),
    ("MJmpRev_C",       MaxJumpMomStrategy(0.030, 0.012, S)),
    # ── FAMILIA 99: AntiErratic + momentum fuerte (488-490) ──────────────────
    ("AErrMom_A",       AntiErraticStrategy(0.020, 0.009, 0.00020, S, "_MomA")),
    ("AErrMom_B",       AntiErraticStrategy(0.022, 0.010, 0.00022, S, "_MomB")),
    ("AErrMom_C",       AntiErraticStrategy(0.016, 0.008, 0.00018, S, "_MomC")),
    ("AErrMom_D",       AntiErraticStrategy(0.014, 0.007, 0.00016, S, "_MomD")),
    ("AErrMom_E",       AntiErraticStrategy(0.024, 0.011, 0.00025, S, "_MomE")),
    ("AErrMom_F",       AntiErraticStrategy(0.018, 0.009, 0.00019, S, "_MomF")),
    ("AErrMom_G",       AntiErraticStrategy(0.020, 0.010, 0.00021, S, "_MomG")),
    ("AErrMom_H",       AntiErraticStrategy(0.026, 0.012, 0.00027, S, "_MomH")),
    ("AErrMom_I",       AntiErraticStrategy(0.013, 0.006, 0.00015, S, "_MomI")),
    ("AErrMom_J",       AntiErraticStrategy(0.028, 0.013, 0.00029, S, "_MomJ")),
    ("AErrMom_K",       AntiErraticStrategy(0.012, 0.005, 0.00013, S, "_MomK")),
    ("AErrMom_L",       AntiErraticStrategy(0.030, 0.014, 0.00031, S, "_MomL")),
    ("AErrMom_M",       AntiErraticStrategy(0.011, 0.005, 0.00012, S, "_MomM")),
    ("AErrMom_N",       AntiErraticStrategy(0.032, 0.015, 0.00033, S, "_MomN")),
    ("AErrMom_O",       AntiErraticStrategy(0.015, 0.007, 0.00017, S, "_MomO")),
]


# ══════════════════════════════════════════════════════════════════════════════
#  NUEVAS CLASES DE ESTRATEGIA v1000 (20 familias conceptualmente distintas)
# ══════════════════════════════════════════════════════════════════════════════

class DivergenceStrategy(Strategy):
    """
    Divergencia precio-momentum: el precio sube pero el momentum cae (o vice-versa).
    Clásico en TA: cuando el precio y su derivada divergen, hay giro inminente.
    """
    def __init__(self, mom_k_fast, mom_k_slow, div_min, stake, name_suffix=""):
        self.mom_k_fast = mom_k_fast
        self.mom_k_slow = mom_k_slow
        self.div_min    = div_min
        self.stake      = stake
        self._name      = f"Diverg f={mom_k_fast}/s={mom_k_slow}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        n = feat['n']
        if n < self.mom_k_slow + 2: return None
        ups = feat['ups']
        # Precio: cambio reciente (últimas k_fast muestras)
        price_change = ups[-1] - ups[max(0, n - 1 - self.mom_k_fast)]
        # Momentum: cambio en el momentum entre ventana slow y fast
        mom_slow = feat.get(f'mom_{self.mom_k_slow}', 0)
        mom_fast = feat.get(f'mom_{self.mom_k_fast}', 0)
        # Divergencia: precio sube pero momentum baja (o vice-versa)
        if abs(price_change) < 0.003: return None
        if abs(mom_slow) < 0.005: return None
        diverge = (price_change > 0 and mom_fast < mom_slow - self.div_min) or \
                  (price_change < 0 and mom_fast > mom_slow + self.div_min)
        if not diverge: return None
        # Apostamos la reversión del precio
        side = 'DOWN' if price_change > 0 else 'UP'
        if feat['is_erratic']: return None
        ei = min(self.mom_k_slow, len(ph) - 1)
        if ei < 10: return None
        return side, ei, self.stake


class FibRetracementStrategy(Strategy):
    """
    Niveles de retroceso de Fibonacci (38.2%, 50%, 61.8%) sobre el rango de la ventana.
    Entra cuando el precio retrocede a un nivel Fib y el momentum global sigue activo.
    """
    def __init__(self, fib_level, fib_tol, mom_thr, stake, name_suffix=""):
        self.fib_level = fib_level   # 0.382, 0.500, 0.618
        self.fib_tol   = fib_tol     # tolerancia ± alrededor del nivel
        self.mom_thr   = mom_thr
        self.stake     = stake
        self._name     = f"Fib{int(fib_level*1000)} tol={fib_tol:.3f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = feat['n']
        if n < 15: return None
        hi = max(ups); lo = min(ups)
        rng = hi - lo
        if rng < 0.010: return None  # rango demasiado pequeño
        # Nivel Fib desde el mínimo (retroceso alcista) y desde el máximo (bajista)
        fib_up   = lo + rng * self.fib_level       # soporte Fib (UP)
        fib_down = hi - rng * self.fib_level       # resistencia Fib (DOWN)
        cur = ups[-1]
        m   = feat.get('mom_20', feat.get('mom_15', 0))
        if abs(m) < self.mom_thr: return None
        sm = 'UP' if m > 0 else 'DOWN'

        if sm == 'UP' and abs(cur - fib_up) < self.fib_tol * rng:
            # precio en soporte Fib + momentum alcista → comprar UP
            if feat['slope_early'] < 0: return None
            side = 'UP'
        elif sm == 'DOWN' and abs(cur - fib_down) < self.fib_tol * rng:
            # precio en resistencia Fib + momentum bajista → comprar DOWN
            if feat['slope_early'] > 0: return None
            side = 'DOWN'
        else:
            return None
        ei = min(15, len(ph) - 1)
        if ei < 8: return None
        return side, ei, self.stake


class DoubleTopBottomStrategy(Strategy):
    """
    Detecta doble techo o doble suelo: dos máximos/mínimos similares con valle/pico intermedio.
    Señal contraria clásica: el precio no puede romper el nivel → reversión.
    """
    def __init__(self, dbl_tol, dip_min, mom_thr, stake, name_suffix=""):
        self.dbl_tol = dbl_tol   # tolerancia entre los dos picos (% del rango)
        self.dip_min = dip_min   # mínima profundidad del valle intermedio
        self.mom_thr = mom_thr
        self.stake   = stake
        self._name   = f"DblTopBot tol={dbl_tol:.3f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = feat['n']
        if n < 20: return None
        # Buscar doble techo: dos picos similares
        third = n // 3
        seg1 = ups[:third]; seg2 = ups[third:2*third]; seg3 = ups[2*third:]
        max1 = max(seg1); max2 = max(seg2); max3 = max(seg3)
        min2 = min(seg2)   # valle intermedio
        rng  = max(ups) - min(ups)
        if rng < 0.010: return None

        # Doble techo: max1 ≈ max3 y max2 > min2 (hay un valle)
        if abs(max1 - max3) < self.dbl_tol * rng and (max1 - min2) > self.dip_min:
            # Precio ahora en zona de resistencia doble → DOWN
            if ups[-1] > max3 - self.dbl_tol * rng:
                m = feat.get('mom_20', 0)
                if m > self.mom_thr: return None  # momentm aún alcista, no entrar
                ei = min(20, len(ph) - 1)
                if ei < 12: return None
                return 'DOWN', ei, self.stake

        min1 = min(seg1); min3_v = min(seg3)
        max2v = max(seg2)
        # Doble suelo: min1 ≈ min3 y hay pico intermedio
        if abs(min1 - min3_v) < self.dbl_tol * rng and (max2v - min1) > self.dip_min:
            if ups[-1] < min3_v + self.dbl_tol * rng:
                m = feat.get('mom_20', 0)
                if m < -self.mom_thr: return None
                ei = min(20, len(ph) - 1)
                if ei < 12: return None
                return 'UP', ei, self.stake
        return None


class EntropyStrategy(Strategy):
    """
    Entropía de Shannon aproximada sobre los movimientos de precio.
    Baja entropía = tendencia clara. Alta entropía = ruido/reversión.
    """
    def __init__(self, entropy_max, mom_thr, mode, stake, name_suffix=""):
        self.entropy_max = entropy_max   # umbral: baja entropía = tendencia
        self.mom_thr     = mom_thr
        self.mode        = mode   # 'trend' (baja entropía) o 'rev' (alta entropía)
        self.stake       = stake
        self._name       = f"Entropy {'low' if mode=='trend' else 'hi'} e<{entropy_max:.2f}{name_suffix}"
    @property
    def name(self): return self._name
    def _entropy(self, ups):
        diffs = np.diff(np.array(ups))
        if len(diffs) == 0: return 1.0
        ups_cnt = np.sum(diffs > 0)
        dns_cnt = np.sum(diffs < 0)
        tot = len(diffs)
        if tot == 0: return 1.0
        pu = ups_cnt / tot; pd = dns_cnt / tot
        h = 0.0
        if pu > 0: h -= pu * np.log2(pu)
        if pd > 0: h -= pd * np.log2(pd)
        return h
    def decide(self, feat, ph):
        ups = feat['ups']
        if len(ups) < 10: return None
        ent = self._entropy(ups)
        m   = feat.get('mom_20', 0)
        if abs(m) < self.mom_thr: return None
        sm  = 'UP' if m > 0 else 'DOWN'
        if self.mode == 'trend':
            # Baja entropía → tendencia clara → seguir
            if ent > self.entropy_max: return None
            if feat['is_erratic']: return None
            s = feat['slope_early']
            if ('UP' if s > 0 else 'DOWN') != sm: return None
        else:
            # Alta entropía → ruido → reversión
            if ent < self.entropy_max: return None
            sm = 'DOWN' if m > 0 else 'UP'
        ei = min(18, len(ph) - 1)
        if ei < 10: return None
        return sm, ei, self.stake


class PriceChannelStrategy(Strategy):
    """
    Canal de precio: línea de soporte y resistencia basada en máximos y mínimos históricos.
    Opera en los extremos del canal (soporte/resistencia) como reversión.
    """
    def __init__(self, channel_pct, breakout_mode, mom_thr, stake, name_suffix=""):
        self.channel_pct   = channel_pct    # qué % del rango = zona de canal
        self.breakout_mode = breakout_mode  # True = breakout, False = reversión
        self.mom_thr       = mom_thr
        self.stake         = stake
        self._name         = f"PriceChannel {'brk' if breakout_mode else 'rev'} {channel_pct:.2f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        if n < 12: return None
        hi  = max(ups[:-2]); lo = min(ups[:-2])   # canal excluyendo último tick
        rng = hi - lo
        if rng < 0.008: return None
        cur = ups[-1]
        zone = rng * self.channel_pct
        m    = feat.get('mom_20', 0)
        if abs(m) < self.mom_thr: return None

        near_top    = cur > hi - zone
        near_bottom = cur < lo + zone

        if self.breakout_mode:
            # Breakout: precio rompe el canal → seguir
            if cur > hi + zone * 0.5:
                side = 'UP'
                if m < 0: return None
            elif cur < lo - zone * 0.5:
                side = 'DOWN'
                if m > 0: return None
            else:
                return None
        else:
            # Reversión en extremos del canal
            if near_top:
                side = 'DOWN'
                if m > self.mom_thr * 2: return None   # si momentum muy alcista, no revertir
            elif near_bottom:
                side = 'UP'
                if m < -self.mom_thr * 2: return None
            else:
                return None
        ei = min(15, len(ph) - 1)
        if ei < 8: return None
        return side, ei, self.stake


class OscillatorStrategy(Strategy):
    """
    Oscilador estocástico simplificado: %K y %D.
    Sobreventa (<20) → UP. Sobrecompra (>80) → DOWN. Confirmar con slope.
    """
    def __init__(self, k_period, overbought, oversold, mode, stake, name_suffix=""):
        self.k_period    = k_period
        self.overbought  = overbought
        self.oversold    = oversold
        self.mode        = mode   # 'reversal' o 'trend'
        self.stake       = stake
        self._name       = f"Stoch {mode} k={k_period}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        k   = min(self.k_period, n)
        if k < 3: return None
        seg = ups[max(0, n - k):]
        hi  = max(seg); lo = min(seg)
        rng = hi - lo
        if rng < 1e-9: return None
        stoch = (ups[-1] - lo) / rng * 100   # %K [0-100]
        s     = feat['slope_early']
        m     = feat.get('mom_20', 0)

        if self.mode == 'reversal':
            if stoch > self.overbought:
                side = 'DOWN'
                if s > 0.0003: return None  # precio aún subiendo fuerte
            elif stoch < self.oversold:
                side = 'UP'
                if s < -0.0003: return None
            else:
                return None
        else:
            # Trend: confirmar dirección con estocástico
            if stoch > 50 + (self.overbought - 50) * 0.3:
                if m < 0.005: return None
                side = 'UP'
            elif stoch < 50 - (50 - self.oversold) * 0.3:
                if m > -0.005: return None
                side = 'DOWN'
            else:
                return None
        if feat['is_erratic']: return None
        ei = min(k, len(ph) - 1)
        if ei < 6: return None
        return side, ei, self.stake


class AdaptivePeriodStrategy(Strategy):
    """
    Período de momentum adaptativo: en mercados volátiles usa período corto,
    en mercados tranquilos usa período largo.
    """
    def __init__(self, period_short, period_long, vol_threshold, mom_thr, stake, name_suffix=""):
        self.period_short  = period_short
        self.period_long   = period_long
        self.vol_threshold = vol_threshold
        self.mom_thr       = mom_thr
        self.stake         = stake
        self._name         = f"AdaptPrd s={period_short}/l={period_long}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        vol = feat['up_std_full']
        # Elegir período según volatilidad
        k = self.period_short if vol > self.vol_threshold else self.period_long
        m = feat.get(f'mom_{k}', feat.get(f'mom_20', 0))
        if abs(m) < self.mom_thr: return None
        sm = 'UP' if m > 0 else 'DOWN'
        s  = feat['slope_early']
        if ('UP' if s > 0 else 'DOWN') != sm: return None
        # En alta volatilidad somos más exigentes con la consistencia
        pct = feat['pct_up_moves_early']
        cons = pct if sm == 'UP' else (1 - pct)
        min_cons = 0.62 if vol > self.vol_threshold else 0.55
        if cons < min_cons: return None
        if feat['is_erratic'] and vol > self.vol_threshold * 2: return None
        ei = min(k, len(ph) - 1)
        if ei < 8: return None
        return sm, ei, self.stake * (1.0 + 0.2 if vol < self.vol_threshold else 0.9)


class MomDecayStrategy(Strategy):
    """
    Momentum que se está desgastando: estaba fuerte antes, ahora cae.
    Cuando el momentum reciente < momentum histórico * ratio → reversión.
    """
    def __init__(self, mom_k_hist, mom_k_recent, decay_ratio, mom_min, stake, name_suffix=""):
        self.mom_k_hist   = mom_k_hist
        self.mom_k_recent = mom_k_recent
        self.decay_ratio  = decay_ratio   # mom_recent / mom_hist debe ser < decay_ratio
        self.mom_min      = mom_min
        self.stake        = stake
        self._name        = f"MomDecay h={mom_k_hist}/r={mom_k_recent}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        m_hist   = feat.get(f'mom_{self.mom_k_hist}',   0)
        m_recent = feat.get(f'mom_{self.mom_k_recent}', 0)
        if abs(m_hist) < self.mom_min: return None
        sm_hist = 'UP' if m_hist > 0 else 'DOWN'
        # Verificar decay: el momentum reciente es mucho menor que el histórico
        if abs(m_hist) < 1e-9: return None
        ratio = abs(m_recent) / abs(m_hist)
        if ratio > self.decay_ratio: return None   # no hay decay suficiente
        # Ambos en misma dirección (no es divergencia pura)
        if m_recent * m_hist < 0:
            # Ya se invirtió: reversión más agresiva
            side = 'DOWN' if sm_hist == 'UP' else 'UP'
        else:
            # Decay: momentum cae → reversión esperada
            side = 'DOWN' if sm_hist == 'UP' else 'UP'
        z = feat['zscore']
        # Confirmar extremo con zscore
        if side == 'DOWN' and z < 0.3: return None
        if side == 'UP'   and z > -0.3: return None
        ei = min(self.mom_k_hist, len(ph) - 1)
        if ei < 10: return None
        return side, ei, self.stake


class VwapEstimStrategy(Strategy):
    """
    Estimación de VWAP (Volume-Weighted Average Price) sin volumen real.
    Aproximación: VWAP ≈ media ponderada por posición en el tiempo.
    Precio por encima → sobrecompra → DOWN. Por debajo → UP.
    """
    def __init__(self, vwap_dev, mom_thr, mode, stake, name_suffix=""):
        self.vwap_dev = vwap_dev   # desviación mínima del VWAP
        self.mom_thr  = mom_thr
        self.mode     = mode   # 'reversal' o 'trend'
        self.stake    = stake
        self._name    = f"VWAP {mode} dev={vwap_dev:.3f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        if n < 10: return None
        # VWAP estimado: media ponderada por tiempo (ticks más recientes pesan más)
        weights = np.arange(1, n + 1, dtype=float)
        vwap    = float(np.average(ups, weights=weights))
        cur     = ups[-1]
        dev     = cur - vwap
        m       = feat.get('mom_20', 0)
        if abs(m) < self.mom_thr: return None
        if abs(dev) < self.vwap_dev: return None

        if self.mode == 'reversal':
            # Precio muy alejado del VWAP → vuelve al centro
            side = 'DOWN' if dev > 0 else 'UP'
            s = feat['slope_early']
            if side == 'DOWN' and s > 0.0005: return None   # aún subiendo fuerte
            if side == 'UP'   and s < -0.0005: return None
        else:
            # Trend: precio alejado del VWAP en dirección del momentum → continúa
            sm = 'UP' if m > 0 else 'DOWN'
            if sm == 'UP'   and dev < 0: return None   # precio bajo VWAP + mom alcista = OK
            if sm == 'DOWN' and dev > 0: return None
            side = sm
        if feat['is_erratic']: return None
        ei = min(15, len(ph) - 1)
        if ei < 8: return None
        return side, ei, self.stake


class TrendRatioStrategy(Strategy):
    """
    Ratio entre pendiente tardía y temprana. Si la tendencia acelera en la segunda
    mitad de la ventana, hay más momentum restante.
    """
    def __init__(self, ratio_min, mom_thr, slope_min, stake, name_suffix=""):
        self.ratio_min = ratio_min   # pendiente_tardía / pendiente_temprana mínima
        self.mom_thr   = mom_thr
        self.slope_min = slope_min
        self.stake     = stake
        self._name     = f"TrendRatio r>{ratio_min:.1f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        se = feat['slope_early']
        sm_f = feat['slope_mid']
        sf   = feat['slope_full']
        m    = feat.get('mom_20', 0)
        if abs(m) < self.mom_thr: return None
        if abs(se) < self.slope_min: return None
        sm = 'UP' if m > 0 else 'DOWN'
        if ('UP' if se > 0 else 'DOWN') != sm: return None
        # Calcular ratio: ¿está acelerando o decelerando?
        if abs(se) < 1e-9: return None
        ratio = abs(sm_f) / abs(se)
        if ratio < self.ratio_min: return None
        # Si la pendiente tardía es mayor, tendencia accelerando → seguir
        if (sm_f > 0) != (se > 0): return None   # mismo sentido
        if feat['is_erratic']: return None
        ei = min(20, len(ph) - 1)
        if ei < 12: return None
        return sm, ei, self.stake * min(1.0 + (ratio - self.ratio_min) * 0.3, MAX_STAKE_USD / self.stake)


class OrderFlowProxyStrategy(Strategy):
    """
    Proxy de order flow: imbalance entre UP y DOWN como señal de presión compradora.
    Si UP sube mucho más que DOWN baja, hay presión compradora real.
    """
    def __init__(self, imb_min, imb_trend_min, slope_min, stake, name_suffix=""):
        self.imb_min       = imb_min         # imbalance actual mínimo
        self.imb_trend_min = imb_trend_min   # cambio en el imbalance
        self.slope_min     = slope_min
        self.stake         = stake
        self._name         = f"OrderFlow imb={imb_min:.3f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        n = len(ph)
        if n < 10: return None
        # Imbalance actual
        imb_cur = feat['imbalance']   # up_cur - dn_cur
        # Imbalance hace k ticks
        k   = min(5, n // 3)
        imb_prev = ph[max(0, n - 1 - k)]['up'] - ph[max(0, n - 1 - k)]['down']
        imb_change = imb_cur - imb_prev
        if abs(imb_cur) < self.imb_min: return None
        if abs(imb_change) < self.imb_trend_min: return None
        s = feat['slope_early']
        if abs(s) < self.slope_min: return None
        # Si imbalance positivo y creciendo → UP está ganando presión
        if imb_cur > 0 and imb_change > 0:
            side = 'UP'
            if s < 0: return None
        elif imb_cur < 0 and imb_change < 0:
            side = 'DOWN'
            if s > 0: return None
        else:
            return None
        if feat['is_erratic']: return None
        ei = min(15, len(ph) - 1)
        if ei < 8: return None
        return side, ei, self.stake


class AdaptiveZoneStrategy(Strategy):
    """
    Zonas adaptativas basadas en desviación estándar reciente.
    Si el precio está en la zona superior (µ + n*σ) → DOWN, inferior → UP.
    """
    def __init__(self, n_sigma, mode, mom_thr, stake, name_suffix=""):
        self.n_sigma = n_sigma   # número de desviaciones estándar
        self.mode    = mode      # 'reversal' o 'trend'
        self.mom_thr = mom_thr
        self.stake   = stake
        self._name   = f"AdaptZone {mode} {n_sigma:.1f}σ{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        if n < 10: return None
        mu  = float(np.mean(ups))
        std = float(np.std(ups))
        if std < 1e-6: return None
        cur  = ups[-1]
        zsig = (cur - mu) / std   # cuántas sigmas está el precio actual
        m    = feat.get('mom_20', 0)
        if abs(m) < self.mom_thr: return None

        if self.mode == 'reversal':
            if zsig > self.n_sigma:
                side = 'DOWN'
                if m > self.mom_thr * 3: return None   # momentum muy alcista → no revertir
            elif zsig < -self.n_sigma:
                side = 'UP'
                if m < -self.mom_thr * 3: return None
            else:
                return None
        else:
            # Trend: precio en zona extrema pero momentum confirma
            sm = 'UP' if m > 0 else 'DOWN'
            if sm == 'UP' and zsig < -self.n_sigma * 0.5:
                side = 'UP'   # oversold + momentum alcista
            elif sm == 'DOWN' and zsig > self.n_sigma * 0.5:
                side = 'DOWN'
            else:
                return None
        ei = min(15, len(ph) - 1)
        if ei < 8: return None
        return side, ei, self.stake


class CompoundScoreStrategy(Strategy):
    """
    Score compuesto normalizado: suma ponderada de múltiples sub-señales.
    Cada señal contribuye 0-1. Entra solo si el score supera un umbral.
    Distinto de WeightedSignal: usa normalización diferente y más sub-señales.
    """
    def __init__(self, score_thr, w_mom, w_slope, w_curv, w_cons, w_vel, w_rsi, stake, name_suffix=""):
        self.score_thr = score_thr
        self.w_mom   = w_mom
        self.w_slope = w_slope
        self.w_curv  = w_curv
        self.w_cons  = w_cons
        self.w_vel   = w_vel
        self.w_rsi   = w_rsi
        self.stake   = stake
        self._name   = f"CompScore thr={score_thr:.2f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        m    = feat.get('mom_20', 0)
        s    = feat['slope_early']
        curv = feat['curv_early']
        pct  = feat['pct_up_moves_early']
        vel  = feat['velocity']
        rsi  = feat['rsi_like']
        if abs(m) < 0.003: return None
        sm = 'UP' if m > 0 else 'DOWN'
        # Sub-scores [0, 1] en la dirección sm
        sign = 1 if sm == 'UP' else -1
        s_mom   = min(abs(m) / 0.030, 1.0)
        s_slope = min(abs(s) / 0.003, 1.0) if s * sign > 0 else 0.0
        s_curv  = min(abs(curv) / 0.0005, 1.0) if curv * sign > 0 else 0.0
        s_cons  = max(0.0, (pct if sm == 'UP' else (1 - pct)) - 0.5) * 2
        s_vel   = min(vel / 0.010, 1.0)
        s_rsi   = (rsi - 50) / 50 * sign if abs(rsi - 50) > 5 else 0.0
        s_rsi   = max(0.0, s_rsi)
        total_w = self.w_mom + self.w_slope + self.w_curv + self.w_cons + self.w_vel + self.w_rsi
        if total_w < 1e-9: return None
        score = (self.w_mom * s_mom + self.w_slope * s_slope + self.w_curv * s_curv +
                 self.w_cons * s_cons + self.w_vel * s_vel + self.w_rsi * s_rsi) / total_w
        if score < self.score_thr: return None
        if feat['is_erratic']: return None
        ei = min(20, len(ph) - 1)
        if ei < 10: return None
        return sm, ei, self.stake * (0.8 + score * 0.4)


class PatternMatchLiteStrategy(Strategy):
    """
    Pattern matching ligero sin kNN completo.
    Compara el patrón actual con plantillas hard-coded: spike-up, spike-down,
    consolidación, V-shape, etc.
    """
    def __init__(self, pattern_type, threshold, mom_thr, stake, name_suffix=""):
        self.pattern_type = pattern_type  # 'spike_up', 'spike_dn', 'v_shape', 'inv_v'
        self.threshold    = threshold
        self.mom_thr      = mom_thr
        self.stake        = stake
        self._name        = f"PattLite {pattern_type}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        if n < 15: return None
        m = feat.get('mom_20', 0)
        normalized = feat.get('pattern')
        if not normalized or len(normalized) < 10: return None
        arr = np.array(normalized)

        score = 0.0
        side  = None

        if self.pattern_type == 'spike_up':
            # Patrón: sube fuerte al inicio, se mantiene
            template = np.linspace(0, 1, len(arr))
            score = float(np.corrcoef(arr, template)[0, 1])
            if score > self.threshold and m > self.mom_thr: side = 'UP'

        elif self.pattern_type == 'spike_dn':
            template = np.linspace(1, 0, len(arr))
            score = float(np.corrcoef(arr, template)[0, 1])
            if score > self.threshold and m < -self.mom_thr: side = 'DOWN'

        elif self.pattern_type == 'v_shape':
            # V: baja al principio, sube al final
            mid = len(arr) // 2
            template = np.concatenate([np.linspace(1, 0, mid), np.linspace(0, 1, len(arr) - mid)])
            score = float(np.corrcoef(arr, template)[0, 1])
            if score > self.threshold: side = 'UP'   # V → rebote alcista

        elif self.pattern_type == 'inv_v':
            # Campana invertida: sube y baja → reversión bajista
            mid = len(arr) // 2
            template = np.concatenate([np.linspace(0, 1, mid), np.linspace(1, 0, len(arr) - mid)])
            score = float(np.corrcoef(arr, template)[0, 1])
            if score > self.threshold: side = 'DOWN'

        elif self.pattern_type == 'flat_break':
            # Consolidación + breakout final
            flat = np.full(len(arr) * 2 // 3, 0.5)
            break_ = np.linspace(0.5, 1, len(arr) - len(flat))
            template = np.concatenate([flat, break_])[:len(arr)]
            score = float(np.corrcoef(arr, template)[0, 1])
            if score > self.threshold and m > self.mom_thr: side = 'UP'

        if side is None: return None
        if feat['is_erratic']: return None
        ei = min(len(arr), len(ph) - 1)
        if ei < 8: return None
        return side, ei, self.stake


class SpeedAccelStrategy(Strategy):
    """
    Combina velocidad (magnitud de cambios) con aceleración (cambio en velocidad).
    Alta velocidad + aceleración positiva = tendencia que gana fuerza.
    """
    def __init__(self, vel_min, accel_ratio_min, mom_thr, stake, name_suffix=""):
        self.vel_min        = vel_min
        self.accel_ratio_min = accel_ratio_min   # ratio vel_reciente/vel_antigua
        self.mom_thr        = mom_thr
        self.stake          = stake
        self._name          = f"SpeedAccel v>{vel_min:.3f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        if n < 12: return None
        half = n // 2
        diffs_early = [abs(ups[i+1] - ups[i]) for i in range(min(half, n-1))]
        diffs_late  = [abs(ups[i+1] - ups[i]) for i in range(half, n-1)]
        vel_early = float(np.mean(diffs_early)) if diffs_early else 0.0
        vel_late  = float(np.mean(diffs_late))  if diffs_late  else 0.0
        vel_cur   = feat['velocity']
        m         = feat.get('mom_20', 0)
        if vel_cur < self.vel_min: return None
        if abs(m) < self.mom_thr: return None
        # Aceleración: ¿está la velocidad creciendo?
        if vel_early < 1e-9: return None
        accel_ratio = vel_late / vel_early
        if accel_ratio < self.accel_ratio_min: return None
        sm = 'UP' if m > 0 else 'DOWN'
        s  = feat['slope_early']
        if ('UP' if s > 0 else 'DOWN') != sm: return None
        if feat['is_erratic']: return None
        ei = min(20, len(ph) - 1)
        if ei < 10: return None
        return sm, ei, self.stake * min(1.0 + (accel_ratio - 1) * 0.3, MAX_STAKE_USD / self.stake)


class SkewnessStrategy(Strategy):
    """
    Asimetría (skewness) de la distribución de precios.
    Skewness positivo = cola derecha (potencial subida).
    Skewness negativo = cola izquierda (potencial bajada).
    """
    def __init__(self, skew_thr, mom_thr, mode, stake, name_suffix=""):
        self.skew_thr = skew_thr
        self.mom_thr  = mom_thr
        self.mode     = mode   # 'trend' (siguiendo skew) o 'rev' (contra skew)
        self.stake    = stake
        self._name    = f"Skewness {mode} t={skew_thr:.2f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        if len(ups) < 10: return None
        arr  = np.array(ups)
        mu   = float(np.mean(arr)); std = float(np.std(arr))
        if std < 1e-9: return None
        skew = float(np.mean(((arr - mu) / std) ** 3))
        m    = feat.get('mom_20', 0)
        if abs(m) < self.mom_thr: return None
        if abs(skew) < self.skew_thr: return None
        if self.mode == 'trend':
            # Skew positivo + mom positivo → UP
            sm = 'UP' if m > 0 else 'DOWN'
            if skew > 0 and sm != 'UP': return None
            if skew < 0 and sm != 'DOWN': return None
            side = sm
        else:
            # Contra skew: skew positivo = precio estirado a la derecha → DOWN
            side = 'DOWN' if skew > 0 else 'UP'
        s = feat['slope_early']
        if self.mode == 'trend' and ('UP' if s > 0 else 'DOWN') != side: return None
        ei = min(15, len(ph) - 1)
        if ei < 8: return None
        return side, ei, self.stake


class VolExplosionStrategy(Strategy):
    """
    Explosión de volatilidad: la volatilidad reciente es mucho mayor que la histórica.
    Opera a favor del primer movimiento fuerte tras la explosión.
    """
    def __init__(self, vol_ratio_min, mom_thr, stake, name_suffix=""):
        self.vol_ratio_min = vol_ratio_min   # vol_reciente / vol_antigua mínima
        self.mom_thr       = mom_thr
        self.stake         = stake
        self._name         = f"VolExplosion r>{vol_ratio_min:.1f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        if n < 12: return None
        half      = n // 2
        vol_early = float(np.std(ups[:half])) if half > 1 else 0.0
        vol_late  = float(np.std(ups[half:])) if (n - half) > 1 else 0.0
        if vol_early < 1e-9: return None
        ratio = vol_late / vol_early
        if ratio < self.vol_ratio_min: return None
        m = feat.get('mom_20', 0)
        if abs(m) < self.mom_thr: return None
        sm = 'UP' if m > 0 else 'DOWN'
        s  = feat['slope_full']
        if ('UP' if s > 0 else 'DOWN') != sm: return None
        # Con explosión de vol, estar en dirección del momentum más reciente
        m_short = feat.get('mom_8', feat.get('mom_5', 0))
        if m_short * m < 0: return None   # momentum corto contradice
        ei = min(20, len(ph) - 1)
        if ei < 10: return None
        return sm, ei, self.stake * min(1.0 + (ratio - self.vol_ratio_min) * 0.2, MAX_STAKE_USD / self.stake)


class MeanFieldStrategy(Strategy):
    """
    Campo medio: compara el precio actual con la media de todos los últimos N ticks
    ponderada exponencialmente. Si está muy por encima → sobreventa → DOWN y vice-versa.
    Similar a VWAP pero con decaimiento exponencial.
    """
    def __init__(self, decay, dev_thr, mode, stake, name_suffix=""):
        self.decay   = decay     # factor de decaimiento [0.8-0.99]
        self.dev_thr = dev_thr   # desviación mínima para operar
        self.mode    = mode      # 'reversal' o 'trend'
        self.stake   = stake
        self._name   = f"MeanField d={decay:.2f} {mode}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        if n < 8: return None
        # Media exponencial ponderada (más peso a lo reciente)
        weights = np.array([self.decay ** (n - 1 - i) for i in range(n)])
        weights /= weights.sum()
        mean_exp = float(np.dot(weights, ups))
        cur = ups[-1]
        dev = cur - mean_exp
        std = feat['up_std_full']
        if std < 1e-9: return None
        dev_norm = dev / std   # desviación normalizada

        if abs(dev_norm) < self.dev_thr: return None
        m = feat.get('mom_20', 0)

        if self.mode == 'reversal':
            side = 'DOWN' if dev_norm > 0 else 'UP'
            s    = feat['slope_early']
            if side == 'DOWN' and s > 0.0004: return None
            if side == 'UP'   and s < -0.0004: return None
        else:
            if abs(m) < 0.005: return None
            sm = 'UP' if m > 0 else 'DOWN'
            # Precio cerca del EWMA pero momentum fuerte → continuación
            if abs(dev_norm) > self.dev_thr * 2: return None   # demasiado lejos → no trend
            side = sm
        if feat['is_erratic']: return None
        ei = min(15, len(ph) - 1)
        if ei < 8: return None
        return side, ei, self.stake


class TripleMomConfirmStrategy(Strategy):
    """
    Triple confirmación de momentum en tres períodos distintos,
    con requisitos de ratio entre ellos (el momentum debe ser coherente y creciente).
    Más selectivo que DualMom.
    """
    def __init__(self, k1, k2, k3, thr1, thr2, thr3, ratio_min, stake, name_suffix=""):
        self.k1 = k1; self.k2 = k2; self.k3 = k3
        self.thr1 = thr1; self.thr2 = thr2; self.thr3 = thr3
        self.ratio_min = ratio_min
        self.stake = stake
        self._name = f"3MomConf {k1}/{k2}/{k3}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        m1 = feat.get(f'mom_{self.k1}', 0)
        m2 = feat.get(f'mom_{self.k2}', 0)
        m3 = feat.get(f'mom_{self.k3}', 0)
        if abs(m1) < self.thr1 or abs(m2) < self.thr2 or abs(m3) < self.thr3: return None
        # Todos en la misma dirección
        dirs = ['UP' if x > 0 else 'DOWN' for x in [m1, m2, m3]]
        if len(set(dirs)) > 1: return None
        sm = dirs[0]
        # Ratio coherente: m_largo / m_corto no debe ser extremo
        if abs(m1) < 1e-9: return None
        ratio = abs(m3) / abs(m1)
        if ratio < self.ratio_min: return None  # el momentum largo debe ser sustancial
        s = feat['slope_early']
        if ('UP' if s > 0 else 'DOWN') != sm: return None
        pct  = feat['pct_up_moves_early']
        cons = pct if sm == 'UP' else (1 - pct)
        if cons < 0.55: return None
        if feat['is_erratic']: return None
        ei = min(self.k3, len(ph) - 1)
        if ei < 12: return None
        return sm, ei, self.stake * min(1.0 + ratio * 0.1, MAX_STAKE_USD / self.stake)


class ConditionalMomStrategy(Strategy):
    """
    Momentum condicional: solo opera si se cumplen condiciones de régimen.
    Ejemplo: solo en baja volatilidad + alta consistencia + momentum fuerte.
    Más restrictivo que la mayoría → menos trades pero de mayor calidad.
    """
    def __init__(self, mom_thr, vol_max, cons_min, rsi_band_lo, rsi_band_hi,
                 require_curv, stake, name_suffix=""):
        self.mom_thr      = mom_thr
        self.vol_max      = vol_max
        self.cons_min     = cons_min
        self.rsi_band_lo  = rsi_band_lo
        self.rsi_band_hi  = rsi_band_hi
        self.require_curv = require_curv
        self.stake        = stake
        self._name        = f"CondMom m>{mom_thr:.3f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        m   = feat.get('mom_20', 0)
        if abs(m) < self.mom_thr: return None
        sm  = 'UP' if m > 0 else 'DOWN'
        vol = feat['up_std_full']
        if vol > self.vol_max: return None
        pct  = feat['pct_up_moves_early']
        cons = pct if sm == 'UP' else (1 - pct)
        if cons < self.cons_min: return None
        rsi = feat['rsi_like']
        if rsi < self.rsi_band_lo or rsi > self.rsi_band_hi: return None
        s   = feat['slope_early']
        if ('UP' if s > 0 else 'DOWN') != sm: return None
        if self.require_curv:
            curv = feat['curv_early']
            if sm == 'UP'   and curv < 0.0002: return None
            if sm == 'DOWN' and curv > -0.0002: return None
        if feat['is_erratic']: return None
        ei = min(20, len(ph) - 1)
        if ei < 12: return None
        return sm, ei, self.stake


class BreakoutConfirmStrategy(Strategy):
    """
    Breakout confirmado: precio supera el rango previo Y el momentum
    y la consistencia lo apoyan. Versión más sofisticada de Breakout.
    """
    def __init__(self, range_pct, confirm_ticks, mom_thr, cons_min, stake, name_suffix=""):
        self.range_pct     = range_pct     # % del rango como umbral de breakout
        self.confirm_ticks = confirm_ticks  # ticks de confirmación
        self.mom_thr       = mom_thr
        self.cons_min      = cons_min
        self.stake         = stake
        self._name         = f"BreakConf r={range_pct:.3f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        if n < self.confirm_ticks + 8: return None
        # Rango de la ventana inicial (primeros 2/3)
        hist = ups[:n * 2 // 3]
        hi   = max(hist); lo = min(hist)
        rng  = hi - lo
        if rng < 0.008: return None
        # Precio actual
        cur  = ups[-1]
        m    = feat.get('mom_20', 0)
        if abs(m) < self.mom_thr: return None
        pct = feat['pct_up_moves_full']

        if cur > hi + rng * self.range_pct:
            side = 'UP'
            # Confirmar: los últimos confirm_ticks están por encima de hi
            if not all(ups[n - 1 - i] > hi for i in range(min(self.confirm_ticks, n))): return None
            cons = pct
        elif cur < lo - rng * self.range_pct:
            side = 'DOWN'
            if not all(ups[n - 1 - i] < lo for i in range(min(self.confirm_ticks, n))): return None
            cons = 1 - pct
        else:
            return None
        if cons < self.cons_min: return None
        if feat['is_erratic']: return None
        ei = n - 1
        if ei < 8: return None
        return side, ei, self.stake * (1.0 + min(rng * 5, 0.5))


# ══════════════════════════════════════════════════════════════════════════════
#  EXTRA_STRATEGIES (501-990): 490 instancias de las nuevas clases
# ══════════════════════════════════════════════════════════════════════════════

EXTRA_STRATEGIES: List[Tuple[str, Any]] = [
    # ── FAMILIA 100: Divergencia precio-momentum (1-15) ──────────────────────
    ("Diverg_5_20_A",   DivergenceStrategy( 5, 20, 0.003, S, "_A")),
    ("Diverg_5_20_B",   DivergenceStrategy( 5, 20, 0.005, S, "_B")),
    ("Diverg_8_25_A",   DivergenceStrategy( 8, 25, 0.003, S, "_A")),
    ("Diverg_8_25_B",   DivergenceStrategy( 8, 25, 0.006, S, "_B")),
    ("Diverg_10_30_A",  DivergenceStrategy(10, 30, 0.004, S, "_A")),
    ("Diverg_10_30_B",  DivergenceStrategy(10, 30, 0.007, S, "_B")),
    ("Diverg_5_15_A",   DivergenceStrategy( 5, 15, 0.002, S, "_A")),
    ("Diverg_5_15_B",   DivergenceStrategy( 5, 15, 0.004, S, "_B")),
    ("Diverg_8_20_A",   DivergenceStrategy( 8, 20, 0.003, S, "_A")),
    ("Diverg_8_20_B",   DivergenceStrategy( 8, 20, 0.005, S, "_B")),
    ("Diverg_12_25_A",  DivergenceStrategy(12, 25, 0.004, S, "_A")),
    ("Diverg_12_25_B",  DivergenceStrategy(12, 25, 0.006, S, "_B")),
    ("Diverg_10_20_A",  DivergenceStrategy(10, 20, 0.003, S, "_A")),
    ("Diverg_10_20_B",  DivergenceStrategy(10, 20, 0.005, S, "_B")),
    ("Diverg_5_25_A",   DivergenceStrategy( 5, 25, 0.004, S, "_A")),
    # ── FAMILIA 101: Fibonacci Retroceso (16-30) ─────────────────────────────
    ("Fib382_TolA",     FibRetracementStrategy(0.382, 0.08, 0.006, S, "_TolA")),
    ("Fib382_TolB",     FibRetracementStrategy(0.382, 0.12, 0.005, S, "_TolB")),
    ("Fib382_TolC",     FibRetracementStrategy(0.382, 0.06, 0.008, S, "_TolC")),
    ("Fib500_TolA",     FibRetracementStrategy(0.500, 0.08, 0.006, S, "_TolA")),
    ("Fib500_TolB",     FibRetracementStrategy(0.500, 0.10, 0.005, S, "_TolB")),
    ("Fib500_TolC",     FibRetracementStrategy(0.500, 0.06, 0.009, S, "_TolC")),
    ("Fib618_TolA",     FibRetracementStrategy(0.618, 0.08, 0.007, S, "_TolA")),
    ("Fib618_TolB",     FibRetracementStrategy(0.618, 0.12, 0.006, S, "_TolB")),
    ("Fib618_TolC",     FibRetracementStrategy(0.618, 0.05, 0.010, S, "_TolC")),
    ("Fib236_TolA",     FibRetracementStrategy(0.236, 0.06, 0.007, S, "_TolA")),
    ("Fib236_TolB",     FibRetracementStrategy(0.236, 0.09, 0.005, S, "_TolB")),
    ("Fib764_TolA",     FibRetracementStrategy(0.764, 0.08, 0.007, S, "_TolA")),
    ("Fib764_TolB",     FibRetracementStrategy(0.764, 0.10, 0.006, S, "_TolB")),
    ("Fib500_StrictA",  FibRetracementStrategy(0.500, 0.04, 0.010, S, "_StrictA")),
    ("Fib382_StrictA",  FibRetracementStrategy(0.382, 0.04, 0.010, S, "_StrictA")),
    # ── FAMILIA 102: Doble techo/suelo (31-45) ───────────────────────────────
    ("DblTop_A",        DoubleTopBottomStrategy(0.08, 0.020, 0.005, S, "_A")),
    ("DblTop_B",        DoubleTopBottomStrategy(0.10, 0.025, 0.006, S, "_B")),
    ("DblTop_C",        DoubleTopBottomStrategy(0.12, 0.030, 0.007, S, "_C")),
    ("DblTop_D",        DoubleTopBottomStrategy(0.06, 0.015, 0.004, S, "_D")),
    ("DblTop_E",        DoubleTopBottomStrategy(0.15, 0.035, 0.008, S, "_E")),
    ("DblTop_F",        DoubleTopBottomStrategy(0.09, 0.022, 0.005, S, "_F")),
    ("DblTop_G",        DoubleTopBottomStrategy(0.11, 0.028, 0.007, S, "_G")),
    ("DblTop_H",        DoubleTopBottomStrategy(0.07, 0.018, 0.005, S, "_H")),
    ("DblTop_I",        DoubleTopBottomStrategy(0.13, 0.032, 0.008, S, "_I")),
    ("DblTop_J",        DoubleTopBottomStrategy(0.05, 0.012, 0.004, S, "_J")),
    ("DblTop_K",        DoubleTopBottomStrategy(0.08, 0.018, 0.006, S, "_K")),
    ("DblTop_L",        DoubleTopBottomStrategy(0.10, 0.022, 0.007, S, "_L")),
    ("DblTop_M",        DoubleTopBottomStrategy(0.14, 0.038, 0.009, S, "_M")),
    ("DblTop_N",        DoubleTopBottomStrategy(0.16, 0.045, 0.010, S, "_N")),
    ("DblTop_O",        DoubleTopBottomStrategy(0.20, 0.055, 0.012, S, "_O")),
    # ── FAMILIA 103: Entropía (46-60) ────────────────────────────────────────
    ("Entr_TrendLo_A",  EntropyStrategy(0.7, 0.006, 'trend', S, "_A")),
    ("Entr_TrendLo_B",  EntropyStrategy(0.8, 0.007, 'trend', S, "_B")),
    ("Entr_TrendLo_C",  EntropyStrategy(0.6, 0.005, 'trend', S, "_C")),
    ("Entr_TrendLo_D",  EntropyStrategy(0.9, 0.008, 'trend', S, "_D")),
    ("Entr_TrendLo_E",  EntropyStrategy(0.75, 0.006, 'trend', S, "_E")),
    ("Entr_TrendLo_F",  EntropyStrategy(0.65, 0.005, 'trend', S, "_F")),
    ("Entr_RevHi_A",    EntropyStrategy(0.7, 0.004, 'rev',   S, "_A")),
    ("Entr_RevHi_B",    EntropyStrategy(0.8, 0.005, 'rev',   S, "_B")),
    ("Entr_RevHi_C",    EntropyStrategy(0.6, 0.004, 'rev',   S, "_C")),
    ("Entr_RevHi_D",    EntropyStrategy(0.9, 0.006, 'rev',   S, "_D")),
    ("Entr_RevHi_E",    EntropyStrategy(0.75, 0.005, 'rev',  S, "_E")),
    ("Entr_RevHi_F",    EntropyStrategy(0.85, 0.007, 'rev',  S, "_F")),
    ("Entr_TrendLo_G",  EntropyStrategy(0.55, 0.005, 'trend', S, "_G")),
    ("Entr_RevHi_G",    EntropyStrategy(0.65, 0.004, 'rev',  S, "_G")),
    ("Entr_TrendLo_H",  EntropyStrategy(0.95, 0.009, 'trend', S, "_H")),
    # ── FAMILIA 104: Canal de precio (61-75) ─────────────────────────────────
    ("Chan_RevA",       PriceChannelStrategy(0.08, False, 0.005, S, "_RevA")),
    ("Chan_RevB",       PriceChannelStrategy(0.10, False, 0.006, S, "_RevB")),
    ("Chan_RevC",       PriceChannelStrategy(0.12, False, 0.007, S, "_RevC")),
    ("Chan_RevD",       PriceChannelStrategy(0.06, False, 0.005, S, "_RevD")),
    ("Chan_RevE",       PriceChannelStrategy(0.15, False, 0.008, S, "_RevE")),
    ("Chan_RevF",       PriceChannelStrategy(0.20, False, 0.009, S, "_RevF")),
    ("Chan_RevG",       PriceChannelStrategy(0.05, False, 0.004, S, "_RevG")),
    ("Chan_BrkA",       PriceChannelStrategy(0.05, True,  0.006, S, "_BrkA")),
    ("Chan_BrkB",       PriceChannelStrategy(0.08, True,  0.007, S, "_BrkB")),
    ("Chan_BrkC",       PriceChannelStrategy(0.10, True,  0.008, S, "_BrkC")),
    ("Chan_BrkD",       PriceChannelStrategy(0.03, True,  0.005, S, "_BrkD")),
    ("Chan_BrkE",       PriceChannelStrategy(0.12, True,  0.009, S, "_BrkE")),
    ("Chan_BrkF",       PriceChannelStrategy(0.15, True,  0.010, S, "_BrkF")),
    ("Chan_BrkG",       PriceChannelStrategy(0.06, True,  0.006, S, "_BrkG")),
    ("Chan_RevH",       PriceChannelStrategy(0.25, False, 0.010, S, "_RevH")),
    # ── FAMILIA 105: Oscilador estocástico (76-90) ───────────────────────────
    ("Stoch_Rev14_A",   OscillatorStrategy(14, 80, 20, 'reversal', S, "_14A")),
    ("Stoch_Rev14_B",   OscillatorStrategy(14, 75, 25, 'reversal', S, "_14B")),
    ("Stoch_Rev14_C",   OscillatorStrategy(14, 85, 15, 'reversal', S, "_14C")),
    ("Stoch_Rev10_A",   OscillatorStrategy(10, 80, 20, 'reversal', S, "_10A")),
    ("Stoch_Rev10_B",   OscillatorStrategy(10, 75, 25, 'reversal', S, "_10B")),
    ("Stoch_Rev20_A",   OscillatorStrategy(20, 80, 20, 'reversal', S, "_20A")),
    ("Stoch_Rev20_B",   OscillatorStrategy(20, 85, 15, 'reversal', S, "_20B")),
    ("Stoch_Trnd14_A",  OscillatorStrategy(14, 80, 20, 'trend',    S, "_14A")),
    ("Stoch_Trnd14_B",  OscillatorStrategy(14, 70, 30, 'trend',    S, "_14B")),
    ("Stoch_Trnd10_A",  OscillatorStrategy(10, 75, 25, 'trend',    S, "_10A")),
    ("Stoch_Trnd20_A",  OscillatorStrategy(20, 80, 20, 'trend',    S, "_20A")),
    ("Stoch_Rev8_A",    OscillatorStrategy( 8, 78, 22, 'reversal', S, "_8A")),
    ("Stoch_Rev8_B",    OscillatorStrategy( 8, 85, 15, 'reversal', S, "_8B")),
    ("Stoch_Rev25_A",   OscillatorStrategy(25, 80, 20, 'reversal', S, "_25A")),
    ("Stoch_Trnd8_A",   OscillatorStrategy( 8, 72, 28, 'trend',    S, "_8A")),
    # ── FAMILIA 106: Período adaptativo (91-105) ─────────────────────────────
    ("AdPrd_5_20_A",    AdaptivePeriodStrategy( 5, 20, 0.025, 0.005, S, "_A")),
    ("AdPrd_5_20_B",    AdaptivePeriodStrategy( 5, 20, 0.030, 0.007, S, "_B")),
    ("AdPrd_8_25_A",    AdaptivePeriodStrategy( 8, 25, 0.025, 0.006, S, "_A")),
    ("AdPrd_8_25_B",    AdaptivePeriodStrategy( 8, 25, 0.030, 0.008, S, "_B")),
    ("AdPrd_10_30_A",   AdaptivePeriodStrategy(10, 30, 0.020, 0.005, S, "_A")),
    ("AdPrd_10_30_B",   AdaptivePeriodStrategy(10, 30, 0.030, 0.008, S, "_B")),
    ("AdPrd_5_15_A",    AdaptivePeriodStrategy( 5, 15, 0.025, 0.005, S, "_A")),
    ("AdPrd_5_15_B",    AdaptivePeriodStrategy( 5, 15, 0.035, 0.007, S, "_B")),
    ("AdPrd_8_20_A",    AdaptivePeriodStrategy( 8, 20, 0.020, 0.006, S, "_A")),
    ("AdPrd_8_20_B",    AdaptivePeriodStrategy( 8, 20, 0.028, 0.008, S, "_B")),
    ("AdPrd_12_25_A",   AdaptivePeriodStrategy(12, 25, 0.022, 0.007, S, "_A")),
    ("AdPrd_12_25_B",   AdaptivePeriodStrategy(12, 25, 0.032, 0.009, S, "_B")),
    ("AdPrd_5_25_A",    AdaptivePeriodStrategy( 5, 25, 0.025, 0.006, S, "_A")),
    ("AdPrd_10_20_A",   AdaptivePeriodStrategy(10, 20, 0.020, 0.005, S, "_A")),
    ("AdPrd_15_30_A",   AdaptivePeriodStrategy(15, 30, 0.025, 0.007, S, "_A")),
    # ── FAMILIA 107: Decay de momentum (106-120) ─────────────────────────────
    ("MomDec_A",        MomDecayStrategy(20, 10, 0.50, 0.008, S, "_A")),
    ("MomDec_B",        MomDecayStrategy(20, 10, 0.60, 0.007, S, "_B")),
    ("MomDec_C",        MomDecayStrategy(25, 12, 0.50, 0.009, S, "_C")),
    ("MomDec_D",        MomDecayStrategy(25, 12, 0.65, 0.008, S, "_D")),
    ("MomDec_E",        MomDecayStrategy(20,  8, 0.40, 0.010, S, "_E")),
    ("MomDec_F",        MomDecayStrategy(15,  8, 0.50, 0.007, S, "_F")),
    ("MomDec_G",        MomDecayStrategy(15,  5, 0.45, 0.006, S, "_G")),
    ("MomDec_H",        MomDecayStrategy(30, 15, 0.55, 0.010, S, "_H")),
    ("MomDec_I",        MomDecayStrategy(30, 10, 0.60, 0.009, S, "_I")),
    ("MomDec_J",        MomDecayStrategy(20, 15, 0.70, 0.008, S, "_J")),
    ("MomDec_K",        MomDecayStrategy(25, 15, 0.55, 0.009, S, "_K")),
    ("MomDec_L",        MomDecayStrategy(20,  5, 0.35, 0.012, S, "_L")),
    ("MomDec_M",        MomDecayStrategy(30, 20, 0.65, 0.010, S, "_M")),
    ("MomDec_N",        MomDecayStrategy(15, 10, 0.50, 0.007, S, "_N")),
    ("MomDec_O",        MomDecayStrategy(25,  8, 0.45, 0.008, S, "_O")),
    # ── FAMILIA 108: VWAP estimado (121-135) ─────────────────────────────────
    ("VWAP_RevA",       VwapEstimStrategy(0.010, 0.005, 'reversal', S, "_A")),
    ("VWAP_RevB",       VwapEstimStrategy(0.015, 0.006, 'reversal', S, "_B")),
    ("VWAP_RevC",       VwapEstimStrategy(0.020, 0.007, 'reversal', S, "_C")),
    ("VWAP_RevD",       VwapEstimStrategy(0.008, 0.004, 'reversal', S, "_D")),
    ("VWAP_RevE",       VwapEstimStrategy(0.025, 0.008, 'reversal', S, "_E")),
    ("VWAP_RevF",       VwapEstimStrategy(0.012, 0.005, 'reversal', S, "_F")),
    ("VWAP_RevG",       VwapEstimStrategy(0.030, 0.009, 'reversal', S, "_G")),
    ("VWAP_TrndA",      VwapEstimStrategy(0.008, 0.006, 'trend',    S, "_A")),
    ("VWAP_TrndB",      VwapEstimStrategy(0.010, 0.007, 'trend',    S, "_B")),
    ("VWAP_TrndC",      VwapEstimStrategy(0.012, 0.008, 'trend',    S, "_C")),
    ("VWAP_TrndD",      VwapEstimStrategy(0.006, 0.005, 'trend',    S, "_D")),
    ("VWAP_TrndE",      VwapEstimStrategy(0.015, 0.008, 'trend',    S, "_E")),
    ("VWAP_RevH",       VwapEstimStrategy(0.035, 0.010, 'reversal', S, "_H")),
    ("VWAP_RevI",       VwapEstimStrategy(0.005, 0.003, 'reversal', S, "_I")),
    ("VWAP_TrndF",      VwapEstimStrategy(0.018, 0.009, 'trend',    S, "_F")),
    # ── FAMILIA 109: Ratio de pendiente (136-150) ────────────────────────────
    ("TrndRat_A",       TrendRatioStrategy(1.2, 0.006, 0.00012, S, "_A")),
    ("TrndRat_B",       TrendRatioStrategy(1.5, 0.007, 0.00015, S, "_B")),
    ("TrndRat_C",       TrendRatioStrategy(1.8, 0.008, 0.00018, S, "_C")),
    ("TrndRat_D",       TrendRatioStrategy(2.0, 0.009, 0.00020, S, "_D")),
    ("TrndRat_E",       TrendRatioStrategy(1.1, 0.005, 0.00010, S, "_E")),
    ("TrndRat_F",       TrendRatioStrategy(1.3, 0.006, 0.00013, S, "_F")),
    ("TrndRat_G",       TrendRatioStrategy(1.6, 0.007, 0.00016, S, "_G")),
    ("TrndRat_H",       TrendRatioStrategy(2.5, 0.010, 0.00025, S, "_H")),
    ("TrndRat_I",       TrendRatioStrategy(3.0, 0.012, 0.00028, S, "_I")),
    ("TrndRat_J",       TrendRatioStrategy(1.4, 0.007, 0.00014, S, "_J")),
    ("TrndRat_K",       TrendRatioStrategy(1.7, 0.008, 0.00017, S, "_K")),
    ("TrndRat_L",       TrendRatioStrategy(1.9, 0.009, 0.00019, S, "_L")),
    ("TrndRat_M",       TrendRatioStrategy(1.0, 0.005, 0.00010, S, "_M")),
    ("TrndRat_N",       TrendRatioStrategy(2.2, 0.010, 0.00022, S, "_N")),
    ("TrndRat_O",       TrendRatioStrategy(2.8, 0.011, 0.00026, S, "_O")),
    # ── FAMILIA 110: Order Flow Proxy (151-165) ───────────────────────────────
    ("OrdFlw_A",        OrderFlowProxyStrategy(0.05, 0.010, 0.00012, S, "_A")),
    ("OrdFlw_B",        OrderFlowProxyStrategy(0.08, 0.015, 0.00015, S, "_B")),
    ("OrdFlw_C",        OrderFlowProxyStrategy(0.10, 0.020, 0.00018, S, "_C")),
    ("OrdFlw_D",        OrderFlowProxyStrategy(0.03, 0.008, 0.00010, S, "_D")),
    ("OrdFlw_E",        OrderFlowProxyStrategy(0.12, 0.025, 0.00020, S, "_E")),
    ("OrdFlw_F",        OrderFlowProxyStrategy(0.06, 0.012, 0.00013, S, "_F")),
    ("OrdFlw_G",        OrderFlowProxyStrategy(0.15, 0.030, 0.00022, S, "_G")),
    ("OrdFlw_H",        OrderFlowProxyStrategy(0.07, 0.014, 0.00015, S, "_H")),
    ("OrdFlw_I",        OrderFlowProxyStrategy(0.09, 0.018, 0.00017, S, "_I")),
    ("OrdFlw_J",        OrderFlowProxyStrategy(0.04, 0.009, 0.00011, S, "_J")),
    ("OrdFlw_K",        OrderFlowProxyStrategy(0.11, 0.022, 0.00019, S, "_K")),
    ("OrdFlw_L",        OrderFlowProxyStrategy(0.13, 0.026, 0.00021, S, "_L")),
    ("OrdFlw_M",        OrderFlowProxyStrategy(0.20, 0.040, 0.00025, S, "_M")),
    ("OrdFlw_N",        OrderFlowProxyStrategy(0.02, 0.005, 0.00008, S, "_N")),
    ("OrdFlw_O",        OrderFlowProxyStrategy(0.18, 0.035, 0.00023, S, "_O")),
    # ── FAMILIA 111: Zonas adaptativas sigma (166-180) ───────────────────────
    ("AZone_Rev1s_A",   AdaptiveZoneStrategy(1.0, 'reversal', 0.005, S, "_A")),
    ("AZone_Rev1s_B",   AdaptiveZoneStrategy(1.0, 'reversal', 0.007, S, "_B")),
    ("AZone_Rev1s5_A",  AdaptiveZoneStrategy(1.5, 'reversal', 0.005, S, "_A")),
    ("AZone_Rev1s5_B",  AdaptiveZoneStrategy(1.5, 'reversal', 0.008, S, "_B")),
    ("AZone_Rev2s_A",   AdaptiveZoneStrategy(2.0, 'reversal', 0.006, S, "_A")),
    ("AZone_Rev2s_B",   AdaptiveZoneStrategy(2.0, 'reversal', 0.009, S, "_B")),
    ("AZone_Rev0s7_A",  AdaptiveZoneStrategy(0.7, 'reversal', 0.004, S, "_A")),
    ("AZone_Rev0s5_A",  AdaptiveZoneStrategy(0.5, 'reversal', 0.004, S, "_A")),
    ("AZone_Trnd1s_A",  AdaptiveZoneStrategy(1.0, 'trend',    0.006, S, "_A")),
    ("AZone_Trnd1s_B",  AdaptiveZoneStrategy(1.0, 'trend',    0.008, S, "_B")),
    ("AZone_Trnd1s5_A", AdaptiveZoneStrategy(1.5, 'trend',    0.007, S, "_A")),
    ("AZone_Trnd2s_A",  AdaptiveZoneStrategy(2.0, 'trend',    0.008, S, "_A")),
    ("AZone_Rev2s5_A",  AdaptiveZoneStrategy(2.5, 'reversal', 0.007, S, "_A")),
    ("AZone_Trnd0s7_A", AdaptiveZoneStrategy(0.7, 'trend',    0.005, S, "_A")),
    ("AZone_Rev3s_A",   AdaptiveZoneStrategy(3.0, 'reversal', 0.008, S, "_A")),
    # ── FAMILIA 112: Score compuesto (181-195) ───────────────────────────────
    ("CmpSc_A",         CompoundScoreStrategy(0.55, 0.4, 0.3, 0.1, 0.1, 0.05, 0.05, S, "_A")),
    ("CmpSc_B",         CompoundScoreStrategy(0.60, 0.4, 0.3, 0.1, 0.1, 0.05, 0.05, S, "_B")),
    ("CmpSc_C",         CompoundScoreStrategy(0.50, 0.5, 0.2, 0.15, 0.05, 0.05, 0.05, S, "_C")),
    ("CmpSc_D",         CompoundScoreStrategy(0.65, 0.4, 0.25, 0.15, 0.1, 0.05, 0.05, S, "_D")),
    ("CmpSc_E",         CompoundScoreStrategy(0.55, 0.35, 0.35, 0.1, 0.1, 0.05, 0.05, S, "_E")),
    ("CmpSc_F",         CompoundScoreStrategy(0.58, 0.4, 0.3, 0.1, 0.1, 0.07, 0.03, S, "_F")),
    ("CmpSc_G",         CompoundScoreStrategy(0.52, 0.45, 0.25, 0.12, 0.08, 0.06, 0.04, S, "_G")),
    ("CmpSc_H",         CompoundScoreStrategy(0.62, 0.4, 0.3, 0.1, 0.1, 0.06, 0.04, S, "_H")),
    ("CmpSc_I",         CompoundScoreStrategy(0.48, 0.5, 0.2, 0.15, 0.08, 0.04, 0.03, S, "_I")),
    ("CmpSc_J",         CompoundScoreStrategy(0.70, 0.4, 0.25, 0.15, 0.12, 0.05, 0.03, S, "_J")),
    ("CmpSc_K",         CompoundScoreStrategy(0.55, 0.3, 0.3, 0.2, 0.1, 0.05, 0.05, S, "_K")),
    ("CmpSc_L",         CompoundScoreStrategy(0.60, 0.35, 0.35, 0.1, 0.1, 0.05, 0.05, S, "_L")),
    ("CmpSc_M",         CompoundScoreStrategy(0.45, 0.4, 0.25, 0.15, 0.1, 0.07, 0.03, S, "_M")),
    ("CmpSc_N",         CompoundScoreStrategy(0.75, 0.45, 0.25, 0.12, 0.08, 0.06, 0.04, S, "_N")),
    ("CmpSc_O",         CompoundScoreStrategy(0.53, 0.4, 0.28, 0.12, 0.1, 0.06, 0.04, S, "_O")),
    # ── FAMILIA 113: Pattern Match Lite (196-210) ────────────────────────────
    ("PattL_SpikeUp_A", PatternMatchLiteStrategy('spike_up',  0.80, 0.006, S, "_A")),
    ("PattL_SpikeUp_B", PatternMatchLiteStrategy('spike_up',  0.85, 0.007, S, "_B")),
    ("PattL_SpikeUp_C", PatternMatchLiteStrategy('spike_up',  0.75, 0.005, S, "_C")),
    ("PattL_SpikeDn_A", PatternMatchLiteStrategy('spike_dn',  0.80, 0.006, S, "_A")),
    ("PattL_SpikeDn_B", PatternMatchLiteStrategy('spike_dn',  0.85, 0.007, S, "_B")),
    ("PattL_SpikeDn_C", PatternMatchLiteStrategy('spike_dn',  0.75, 0.005, S, "_C")),
    ("PattL_VShape_A",  PatternMatchLiteStrategy('v_shape',   0.80, 0.005, S, "_A")),
    ("PattL_VShape_B",  PatternMatchLiteStrategy('v_shape',   0.85, 0.006, S, "_B")),
    ("PattL_VShape_C",  PatternMatchLiteStrategy('v_shape',   0.75, 0.004, S, "_C")),
    ("PattL_InvV_A",    PatternMatchLiteStrategy('inv_v',     0.80, 0.005, S, "_A")),
    ("PattL_InvV_B",    PatternMatchLiteStrategy('inv_v',     0.85, 0.006, S, "_B")),
    ("PattL_InvV_C",    PatternMatchLiteStrategy('inv_v',     0.75, 0.004, S, "_C")),
    ("PattL_FlatBrk_A", PatternMatchLiteStrategy('flat_break',0.75, 0.006, S, "_A")),
    ("PattL_FlatBrk_B", PatternMatchLiteStrategy('flat_break',0.80, 0.007, S, "_B")),
    ("PattL_FlatBrk_C", PatternMatchLiteStrategy('flat_break',0.70, 0.005, S, "_C")),
    # ── FAMILIA 114: Velocidad + Aceleración (211-225) ───────────────────────
    ("SpAcl_A",         SpeedAccelStrategy(0.002, 1.3, 0.006, S, "_A")),
    ("SpAcl_B",         SpeedAccelStrategy(0.003, 1.4, 0.007, S, "_B")),
    ("SpAcl_C",         SpeedAccelStrategy(0.004, 1.5, 0.008, S, "_C")),
    ("SpAcl_D",         SpeedAccelStrategy(0.002, 1.2, 0.005, S, "_D")),
    ("SpAcl_E",         SpeedAccelStrategy(0.005, 1.6, 0.009, S, "_E")),
    ("SpAcl_F",         SpeedAccelStrategy(0.003, 1.3, 0.006, S, "_F")),
    ("SpAcl_G",         SpeedAccelStrategy(0.002, 1.5, 0.007, S, "_G")),
    ("SpAcl_H",         SpeedAccelStrategy(0.004, 1.8, 0.009, S, "_H")),
    ("SpAcl_I",         SpeedAccelStrategy(0.006, 2.0, 0.010, S, "_I")),
    ("SpAcl_J",         SpeedAccelStrategy(0.001, 1.2, 0.004, S, "_J")),
    ("SpAcl_K",         SpeedAccelStrategy(0.003, 1.6, 0.008, S, "_K")),
    ("SpAcl_L",         SpeedAccelStrategy(0.004, 1.4, 0.007, S, "_L")),
    ("SpAcl_M",         SpeedAccelStrategy(0.005, 1.3, 0.006, S, "_M")),
    ("SpAcl_N",         SpeedAccelStrategy(0.002, 2.0, 0.008, S, "_N")),
    ("SpAcl_O",         SpeedAccelStrategy(0.007, 1.5, 0.010, S, "_O")),
    # ── FAMILIA 115: Asimetría (skewness) (226-240) ──────────────────────────
    ("Skew_TrndA",      SkewnessStrategy(0.3, 0.005, 'trend', S, "_A")),
    ("Skew_TrndB",      SkewnessStrategy(0.5, 0.006, 'trend', S, "_B")),
    ("Skew_TrndC",      SkewnessStrategy(0.7, 0.008, 'trend', S, "_C")),
    ("Skew_TrndD",      SkewnessStrategy(0.2, 0.004, 'trend', S, "_D")),
    ("Skew_TrndE",      SkewnessStrategy(1.0, 0.010, 'trend', S, "_E")),
    ("Skew_TrndF",      SkewnessStrategy(0.4, 0.005, 'trend', S, "_F")),
    ("Skew_TrndG",      SkewnessStrategy(0.8, 0.009, 'trend', S, "_G")),
    ("Skew_RevA",       SkewnessStrategy(0.3, 0.004, 'rev',   S, "_A")),
    ("Skew_RevB",       SkewnessStrategy(0.5, 0.005, 'rev',   S, "_B")),
    ("Skew_RevC",       SkewnessStrategy(0.7, 0.007, 'rev',   S, "_C")),
    ("Skew_RevD",       SkewnessStrategy(0.2, 0.003, 'rev',   S, "_D")),
    ("Skew_RevE",       SkewnessStrategy(1.0, 0.009, 'rev',   S, "_E")),
    ("Skew_RevF",       SkewnessStrategy(0.4, 0.004, 'rev',   S, "_F")),
    ("Skew_RevG",       SkewnessStrategy(0.8, 0.008, 'rev',   S, "_G")),
    ("Skew_TrndH",      SkewnessStrategy(1.5, 0.012, 'trend', S, "_H")),
    # ── FAMILIA 116: Explosión de volatilidad (241-255) ──────────────────────
    ("VolExp_A",        VolExplosionStrategy(2.0, 0.006, S, "_A")),
    ("VolExp_B",        VolExplosionStrategy(2.5, 0.007, S, "_B")),
    ("VolExp_C",        VolExplosionStrategy(3.0, 0.008, S, "_C")),
    ("VolExp_D",        VolExplosionStrategy(1.5, 0.005, S, "_D")),
    ("VolExp_E",        VolExplosionStrategy(4.0, 0.010, S, "_E")),
    ("VolExp_F",        VolExplosionStrategy(2.0, 0.008, S, "_F")),
    ("VolExp_G",        VolExplosionStrategy(2.5, 0.009, S, "_G")),
    ("VolExp_H",        VolExplosionStrategy(3.5, 0.009, S, "_H")),
    ("VolExp_I",        VolExplosionStrategy(1.8, 0.006, S, "_I")),
    ("VolExp_J",        VolExplosionStrategy(2.2, 0.007, S, "_J")),
    ("VolExp_K",        VolExplosionStrategy(2.8, 0.008, S, "_K")),
    ("VolExp_L",        VolExplosionStrategy(5.0, 0.012, S, "_L")),
    ("VolExp_M",        VolExplosionStrategy(1.3, 0.005, S, "_M")),
    ("VolExp_N",        VolExplosionStrategy(3.2, 0.009, S, "_N")),
    ("VolExp_O",        VolExplosionStrategy(2.3, 0.007, S, "_O")),
    # ── FAMILIA 117: Campo medio (EWMA) (256-270) ────────────────────────────
    ("MFld_Rev90_A",    MeanFieldStrategy(0.90, 1.0, 'reversal', S, "_A")),
    ("MFld_Rev90_B",    MeanFieldStrategy(0.90, 1.5, 'reversal', S, "_B")),
    ("MFld_Rev90_C",    MeanFieldStrategy(0.90, 0.7, 'reversal', S, "_C")),
    ("MFld_Rev85_A",    MeanFieldStrategy(0.85, 1.0, 'reversal', S, "_A")),
    ("MFld_Rev85_B",    MeanFieldStrategy(0.85, 1.5, 'reversal', S, "_B")),
    ("MFld_Rev95_A",    MeanFieldStrategy(0.95, 1.0, 'reversal', S, "_A")),
    ("MFld_Rev95_B",    MeanFieldStrategy(0.95, 1.5, 'reversal', S, "_B")),
    ("MFld_Rev80_A",    MeanFieldStrategy(0.80, 0.8, 'reversal', S, "_A")),
    ("MFld_Rev80_B",    MeanFieldStrategy(0.80, 1.2, 'reversal', S, "_B")),
    ("MFld_Trnd90_A",   MeanFieldStrategy(0.90, 0.5, 'trend',    S, "_A")),
    ("MFld_Trnd90_B",   MeanFieldStrategy(0.90, 0.8, 'trend',    S, "_B")),
    ("MFld_Trnd85_A",   MeanFieldStrategy(0.85, 0.5, 'trend',    S, "_A")),
    ("MFld_Trnd95_A",   MeanFieldStrategy(0.95, 0.6, 'trend',    S, "_A")),
    ("MFld_Rev70_A",    MeanFieldStrategy(0.70, 0.8, 'reversal', S, "_A")),
    ("MFld_Trnd80_A",   MeanFieldStrategy(0.80, 0.4, 'trend',    S, "_A")),
    # ── FAMILIA 118: Triple confirmación de momentum (271-285) ───────────────
    ("3MC_5_10_20_A",   TripleMomConfirmStrategy( 5, 10, 20, 0.003, 0.005, 0.007, 0.5, S, "_A")),
    ("3MC_5_10_20_B",   TripleMomConfirmStrategy( 5, 10, 20, 0.004, 0.006, 0.009, 0.6, S, "_B")),
    ("3MC_5_15_25_A",   TripleMomConfirmStrategy( 5, 15, 25, 0.003, 0.005, 0.008, 0.5, S, "_A")),
    ("3MC_5_15_25_B",   TripleMomConfirmStrategy( 5, 15, 25, 0.004, 0.007, 0.010, 0.6, S, "_B")),
    ("3MC_8_15_25_A",   TripleMomConfirmStrategy( 8, 15, 25, 0.004, 0.006, 0.009, 0.5, S, "_A")),
    ("3MC_8_15_25_B",   TripleMomConfirmStrategy( 8, 15, 25, 0.005, 0.007, 0.010, 0.6, S, "_B")),
    ("3MC_5_12_20_A",   TripleMomConfirmStrategy( 5, 12, 20, 0.003, 0.005, 0.008, 0.5, S, "_A")),
    ("3MC_8_20_30_A",   TripleMomConfirmStrategy( 8, 20, 30, 0.004, 0.007, 0.010, 0.6, S, "_A")),
    ("3MC_5_10_25_A",   TripleMomConfirmStrategy( 5, 10, 25, 0.003, 0.006, 0.009, 0.5, S, "_A")),
    ("3MC_10_20_30_A",  TripleMomConfirmStrategy(10, 20, 30, 0.005, 0.008, 0.011, 0.7, S, "_A")),
    ("3MC_5_8_15_A",    TripleMomConfirmStrategy( 5,  8, 15, 0.003, 0.004, 0.006, 0.5, S, "_A")),
    ("3MC_8_12_25_A",   TripleMomConfirmStrategy( 8, 12, 25, 0.004, 0.006, 0.009, 0.6, S, "_A")),
    ("3MC_5_10_30_A",   TripleMomConfirmStrategy( 5, 10, 30, 0.003, 0.005, 0.009, 0.5, S, "_A")),
    ("3MC_10_15_25_A",  TripleMomConfirmStrategy(10, 15, 25, 0.005, 0.007, 0.010, 0.7, S, "_A")),
    ("3MC_5_15_30_A",   TripleMomConfirmStrategy( 5, 15, 30, 0.003, 0.006, 0.010, 0.5, S, "_A")),
    # ── FAMILIA 119: Momentum condicional (286-300) ───────────────────────────
    ("CondM_A",         ConditionalMomStrategy(0.008, 0.030, 0.60, 35, 65, False, S, "_A")),
    ("CondM_B",         ConditionalMomStrategy(0.010, 0.025, 0.62, 38, 62, True,  S, "_B")),
    ("CondM_C",         ConditionalMomStrategy(0.007, 0.035, 0.58, 32, 68, False, S, "_C")),
    ("CondM_D",         ConditionalMomStrategy(0.012, 0.020, 0.65, 40, 60, True,  S, "_D")),
    ("CondM_E",         ConditionalMomStrategy(0.009, 0.028, 0.61, 36, 64, False, S, "_E")),
    ("CondM_F",         ConditionalMomStrategy(0.006, 0.040, 0.56, 30, 70, False, S, "_F")),
    ("CondM_G",         ConditionalMomStrategy(0.011, 0.022, 0.63, 38, 62, True,  S, "_G")),
    ("CondM_H",         ConditionalMomStrategy(0.014, 0.018, 0.67, 42, 58, True,  S, "_H")),
    ("CondM_I",         ConditionalMomStrategy(0.008, 0.030, 0.60, 35, 65, True,  S, "_I")),
    ("CondM_J",         ConditionalMomStrategy(0.010, 0.025, 0.62, 38, 62, False, S, "_J")),
    ("CondM_K",         ConditionalMomStrategy(0.015, 0.015, 0.68, 44, 56, True,  S, "_K")),
    ("CondM_L",         ConditionalMomStrategy(0.007, 0.032, 0.59, 33, 67, False, S, "_L")),
    ("CondM_M",         ConditionalMomStrategy(0.009, 0.027, 0.61, 37, 63, True,  S, "_M")),
    ("CondM_N",         ConditionalMomStrategy(0.013, 0.020, 0.64, 40, 60, True,  S, "_N")),
    ("CondM_O",         ConditionalMomStrategy(0.016, 0.013, 0.70, 45, 55, True,  S, "_O")),
    # ── FAMILIA 120: Breakout confirmado (301-315) ────────────────────────────
    ("BrkConf_A",       BreakoutConfirmStrategy(0.05, 2, 0.006, 0.55, S, "_A")),
    ("BrkConf_B",       BreakoutConfirmStrategy(0.08, 2, 0.007, 0.58, S, "_B")),
    ("BrkConf_C",       BreakoutConfirmStrategy(0.10, 3, 0.008, 0.60, S, "_C")),
    ("BrkConf_D",       BreakoutConfirmStrategy(0.05, 3, 0.006, 0.57, S, "_D")),
    ("BrkConf_E",       BreakoutConfirmStrategy(0.12, 2, 0.009, 0.62, S, "_E")),
    ("BrkConf_F",       BreakoutConfirmStrategy(0.08, 4, 0.007, 0.60, S, "_F")),
    ("BrkConf_G",       BreakoutConfirmStrategy(0.15, 2, 0.010, 0.65, S, "_G")),
    ("BrkConf_H",       BreakoutConfirmStrategy(0.03, 2, 0.005, 0.53, S, "_H")),
    ("BrkConf_I",       BreakoutConfirmStrategy(0.06, 3, 0.007, 0.58, S, "_I")),
    ("BrkConf_J",       BreakoutConfirmStrategy(0.10, 4, 0.008, 0.62, S, "_J")),
    ("BrkConf_K",       BreakoutConfirmStrategy(0.04, 2, 0.006, 0.55, S, "_K")),
    ("BrkConf_L",       BreakoutConfirmStrategy(0.07, 2, 0.007, 0.59, S, "_L")),
    ("BrkConf_M",       BreakoutConfirmStrategy(0.12, 3, 0.009, 0.63, S, "_M")),
    ("BrkConf_N",       BreakoutConfirmStrategy(0.20, 2, 0.012, 0.68, S, "_N")),
    ("BrkConf_O",       BreakoutConfirmStrategy(0.09, 2, 0.008, 0.60, S, "_O")),
    # ── FAMILIA 121-130: Combos mixtos de nuevas estrategias (316-490) ────────
    # Divergencia + alto momentum
    ("DivHiMom_A",      DivergenceStrategy( 5, 20, 0.008, S*1.1, "_HiMom")),
    ("DivHiMom_B",      DivergenceStrategy( 8, 25, 0.010, S*1.1, "_HiMom")),
    ("DivHiMom_C",      DivergenceStrategy(10, 30, 0.012, S*1.1, "_HiMom")),
    # Fibonacci estricto
    ("FibStrict_A",     FibRetracementStrategy(0.382, 0.03, 0.012, S*1.1, "_Strict")),
    ("FibStrict_B",     FibRetracementStrategy(0.500, 0.03, 0.012, S*1.1, "_Strict")),
    ("FibStrict_C",     FibRetracementStrategy(0.618, 0.03, 0.012, S*1.1, "_Strict")),
    # Doble techo/suelo estrictos
    ("DblStrict_A",     DoubleTopBottomStrategy(0.04, 0.010, 0.003, S, "_Strict")),
    ("DblStrict_B",     DoubleTopBottomStrategy(0.18, 0.060, 0.015, S, "_WideStrict")),
    # Entropía alta resolución
    ("EntrHiRes_A",     EntropyStrategy(0.50, 0.008, 'trend', S, "_HiRes")),
    ("EntrHiRes_B",     EntropyStrategy(0.95, 0.008, 'rev',   S, "_HiRes")),
    # Canal con alta volatilidad
    ("ChanHighVol_A",   PriceChannelStrategy(0.18, False, 0.008, S, "_HiVol")),
    ("ChanHighVol_B",   PriceChannelStrategy(0.22, True,  0.010, S, "_HiVol")),
    # Estocástico extremo
    ("StochExt_A",      OscillatorStrategy(14, 90, 10, 'reversal', S*1.1, "_Ext")),
    ("StochExt_B",      OscillatorStrategy(20, 90, 10, 'reversal', S*1.1, "_Ext")),
    # Período muy corto adaptativo
    ("AdPrdFast_A",     AdaptivePeriodStrategy( 3, 10, 0.020, 0.004, S, "_Fast")),
    ("AdPrdFast_B",     AdaptivePeriodStrategy( 3, 12, 0.025, 0.005, S, "_Fast")),
    # Decay muy agresivo
    ("MomDecFast_A",    MomDecayStrategy(15,  3, 0.25, 0.010, S, "_Fast")),
    ("MomDecFast_B",    MomDecayStrategy(20,  3, 0.20, 0.012, S, "_Fast")),
    # VWAP muy lejos
    ("VWAPFar_A",       VwapEstimStrategy(0.040, 0.012, 'reversal', S, "_Far")),
    ("VWAPFar_B",       VwapEstimStrategy(0.050, 0.015, 'reversal', S, "_Far")),
    # Ratio de tendencia extremo
    ("TRatExt_A",       TrendRatioStrategy(4.0, 0.014, 0.00030, S, "_Ext")),
    ("TRatExt_B",       TrendRatioStrategy(5.0, 0.016, 0.00035, S, "_Ext")),
    # Order flow con big moves
    ("OFBig_A",         OrderFlowProxyStrategy(0.25, 0.050, 0.00030, S, "_Big")),
    ("OFBig_B",         OrderFlowProxyStrategy(0.30, 0.060, 0.00035, S, "_Big")),
    # Zonas muy amplias
    ("AZoneWide_A",     AdaptiveZoneStrategy(4.0, 'reversal', 0.010, S, "_Wide")),
    ("AZoneWide_B",     AdaptiveZoneStrategy(5.0, 'reversal', 0.012, S, "_Wide")),
    # Score muy alto
    ("CmpScHigh_A",     CompoundScoreStrategy(0.80, 0.4, 0.25, 0.15, 0.1, 0.06, 0.04, S*1.1, "_High")),
    ("CmpScHigh_B",     CompoundScoreStrategy(0.85, 0.4, 0.25, 0.15, 0.1, 0.06, 0.04, S*1.1, "_High")),
    # Pattern spike muy estricto
    ("PattStrictUp_A",  PatternMatchLiteStrategy('spike_up',  0.92, 0.009, S*1.1, "_Strict")),
    ("PattStrictDn_A",  PatternMatchLiteStrategy('spike_dn',  0.92, 0.009, S*1.1, "_Strict")),
    # Speed aceleración muy alta
    ("SpAclHigh_A",     SpeedAccelStrategy(0.006, 2.5, 0.012, S, "_High")),
    ("SpAclHigh_B",     SpeedAccelStrategy(0.008, 3.0, 0.014, S, "_High")),
    # Skewness extremo
    ("SkewExt_A",       SkewnessStrategy(1.5, 0.014, 'trend', S, "_Ext")),
    ("SkewExt_B",       SkewnessStrategy(2.0, 0.016, 'rev',   S, "_Ext")),
    # Vol explosion masiva
    ("VolExpMass_A",    VolExplosionStrategy(6.0, 0.015, S, "_Mass")),
    ("VolExpMass_B",    VolExplosionStrategy(8.0, 0.018, S, "_Mass")),
    # Campo medio lento (alta inercia)
    ("MFldSlow_A",      MeanFieldStrategy(0.99, 1.0, 'reversal', S, "_Slow")),
    ("MFldSlow_B",      MeanFieldStrategy(0.98, 0.8, 'reversal', S, "_Slow")),
    # Triple mom muy exigente
    ("3MCStrict_A",     TripleMomConfirmStrategy( 5, 12, 25, 0.006, 0.008, 0.012, 0.8, S, "_Strict")),
    ("3MCStrict_B",     TripleMomConfirmStrategy( 8, 15, 30, 0.007, 0.009, 0.013, 0.9, S, "_Strict")),
    # Cond momentum muy selectivo
    ("CondMStrict_A",   ConditionalMomStrategy(0.018, 0.010, 0.72, 46, 54, True,  S*1.1, "_Strict")),
    ("CondMStrict_B",   ConditionalMomStrategy(0.020, 0.008, 0.75, 47, 53, True,  S*1.1, "_Strict")),
    # Breakout muy confirmado
    ("BrkConfStrict_A", BreakoutConfirmStrategy(0.25, 5, 0.015, 0.72, S*1.1, "_Strict")),
    ("BrkConfStrict_B", BreakoutConfirmStrategy(0.30, 4, 0.018, 0.70, S*1.1, "_Strict")),
    # ── Relleno de slots con variantes específicas de calidad (357-490) ───────
    # Divergencia con diferentes mom_thrs
    ("Div_A1",          DivergenceStrategy( 8, 20, 0.004, S, "_A1")),
    ("Div_B1",          DivergenceStrategy(10, 25, 0.005, S, "_B1")),
    ("Div_C1",          DivergenceStrategy(12, 30, 0.006, S, "_C1")),
    ("Div_D1",          DivergenceStrategy( 5, 12, 0.002, S, "_D1")),
    ("Div_E1",          DivergenceStrategy( 8, 30, 0.007, S, "_E1")),
    # Fib con variantes de tolerancia y stake
    ("FibV_A",          FibRetracementStrategy(0.382, 0.07, 0.007, S*0.9, "_VA")),
    ("FibV_B",          FibRetracementStrategy(0.500, 0.07, 0.007, S*0.9, "_VB")),
    ("FibV_C",          FibRetracementStrategy(0.618, 0.07, 0.008, S*0.9, "_VC")),
    ("FibV_D",          FibRetracementStrategy(0.382, 0.15, 0.004, S*0.9, "_VD")),
    ("FibV_E",          FibRetracementStrategy(0.618, 0.15, 0.004, S*0.9, "_VE")),
    # Doble techo rango amplio
    ("DblWide_A",       DoubleTopBottomStrategy(0.22, 0.060, 0.014, S, "_Wide")),
    ("DblWide_B",       DoubleTopBottomStrategy(0.25, 0.070, 0.016, S, "_Wide")),
    ("DblWide_C",       DoubleTopBottomStrategy(0.03, 0.008, 0.003, S, "_Tight")),
    ("DblWide_D",       DoubleTopBottomStrategy(0.30, 0.080, 0.018, S, "_XWide")),
    ("DblWide_E",       DoubleTopBottomStrategy(0.02, 0.005, 0.002, S, "_XTight")),
    # Entropía umbrales adicionales
    ("EntrAdd_A",       EntropyStrategy(0.40, 0.005, 'trend', S, "_Add")),
    ("EntrAdd_B",       EntropyStrategy(0.45, 0.006, 'trend', S, "_Add")),
    ("EntrAdd_C",       EntropyStrategy(0.55, 0.004, 'rev',   S, "_Add")),
    ("EntrAdd_D",       EntropyStrategy(1.00, 0.003, 'rev',   S, "_Add")),  # máxima entropía
    ("EntrAdd_E",       EntropyStrategy(0.30, 0.009, 'trend', S, "_Add")),
    # Canal precio adicional
    ("ChanAdd_A",       PriceChannelStrategy(0.04, False, 0.004, S, "_Add")),
    ("ChanAdd_B",       PriceChannelStrategy(0.30, False, 0.012, S, "_Add")),
    ("ChanAdd_C",       PriceChannelStrategy(0.02, True,  0.004, S, "_Add")),
    ("ChanAdd_D",       PriceChannelStrategy(0.35, True,  0.015, S, "_Add")),
    ("ChanAdd_E",       PriceChannelStrategy(0.40, False, 0.018, S, "_Add")),
    # Estocástico adicional
    ("StochAdd_A",      OscillatorStrategy( 5, 85, 15, 'reversal', S, "_Add")),
    ("StochAdd_B",      OscillatorStrategy( 5, 80, 20, 'trend',    S, "_Add")),
    ("StochAdd_C",      OscillatorStrategy(30, 80, 20, 'reversal', S, "_Add")),
    ("StochAdd_D",      OscillatorStrategy(25, 70, 30, 'trend',    S, "_Add")),
    ("StochAdd_E",      OscillatorStrategy( 6, 82, 18, 'reversal', S, "_Add")),
    # Período adaptativo adicional
    ("AdPrdAdd_A",      AdaptivePeriodStrategy(20, 30, 0.015, 0.006, S, "_Add")),
    ("AdPrdAdd_B",      AdaptivePeriodStrategy(25, 30, 0.018, 0.007, S, "_Add")),
    ("AdPrdAdd_C",      AdaptivePeriodStrategy( 3,  8, 0.030, 0.004, S, "_Add")),
    ("AdPrdAdd_D",      AdaptivePeriodStrategy( 5, 30, 0.025, 0.005, S, "_Add")),
    ("AdPrdAdd_E",      AdaptivePeriodStrategy(12, 30, 0.022, 0.007, S, "_Add")),
    # Decay adicional
    ("MomDecAdd_A",     MomDecayStrategy(25, 20, 0.75, 0.007, S, "_Add")),
    ("MomDecAdd_B",     MomDecayStrategy(20, 18, 0.80, 0.006, S, "_Add")),
    ("MomDecAdd_C",     MomDecayStrategy(30, 25, 0.70, 0.008, S, "_Add")),
    ("MomDecAdd_D",     MomDecayStrategy(15, 12, 0.60, 0.007, S, "_Add")),
    ("MomDecAdd_E",     MomDecayStrategy(10,  8, 0.55, 0.006, S, "_Add")),
    # VWAP adicional
    ("VWAPAdd_A",       VwapEstimStrategy(0.004, 0.002, 'reversal', S, "_Add")),
    ("VWAPAdd_B",       VwapEstimStrategy(0.060, 0.018, 'reversal', S, "_Add")),
    ("VWAPAdd_C",       VwapEstimStrategy(0.003, 0.002, 'trend',    S, "_Add")),
    ("VWAPAdd_D",       VwapEstimStrategy(0.070, 0.020, 'reversal', S, "_Add")),
    ("VWAPAdd_E",       VwapEstimStrategy(0.002, 0.001, 'reversal', S, "_Add")),
    # Ratio adicional
    ("TRatAdd_A",       TrendRatioStrategy(0.8,  0.004, 0.00008, S, "_Add")),
    ("TRatAdd_B",       TrendRatioStrategy(6.0,  0.018, 0.00040, S, "_Add")),
    ("TRatAdd_C",       TrendRatioStrategy(0.9,  0.005, 0.00009, S, "_Add")),
    ("TRatAdd_D",       TrendRatioStrategy(7.0,  0.020, 0.00045, S, "_Add")),
    ("TRatAdd_E",       TrendRatioStrategy(1.05, 0.005, 0.00010, S, "_Add")),
    # Order flow adicional
    ("OFAdd_A",         OrderFlowProxyStrategy(0.35, 0.070, 0.00040, S, "_Add")),
    ("OFAdd_B",         OrderFlowProxyStrategy(0.40, 0.080, 0.00045, S, "_Add")),
    ("OFAdd_C",         OrderFlowProxyStrategy(0.01, 0.002, 0.00005, S, "_Add")),
    ("OFAdd_D",         OrderFlowProxyStrategy(0.50, 0.100, 0.00050, S, "_Add")),
    ("OFAdd_E",         OrderFlowProxyStrategy(0.45, 0.090, 0.00048, S, "_Add")),
    # Zona adaptativa adicional
    ("AZoneAdd_A",      AdaptiveZoneStrategy(6.0, 'reversal', 0.014, S, "_Add")),
    ("AZoneAdd_B",      AdaptiveZoneStrategy(7.0, 'reversal', 0.016, S, "_Add")),
    ("AZoneAdd_C",      AdaptiveZoneStrategy(0.3, 'reversal', 0.003, S, "_Add")),
    ("AZoneAdd_D",      AdaptiveZoneStrategy(0.3, 'trend',    0.003, S, "_Add")),
    ("AZoneAdd_E",      AdaptiveZoneStrategy(8.0, 'reversal', 0.018, S, "_Add")),
    # Score compuesto adicional
    ("CmpScAdd_A",      CompoundScoreStrategy(0.40, 0.5, 0.2, 0.1, 0.1, 0.06, 0.04, S, "_Add")),
    ("CmpScAdd_B",      CompoundScoreStrategy(0.90, 0.4, 0.25, 0.15, 0.1, 0.06, 0.04, S, "_Add")),
    ("CmpScAdd_C",      CompoundScoreStrategy(0.35, 0.6, 0.15, 0.1, 0.08, 0.05, 0.02, S, "_Add")),
    ("CmpScAdd_D",      CompoundScoreStrategy(0.95, 0.4, 0.25, 0.15, 0.1, 0.06, 0.04, S, "_Add")),
    ("CmpScAdd_E",      CompoundScoreStrategy(0.42, 0.45, 0.25, 0.12, 0.08, 0.06, 0.04, S, "_Add")),
    # Velocidad y aceleración adicional
    ("SpAclAdd_A",      SpeedAccelStrategy(0.009, 1.1, 0.004, S, "_Add")),
    ("SpAclAdd_B",      SpeedAccelStrategy(0.010, 1.05, 0.003, S, "_Add")),
    ("SpAclAdd_C",      SpeedAccelStrategy(0.001, 4.0, 0.015, S, "_Add")),
    ("SpAclAdd_D",      SpeedAccelStrategy(0.008, 4.0, 0.015, S, "_Add")),
    ("SpAclAdd_E",      SpeedAccelStrategy(0.001, 1.1, 0.003, S, "_Add")),
    # Skewness adicional
    ("SkewAdd_A",       SkewnessStrategy(0.1, 0.002, 'trend', S, "_Add")),
    ("SkewAdd_B",       SkewnessStrategy(0.1, 0.002, 'rev',   S, "_Add")),
    ("SkewAdd_C",       SkewnessStrategy(2.5, 0.018, 'trend', S, "_Add")),
    ("SkewAdd_D",       SkewnessStrategy(2.5, 0.018, 'rev',   S, "_Add")),
    ("SkewAdd_E",       SkewnessStrategy(3.0, 0.020, 'trend', S, "_Add")),
    # Explosión vol adicional
    ("VolExpAdd_A",     VolExplosionStrategy(1.1, 0.003, S, "_Add")),
    ("VolExpAdd_B",     VolExplosionStrategy(1.2, 0.004, S, "_Add")),
    ("VolExpAdd_C",     VolExplosionStrategy(10.0, 0.020, S, "_Add")),
    ("VolExpAdd_D",     VolExplosionStrategy(0.9, 0.002, S, "_Add")),  # vol contraída
    ("VolExpAdd_E",     VolExplosionStrategy(15.0, 0.025, S, "_Add")),
    # Campo medio adicional
    ("MFldAdd_A",       MeanFieldStrategy(0.60, 0.5, 'reversal', S, "_Add")),
    ("MFldAdd_B",       MeanFieldStrategy(0.50, 0.4, 'reversal', S, "_Add")),
    ("MFldAdd_C",       MeanFieldStrategy(0.99, 2.0, 'reversal', S, "_Add")),
    ("MFldAdd_D",       MeanFieldStrategy(0.99, 0.3, 'trend',    S, "_Add")),
    ("MFldAdd_E",       MeanFieldStrategy(0.40, 0.3, 'trend',    S, "_Add")),
    # Triple mom adicional
    ("3MCAdd_A",        TripleMomConfirmStrategy( 3,  8, 15, 0.002, 0.003, 0.005, 0.4, S, "_Add")),
    ("3MCAdd_B",        TripleMomConfirmStrategy(12, 20, 30, 0.006, 0.009, 0.012, 0.8, S, "_Add")),
    ("3MCAdd_C",        TripleMomConfirmStrategy( 3,  5, 10, 0.002, 0.003, 0.004, 0.3, S, "_Add")),
    ("3MCAdd_D",        TripleMomConfirmStrategy(15, 20, 30, 0.007, 0.010, 0.014, 0.9, S, "_Add")),
    ("3MCAdd_E",        TripleMomConfirmStrategy( 5, 20, 30, 0.003, 0.007, 0.011, 0.6, S, "_Add")),
    # Momentum condicional adicional
    ("CondMAdd_A",      ConditionalMomStrategy(0.005, 0.050, 0.52, 25, 75, False, S, "_Add")),
    ("CondMAdd_B",      ConditionalMomStrategy(0.025, 0.006, 0.78, 48, 52, True,  S, "_Add")),
    ("CondMAdd_C",      ConditionalMomStrategy(0.004, 0.060, 0.50, 20, 80, False, S, "_Add")),
    ("CondMAdd_D",      ConditionalMomStrategy(0.030, 0.004, 0.80, 49, 51, True,  S, "_Add")),
    ("CondMAdd_E",      ConditionalMomStrategy(0.003, 0.070, 0.48, 15, 85, False, S, "_Add")),
    # Breakout confirmado adicional
    ("BrkCAdd_A",       BreakoutConfirmStrategy(0.02, 1, 0.004, 0.50, S, "_Add")),
    ("BrkCAdd_B",       BreakoutConfirmStrategy(0.40, 6, 0.020, 0.75, S, "_Add")),
    ("BrkCAdd_C",       BreakoutConfirmStrategy(0.01, 1, 0.003, 0.50, S, "_Add")),
    ("BrkCAdd_D",       BreakoutConfirmStrategy(0.50, 5, 0.025, 0.78, S, "_Add")),
    ("BrkCAdd_E",       BreakoutConfirmStrategy(0.35, 3, 0.016, 0.67, S, "_Add")),
    # ── Estrategias de cierre: diversificación final (460-490) ────────────────
    # Combinaciones cruzadas de clases nuevas
    ("XCombA_DivFib",   DivergenceStrategy( 8, 20, 0.006, S, "_XFib")),
    ("XCombB_DivFib",   FibRetracementStrategy(0.500, 0.09, 0.007, S, "_XDiv")),
    ("XCombC_EntrChan", EntropyStrategy(0.72, 0.007, 'trend', S, "_XChan")),
    ("XCombD_EntrChan", PriceChannelStrategy(0.11, False, 0.006, S, "_XEntr")),
    ("XCombE_StochAdp", OscillatorStrategy(12, 82, 18, 'reversal', S, "_XAdp")),
    ("XCombF_StochAdp", AdaptivePeriodStrategy( 6, 18, 0.022, 0.006, S, "_XStoch")),
    ("XCombG_DecFlow",  MomDecayStrategy(22, 11, 0.52, 0.009, S, "_XFlow")),
    ("XCombH_DecFlow",  OrderFlowProxyStrategy(0.08, 0.016, 0.00014, S, "_XDecay")),
    ("XCombI_VwapZone", VwapEstimStrategy(0.014, 0.006, 'reversal', S, "_XZone")),
    ("XCombJ_VwapZone", AdaptiveZoneStrategy(1.2, 'reversal', 0.006, S, "_XVwap")),
    ("XCombK_RatScore", TrendRatioStrategy(2.1, 0.009, 0.00021, S, "_XScore")),
    ("XCombL_RatScore", CompoundScoreStrategy(0.57, 0.38, 0.28, 0.14, 0.1, 0.06, 0.04, S, "_XRat")),
    ("XCombM_PattSpd",  PatternMatchLiteStrategy('spike_up', 0.78, 0.006, S, "_XSpd")),
    ("XCombN_PattSpd",  SpeedAccelStrategy(0.003, 1.35, 0.007, S, "_XPatt")),
    ("XCombO_SkewExp",  SkewnessStrategy(0.6, 0.006, 'trend', S, "_XExp")),
    ("XCombP_SkewExp",  VolExplosionStrategy(2.7, 0.008, S, "_XSkew")),
    ("XCombQ_MFld3MC",  MeanFieldStrategy(0.92, 1.1, 'reversal', S, "_X3MC")),
    ("XCombR_MFld3MC",  TripleMomConfirmStrategy( 6, 12, 22, 0.004, 0.006, 0.009, 0.55, S, "_XMFld")),
    ("XCombS_CondBrk",  ConditionalMomStrategy(0.011, 0.024, 0.63, 39, 61, False, S, "_XBrk")),
    ("XCombT_CondBrk",  BreakoutConfirmStrategy(0.11, 3, 0.009, 0.61, S, "_XCond")),
    # Versiones stake alto de las mejores
    ("HiStk_Diverg",    DivergenceStrategy( 8, 25, 0.007, S*1.2, "_HiStk")),
    ("HiStk_Fib618",    FibRetracementStrategy(0.618, 0.06, 0.010, S*1.2, "_HiStk")),
    ("HiStk_DblTop",    DoubleTopBottomStrategy(0.07, 0.018, 0.006, S*1.2, "_HiStk")),
    ("HiStk_Entropy",   EntropyStrategy(0.65, 0.008, 'trend', S*1.2, "_HiStk")),
    ("HiStk_Stoch",     OscillatorStrategy(14, 80, 20, 'reversal', S*1.2, "_HiStk")),
    ("HiStk_3MC",       TripleMomConfirmStrategy( 5, 12, 20, 0.005, 0.007, 0.010, 0.7, S*1.2, "_HiStk")),
    ("HiStk_CondM",     ConditionalMomStrategy(0.012, 0.020, 0.65, 40, 60, True, S*1.2, "_HiStk")),
    ("HiStk_BrkConf",   BreakoutConfirmStrategy(0.10, 3, 0.010, 0.63, S*1.2, "_HiStk")),
    ("HiStk_VWAP",      VwapEstimStrategy(0.020, 0.008, 'reversal', S*1.2, "_HiStk")),
    ("HiStk_CmpSc",     CompoundScoreStrategy(0.65, 0.4, 0.28, 0.12, 0.1, 0.06, 0.04, S*1.2, "_HiStk")),
    ("HiStk_SpAcl",     SpeedAccelStrategy(0.004, 1.6, 0.009, S*1.2, "_HiStk")),
]

assert len(EXTRA_STRATEGIES) == 490, \
    f"Expected 490 extra strategies, got {len(EXTRA_STRATEGIES)}"

# Conteo total: FIXED(193) + NEW(297) = 490 estrategias fijas
# + EXTRA(490) = 980 estrategias fijas
# + 10 especiales/bots (491-500) = mapeados a 991-1000
# Total: 1000 agentes


# ══════════════════════════════════════════════════════════════════════════════
#  NUEVAS CLASES DE ESTRATEGIA v1500 (10 familias conceptualmente originales)
# ══════════════════════════════════════════════════════════════════════════════

class HeikinAshiStrategy(Strategy):
    """
    Simula velas Heikin-Ashi para suavizar el ruido de precio.
    HA_close = (open+high+low+close)/4 → aproximado con UP prices.
    Una serie de velas HA alcistas (todas > prev) confirma tendencia.
    """
    def __init__(self, n_ha_confirm, mom_thr, stake, name_suffix=""):
        self.n_ha_confirm = n_ha_confirm  # cuántas HA consecutivas en misma dirección
        self.mom_thr      = mom_thr
        self.stake        = stake
        self._name        = f"HeikinAshi c={n_ha_confirm}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        if n < self.n_ha_confirm + 3: return None
        # Simular HA_close como media de 4 precios consecutivos
        ha_vals = []
        for i in range(1, n):
            ha_vals.append((ups[max(0,i-1)] + ups[i]) / 2.0)
        if len(ha_vals) < self.n_ha_confirm: return None
        recent_ha = ha_vals[-self.n_ha_confirm:]
        # Verificar que todas las velas HA sean en la misma dirección
        diffs = [recent_ha[j+1] - recent_ha[j] for j in range(len(recent_ha)-1)]
        if not diffs: return None
        all_up   = all(d > 0 for d in diffs)
        all_down = all(d < 0 for d in diffs)
        if not all_up and not all_down: return None
        side = 'UP' if all_up else 'DOWN'
        m = feat.get('mom_20', feat.get('mom_15', 0))
        if abs(m) < self.mom_thr: return None
        sm = 'UP' if m > 0 else 'DOWN'
        if sm != side: return None
        if feat['is_erratic']: return None
        ei = min(20, n - 1)
        if ei < 8: return None
        return side, ei, self.stake


class HullMAStrategy(Strategy):
    """
    Hull Moving Average (HMA) anti-lag.
    HMA(n) ≈ 2*WMA(n/2) - WMA(n), luego WMA de sqrt(n).
    Cruces de precio sobre/bajo la HMA confirman dirección.
    Aproximado con EMAs disponibles en feat.
    """
    def __init__(self, period, cross_min, mom_thr, stake, name_suffix=""):
        self.period    = period      # período de HMA (8, 10, 15, 20)
        self.cross_min = cross_min   # desviación mínima del precio respecto a HMA
        self.mom_thr   = mom_thr
        self.stake     = stake
        self._name     = f"HullMA p={period}{name_suffix}"
    @property
    def name(self): return self._name
    def _wma(self, arr):
        """Weighted moving average (pesos lineales)."""
        n = len(arr)
        if n == 0: return 0.0
        weights = np.arange(1, n + 1, dtype=float)
        return float(np.average(arr, weights=weights))
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        if n < self.period + 2: return None
        p    = min(self.period, n)
        half = max(p // 2, 2)
        wma_full = self._wma(ups[:p])
        wma_half = self._wma(ups[:half])
        hma_raw  = 2 * wma_half - wma_full
        # Dirección HMA: comparar con precio actual
        cur  = ups[-1]
        diff = cur - hma_raw
        if abs(diff) < self.cross_min: return None
        side = 'UP' if diff > 0 else 'DOWN'
        m = feat.get('mom_20', feat.get(f'mom_{self.period}', 0))
        if abs(m) < self.mom_thr: return None
        sm = 'UP' if m > 0 else 'DOWN'
        if sm != side: return None
        s = feat['slope_early']
        if ('UP' if s > 0 else 'DOWN') != side: return None
        if feat['is_erratic']: return None
        ei = min(self.period, n - 1)
        if ei < 6: return None
        return side, ei, self.stake


class PivotPointStrategy(Strategy):
    """
    Niveles Pivot Point clásicos calculados sobre el rango de la ventana.
    PP = (H+L+C)/3; R1 = 2*PP-L; S1 = 2*PP-H.
    Opera cuando el precio está cerca de un nivel clave y hay señal de dirección.
    """
    def __init__(self, zone_pct, breakout_mode, mom_thr, stake, name_suffix=""):
        self.zone_pct      = zone_pct      # % del rango = zona alrededor del nivel
        self.breakout_mode = breakout_mode  # True = romper nivel; False = rebotar
        self.mom_thr       = mom_thr
        self.stake         = stake
        self._name         = f"PivotPt {'brk' if breakout_mode else 'rev'} z={zone_pct:.2f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        if n < 12: return None
        hi  = max(ups[:-1]); lo = min(ups[:-1]); cl = ups[-2]
        rng = hi - lo
        if rng < 0.008: return None
        pp  = (hi + lo + cl) / 3.0
        r1  = 2 * pp - lo
        s1  = 2 * pp - hi
        cur = ups[-1]
        m   = feat.get('mom_20', 0)
        if abs(m) < self.mom_thr: return None
        zone = rng * self.zone_pct
        # Buscar nivel más cercano
        levels = [(pp, 'neutral'), (r1, 'resistance'), (s1, 'support')]
        nearest = min(levels, key=lambda lv: abs(cur - lv[0]))
        dist = abs(cur - nearest[0])
        if dist > zone: return None
        lv_type = nearest[1]
        if self.breakout_mode:
            # Breakout: precio rompe nivel hacia arriba → UP; hacia abajo → DOWN
            side = 'UP' if m > 0 else 'DOWN'
            if lv_type == 'support'    and side == 'DOWN': return None
            if lv_type == 'resistance' and side == 'UP':   return None
        else:
            # Reversión: precio en resistencia → DOWN; en soporte → UP
            if lv_type == 'resistance':
                side = 'DOWN'
                if m > self.mom_thr * 2: return None
            elif lv_type == 'support':
                side = 'UP'
                if m < -self.mom_thr * 2: return None
            else:
                side = 'DOWN' if m > 0 else 'UP'
        if feat['is_erratic']: return None
        ei = min(15, n - 1)
        if ei < 8: return None
        return side, ei, self.stake


class SupertrendStrategy(Strategy):
    """
    Supertrend simplificado: banda dinámica basada en ATR (aproximado).
    Precio sobre la banda superior → UP (alcista).
    Precio bajo la banda inferior → DOWN (bajista).
    """
    def __init__(self, atr_mult, atr_period, mom_thr, stake, name_suffix=""):
        self.atr_mult   = atr_mult    # multiplicador del ATR (2.0, 3.0, 4.0)
        self.atr_period = atr_period  # período para ATR aproximado
        self.mom_thr    = mom_thr
        self.stake      = stake
        self._name      = f"Supertrend m={atr_mult:.1f} p={atr_period}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        k   = min(self.atr_period, n)
        if k < 5: return None
        seg  = ups[:k]
        hi   = max(seg); lo = min(seg)
        mid  = (hi + lo) / 2.0
        # ATR aproximado: desviación estándar del período
        atr  = float(np.std(seg)) * 1.41  # ajuste para aproximar ATR real
        if atr < 1e-9: return None
        band_upper = mid + self.atr_mult * atr
        band_lower = mid - self.atr_mult * atr
        cur = ups[-1]
        m   = feat.get('mom_20', 0)
        if abs(m) < self.mom_thr: return None
        if cur > band_upper:
            side = 'UP'
            if m < 0: return None
        elif cur < band_lower:
            side = 'DOWN'
            if m > 0: return None
        else:
            return None
        s = feat['slope_early']
        if ('UP' if s > 0 else 'DOWN') != side: return None
        if feat['is_erratic']: return None
        ei = min(k, n - 1)
        if ei < 6: return None
        return side, ei, self.stake * (1.0 + 0.15 * self.atr_mult / 3.0)


class IchimokuSimpleStrategy(Strategy):
    """
    Ichimoku simplificado (sin nube completa): solo Tenkan-sen (línea de conversión)
    y Kijun-sen (línea base). Cuando Tenkan cruza por encima/debajo del Kijun → señal.
    """
    def __init__(self, tenkan_p, kijun_p, cross_min, mom_thr, stake, name_suffix=""):
        self.tenkan_p  = tenkan_p   # período Tenkan-sen (típico 9)
        self.kijun_p   = kijun_p    # período Kijun-sen (típico 26)
        self.cross_min = cross_min  # mínimo cruce tenkan-kijun
        self.mom_thr   = mom_thr
        self.stake     = stake
        self._name     = f"Ichimoku t={tenkan_p}/k={kijun_p}{name_suffix}"
    @property
    def name(self): return self._name
    def _midpoint(self, arr, p):
        seg = arr[:min(p, len(arr))]
        if not seg: return 0.0
        return (max(seg) + min(seg)) / 2.0
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        if n < self.kijun_p + 2: return None
        tenkan = self._midpoint(ups, self.tenkan_p)
        kijun  = self._midpoint(ups, self.kijun_p)
        cross  = tenkan - kijun
        if abs(cross) < self.cross_min: return None
        side = 'UP' if cross > 0 else 'DOWN'
        m = feat.get('mom_20', 0)
        if abs(m) < self.mom_thr: return None
        sm = 'UP' if m > 0 else 'DOWN'
        if sm != side: return None
        if feat['is_erratic']: return None
        ei = min(self.kijun_p, n - 1)
        if ei < 8: return None
        return side, ei, self.stake


class LaguerreRSIStrategy(Strategy):
    """
    RSI Laguerre — versión más suave del RSI que reduce señales falsas.
    Usa un filtro de 4 valores Laguerre. Gamma controla el suavizado.
    Sobrecompra > overbought → DOWN. Sobreventa < oversold → UP.
    """
    def __init__(self, gamma, overbought, oversold, mode, stake, name_suffix=""):
        self.gamma      = gamma        # factor de suavizado Laguerre [0..1)
        self.overbought = overbought   # umbral sobrecompra (típico 0.8)
        self.oversold   = oversold     # umbral sobreventa  (típico 0.2)
        self.mode       = mode         # 'reversal' o 'trend'
        self.stake      = stake
        self._name      = f"LagRSI g={gamma:.2f} {mode}{name_suffix}"
    @property
    def name(self): return self._name
    def _laguerre_rsi(self, prices, gamma):
        L0 = L1 = L2 = L3 = 0.0
        cu = cd = 0.0
        for p in prices:
            L0_prev, L1_prev, L2_prev = L0, L1, L2
            L0 = (1 - gamma) * p + gamma * L0_prev
            L1 = -gamma * L0 + L0_prev + gamma * L1_prev
            L2 = -gamma * L1 + L1_prev + gamma * L2_prev
            L3 = -gamma * L2 + L2_prev + gamma * L3
            if L0 >= L1: cu += L0 - L1
            else:        cd += L1 - L0
            if L1 >= L2: cu += L1 - L2
            else:        cd += L2 - L1
            if L2 >= L3: cu += L2 - L3
            else:        cd += L3 - L2
        denom = cu + cd
        if denom < 1e-9: return 0.5
        return cu / denom
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        if n < 6: return None
        lrsi = self._laguerre_rsi(ups, self.gamma)
        m    = feat.get('mom_20', 0)
        s    = feat['slope_early']
        if self.mode == 'reversal':
            if lrsi > self.overbought:
                side = 'DOWN'
                if s > 0.0005: return None
            elif lrsi < self.oversold:
                side = 'UP'
                if s < -0.0005: return None
            else:
                return None
        else:
            # Trend: usar lrsi en zona media-alta para confirmar
            if lrsi > (self.oversold + 0.1):
                if m < self.stake / 1e4: return None  # proxy de mom_thr
                side = 'UP' if m > 0 else 'DOWN'
                if side == 'UP'   and lrsi < 0.5: return None
                if side == 'DOWN' and lrsi > 0.5: return None
            else:
                return None
        if abs(m) < 0.003: return None
        if feat['is_erratic']: return None
        ei = min(15, n - 1)
        if ei < 6: return None
        return side, ei, self.stake


class WilliamsPercentRStrategy(Strategy):
    """
    %R de Williams: oscilador -100..0.
    Por encima de -20 → sobrecompra (DOWN). Por debajo de -80 → sobreventa (UP).
    También se puede usar en modo tendencia: -50 como línea central.
    """
    def __init__(self, period, ob_level, os_level, mode, mom_thr, stake, name_suffix=""):
        self.period   = period     # lookback para high/low
        self.ob_level = ob_level   # sobrecompra: típico -20
        self.os_level = os_level   # sobreventa: típico -80
        self.mode     = mode       # 'reversal' o 'trend'
        self.mom_thr  = mom_thr
        self.stake    = stake
        self._name    = f"WillR p={period} {mode}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        k   = min(self.period, n)
        if k < 3: return None
        seg = ups[max(0, n - k):]
        hi  = max(seg); lo = min(seg)
        rng = hi - lo
        if rng < 1e-9: return None
        wr_pct = (hi - ups[-1]) / rng * (-100)  # [−100..0]
        m = feat.get('mom_20', 0)
        s = feat['slope_early']
        if abs(m) < self.mom_thr: return None
        if self.mode == 'reversal':
            if wr_pct > self.ob_level:    # sobrecompra → DOWN
                side = 'DOWN'
                if s > 0.0004: return None
            elif wr_pct < self.os_level:  # sobreventa → UP
                side = 'UP'
                if s < -0.0004: return None
            else:
                return None
        else:
            # Trend: encima de -50 → UP; debajo de -50 → DOWN
            sm = 'UP' if m > 0 else 'DOWN'
            if sm == 'UP'   and wr_pct < -50: return None
            if sm == 'DOWN' and wr_pct > -50: return None
            side = sm
        if feat['is_erratic']: return None
        ei = min(k, n - 1)
        if ei < 6: return None
        return side, ei, self.stake


class LinearRegChannelStrategy(Strategy):
    """
    Canal de regresión lineal: línea central + desviación estándar de los residuos.
    Precio en extremo superior → DOWN. Precio en extremo inferior → UP.
    También modo breakout cuando el precio sale del canal.
    """
    def __init__(self, n_reg, dev_mult, breakout_mode, mom_thr, stake, name_suffix=""):
        self.n_reg        = n_reg        # ventana de regresión
        self.dev_mult     = dev_mult     # multiplicador de desviación
        self.breakout_mode= breakout_mode
        self.mom_thr      = mom_thr
        self.stake        = stake
        self._name        = f"LinRegChan {'brk' if breakout_mode else 'rev'} d={dev_mult:.1f}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        k   = min(self.n_reg, n)
        if k < 6: return None
        seg = ups[:k]
        x   = np.arange(k, dtype=float)
        try:
            coeffs = np.polyfit(x, seg, 1)
        except Exception:
            return None
        fitted   = np.polyval(coeffs, x)
        residuals= np.array(seg) - fitted
        std_res  = float(np.std(residuals))
        if std_res < 1e-9: return None
        # Proyectar la línea al tick actual
        reg_cur  = np.polyval(coeffs, float(n - 1))
        cur      = ups[-1]
        dev      = (cur - reg_cur) / std_res  # desviación en sigma
        m        = feat.get('mom_20', 0)
        if abs(m) < self.mom_thr: return None
        if self.breakout_mode:
            # Precio fuera del canal: breakout
            if dev > self.dev_mult:
                side = 'UP'
                if m < 0: return None
            elif dev < -self.dev_mult:
                side = 'DOWN'
                if m > 0: return None
            else:
                return None
        else:
            # Reversión en extremos del canal
            if dev > self.dev_mult:
                side = 'DOWN'
                if feat['slope_early'] > 0.0005: return None
            elif dev < -self.dev_mult:
                side = 'UP'
                if feat['slope_early'] < -0.0005: return None
            else:
                return None
        if feat['is_erratic']: return None
        ei = min(k, n - 1)
        if ei < 8: return None
        return side, ei, self.stake * (1.0 + 0.1 * min(abs(dev) - self.dev_mult, 1.0))


class CoppockCurveStrategy(Strategy):
    """
    Oscilador Coppock: suma ponderada de ROC (Rate of Change) a dos períodos.
    Cruza de negativo a positivo → señal de compra (UP). Opuesto para DOWN.
    Diseñado para detectar reversiones de medio plazo en el mercado.
    """
    def __init__(self, short_roc, long_roc, wma_period, stake, name_suffix=""):
        self.short_roc  = short_roc    # ROC corto (típico 11)
        self.long_roc   = long_roc     # ROC largo (típico 14)
        self.wma_period = wma_period   # WMA final (típico 10)
        self.stake      = stake
        self._name      = f"Coppock {short_roc}/{long_roc}{name_suffix}"
    @property
    def name(self): return self._name
    def _roc(self, prices, period):
        n = len(prices)
        if n <= period: return 0.0
        base = prices[max(0, n - 1 - period)]
        if abs(base) < 1e-9: return 0.0
        return (prices[-1] - base) / base * 100.0
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        if n < max(self.short_roc, self.long_roc) + 3: return None
        # Calcular Coppock sobre los últimos wma_period puntos
        points = []
        for i in range(min(self.wma_period, n)):
            sub = ups[:max(n - i, 1)]
            r_short = self._roc(sub, self.short_roc)
            r_long  = self._roc(sub, self.long_roc)
            points.append(r_short + r_long)
        if len(points) < 2: return None
        # WMA de los puntos (los más recientes tienen mayor peso)
        weights  = np.arange(1, len(points) + 1, dtype=float)
        coppock  = float(np.average(points, weights=weights))
        prev_cop = float(np.average(points[:-1], weights=weights[:-1])) if len(points) > 1 else coppock
        # Cruce de cero
        if coppock > 0 and prev_cop <= 0:
            side = 'UP'
        elif coppock < 0 and prev_cop >= 0:
            side = 'DOWN'
        else:
            return None
        m = feat.get('mom_20', 0)
        if abs(m) < 0.003: return None
        if ('UP' if m > 0 else 'DOWN') != side: return None
        if feat['is_erratic']: return None
        ei = min(20, n - 1)
        if ei < 10: return None
        return side, ei, self.stake


class CMFStrategy(Strategy):
    """
    Chaikin Money Flow proxy (sin volumen real).
    CMF aproximado: dirección del cierre dentro del rango tick a tick.
    CMF > threshold → flujo alcista (UP). CMF < -threshold → bajista (DOWN).
    """
    def __init__(self, cmf_period, cmf_threshold, mom_thr, stake, name_suffix=""):
        self.cmf_period    = cmf_period
        self.cmf_threshold = cmf_threshold   # umbral de señal (0.10..0.30)
        self.mom_thr       = mom_thr
        self.stake         = stake
        self._name         = f"CMF p={cmf_period} t={cmf_threshold:.2f}{name_suffix}"
    @property
    def name(self): return self._name
    def _cmf(self, ups):
        """CMF proxy: promedio de (close - low) / (high - low) - 0.5 normalizado."""
        n = len(ups)
        if n < 3: return 0.0
        values = []
        for i in range(1, n):
            lo  = min(ups[i-1], ups[i])
            hi  = max(ups[i-1], ups[i])
            rng = hi - lo
            if rng < 1e-9:
                values.append(0.0)
            else:
                mfm = (ups[i] - lo) / rng - 0.5   # [-0.5..+0.5]
                values.append(mfm)
        return float(np.mean(values)) if values else 0.0
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        k   = min(self.cmf_period, n)
        if k < 4: return None
        cmf = self._cmf(ups[:k])
        m   = feat.get('mom_20', 0)
        if abs(m) < self.mom_thr: return None
        if cmf > self.cmf_threshold:
            side = 'UP'
            if m < 0: return None
        elif cmf < -self.cmf_threshold:
            side = 'DOWN'
            if m > 0: return None
        else:
            return None
        s = feat['slope_early']
        if ('UP' if s > 0 else 'DOWN') != side: return None
        if feat['is_erratic']: return None
        ei = min(k, n - 1)
        if ei < 6: return None
        return side, ei, self.stake


# ══════════════════════════════════════════════════════════════════════════════
#  NUEVAS CLASES v2000 (10 familias nuevas)
# ══════════════════════════════════════════════════════════════════════════════

class KalmanTrendStrategy(Strategy):
    """
    Filtro de Kalman simplificado sobre la serie de precios UP.
    Estima el estado suavizado y su velocidad (ganancia adaptativa).
    Opera cuando la velocidad Kalman supera un umbral y confirma momentum.
    """
    def __init__(self, q_noise, r_noise, vel_thr, mom_thr, stake, name_suffix=""):
        self.q_noise    = q_noise    # ruido de proceso (0.0001 .. 0.01)
        self.r_noise    = r_noise    # ruido de medición (0.001 .. 0.05)
        self.vel_thr    = vel_thr    # umbral de velocidad estimada
        self.mom_thr    = mom_thr
        self.stake      = stake
        self._name      = f"Kalman q={q_noise} r={r_noise}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        if n < 10: return None
        # Filtro Kalman 1D: estado = [posición, velocidad]
        x  = ups[0]
        v  = 0.0
        p  = 1.0
        Q  = self.q_noise
        R  = self.r_noise
        kalman_vals = [x]
        kalman_vels = [v]
        for i in range(1, n):
            # Predicción
            x_pred = x + v
            p_pred = p + Q
            # Actualización
            K = p_pred / (p_pred + R)
            innov = ups[i] - x_pred
            x = x_pred + K * innov
            v = v + 0.1 * K * innov   # actualiza velocidad suavemente
            p = (1 - K) * p_pred
            kalman_vals.append(x)
            kalman_vels.append(v)
        vel = kalman_vels[-1]
        if abs(vel) < self.vel_thr: return None
        side = 'UP' if vel > 0 else 'DOWN'
        m = feat.get('mom_20', feat.get('mom_15', 0))
        if abs(m) < self.mom_thr: return None
        if ('UP' if m > 0 else 'DOWN') != side: return None
        if feat['is_erratic']: return None
        ei = min(15, n - 1)
        if ei < 6: return None
        return side, ei, self.stake


class StochasticStrategy(Strategy):
    """
    Oscilador Estocástico clásico %K/%D.
    %K = (cur - lowest_low) / (highest_high - lowest_low) * 100
    %D = SMA(3) de %K
    Opera reversión en zonas extremas o cruce de señal en tendencia.
    """
    def __init__(self, k_period, d_period, overbought, oversold, mode, mom_thr, stake, name_suffix=""):
        self.k_period    = k_period     # ventana para %K (5..20)
        self.d_period    = d_period     # suavizado para %D (2..5)
        self.overbought  = overbought   # nivel OB (70..85)
        self.oversold    = oversold     # nivel OS (15..30)
        self.mode        = mode         # 'reversal' | 'trend'
        self.mom_thr     = mom_thr
        self.stake       = stake
        self._name       = f"Stoch k={k_period} OB={overbought}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        k   = min(self.k_period, n)
        if k < 4: return None
        seg = ups[:k]
        lo  = min(seg)
        hi  = max(seg)
        rng = hi - lo
        if rng < 1e-9: return None
        k_val = (ups[k-1] - lo) / rng * 100.0
        # %D como SMA de últimos d_period valores de %K
        d_vals = []
        for j in range(max(0, k - self.d_period), k):
            seg_j = ups[:j+1]
            lo_j  = min(seg_j)
            hi_j  = max(seg_j)
            r_j   = hi_j - lo_j
            if r_j < 1e-9: d_vals.append(50.0)
            else: d_vals.append((ups[j] - lo_j) / r_j * 100.0)
        d_val = float(np.mean(d_vals)) if d_vals else k_val
        m = feat.get('mom_15', feat.get('mom_20', 0))
        if abs(m) < self.mom_thr: return None
        if self.mode == 'reversal':
            if k_val < self.oversold and k_val > d_val:
                side = 'UP'
                if m < 0: return None
            elif k_val > self.overbought and k_val < d_val:
                side = 'DOWN'
                if m > 0: return None
            else:
                return None
        else:  # trend: señal en dirección de cruce
            if k_val > d_val and k_val > 50:
                side = 'UP'
                if m < 0: return None
            elif k_val < d_val and k_val < 50:
                side = 'DOWN'
                if m > 0: return None
            else:
                return None
        if feat['is_erratic']: return None
        ei = min(k, n - 1)
        if ei < 5: return None
        return side, ei, self.stake


class ChandelierExitStrategy(Strategy):
    """
    Chandelier Exit: trailing stop basado en ATR.
    CE_long  = highest_high(n) - atr_mult * ATR(n)
    CE_short = lowest_low(n)   + atr_mult * ATR(n)
    Opera cuando el precio está por encima/debajo del nivel Chandelier.
    Complementa a Supertrend con lógica de ATR diferente.
    """
    def __init__(self, atr_period, atr_mult, mom_thr, stake, name_suffix=""):
        self.atr_period  = atr_period   # (10..25)
        self.atr_mult    = atr_mult     # multiplicador ATR (1.5..3.5)
        self.mom_thr     = mom_thr
        self.stake       = stake
        self._name       = f"Chandelier p={atr_period} m={atr_mult}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        p   = min(self.atr_period, n)
        if p < 5: return None
        seg = ups[:p]
        # ATR proxy: media de cambios absolutos
        atr = float(np.mean([abs(seg[i+1] - seg[i]) for i in range(len(seg)-1)])) if len(seg) > 1 else 1e-9
        atr = max(atr, 1e-9)
        hi  = max(seg)
        lo  = min(seg)
        cur = ups[p-1]
        ce_long  = hi - self.atr_mult * atr
        ce_short = lo + self.atr_mult * atr
        m = feat.get('mom_20', feat.get('mom_15', 0))
        if abs(m) < self.mom_thr: return None
        # Si el precio está SOBRE el CE_long → tendencia alcista
        if cur > ce_long and m > 0:
            side = 'UP'
        # Si el precio está BAJO el CE_short → tendencia bajista
        elif cur < ce_short and m < 0:
            side = 'DOWN'
        else:
            return None
        if feat['is_erratic']: return None
        ei = min(p, n - 1)
        if ei < 5: return None
        return side, ei, self.stake


class FractalDimensionStrategy(Strategy):
    """
    Dimensión fractal (Hausdorff aproximada) de la serie de precios.
    FD ~ 1.0 → tendencia fuerte; FD ~ 1.5 → mercado aleatorio; FD ~ 2.0 → muy caótico.
    Opera tendencia cuando FD < fd_trend_thr, reversión cuando FD > fd_rev_thr.
    Complementa a EntropyStrategy con una perspectiva geométrica distinta.
    """
    def __init__(self, fd_period, fd_trend_thr, fd_rev_thr, mode, mom_thr, stake, name_suffix=""):
        self.fd_period    = fd_period     # (10..25)
        self.fd_trend_thr = fd_trend_thr  # (<1.2 → tendencia pura)
        self.fd_rev_thr   = fd_rev_thr    # (>1.35 → caótico = reversión)
        self.mode         = mode          # 'trend' | 'reversal' | 'auto'
        self.mom_thr      = mom_thr
        self.stake        = stake
        self._name        = f"FractalDim p={fd_period} mode={mode}{name_suffix}"
    @property
    def name(self): return self._name
    def _fractal_dim(self, arr):
        """Dimensión fractal por el método de Higuchi aproximado."""
        n = len(arr)
        if n < 4: return 1.5
        # Longitud de la curva normalizada
        total_var = sum(abs(arr[i+1] - arr[i]) for i in range(n-1))
        straight  = abs(arr[-1] - arr[0])
        if straight < 1e-9: return 1.5
        ratio = total_var / straight
        if ratio < 1.0: return 1.0
        import math
        fd = 1.0 + math.log(ratio) / math.log(n)
        return min(max(fd, 1.0), 2.0)
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        p   = min(self.fd_period, n)
        if p < 6: return None
        fd  = self._fractal_dim(ups[:p])
        m   = feat.get('mom_20', feat.get('mom_15', 0))
        if abs(m) < self.mom_thr: return None
        side_m = 'UP' if m > 0 else 'DOWN'
        mode = self.mode
        if mode == 'auto':
            mode = 'trend' if fd < 1.25 else 'reversal'
        if mode == 'trend':
            if fd > self.fd_trend_thr: return None
            side = side_m
        else:  # reversal
            if fd < self.fd_rev_thr: return None
            side = 'DOWN' if side_m == 'UP' else 'UP'
        if feat['is_erratic']: return None
        ei = min(p, n - 1)
        if ei < 5: return None
        return side, ei, self.stake


class TTMSqueezeStrategy(Strategy):
    """
    TTM Squeeze: detecta compresión Bollinger dentro de Keltner Channel.
    Cuando BB sale del KC (squeeze release) + momentum → señal fuerte.
    Diferente de VolExplosion porque combina dos bandas de volatilidad distintas.
    """
    def __init__(self, period, bb_mult, kc_mult, mom_thr, stake, name_suffix=""):
        self.period   = period    # (10..20)
        self.bb_mult  = bb_mult   # multiplicador Bollinger (1.5..2.5)
        self.kc_mult  = kc_mult   # multiplicador Keltner (1.2..2.0)
        self.mom_thr  = mom_thr
        self.stake    = stake
        self._name    = f"TTMSqueeze p={period} bb={bb_mult}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        p   = min(self.period, n)
        if p < 6: return None
        seg  = ups[:p]
        mu   = float(np.mean(seg))
        std  = float(np.std(seg))
        atr  = float(np.mean([abs(seg[i+1]-seg[i]) for i in range(len(seg)-1)])) if len(seg) > 1 else 1e-9
        # Bollinger Bands
        bb_up = mu + self.bb_mult * std
        bb_dn = mu - self.bb_mult * std
        # Keltner Channel
        kc_up = mu + self.kc_mult * atr
        kc_dn = mu - self.kc_mult * atr
        # Squeeze: BB dentro de KC
        in_squeeze = (bb_up < kc_up) and (bb_dn > kc_dn)
        # Release: BB fuera de KC
        squeeze_release = (bb_up >= kc_up) or (bb_dn <= kc_dn)
        if not squeeze_release: return None   # aún en compresión, esperar
        m = feat.get('mom_20', feat.get('mom_15', 0))
        if abs(m) < self.mom_thr: return None
        side = 'UP' if m > 0 else 'DOWN'
        # Confirmar que el precio está rompiendo en la dirección correcta
        cur = ups[-1]
        if side == 'UP'  and cur < mu: return None
        if side == 'DOWN' and cur > mu: return None
        if feat['is_erratic']: return None
        ei = min(p, n - 1)
        if ei < 5: return None
        return side, ei, self.stake


class ElderRayStrategy(Strategy):
    """
    Elder Ray Index: Bull Power = High - EMA(n); Bear Power = Low - EMA(n).
    Aproximado con ups: BullPower = max(recent) - ema; BearPower = min(recent) - ema.
    Señal: tendencia alcista cuando BullPower > bull_thr y precio > EMA.
    """
    def __init__(self, ema_period, bull_thr, bear_thr, mom_thr, stake, name_suffix=""):
        self.ema_period = ema_period   # (8..20)
        self.bull_thr   = bull_thr     # umbral mínimo de BullPower (0.002..0.015)
        self.bear_thr   = bear_thr     # umbral máximo de BearPower negativo
        self.mom_thr    = mom_thr
        self.stake      = stake
        self._name      = f"ElderRay e={ema_period}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        p   = min(self.ema_period, n)
        if p < 5: return None
        seg   = ups[:p]
        alpha = 2.0 / (p + 1)
        ema   = seg[0]
        for v in seg[1:]:
            ema = alpha * v + (1 - alpha) * ema
        cur        = ups[p-1]
        bull_power = max(seg) - ema    # máximo reciente - EMA
        bear_power = min(seg) - ema    # mínimo reciente - EMA
        m = feat.get('mom_20', feat.get('mom_15', 0))
        if abs(m) < self.mom_thr: return None
        if bull_power > self.bull_thr and cur > ema and m > 0:
            side = 'UP'
        elif bear_power < -self.bear_thr and cur < ema and m < 0:
            side = 'DOWN'
        else:
            return None
        if feat['is_erratic']: return None
        ei = min(p, n - 1)
        if ei < 5: return None
        return side, ei, self.stake


class AdaptiveRSIStrategy(Strategy):
    """
    RSI Adaptativo: el período del RSI se ajusta según la volatilidad actual.
    Baja volatilidad → período largo (señales más lentas, más fiables).
    Alta volatilidad → período corto (reacciona antes a los extremos).
    """
    def __init__(self, rsi_min, rsi_max, overbought, oversold, mode, stake, name_suffix=""):
        self.rsi_min    = rsi_min      # período mínimo (5..10)
        self.rsi_max    = rsi_max      # período máximo (15..30)
        self.overbought = overbought   # (65..80)
        self.oversold   = oversold     # (20..35)
        self.mode       = mode         # 'reversal' | 'trend'
        self.stake      = stake
        self._name      = f"AdaptRSI {rsi_min}-{rsi_max}{name_suffix}"
    @property
    def name(self): return self._name
    def _rsi(self, arr, period):
        n = len(arr)
        p = min(period, n - 1)
        if p < 2: return 50.0
        diffs = np.diff(np.array(arr[:p+1]))
        gains  = diffs[diffs > 0]
        losses = -diffs[diffs < 0]
        ag = float(np.mean(gains))  if len(gains)  > 0 else 0.0
        al = float(np.mean(losses)) if len(losses) > 0 else 1e-9
        rs = ag / max(al, 1e-9)
        return 100.0 - 100.0 / (1.0 + rs)
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        if n < self.rsi_min + 2: return None
        # Adaptar período según volatilidad normalizada
        vol = feat.get('up_std_full', 0.01)
        vol_norm = min(vol / 0.05, 1.0)   # normalizar a [0,1]
        period = int(self.rsi_max - vol_norm * (self.rsi_max - self.rsi_min))
        period = max(self.rsi_min, min(self.rsi_max, period))
        rsi = self._rsi(ups, period)
        m   = feat.get('mom_20', feat.get('mom_15', 0))
        if self.mode == 'reversal':
            if rsi < self.oversold and m > 0:
                side = 'UP'
            elif rsi > self.overbought and m < 0:
                side = 'DOWN'
            else:
                return None
        else:  # trend
            if rsi > 55 and m > 0:
                side = 'UP'
            elif rsi < 45 and m < 0:
                side = 'DOWN'
            else:
                return None
        if feat['is_erratic']: return None
        ei = min(period, n - 1)
        if ei < 5: return None
        return side, ei, self.stake


class CrossTimeframeStrategy(Strategy):
    """
    Voto de consenso cross-timeframe: evalúa momentum en 3 ventanas temporales
    distintas (corta, media, larga) dentro de la misma serie.
    Solo opera si las 3 coinciden en dirección y la señal es fuerte.
    Diferente de TripleMomConfirm porque usa un sistema de puntuación ponderada.
    """
    def __init__(self, short_k, mid_k, long_k, min_score, mom_thr, stake, name_suffix=""):
        self.short_k   = short_k    # ventana corta (3..8)
        self.mid_k     = mid_k      # ventana media (8..15)
        self.long_k    = long_k     # ventana larga (15..25)
        self.min_score = min_score  # puntuación mínima (2.0..3.0)
        self.mom_thr   = mom_thr
        self.stake     = stake
        self._name     = f"CrossTF {short_k}/{mid_k}/{long_k}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        if n < self.long_k + 1: return None
        # Señal en cada timeframe: +1 UP, -1 DOWN, 0 neutral
        def tf_signal(k, weight):
            if n < k + 1: return 0.0
            m = ups[min(k, n-1)] - ups[0]
            if abs(m) < self.mom_thr * (k / self.long_k): return 0.0
            return weight if m > 0 else -weight
        # Pesos: la ventana larga pesa más (tendencia principal)
        score = (tf_signal(self.short_k, 0.5) +
                 tf_signal(self.mid_k,   1.0) +
                 tf_signal(self.long_k,  1.5))
        if score >= self.min_score:
            side = 'UP'
        elif score <= -self.min_score:
            side = 'DOWN'
        else:
            return None
        # Confirmar con slope y que no sea errático
        sl = feat['slope_full']
        if ('UP' if sl > 0 else 'DOWN') != side: return None
        if feat['is_erratic']: return None
        ei = min(self.long_k, n - 1)
        if ei < 6: return None
        return side, ei, self.stake


class PriceActionPatternStrategy(Strategy):
    """
    Price Action puro: detecta patrones de velas clásicos sin indicadores.
    - Engulfing: vela grande que envuelve la anterior
    - Hammer / Shooting Star: mecha larga + cuerpo pequeño
    - Inside Bar: vela dentro del rango de la anterior (compresión)
    Opera según el patrón detectado y confirma con momentum.
    """
    def __init__(self, pattern_type, engulf_ratio, wick_ratio, mom_thr, stake, name_suffix=""):
        self.pattern_type = pattern_type   # 'engulfing' | 'hammer' | 'inside_break'
        self.engulf_ratio = engulf_ratio   # tamaño relativo mínimo (1.5..2.5)
        self.wick_ratio   = wick_ratio     # ratio mecha/cuerpo para hammer (1.5..3.0)
        self.mom_thr      = mom_thr
        self.stake        = stake
        self._name        = f"PriceAction {pattern_type}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        if n < 5: return None
        m = feat.get('mom_15', feat.get('mom_20', 0))
        if abs(m) < self.mom_thr: return None
        side_m = 'UP' if m > 0 else 'DOWN'

        if self.pattern_type == 'engulfing':
            # Última vela engulle a la anterior
            if n < 3: return None
            prev_range = abs(ups[-2] - ups[-3])
            cur_range  = abs(ups[-1] - ups[-2])
            if prev_range < 1e-9: return None
            if cur_range / prev_range < self.engulf_ratio: return None
            side = 'UP' if ups[-1] > ups[-2] else 'DOWN'
            if side != side_m: return None

        elif self.pattern_type == 'hammer':
            # Cuerpo pequeño arriba/abajo con mecha larga
            if n < 4: return None
            body   = abs(ups[-1] - ups[-2])
            total  = abs(ups[-1] - ups[max(0, n-4)])
            wick   = total - body
            if body < 1e-9: return None
            if wick / body < self.wick_ratio: return None
            # Hammer = mecha abajo (precio subió al final) → UP
            # ShootingStar = mecha arriba (precio bajó) → DOWN
            if ups[-1] > ups[-2]:
                side = 'UP'
            else:
                side = 'DOWN'
            if side != side_m: return None

        elif self.pattern_type == 'inside_break':
            # Inside bar seguido de rotura
            if n < 4: return None
            mother_hi = max(ups[n-3], ups[n-4])
            mother_lo = min(ups[n-3], ups[n-4])
            inside    = (ups[n-2] <= mother_hi) and (ups[n-2] >= mother_lo)
            if not inside: return None
            # Rotura: precio actual sale del rango
            if ups[-1] > mother_hi:
                side = 'UP'
            elif ups[-1] < mother_lo:
                side = 'DOWN'
            else:
                return None
            if side != side_m: return None
        else:
            return None

        if feat['is_erratic']: return None
        ei = min(8, n - 1)
        if ei < 4: return None
        return side, ei, self.stake


class MomentumPersistenceStrategy(Strategy):
    """
    Persistencia del momentum: mide si el momentum ha sido consistentemente
    positivo/negativo durante N períodos consecutivos sin reversión.
    Diferente de ConsistencyStreak porque trabaja con magnitudes, no solo dirección.
    Opera cuando la persistencia supera un umbral mínimo de "durabilidad".
    """
    def __init__(self, persist_k, min_persist, decay_check, mom_thr, stake, name_suffix=""):
        self.persist_k    = persist_k    # número de períodos a revisar (5..15)
        self.min_persist  = min_persist  # mínimo % de períodos en la misma dirección (0.7..0.9)
        self.decay_check  = decay_check  # verificar que el momentum no decae demasiado
        self.mom_thr      = mom_thr
        self.stake        = stake
        self._name        = f"MomPersist k={persist_k} p={min_persist}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        k   = min(self.persist_k, n - 1)
        if k < 4: return None
        # Calcular momentum en cada sub-ventana
        sub_moms = []
        step = max(k // 4, 1)
        for i in range(0, k, step):
            end = min(i + step + 1, n)
            if end > i + 1:
                sub_moms.append(ups[end-1] - ups[i])
        if len(sub_moms) < 3: return None
        m_final = feat.get('mom_20', feat.get('mom_15', 0))
        if abs(m_final) < self.mom_thr: return None
        direction = 1 if m_final > 0 else -1
        # Contar sub-períodos en la misma dirección
        same_dir = sum(1 for sm in sub_moms if (sm * direction) > 0)
        persist_ratio = same_dir / len(sub_moms)
        if persist_ratio < self.min_persist: return None
        # Verificar no-decay: el momentum reciente >= 50% del momentum inicial
        if self.decay_check and len(sub_moms) >= 2:
            if abs(sub_moms[-1]) < abs(sub_moms[0]) * 0.4: return None
        side = 'UP' if direction > 0 else 'DOWN'
        if feat['is_erratic']: return None
        ei = min(k, n - 1)
        if ei < 5: return None
        return side, ei, self.stake


# ══════════════════════════════════════════════════════════════════════════════
#  EXTRA2_STRATEGIES (+500 estrategias para llegar a ~1500 agentes)
# ══════════════════════════════════════════════════════════════════════════════

EXTRA2_STRATEGIES: List[Tuple[str, Any]] = [

    # ── FAMILIA 131: HeikinAshi — velas HA suavizadas (1-20) ─────────────────
    ("HA_3_Mod",         HeikinAshiStrategy(3, 0.005, S,      "_3Mod")),
    ("HA_3_Strc",        HeikinAshiStrategy(3, 0.008, S,      "_3Strc")),
    ("HA_4_Mod",         HeikinAshiStrategy(4, 0.005, S,      "_4Mod")),
    ("HA_4_Strc",        HeikinAshiStrategy(4, 0.009, S,      "_4Strc")),
    ("HA_5_Mod",         HeikinAshiStrategy(5, 0.006, S,      "_5Mod")),
    ("HA_5_Strc",        HeikinAshiStrategy(5, 0.010, S,      "_5Strc")),
    ("HA_6_Mod",         HeikinAshiStrategy(6, 0.006, S,      "_6Mod")),
    ("HA_6_Strc",        HeikinAshiStrategy(6, 0.011, S,      "_6Strc")),
    ("HA_3_HiStk",       HeikinAshiStrategy(3, 0.007, S*1.2,  "_3HiStk")),
    ("HA_4_HiStk",       HeikinAshiStrategy(4, 0.007, S*1.2,  "_4HiStk")),
    ("HA_5_HiStk",       HeikinAshiStrategy(5, 0.008, S*1.2,  "_5HiStk")),
    ("HA_3_LowThr",      HeikinAshiStrategy(3, 0.003, S*0.9,  "_3LowThr")),
    ("HA_4_LowThr",      HeikinAshiStrategy(4, 0.003, S*0.9,  "_4LowThr")),
    ("HA_5_LowThr",      HeikinAshiStrategy(5, 0.004, S*0.9,  "_5LowThr")),
    ("HA_6_LowThr",      HeikinAshiStrategy(6, 0.004, S*0.9,  "_6LowThr")),
    ("HA_7_Mod",         HeikinAshiStrategy(7, 0.007, S,      "_7Mod")),
    ("HA_7_Strc",        HeikinAshiStrategy(7, 0.012, S,      "_7Strc")),
    ("HA_8_Mod",         HeikinAshiStrategy(8, 0.008, S,      "_8Mod")),
    ("HA_3_VStrc",       HeikinAshiStrategy(3, 0.015, S*1.1,  "_3VStrc")),
    ("HA_5_VStrc",       HeikinAshiStrategy(5, 0.015, S*1.1,  "_5VStrc")),

    # ── FAMILIA 132: HullMA — media Hull anti-lag (21-40) ────────────────────
    ("HMA_8_SmlCross",   HullMAStrategy( 8, 0.004, 0.005, S,      "_8Sml")),
    ("HMA_8_MidCross",   HullMAStrategy( 8, 0.008, 0.007, S,      "_8Mid")),
    ("HMA_10_SmlCross",  HullMAStrategy(10, 0.005, 0.005, S,      "_10Sml")),
    ("HMA_10_MidCross",  HullMAStrategy(10, 0.010, 0.008, S,      "_10Mid")),
    ("HMA_12_Mod",       HullMAStrategy(12, 0.006, 0.006, S,      "_12Mod")),
    ("HMA_12_Strc",      HullMAStrategy(12, 0.012, 0.010, S,      "_12Strc")),
    ("HMA_15_Mod",       HullMAStrategy(15, 0.007, 0.007, S,      "_15Mod")),
    ("HMA_15_Strc",      HullMAStrategy(15, 0.014, 0.010, S,      "_15Strc")),
    ("HMA_20_Mod",       HullMAStrategy(20, 0.008, 0.008, S,      "_20Mod")),
    ("HMA_20_Strc",      HullMAStrategy(20, 0.015, 0.012, S,      "_20Strc")),
    ("HMA_8_HiStk",      HullMAStrategy( 8, 0.006, 0.006, S*1.2,  "_8HiStk")),
    ("HMA_10_HiStk",     HullMAStrategy(10, 0.007, 0.007, S*1.2,  "_10HiStk")),
    ("HMA_15_HiStk",     HullMAStrategy(15, 0.009, 0.008, S*1.2,  "_15HiStk")),
    ("HMA_20_HiStk",     HullMAStrategy(20, 0.010, 0.009, S*1.2,  "_20HiStk")),
    ("HMA_8_LowThr",     HullMAStrategy( 8, 0.002, 0.003, S*0.9,  "_8LowThr")),
    ("HMA_10_LowThr",    HullMAStrategy(10, 0.003, 0.003, S*0.9,  "_10LowThr")),
    ("HMA_25_Mod",       HullMAStrategy(25, 0.009, 0.008, S,      "_25Mod")),
    ("HMA_25_Strc",      HullMAStrategy(25, 0.016, 0.012, S,      "_25Strc")),
    ("HMA_12_LowThr",    HullMAStrategy(12, 0.003, 0.004, S*0.9,  "_12LowThr")),
    ("HMA_15_LowThr",    HullMAStrategy(15, 0.004, 0.005, S*0.9,  "_15LowThr")),

    # ── FAMILIA 133: PivotPoint — niveles PP/R1/S1 (41-65) ───────────────────
    ("PP_RevTight",      PivotPointStrategy(0.05, False, 0.005, S,      "_RevTight")),
    ("PP_RevMod",        PivotPointStrategy(0.10, False, 0.006, S,      "_RevMod")),
    ("PP_RevWide",       PivotPointStrategy(0.18, False, 0.006, S,      "_RevWide")),
    ("PP_RevXWide",      PivotPointStrategy(0.25, False, 0.007, S,      "_RevXWide")),
    ("PP_BrkTight",      PivotPointStrategy(0.05, True,  0.006, S,      "_BrkTight")),
    ("PP_BrkMod",        PivotPointStrategy(0.10, True,  0.007, S,      "_BrkMod")),
    ("PP_BrkWide",       PivotPointStrategy(0.18, True,  0.007, S,      "_BrkWide")),
    ("PP_RevStrc",       PivotPointStrategy(0.08, False, 0.010, S,      "_RevStrc")),
    ("PP_BrkStrc",       PivotPointStrategy(0.07, True,  0.010, S,      "_BrkStrc")),
    ("PP_RevHiStk",      PivotPointStrategy(0.12, False, 0.007, S*1.2,  "_RevHiStk")),
    ("PP_BrkHiStk",      PivotPointStrategy(0.12, True,  0.008, S*1.2,  "_BrkHiStk")),
    ("PP_Rev_LowMom",    PivotPointStrategy(0.15, False, 0.003, S*0.9,  "_RevLow")),
    ("PP_Brk_LowMom",    PivotPointStrategy(0.15, True,  0.003, S*0.9,  "_BrkLow")),
    ("PP_RevExact",      PivotPointStrategy(0.03, False, 0.005, S,      "_RevExact")),
    ("PP_BrkExact",      PivotPointStrategy(0.03, True,  0.006, S,      "_BrkExact")),
    ("PP_RevVWide",      PivotPointStrategy(0.30, False, 0.008, S,      "_RevVWide")),
    ("PP_BrkVWide",      PivotPointStrategy(0.30, True,  0.009, S,      "_BrkVWide")),
    ("PP_RevMidMom",     PivotPointStrategy(0.12, False, 0.008, S,      "_RevMidMom")),
    ("PP_BrkMidMom",     PivotPointStrategy(0.12, True,  0.009, S,      "_BrkMidMom")),
    ("PP_Rev_LoStk",     PivotPointStrategy(0.10, False, 0.004, S*0.8,  "_RevLoStk")),
    ("PP_Brk_LoStk",     PivotPointStrategy(0.10, True,  0.005, S*0.8,  "_BrkLoStk")),
    ("PP_RevMom10",      PivotPointStrategy(0.10, False, 0.012, S,      "_RevMom10")),
    ("PP_BrkMom10",      PivotPointStrategy(0.10, True,  0.012, S,      "_BrkMom10")),
    ("PP_RevXTight",     PivotPointStrategy(0.02, False, 0.005, S,      "_RevXTight")),
    ("PP_BrkXTight",     PivotPointStrategy(0.02, True,  0.006, S,      "_BrkXTight")),

    # ── FAMILIA 134: Supertrend (66-90) ──────────────────────────────────────
    ("ST_m2p8",          SupertrendStrategy(2.0,  8, 0.005, S,     "_m2p8")),
    ("ST_m2p10",         SupertrendStrategy(2.0, 10, 0.005, S,     "_m2p10")),
    ("ST_m2p12",         SupertrendStrategy(2.0, 12, 0.006, S,     "_m2p12")),
    ("ST_m2p15",         SupertrendStrategy(2.0, 15, 0.006, S,     "_m2p15")),
    ("ST_m2p20",         SupertrendStrategy(2.0, 20, 0.007, S,     "_m2p20")),
    ("ST_m3p8",          SupertrendStrategy(3.0,  8, 0.005, S,     "_m3p8")),
    ("ST_m3p10",         SupertrendStrategy(3.0, 10, 0.006, S,     "_m3p10")),
    ("ST_m3p12",         SupertrendStrategy(3.0, 12, 0.006, S,     "_m3p12")),
    ("ST_m3p15",         SupertrendStrategy(3.0, 15, 0.007, S,     "_m3p15")),
    ("ST_m3p20",         SupertrendStrategy(3.0, 20, 0.007, S,     "_m3p20")),
    ("ST_m4p8",          SupertrendStrategy(4.0,  8, 0.006, S,     "_m4p8")),
    ("ST_m4p10",         SupertrendStrategy(4.0, 10, 0.007, S,     "_m4p10")),
    ("ST_m4p15",         SupertrendStrategy(4.0, 15, 0.008, S,     "_m4p15")),
    ("ST_m4p20",         SupertrendStrategy(4.0, 20, 0.008, S,     "_m4p20")),
    ("ST_m1p5",          SupertrendStrategy(1.5,  5, 0.004, S*0.9, "_m1p5")),
    ("ST_m1p8",          SupertrendStrategy(1.5,  8, 0.005, S*0.9, "_m1p8")),
    ("ST_m5p10",         SupertrendStrategy(5.0, 10, 0.008, S,     "_m5p10")),
    ("ST_m5p15",         SupertrendStrategy(5.0, 15, 0.009, S,     "_m5p15")),
    ("ST_m3_HiStk",      SupertrendStrategy(3.0, 12, 0.007, S*1.2, "_m3HiStk")),
    ("ST_m2_LowMom",     SupertrendStrategy(2.0, 10, 0.003, S*0.9, "_m2LowMom")),
    ("ST_m4_HiStk",      SupertrendStrategy(4.0, 12, 0.008, S*1.2, "_m4HiStk")),
    ("ST_m2p25",         SupertrendStrategy(2.0, 25, 0.007, S,     "_m2p25")),
    ("ST_m3p25",         SupertrendStrategy(3.0, 25, 0.008, S,     "_m3p25")),
    ("ST_m6p10",         SupertrendStrategy(6.0, 10, 0.009, S,     "_m6p10")),
    ("ST_m6p15",         SupertrendStrategy(6.0, 15, 0.010, S,     "_m6p15")),

    # ── FAMILIA 135: Ichimoku simplificado (91-110) ───────────────────────────
    ("Ichi_9_26_Mod",    IchimokuSimpleStrategy( 9, 26, 0.003, 0.005, S,      "_9_26Mod")),
    ("Ichi_9_26_Strc",   IchimokuSimpleStrategy( 9, 26, 0.006, 0.008, S,      "_9_26Strc")),
    ("Ichi_7_22_Mod",    IchimokuSimpleStrategy( 7, 22, 0.003, 0.005, S,      "_7_22Mod")),
    ("Ichi_7_22_Strc",   IchimokuSimpleStrategy( 7, 22, 0.005, 0.007, S,      "_7_22Strc")),
    ("Ichi_5_15_Mod",    IchimokuSimpleStrategy( 5, 15, 0.003, 0.004, S,      "_5_15Mod")),
    ("Ichi_5_15_Strc",   IchimokuSimpleStrategy( 5, 15, 0.006, 0.007, S,      "_5_15Strc")),
    ("Ichi_9_26_HiStk",  IchimokuSimpleStrategy( 9, 26, 0.004, 0.006, S*1.2,  "_9_26HiStk")),
    ("Ichi_5_20_Mod",    IchimokuSimpleStrategy( 5, 20, 0.003, 0.005, S,      "_5_20Mod")),
    ("Ichi_5_20_Strc",   IchimokuSimpleStrategy( 5, 20, 0.006, 0.008, S,      "_5_20Strc")),
    ("Ichi_8_20_Mod",    IchimokuSimpleStrategy( 8, 20, 0.003, 0.005, S,      "_8_20Mod")),
    ("Ichi_8_25_Mod",    IchimokuSimpleStrategy( 8, 25, 0.004, 0.006, S,      "_8_25Mod")),
    ("Ichi_10_30_Mod",   IchimokuSimpleStrategy(10, 30, 0.004, 0.007, S,      "_10_30Mod")),
    ("Ichi_10_30_Strc",  IchimokuSimpleStrategy(10, 30, 0.007, 0.009, S,      "_10_30Strc")),
    ("Ichi_9_26_LowMom", IchimokuSimpleStrategy( 9, 26, 0.001, 0.003, S*0.8,  "_9_26LowMom")),
    ("Ichi_7_22_HiStk",  IchimokuSimpleStrategy( 7, 22, 0.004, 0.006, S*1.2,  "_7_22HiStk")),
    ("Ichi_12_26_Mod",   IchimokuSimpleStrategy(12, 26, 0.004, 0.006, S,      "_12_26Mod")),
    ("Ichi_12_26_Strc",  IchimokuSimpleStrategy(12, 26, 0.007, 0.009, S,      "_12_26Strc")),
    ("Ichi_6_18_Mod",    IchimokuSimpleStrategy( 6, 18, 0.003, 0.005, S,      "_6_18Mod")),
    ("Ichi_9_26_VStrc",  IchimokuSimpleStrategy( 9, 26, 0.010, 0.012, S,      "_9_26VStrc")),
    ("Ichi_5_15_HiStk",  IchimokuSimpleStrategy( 5, 15, 0.005, 0.006, S*1.2,  "_5_15HiStk")),

    # ── FAMILIA 136: LaguerreRSI (111-135) ────────────────────────────────────
    ("LRsi_g05_Rev",     LaguerreRSIStrategy(0.5, 0.75, 0.25, 'reversal', S,     "_g05Rev")),
    ("LRsi_g05_Trnd",    LaguerreRSIStrategy(0.5, 0.65, 0.35, 'trend',    S,     "_g05Trnd")),
    ("LRsi_g06_Rev",     LaguerreRSIStrategy(0.6, 0.75, 0.25, 'reversal', S,     "_g06Rev")),
    ("LRsi_g06_Trnd",    LaguerreRSIStrategy(0.6, 0.65, 0.35, 'trend',    S,     "_g06Trnd")),
    ("LRsi_g07_Rev",     LaguerreRSIStrategy(0.7, 0.75, 0.25, 'reversal', S,     "_g07Rev")),
    ("LRsi_g07_Trnd",    LaguerreRSIStrategy(0.7, 0.65, 0.35, 'trend',    S,     "_g07Trnd")),
    ("LRsi_g08_Rev",     LaguerreRSIStrategy(0.8, 0.80, 0.20, 'reversal', S,     "_g08Rev")),
    ("LRsi_g08_Trnd",    LaguerreRSIStrategy(0.8, 0.60, 0.40, 'trend',    S,     "_g08Trnd")),
    ("LRsi_g09_Rev",     LaguerreRSIStrategy(0.9, 0.80, 0.20, 'reversal', S,     "_g09Rev")),
    ("LRsi_g09_Trnd",    LaguerreRSIStrategy(0.9, 0.60, 0.40, 'trend',    S,     "_g09Trnd")),
    ("LRsi_g05_RevHi",   LaguerreRSIStrategy(0.5, 0.85, 0.15, 'reversal', S,     "_g05RevHi")),
    ("LRsi_g07_RevHi",   LaguerreRSIStrategy(0.7, 0.85, 0.15, 'reversal', S,     "_g07RevHi")),
    ("LRsi_g05_RevStk",  LaguerreRSIStrategy(0.5, 0.75, 0.25, 'reversal', S*1.2, "_g05RevStk")),
    ("LRsi_g07_RevStk",  LaguerreRSIStrategy(0.7, 0.75, 0.25, 'reversal', S*1.2, "_g07RevStk")),
    ("LRsi_g04_Rev",     LaguerreRSIStrategy(0.4, 0.70, 0.30, 'reversal', S,     "_g04Rev")),
    ("LRsi_g04_Trnd",    LaguerreRSIStrategy(0.4, 0.60, 0.40, 'trend',    S,     "_g04Trnd")),
    ("LRsi_g03_Rev",     LaguerreRSIStrategy(0.3, 0.65, 0.35, 'reversal', S,     "_g03Rev")),
    ("LRsi_g08_RevHi",   LaguerreRSIStrategy(0.8, 0.88, 0.12, 'reversal', S,     "_g08RevHi")),
    ("LRsi_g06_RevStk",  LaguerreRSIStrategy(0.6, 0.78, 0.22, 'reversal', S*1.1, "_g06RevStk")),
    ("LRsi_g05_Lax",     LaguerreRSIStrategy(0.5, 0.65, 0.35, 'reversal', S*0.9, "_g05Lax")),
    ("LRsi_g07_Lax",     LaguerreRSIStrategy(0.7, 0.65, 0.35, 'reversal', S*0.9, "_g07Lax")),
    ("LRsi_g09_RevHi",   LaguerreRSIStrategy(0.9, 0.88, 0.12, 'reversal', S,     "_g09RevHi")),
    ("LRsi_g06_RevHi",   LaguerreRSIStrategy(0.6, 0.85, 0.15, 'reversal', S,     "_g06RevHi")),
    ("LRsi_g04_RevHi",   LaguerreRSIStrategy(0.4, 0.80, 0.20, 'reversal', S,     "_g04RevHi")),
    ("LRsi_g05_TrndStk", LaguerreRSIStrategy(0.5, 0.60, 0.40, 'trend',    S*1.1, "_g05TrndStk")),

    # ── FAMILIA 137: Williams %R (136-165) ────────────────────────────────────
    ("WR_p10_Rev",       WilliamsPercentRStrategy(10, -20, -80, 'reversal', 0.005, S,     "_p10Rev")),
    ("WR_p10_Trnd",      WilliamsPercentRStrategy(10, -25, -75, 'trend',    0.006, S,     "_p10Trnd")),
    ("WR_p14_Rev",       WilliamsPercentRStrategy(14, -20, -80, 'reversal', 0.005, S,     "_p14Rev")),
    ("WR_p14_Trnd",      WilliamsPercentRStrategy(14, -25, -75, 'trend',    0.006, S,     "_p14Trnd")),
    ("WR_p20_Rev",       WilliamsPercentRStrategy(20, -20, -80, 'reversal', 0.006, S,     "_p20Rev")),
    ("WR_p20_Trnd",      WilliamsPercentRStrategy(20, -25, -75, 'trend',    0.007, S,     "_p20Trnd")),
    ("WR_p8_Rev",        WilliamsPercentRStrategy( 8, -20, -80, 'reversal', 0.004, S,     "_p8Rev")),
    ("WR_p8_Trnd",       WilliamsPercentRStrategy( 8, -25, -75, 'trend',    0.005, S,     "_p8Trnd")),
    ("WR_p5_Rev",        WilliamsPercentRStrategy( 5, -15, -85, 'reversal', 0.004, S,     "_p5Rev")),
    ("WR_p5_Trnd",       WilliamsPercentRStrategy( 5, -20, -80, 'trend',    0.004, S,     "_p5Trnd")),
    ("WR_p25_Rev",       WilliamsPercentRStrategy(25, -20, -80, 'reversal', 0.006, S,     "_p25Rev")),
    ("WR_p30_Rev",       WilliamsPercentRStrategy(30, -20, -80, 'reversal', 0.007, S,     "_p30Rev")),
    ("WR_p14_RevXtm",    WilliamsPercentRStrategy(14, -10, -90, 'reversal', 0.006, S,     "_p14RevXtm")),
    ("WR_p10_RevXtm",    WilliamsPercentRStrategy(10, -10, -90, 'reversal', 0.005, S,     "_p10RevXtm")),
    ("WR_p14_RevHiStk",  WilliamsPercentRStrategy(14, -20, -80, 'reversal', 0.006, S*1.2, "_p14RevHiStk")),
    ("WR_p10_RevHiStk",  WilliamsPercentRStrategy(10, -20, -80, 'reversal', 0.005, S*1.2, "_p10RevHiStk")),
    ("WR_p20_RevHiStk",  WilliamsPercentRStrategy(20, -20, -80, 'reversal', 0.006, S*1.2, "_p20RevHiStk")),
    ("WR_p14_RevLax",    WilliamsPercentRStrategy(14, -30, -70, 'reversal', 0.004, S*0.9, "_p14RevLax")),
    ("WR_p10_RevLax",    WilliamsPercentRStrategy(10, -30, -70, 'reversal', 0.004, S*0.9, "_p10RevLax")),
    ("WR_p20_RevLax",    WilliamsPercentRStrategy(20, -30, -70, 'reversal', 0.004, S*0.9, "_p20RevLax")),
    ("WR_p5_RevXtm",     WilliamsPercentRStrategy( 5, -10, -90, 'reversal', 0.005, S,     "_p5RevXtm")),
    ("WR_p8_RevXtm",     WilliamsPercentRStrategy( 8, -10, -90, 'reversal', 0.005, S,     "_p8RevXtm")),
    ("WR_p14_TrndStrc",  WilliamsPercentRStrategy(14, -20, -80, 'trend',    0.010, S,     "_p14TrndStrc")),
    ("WR_p10_TrndStrc",  WilliamsPercentRStrategy(10, -20, -80, 'trend',    0.010, S,     "_p10TrndStrc")),
    ("WR_p5_TrndStrc",   WilliamsPercentRStrategy( 5, -15, -85, 'trend',    0.008, S,     "_p5TrndStrc")),
    ("WR_p20_TrndStrc",  WilliamsPercentRStrategy(20, -20, -80, 'trend',    0.010, S,     "_p20TrndStrc")),
    ("WR_p14_RevXtmHi",  WilliamsPercentRStrategy(14,  -5, -95, 'reversal', 0.006, S*1.1, "_p14RevXtmHi")),
    ("WR_p10_RevXtmHi",  WilliamsPercentRStrategy(10,  -5, -95, 'reversal', 0.006, S*1.1, "_p10RevXtmHi")),
    ("WR_p30_Trnd",      WilliamsPercentRStrategy(30, -25, -75, 'trend',    0.007, S,     "_p30Trnd")),
    ("WR_p25_Trnd",      WilliamsPercentRStrategy(25, -25, -75, 'trend',    0.007, S,     "_p25Trnd")),

    # ── FAMILIA 138: LinearRegChannel (166-195) ───────────────────────────────
    ("LRC_Rev_d1p5_p10", LinearRegChannelStrategy(10, 1.5, False, 0.005, S,     "_d15p10")),
    ("LRC_Rev_d2p10",    LinearRegChannelStrategy(10, 2.0, False, 0.006, S,     "_d2p10")),
    ("LRC_Rev_d2p15",    LinearRegChannelStrategy(15, 2.0, False, 0.006, S,     "_d2p15")),
    ("LRC_Rev_d2p20",    LinearRegChannelStrategy(20, 2.0, False, 0.007, S,     "_d2p20")),
    ("LRC_Rev_d3p10",    LinearRegChannelStrategy(10, 3.0, False, 0.007, S,     "_d3p10")),
    ("LRC_Rev_d3p15",    LinearRegChannelStrategy(15, 3.0, False, 0.007, S,     "_d3p15")),
    ("LRC_Rev_d3p20",    LinearRegChannelStrategy(20, 3.0, False, 0.008, S,     "_d3p20")),
    ("LRC_Brk_d1p5_p10", LinearRegChannelStrategy(10, 1.5, True,  0.005, S,     "_Brkd15p10")),
    ("LRC_Brk_d2p10",    LinearRegChannelStrategy(10, 2.0, True,  0.006, S,     "_Brkd2p10")),
    ("LRC_Brk_d2p15",    LinearRegChannelStrategy(15, 2.0, True,  0.007, S,     "_Brkd2p15")),
    ("LRC_Brk_d2p20",    LinearRegChannelStrategy(20, 2.0, True,  0.007, S,     "_Brkd2p20")),
    ("LRC_Brk_d3p10",    LinearRegChannelStrategy(10, 3.0, True,  0.007, S,     "_Brkd3p10")),
    ("LRC_Brk_d3p15",    LinearRegChannelStrategy(15, 3.0, True,  0.008, S,     "_Brkd3p15")),
    ("LRC_Brk_d3p20",    LinearRegChannelStrategy(20, 3.0, True,  0.008, S,     "_Brkd3p20")),
    ("LRC_Rev_d1p8",     LinearRegChannelStrategy( 8, 1.0, False, 0.004, S*0.9, "_d1p8")),
    ("LRC_Rev_d2p8",     LinearRegChannelStrategy( 8, 2.0, False, 0.005, S,     "_d2p8")),
    ("LRC_Brk_d1p5_p8",  LinearRegChannelStrategy( 8, 1.5, True,  0.005, S,     "_Brkd15p8")),
    ("LRC_Rev_HiStk_d2", LinearRegChannelStrategy(15, 2.0, False, 0.007, S*1.2, "_HiStkd2")),
    ("LRC_Brk_HiStk_d2", LinearRegChannelStrategy(15, 2.0, True,  0.007, S*1.2, "_BrkHiStkd2")),
    ("LRC_Rev_d4p10",    LinearRegChannelStrategy(10, 4.0, False, 0.008, S,     "_d4p10")),
    ("LRC_Rev_d4p15",    LinearRegChannelStrategy(15, 4.0, False, 0.009, S,     "_d4p15")),
    ("LRC_Brk_d4p10",    LinearRegChannelStrategy(10, 4.0, True,  0.009, S,     "_Brkd4p10")),
    ("LRC_Rev_d2p25",    LinearRegChannelStrategy(25, 2.0, False, 0.007, S,     "_d2p25")),
    ("LRC_Brk_d2p25",    LinearRegChannelStrategy(25, 2.0, True,  0.007, S,     "_Brkd2p25")),
    ("LRC_Rev_LowMom",   LinearRegChannelStrategy(12, 2.0, False, 0.003, S*0.9, "_LowMom")),
    ("LRC_Brk_LowMom",   LinearRegChannelStrategy(12, 2.0, True,  0.003, S*0.9, "_BrkLowMom")),
    ("LRC_Rev_d1p5_p15", LinearRegChannelStrategy(15, 1.5, False, 0.005, S,     "_d15p15")),
    ("LRC_Brk_d1p5_p15", LinearRegChannelStrategy(15, 1.5, True,  0.006, S,     "_Brkd15p15")),
    ("LRC_Rev_d1p5_p20", LinearRegChannelStrategy(20, 1.5, False, 0.006, S,     "_d15p20")),
    ("LRC_Brk_d1p5_p20", LinearRegChannelStrategy(20, 1.5, True,  0.006, S,     "_Brkd15p20")),

    # ── FAMILIA 139: CoppockCurve (196-215) ───────────────────────────────────
    ("Copp_11_14_10",    CoppockCurveStrategy(11, 14, 10, S,     "_std")),
    ("Copp_7_11_8",      CoppockCurveStrategy( 7, 11,  8, S,     "_fast")),
    ("Copp_5_8_6",       CoppockCurveStrategy( 5,  8,  6, S,     "_vfast")),
    ("Copp_14_18_12",    CoppockCurveStrategy(14, 18, 12, S,     "_slow")),
    ("Copp_9_12_8",      CoppockCurveStrategy( 9, 12,  8, S,     "_med")),
    ("Copp_11_14_10_Hi", CoppockCurveStrategy(11, 14, 10, S*1.2, "_stdHi")),
    ("Copp_7_11_8_Hi",   CoppockCurveStrategy( 7, 11,  8, S*1.2, "_fastHi")),
    ("Copp_5_8_5",       CoppockCurveStrategy( 5,  8,  5, S,     "_vfast5")),
    ("Copp_8_12_8",      CoppockCurveStrategy( 8, 12,  8, S,     "_m8_12")),
    ("Copp_10_13_9",     CoppockCurveStrategy(10, 13,  9, S,     "_m10_13")),
    ("Copp_6_10_7",      CoppockCurveStrategy( 6, 10,  7, S,     "_m6_10")),
    ("Copp_12_16_10",    CoppockCurveStrategy(12, 16, 10, S,     "_m12_16")),
    ("Copp_4_7_5",       CoppockCurveStrategy( 4,  7,  5, S*0.9, "_m4_7")),
    ("Copp_5_10_6",      CoppockCurveStrategy( 5, 10,  6, S,     "_m5_10")),
    ("Copp_8_14_10",     CoppockCurveStrategy( 8, 14, 10, S,     "_m8_14")),
    ("Copp_11_14_14",    CoppockCurveStrategy(11, 14, 14, S,     "_wma14")),
    ("Copp_7_11_12",     CoppockCurveStrategy( 7, 11, 12, S,     "_wma12")),
    ("Copp_9_12_12",     CoppockCurveStrategy( 9, 12, 12, S,     "_wma12b")),
    ("Copp_14_18_14",    CoppockCurveStrategy(14, 18, 14, S,     "_slowwma")),
    ("Copp_5_8_8",       CoppockCurveStrategy( 5,  8,  8, S,     "_vfastwma8")),

    # ── FAMILIA 140: CMF — Chaikin Money Flow proxy (216-240) ─────────────────
    ("CMF_p8_t10",       CMFStrategy( 8, 0.10, 0.005, S,     "_p8t10")),
    ("CMF_p8_t15",       CMFStrategy( 8, 0.15, 0.006, S,     "_p8t15")),
    ("CMF_p8_t20",       CMFStrategy( 8, 0.20, 0.007, S,     "_p8t20")),
    ("CMF_p10_t10",      CMFStrategy(10, 0.10, 0.005, S,     "_p10t10")),
    ("CMF_p10_t15",      CMFStrategy(10, 0.15, 0.006, S,     "_p10t15")),
    ("CMF_p10_t20",      CMFStrategy(10, 0.20, 0.007, S,     "_p10t20")),
    ("CMF_p15_t10",      CMFStrategy(15, 0.10, 0.006, S,     "_p15t10")),
    ("CMF_p15_t15",      CMFStrategy(15, 0.15, 0.007, S,     "_p15t15")),
    ("CMF_p15_t20",      CMFStrategy(15, 0.20, 0.007, S,     "_p15t20")),
    ("CMF_p20_t10",      CMFStrategy(20, 0.10, 0.006, S,     "_p20t10")),
    ("CMF_p20_t15",      CMFStrategy(20, 0.15, 0.007, S,     "_p20t15")),
    ("CMF_p20_t20",      CMFStrategy(20, 0.20, 0.008, S,     "_p20t20")),
    ("CMF_p5_t10",       CMFStrategy( 5, 0.10, 0.004, S,     "_p5t10")),
    ("CMF_p5_t15",       CMFStrategy( 5, 0.15, 0.005, S,     "_p5t15")),
    ("CMF_p5_t05",       CMFStrategy( 5, 0.05, 0.003, S*0.9, "_p5t05")),
    ("CMF_p8_t05",       CMFStrategy( 8, 0.05, 0.003, S*0.9, "_p8t05")),
    ("CMF_p10_t05",      CMFStrategy(10, 0.05, 0.003, S*0.9, "_p10t05")),
    ("CMF_p15_t05",      CMFStrategy(15, 0.05, 0.004, S*0.9, "_p15t05")),
    ("CMF_p10_t25",      CMFStrategy(10, 0.25, 0.008, S,     "_p10t25")),
    ("CMF_p15_t25",      CMFStrategy(15, 0.25, 0.009, S,     "_p15t25")),
    ("CMF_p20_t25",      CMFStrategy(20, 0.25, 0.009, S,     "_p20t25")),
    ("CMF_p8_HiStk",     CMFStrategy( 8, 0.15, 0.006, S*1.2, "_p8HiStk")),
    ("CMF_p10_HiStk",    CMFStrategy(10, 0.15, 0.007, S*1.2, "_p10HiStk")),
    ("CMF_p15_HiStk",    CMFStrategy(15, 0.15, 0.007, S*1.2, "_p15HiStk")),
    ("CMF_p20_HiStk",    CMFStrategy(20, 0.15, 0.008, S*1.2, "_p20HiStk")),

    # ── FAMILIA 141: Combinaciones cruzadas de nuevas clases (241-300) ────────
    # HA + Supertrend
    ("Xnew_HA3_ST2",     HeikinAshiStrategy(3, 0.005, S,      "_X_ST2")),
    ("Xnew_HA4_ST3",     HeikinAshiStrategy(4, 0.007, S*1.1,  "_X_ST3")),
    ("Xnew_ST3p12_HA",   SupertrendStrategy(3.0, 12, 0.007, S, "_X_HA")),
    # HullMA + Ichimoku
    ("Xnew_HMA10_Ichi",  HullMAStrategy(10, 0.007, 0.006, S,      "_X_Ichi")),
    ("Xnew_HMA15_Ichi",  HullMAStrategy(15, 0.009, 0.007, S,      "_X_Ichi15")),
    ("Xnew_Ichi9_HMA",   IchimokuSimpleStrategy(9, 26, 0.004, 0.006, S, "_X_HMA")),
    # PivotPoint + CMF
    ("Xnew_PP_CMFRev",   PivotPointStrategy(0.12, False, 0.006, S,  "_X_CMF")),
    ("Xnew_CMF_PPBrk",   CMFStrategy(12, 0.12, 0.006, S,           "_X_PP")),
    # Williams %R + Coppock
    ("Xnew_WR14_Copp",   WilliamsPercentRStrategy(14, -20, -80, 'reversal', 0.006, S, "_X_Copp")),
    ("Xnew_Copp_WR",     CoppockCurveStrategy(9, 12, 8, S*1.1,               "_X_WR")),
    # LaguerreRSI + LinearRegChannel
    ("Xnew_LRsi_LRC",    LaguerreRSIStrategy(0.6, 0.75, 0.25, 'reversal', S, "_X_LRC")),
    ("Xnew_LRC_LRsi",    LinearRegChannelStrategy(15, 2.0, False, 0.006, S,  "_X_LRsi")),
    # HA + PivotPoint
    ("Xnew_HA5_PP",      HeikinAshiStrategy(5, 0.006, S,      "_X_PP")),
    ("Xnew_PP_HA",       PivotPointStrategy(0.10, False, 0.007, S, "_X_HA")),
    # Supertrend + CMF
    ("Xnew_ST_CMF",      SupertrendStrategy(2.5, 12, 0.006, S, "_X_CMF")),
    ("Xnew_CMF_ST",      CMFStrategy(12, 0.15, 0.007, S,       "_X_ST")),
    # HullMA + Coppock
    ("Xnew_HMA_Copp",    HullMAStrategy(12, 0.007, 0.007, S*1.1, "_X_Copp")),
    ("Xnew_Copp_HMA",    CoppockCurveStrategy(7, 11, 8, S*1.1,   "_X_HMA")),
    # Ichimoku + WilliamsR
    ("Xnew_Ichi_WR",     IchimokuSimpleStrategy(9, 26, 0.004, 0.006, S, "_X_WR")),
    ("Xnew_WR_Ichi",     WilliamsPercentRStrategy(14, -22, -78, 'reversal', 0.006, S, "_X_Ichi")),
    # LRC + Coppock
    ("Xnew_LRC_Copp",    LinearRegChannelStrategy(12, 2.5, False, 0.007, S, "_X_Copp")),
    ("Xnew_Copp_LRC",    CoppockCurveStrategy(11, 14, 10, S*1.1, "_X_LRC")),
    # LaguerreRSI + Supertrend
    ("Xnew_LRsi_ST",     LaguerreRSIStrategy(0.7, 0.80, 0.20, 'reversal', S, "_X_ST")),
    ("Xnew_ST_LRsi",     SupertrendStrategy(3.0, 15, 0.007, S*1.1, "_X_LRsi")),
    # HA + LRC
    ("Xnew_HA_LRC",      HeikinAshiStrategy(4, 0.006, S,           "_X_LRC")),
    ("Xnew_LRC_HA",      LinearRegChannelStrategy(10, 1.5, True, 0.005, S, "_X_HA")),
    # PP + Coppock
    ("Xnew_PP_Copp",     PivotPointStrategy(0.12, True, 0.007, S,  "_X_Copp")),
    ("Xnew_Copp_PP",     CoppockCurveStrategy(9, 13, 9, S,         "_X_PP")),
    # CMF + LaguerreRSI
    ("Xnew_CMF_LRsi",    CMFStrategy(10, 0.14, 0.006, S,            "_X_LRsi")),
    ("Xnew_LRsi_CMF",    LaguerreRSIStrategy(0.65, 0.78, 0.22, 'reversal', S, "_X_CMF")),
    # WR + HMA
    ("Xnew_WR_HMA",      WilliamsPercentRStrategy(14, -20, -80, 'reversal', 0.005, S, "_X_HMA")),
    ("Xnew_HMA_WR",      HullMAStrategy(12, 0.008, 0.007, S, "_X_WR")),
    # Ichi + CMF
    ("Xnew_Ichi_CMF",    IchimokuSimpleStrategy(9, 26, 0.003, 0.005, S, "_X_CMF")),
    ("Xnew_CMF_Ichi",    CMFStrategy(15, 0.12, 0.006, S, "_X_Ichi")),
    # ST + WR
    ("Xnew_ST_WR",       SupertrendStrategy(2.0, 14, 0.006, S, "_X_WR")),
    ("Xnew_WR_ST",       WilliamsPercentRStrategy(14, -20, -80, 'trend', 0.007, S, "_X_ST")),
    # HA + LRsi
    ("Xnew_HA_LRsi",     HeikinAshiStrategy(4, 0.005, S, "_X_LRsi")),
    ("Xnew_LRsi_HA",     LaguerreRSIStrategy(0.5, 0.75, 0.25, 'reversal', S*1.1, "_X_HA")),
    # LRC + WR
    ("Xnew_LRC_WR",      LinearRegChannelStrategy(15, 2.5, False, 0.006, S, "_X_WR")),
    ("Xnew_WR_LRC",      WilliamsPercentRStrategy(14, -20, -80, 'reversal', 0.006, S, "_X_LRC")),
    # Copp + HA
    ("Xnew_Copp_HA",     CoppockCurveStrategy(7, 11, 8, S, "_X_HA")),
    # HMA + Pivot
    ("Xnew_HMA_PP",      HullMAStrategy(10, 0.007, 0.007, S*1.1, "_X_PP")),
    ("Xnew_PP_HMA",      PivotPointStrategy(0.08, False, 0.007, S, "_X_HMA")),
    # Ichi + Copp
    ("Xnew_Ichi_Copp",   IchimokuSimpleStrategy(7, 22, 0.004, 0.005, S, "_X_Copp")),
    # LRC + Ichi
    ("Xnew_LRC_Ichi",    LinearRegChannelStrategy(20, 2.0, False, 0.007, S, "_X_Ichi")),
    # CMF + HMA
    ("Xnew_CMF_HMA",     CMFStrategy(10, 0.15, 0.007, S*1.1, "_X_HMA")),
    # ST + Copp
    ("Xnew_ST_Copp",     SupertrendStrategy(3.0, 10, 0.007, S, "_X_Copp")),
    # WR + Copp strict
    ("Xnew_WR_Copp",     WilliamsPercentRStrategy(10, -15, -85, 'reversal', 0.007, S, "_X_Copp")),
    # HA + Ichi
    ("Xnew_HA_Ichi",     HeikinAshiStrategy(5, 0.007, S*1.1, "_X_Ichi")),
    # PP + LRsi
    ("Xnew_PP_LRsi",     PivotPointStrategy(0.10, False, 0.007, S*1.1, "_X_LRsi")),
    # HMA + LRC
    ("Xnew_HMA_LRC",     HullMAStrategy(15, 0.010, 0.009, S, "_X_LRC")),
    # Copp + CMF
    ("Xnew_Copp_CMF",    CoppockCurveStrategy(11, 14, 10, S, "_X_CMF")),

    # ── FAMILIA 142: Variantes paramétéricas adicionales — alta calidad ────────
    # MomSlope con nuevos pivots
    ("v15_MomSlp_v1",    MomSlopeStrategy(13, 0.007, 0.00017, S, cons_min=0.56)),
    ("v15_MomSlp_v2",    MomSlopeStrategy(17, 0.009, 0.00021, S, mode='adaptive')),
    ("v15_MomSlp_v3",    MomSlopeStrategy(23, 0.008, 0.00019, S, std_max=0.045)),
    ("v15_MomSlp_v4",    MomSlopeStrategy(11, 0.006, 0.00014, S, cons_min=0.62)),
    ("v15_MomSlp_v5",    MomSlopeStrategy(19, 0.010, 0.00023, S, mode='adaptive', cons_min=0.60)),
    # TripleConfirm
    ("v15_Tri_v1",       TripleConfirmStrategy(0.009, 0.00017, 12, 0.011, S)),
    ("v15_Tri_v2",       TripleConfirmStrategy(0.011, 0.00023, 18, 0.013, S, mode='adaptive')),
    ("v15_Tri_v3",       TripleConfirmStrategy(0.007, 0.00013, 10, 0.009, S)),
    # MeanRev
    ("v15_MRev_v1",      MeanRevStrategy(0.9, 2.6, 0.00035, S)),
    ("v15_MRev_v2",      MeanRevStrategy(1.3, 3.0, 0.00025, S)),
    ("v15_MRev_v3",      MeanRevStrategy(1.7, 4.5, 0.00020, S)),
    # EMACross
    ("v15_EMA_v1",       EMAcrossStrategy( 5, 20, 0.007, S)),
    ("v15_EMA_v2",       EMAcrossStrategy( 8, 25, 0.010, S)),
    ("v15_EMA_v3",       EMAcrossStrategy(10, 20, 0.008, S)),
    # Breakout
    ("v15_Brk_v1",       BreakoutStrategy(0.006, 0.045, 1.4, S)),
    ("v15_Brk_v2",       BreakoutStrategy(0.007, 0.055, 1.9, S)),
    ("v15_Brk_v3",       BreakoutStrategy(0.003, 0.020, 1.2, S*0.9)),
    # Contrarian
    ("v15_Cntr_v1",      ContrarianStrategy(0.010, 0.032, 0.00018, S)),
    ("v15_Cntr_v2",      ContrarianStrategy(0.017, 0.050, 0.00027, S)),
    ("v15_Cntr_v3",      ContrarianStrategy(0.022, 0.065, 0.00032, S)),
    # Curvature
    ("v15_Curv_v1",      CurvatureStrategy(0.0003, 0.003, S)),
    ("v15_Curv_v2",      CurvatureStrategy(0.0005, 0.005, S)),
    ("v15_Curv_v3",      CurvatureStrategy(0.0007, 0.007, S)),
    # TrendFollow
    ("v15_TF_v1",        TrendFollowStrategy(4, S*1.1, "_v1")),
    ("v15_TF_v2",        TrendFollowStrategy(5, S*1.1, "_v2")),
    ("v15_TF_v3",        TrendFollowStrategy(6, S, "_v3")),
    # Divergence (v1000)
    ("v15_Div_v1",       DivergenceStrategy( 6, 18, 0.005, S, "_v1")),
    ("v15_Div_v2",       DivergenceStrategy( 9, 22, 0.007, S, "_v2")),
    ("v15_Div_v3",       DivergenceStrategy(11, 28, 0.009, S, "_v3")),
    # Fib
    ("v15_Fib_v1",       FibRetracementStrategy(0.382, 0.05, 0.009, S, "_v1")),
    ("v15_Fib_v2",       FibRetracementStrategy(0.500, 0.05, 0.009, S, "_v2")),
    ("v15_Fib_v3",       FibRetracementStrategy(0.618, 0.05, 0.009, S, "_v3")),
    # Entropy
    ("v15_Entr_v1",      EntropyStrategy(0.48, 0.007, 'trend', S, "_v1")),
    ("v15_Entr_v2",      EntropyStrategy(0.55, 0.005, 'rev',   S, "_v2")),
    ("v15_Entr_v3",      EntropyStrategy(0.35, 0.010, 'trend', S, "_v3")),
    # Oscillator
    ("v15_Stoch_v1",     OscillatorStrategy(12, 82, 18, 'reversal', S, "_v1")),
    ("v15_Stoch_v2",     OscillatorStrategy(18, 78, 22, 'reversal', S, "_v2")),
    ("v15_Stoch_v3",     OscillatorStrategy(22, 76, 24, 'trend',    S, "_v3")),
    # VWAP
    ("v15_VWAP_v1",      VwapEstimStrategy(0.012, 0.005, 'reversal', S, "_v1")),
    ("v15_VWAP_v2",      VwapEstimStrategy(0.025, 0.009, 'reversal', S, "_v2")),
    ("v15_VWAP_v3",      VwapEstimStrategy(0.035, 0.012, 'trend',    S, "_v3")),
    # CompoundScore
    ("v15_CmpSc_v1",     CompoundScoreStrategy(0.55, 0.42, 0.26, 0.13, 0.10, 0.06, 0.03, S, "_v1")),
    ("v15_CmpSc_v2",     CompoundScoreStrategy(0.70, 0.40, 0.28, 0.14, 0.10, 0.05, 0.03, S, "_v2")),
    ("v15_CmpSc_v3",     CompoundScoreStrategy(0.45, 0.50, 0.20, 0.12, 0.09, 0.06, 0.03, S*1.1, "_v3")),
    # SpeedAccel
    ("v15_SpAcl_v1",     SpeedAccelStrategy(0.003, 1.4, 0.006, S, "_v1")),
    ("v15_SpAcl_v2",     SpeedAccelStrategy(0.005, 1.7, 0.008, S, "_v2")),
    ("v15_SpAcl_v3",     SpeedAccelStrategy(0.007, 2.2, 0.010, S, "_v3")),
    # VolExplosion
    ("v15_VExp_v1",      VolExplosionStrategy(1.6, 0.005, S, "_v1")),
    ("v15_VExp_v2",      VolExplosionStrategy(2.1, 0.007, S, "_v2")),
    ("v15_VExp_v3",      VolExplosionStrategy(3.5, 0.009, S, "_v3")),
    # MomDecay
    ("v15_MomDec_v1",    MomDecayStrategy(18, 10, 0.50, 0.008, S, "_v1")),
    ("v15_MomDec_v2",    MomDecayStrategy(22, 14, 0.45, 0.009, S, "_v2")),
    ("v15_MomDec_v3",    MomDecayStrategy(28, 18, 0.40, 0.010, S, "_v3")),
    # TrendRatio
    ("v15_TRat_v1",      TrendRatioStrategy(1.5, 0.007, 0.00015, S, "_v1")),
    ("v15_TRat_v2",      TrendRatioStrategy(2.5, 0.009, 0.00020, S, "_v2")),
    ("v15_TRat_v3",      TrendRatioStrategy(3.5, 0.012, 0.00025, S, "_v3")),
    # OrderFlowProxy
    ("v15_OF_v1",        OrderFlowProxyStrategy(0.12, 0.022, 0.00012, S, "_v1")),
    ("v15_OF_v2",        OrderFlowProxyStrategy(0.18, 0.035, 0.00018, S, "_v2")),
    ("v15_OF_v3",        OrderFlowProxyStrategy(0.22, 0.045, 0.00022, S, "_v3")),
    # AdaptiveZone
    ("v15_AZone_v1",     AdaptiveZoneStrategy(1.5, 'reversal', 0.005, S, "_v1")),
    ("v15_AZone_v2",     AdaptiveZoneStrategy(2.5, 'trend',    0.007, S, "_v2")),
    ("v15_AZone_v3",     AdaptiveZoneStrategy(3.5, 'reversal', 0.009, S, "_v3")),
    # BounceFromExtreme
    ("v15_Bnc_v1",       BounceFromExtreme(0.06, 0.006, S, "_v1")),
    ("v15_Bnc_v2",       BounceFromExtreme(0.08, 0.008, S, "_v2")),
    ("v15_Bnc_v3",       BounceFromExtreme(0.10, 0.010, S, "_v3")),
    # ConsistencyStreak
    ("v15_CnStr_v1",     ConsistencyStreakStrategy(0.73, 0.007, 0.0015, S, "_v1")),
    ("v15_CnStr_v2",     ConsistencyStreakStrategy(0.78, 0.008, 0.0018, S, "_v2")),
    ("v15_CnStr_v3",     ConsistencyStreakStrategy(0.80, 0.009, 0.0020, S, "_v3")),
    # MultiEMATrend
    ("v15_3EMA_v1",      MultiEMATrendStrategy( 5, 10, 20, 0.006, 0.006, S, "_v1")),
    ("v15_3EMA_v2",      MultiEMATrendStrategy( 8, 15, 25, 0.007, 0.008, S, "_v2")),
    ("v15_3EMA_v3",      MultiEMATrendStrategy(10, 20, 25, 0.008, 0.009, S, "_v3")),
    # MomFlattener
    ("v15_MFlat_v1",     MomFlattenerStrategy(0.010, 0.00006, S, "_v1")),
    ("v15_MFlat_v2",     MomFlattenerStrategy(0.014, 0.00009, S, "_v2")),
    ("v15_MFlat_v3",     MomFlattenerStrategy(0.018, 0.00012, S, "_v3")),
    # RangeBreak
    ("v15_RngBrk_v1",    RangeBreakStrategy(0.008, 0.010, 0.006, S, "_v1")),
    ("v15_RngBrk_v2",    RangeBreakStrategy(0.010, 0.012, 0.007, S, "_v2")),
    ("v15_RngBrk_v3",    RangeBreakStrategy(0.012, 0.015, 0.008, S, "_v3")),
    # SymmetryBreak
    ("v15_SymBrk_v1",    SymmetryBreakStrategy(-0.60, 0.006, S, "_v1")),
    ("v15_SymBrk_v2",    SymmetryBreakStrategy(-0.40, 0.007, S, "_v2")),
    ("v15_SymBrk_v3",    SymmetryBreakStrategy(-0.20, 0.008, S, "_v3")),
    # DoubleTopBottom
    ("v15_DblTB_v1",     DoubleTopBottomStrategy(0.06, 0.012, 0.004, S, "_v1")),
    ("v15_DblTB_v2",     DoubleTopBottomStrategy(0.09, 0.018, 0.006, S, "_v2")),
    ("v15_DblTB_v3",     DoubleTopBottomStrategy(0.12, 0.024, 0.008, S, "_v3")),
    # PriceChannel
    ("v15_PChan_v1",     PriceChannelStrategy(0.08, False, 0.005, S, "_v1")),
    ("v15_PChan_v2",     PriceChannelStrategy(0.14, True,  0.007, S, "_v2")),
    ("v15_PChan_v3",     PriceChannelStrategy(0.20, False, 0.008, S, "_v3")),
    # PatternMatchLite
    ("v15_PML_SpikeUp",  PatternMatchLiteStrategy('spike_up',  0.78, 0.006, S, "_v1")),
    ("v15_PML_SpikeDn",  PatternMatchLiteStrategy('spike_dn',  0.78, 0.006, S, "_v1")),
    ("v15_PML_VShape",   PatternMatchLiteStrategy('v_shape',   0.78, 0.005, S, "_v1")),
    ("v15_PML_InvV",     PatternMatchLiteStrategy('inv_v',     0.78, 0.005, S, "_v1")),
    ("v15_PML_FlatBrk",  PatternMatchLiteStrategy('flat_break',0.76, 0.006, S, "_v1")),

    # ── FAMILIA 143: High-stake versions de nuevas clases (301-340) ───────────
    ("HiS_HA5",          HeikinAshiStrategy(5, 0.008, S*1.3, "_HiS")),
    ("HiS_HA4",          HeikinAshiStrategy(4, 0.007, S*1.3, "_HiS")),
    ("HiS_HMA12",        HullMAStrategy(12, 0.009, 0.008, S*1.3, "_HiS")),
    ("HiS_HMA15",        HullMAStrategy(15, 0.010, 0.008, S*1.3, "_HiS")),
    ("HiS_PP_Rev",       PivotPointStrategy(0.10, False, 0.008, S*1.3, "_HiS")),
    ("HiS_PP_Brk",       PivotPointStrategy(0.10, True,  0.008, S*1.3, "_HiS")),
    ("HiS_ST3p12",       SupertrendStrategy(3.0, 12, 0.007, S*1.3, "_HiS")),
    ("HiS_ST4p10",       SupertrendStrategy(4.0, 10, 0.008, S*1.3, "_HiS")),
    ("HiS_Ichi9_26",     IchimokuSimpleStrategy(9, 26, 0.004, 0.007, S*1.3, "_HiS")),
    ("HiS_Ichi7_22",     IchimokuSimpleStrategy(7, 22, 0.004, 0.006, S*1.3, "_HiS")),
    ("HiS_LRsi_g06",     LaguerreRSIStrategy(0.6, 0.75, 0.25, 'reversal', S*1.3, "_HiS")),
    ("HiS_LRsi_g08",     LaguerreRSIStrategy(0.8, 0.80, 0.20, 'reversal', S*1.3, "_HiS")),
    ("HiS_WR14_Rev",     WilliamsPercentRStrategy(14, -20, -80, 'reversal', 0.007, S*1.3, "_HiS")),
    ("HiS_WR10_Rev",     WilliamsPercentRStrategy(10, -20, -80, 'reversal', 0.007, S*1.3, "_HiS")),
    ("HiS_LRC_Rev_d2",   LinearRegChannelStrategy(15, 2.0, False, 0.007, S*1.3, "_HiS")),
    ("HiS_LRC_Brk_d2",   LinearRegChannelStrategy(15, 2.0, True,  0.008, S*1.3, "_HiS")),
    ("HiS_Copp_std",     CoppockCurveStrategy(11, 14, 10, S*1.3, "_HiS")),
    ("HiS_Copp_fast",    CoppockCurveStrategy( 7, 11,  8, S*1.3, "_HiS")),
    ("HiS_CMF_p10",      CMFStrategy(10, 0.15, 0.007, S*1.3, "_HiS")),
    ("HiS_CMF_p15",      CMFStrategy(15, 0.15, 0.008, S*1.3, "_HiS")),
    # Otras estrategias históricas con stake aumentado
    ("HiS_MomSlp",       MomSlopeStrategy(20, 0.009, 0.00022, S*1.3, mode='adaptive')),
    ("HiS_Triple",       TripleConfirmStrategy(0.010, 0.00022, 20, 0.015, S*1.3, mode='adaptive')),
    ("HiS_Trail",        TrailingStopStrategy(0.009, 0.00022, 0.06, S*1.3)),
    ("HiS_DualMom",      DualMomStrategy(8, 20, 0.005, 0.008, S*1.3)),
    ("HiS_MomAccel",     MomAccelStrategy(0.010, 0.00010, S*1.3)),
    ("HiS_TrendStr",     TrendStrengthStrategy(0.00018, 0.00022, 0.008, S*1.3)),
    ("HiS_Consist",      ConsistencyStrategy(0.68, 0.008, S*1.3)),
    ("HiS_MCC",          MomConsistCurvStrategy(0.009, 0.62, 0.0003, S*1.3)),
    ("HiS_Diverg",       DivergenceStrategy(8, 22, 0.007, S*1.3, "_HiS")),
    ("HiS_3MC",          TripleMomConfirmStrategy(5, 12, 22, 0.005, 0.007, 0.010, 0.65, S*1.3, "_HiS")),
    ("HiS_CondM",        ConditionalMomStrategy(0.012, 0.020, 0.65, 40, 60, True, S*1.3, "_HiS")),
    ("HiS_BrkConf",      BreakoutConfirmStrategy(0.10, 3, 0.010, 0.63, S*1.3, "_HiS")),
    ("HiS_CmpSc",        CompoundScoreStrategy(0.65, 0.4, 0.28, 0.12, 0.1, 0.06, 0.04, S*1.3, "_HiS")),
    ("HiS_SpAcl",        SpeedAccelStrategy(0.004, 1.6, 0.009, S*1.3, "_HiS")),
    ("HiS_Entropy",      EntropyStrategy(0.65, 0.009, 'trend', S*1.3, "_HiS")),
    ("HiS_VWAP",         VwapEstimStrategy(0.022, 0.009, 'reversal', S*1.3, "_HiS")),
    ("HiS_MomFlat",      MomFlattenerStrategy(0.014, 0.00009, S*1.3, "_HiS")),
    ("HiS_AdaptPrd",     AdaptivePeriodStrategy(10, 25, 0.018, 0.006, S*1.3, "_HiS")),
    ("HiS_Fib382",       FibRetracementStrategy(0.382, 0.05, 0.010, S*1.3, "_HiS")),
    ("HiS_Fib618",       FibRetracementStrategy(0.618, 0.05, 0.011, S*1.3, "_HiS")),

    # ── FAMILIA 144: Versiones estrictas nuevas clases (341-380) ──────────────
    ("Strc_HA3",         HeikinAshiStrategy(3, 0.015, S,      "_Strc")),
    ("Strc_HA4",         HeikinAshiStrategy(4, 0.015, S,      "_Strc")),
    ("Strc_HA5",         HeikinAshiStrategy(5, 0.018, S,      "_Strc")),
    ("Strc_HMA10",       HullMAStrategy(10, 0.015, 0.012, S,  "_Strc")),
    ("Strc_HMA15",       HullMAStrategy(15, 0.018, 0.014, S,  "_Strc")),
    ("Strc_HMA20",       HullMAStrategy(20, 0.020, 0.015, S,  "_Strc")),
    ("Strc_PP_Rev",      PivotPointStrategy(0.06, False, 0.012, S, "_Strc")),
    ("Strc_PP_Brk",      PivotPointStrategy(0.06, True,  0.012, S, "_Strc")),
    ("Strc_ST5p10",      SupertrendStrategy(5.0, 10, 0.010, S, "_Strc")),
    ("Strc_ST5p15",      SupertrendStrategy(5.0, 15, 0.012, S, "_Strc")),
    ("Strc_Ichi_tight",  IchimokuSimpleStrategy(9, 26, 0.008, 0.012, S, "_StrcTight")),
    ("Strc_LRsi_g07",    LaguerreRSIStrategy(0.7, 0.88, 0.12, 'reversal', S, "_StrcHi")),
    ("Strc_LRsi_g09",    LaguerreRSIStrategy(0.9, 0.88, 0.12, 'reversal', S, "_StrcHi")),
    ("Strc_WR14_Xtm",    WilliamsPercentRStrategy(14,  -5, -95, 'reversal', 0.008, S, "_Strc")),
    ("Strc_WR20_Xtm",    WilliamsPercentRStrategy(20,  -5, -95, 'reversal', 0.009, S, "_Strc")),
    ("Strc_LRC_d3p15",   LinearRegChannelStrategy(15, 3.5, False, 0.009, S, "_Strc")),
    ("Strc_LRC_d4p20",   LinearRegChannelStrategy(20, 4.0, False, 0.010, S, "_Strc")),
    ("Strc_Copp_slow",   CoppockCurveStrategy(14, 18, 14, S, "_Strc")),
    ("Strc_CMF_t25",     CMFStrategy(15, 0.25, 0.010, S, "_Strc")),
    ("Strc_CMF_t30",     CMFStrategy(20, 0.30, 0.011, S, "_Strc")),
    # Versiones estrictas de v1000 clases
    ("Strc_DivHi",       DivergenceStrategy(10, 30, 0.014, S*1.1, "_StrcHi")),
    ("Strc_Fib_tight",   FibRetracementStrategy(0.500, 0.02, 0.014, S*1.1, "_StrcTight")),
    ("Strc_Entr_low",    EntropyStrategy(0.30, 0.012, 'trend', S, "_StrcLow")),
    ("Strc_Stoch_Xtm",   OscillatorStrategy(14, 92, 8, 'reversal', S*1.1, "_StrcXtm")),
    ("Strc_VWAP_far",    VwapEstimStrategy(0.055, 0.016, 'reversal', S*1.1, "_StrcFar")),
    ("Strc_CmpSc_hi",    CompoundScoreStrategy(0.88, 0.4, 0.25, 0.15, 0.1, 0.06, 0.04, S*1.1, "_StrcHi")),
    ("Strc_SpAcl_hi",    SpeedAccelStrategy(0.008, 2.8, 0.014, S, "_StrcHi")),
    ("Strc_MomDec_hi",   MomDecayStrategy(15, 3, 0.20, 0.014, S*1.1, "_StrcHi")),
    ("Strc_3MC_hi",      TripleMomConfirmStrategy(8, 15, 28, 0.007, 0.010, 0.014, 0.85, S*1.1, "_StrcHi")),
    ("Strc_CondM_hi",    ConditionalMomStrategy(0.022, 0.006, 0.80, 48, 52, True, S*1.1, "_StrcHi")),
    ("Strc_BrkCnf_hi",   BreakoutConfirmStrategy(0.30, 5, 0.018, 0.72, S*1.1, "_StrcHi")),
    ("Strc_TRat_hi",     TrendRatioStrategy(5.5, 0.018, 0.00038, S*1.1, "_StrcHi")),
    ("Strc_AZone_hi",    AdaptiveZoneStrategy(5.5, 'reversal', 0.014, S*1.1, "_StrcHi")),
    ("Strc_MFld_slow",   MeanFieldStrategy(0.99, 1.5, 'reversal', S*1.1, "_StrcSlow")),
    ("Strc_OF_hi",       OrderFlowProxyStrategy(0.28, 0.055, 0.00032, S*1.1, "_StrcHi")),
    ("Strc_Skew_hi",     SkewnessStrategy(1.8, 0.015, 'trend', S, "_StrcHi")),
    ("Strc_VolExp_hi",   VolExplosionStrategy(7.0, 0.016, S, "_StrcHi")),
    ("Strc_MomFlat",     MomFlattenerStrategy(0.020, 0.00007, S*1.1, "_Strc")),
    ("Strc_RngBrk",      RangeBreakStrategy(0.007, 0.018, 0.010, S*1.1, "_Strc")),
    ("Strc_ConsSt",      ConsistencyStreakStrategy(0.82, 0.010, 0.0022, S*1.1, "_Strc")),

    # ── FAMILIA 145: Versiones con bajo stake/exploración (381-420) ───────────
    ("Exp_HA3_lw",       HeikinAshiStrategy(3, 0.003, S*0.7, "_Exp")),
    ("Exp_HA5_lw",       HeikinAshiStrategy(5, 0.004, S*0.7, "_Exp")),
    ("Exp_HMA8_lw",      HullMAStrategy( 8, 0.002, 0.002, S*0.7, "_Exp")),
    ("Exp_HMA10_lw",     HullMAStrategy(10, 0.003, 0.002, S*0.7, "_Exp")),
    ("Exp_PP_lw",        PivotPointStrategy(0.20, False, 0.002, S*0.7, "_Exp")),
    ("Exp_ST1p5",        SupertrendStrategy(1.0, 5, 0.003, S*0.7, "_Exp")),
    ("Exp_Ichi_lw",      IchimokuSimpleStrategy(5, 14, 0.001, 0.002, S*0.7, "_Exp")),
    ("Exp_LRsi_lw",      LaguerreRSIStrategy(0.3, 0.65, 0.35, 'reversal', S*0.7, "_Exp")),
    ("Exp_WR5_lw",       WilliamsPercentRStrategy( 5, -25, -75, 'reversal', 0.002, S*0.7, "_Exp")),
    ("Exp_LRC_lw",       LinearRegChannelStrategy(8, 1.0, False, 0.003, S*0.7, "_Exp")),
    ("Exp_Copp_lw",      CoppockCurveStrategy(5, 8, 5, S*0.7, "_Exp")),
    ("Exp_CMF_lw",       CMFStrategy( 5, 0.05, 0.002, S*0.7, "_Exp")),
    # Exploración clases antiguas con param mínimos
    ("Exp_MomSlp_lw",    MomSlopeStrategy(20, 0.003, 0.00010, S*0.7)),
    ("Exp_MRev_lw",      MeanRevStrategy(0.5, 4.5, 0.0006, S*0.7)),
    ("Exp_Brk_lw",       BreakoutStrategy(0.002, 0.015, 1.1, S*0.7)),
    ("Exp_Contra_lw",    ContrarianStrategy(0.007, 0.025, 0.00012, S*0.7)),
    ("Exp_VelBrk_lw",    VelocityBreakStrategy(0.001, 0.004, 0.00010, S*0.7)),
    ("Exp_ZscRev_lw",    ZscoreRevStrategy(0.5, 5.0, 0.80, 0.012, S*0.7)),
    ("Exp_RSI_lw",       RSIlikeStrategy(45, 55, 'trend', S*0.7)),
    ("Exp_Pullbk_lw",    PullbackStrategy(0.008, 0.00010, S*0.7)),
    ("Exp_PriceLvl_lw",  PriceLevelStrategy(0.32, 0.48, 'UP', 0.003, S*0.7, "_Exp")),
    ("Exp_VolReg_lw",    VolatilityRegimeStrategy(0.040, S*0.7, "_Exp")),
    ("Exp_Bounce_lw",    MomBounceStrategy(0.010, 0.001, S*0.7, "_Exp")),
    ("Exp_TFollow_lw",   TrendFollowStrategy(2, S*0.7, "_Exp")),
    ("Exp_Stoch_lw",     OscillatorStrategy(5, 88, 12, 'reversal', S*0.7, "_Exp")),
    ("Exp_Div_lw",       DivergenceStrategy(5, 12, 0.001, S*0.7, "_Exp")),
    ("Exp_Entr_lw",      EntropyStrategy(0.90, 0.002, 'rev', S*0.7, "_Exp")),
    ("Exp_AdPrd_lw",     AdaptivePeriodStrategy(5, 15, 0.035, 0.002, S*0.7, "_Exp")),
    ("Exp_Skew_lw",      SkewnessStrategy(0.1, 0.001, 'trend', S*0.7, "_Exp")),
    ("Exp_VExp_lw",      VolExplosionStrategy(0.8, 0.001, S*0.7, "_Exp")),
    ("Exp_OF_lw",        OrderFlowProxyStrategy(0.01, 0.001, 0.00004, S*0.7, "_Exp")),
    ("Exp_AZone_lw",     AdaptiveZoneStrategy(0.2, 'reversal', 0.002, S*0.7, "_Exp")),
    ("Exp_MFld_lw",      MeanFieldStrategy(0.40, 0.3, 'reversal', S*0.7, "_Exp")),
    ("Exp_CmpSc_lw",     CompoundScoreStrategy(0.30, 0.6, 0.15, 0.1, 0.08, 0.04, 0.03, S*0.7, "_Exp")),
    ("Exp_VWAP_lw",      VwapEstimStrategy(0.001, 0.001, 'reversal', S*0.7, "_Exp")),
    ("Exp_Copp_lw2",     CoppockCurveStrategy(3, 5, 4, S*0.7, "_lw2")),
    ("Exp_WR_lw",        WilliamsPercentRStrategy(3, -20, -80, 'reversal', 0.001, S*0.7, "_Exp3")),
    ("Exp_HA_lw",        HeikinAshiStrategy(2, 0.002, S*0.7, "_2Exp")),
    ("Exp_LRC_BrkLw",    LinearRegChannelStrategy(8, 1.0, True, 0.002, S*0.7, "_Exp")),
    ("Exp_LRsi_lw2",     LaguerreRSIStrategy(0.2, 0.60, 0.40, 'reversal', S*0.7, "_lw2")),

    # ── FAMILIA 146: Relleno de precisión hasta 500 (421-500) ─────────────────
    # Variantes extra HA
    ("Fill_HA3a",        HeikinAshiStrategy(3, 0.006, S, "_3a")),
    ("Fill_HA4a",        HeikinAshiStrategy(4, 0.008, S, "_4a")),
    ("Fill_HA5a",        HeikinAshiStrategy(5, 0.010, S, "_5a")),
    ("Fill_HA6a",        HeikinAshiStrategy(6, 0.009, S, "_6a")),
    # Variantes extra HMA
    ("Fill_HMA8a",       HullMAStrategy( 8, 0.010, 0.008, S, "_8a")),
    ("Fill_HMA12a",      HullMAStrategy(12, 0.011, 0.009, S, "_12a")),
    ("Fill_HMA20a",      HullMAStrategy(20, 0.012, 0.010, S, "_20a")),
    # Variantes extra PP
    ("Fill_PP_RevA",     PivotPointStrategy(0.09, False, 0.009, S, "_RevA")),
    ("Fill_PP_BrkA",     PivotPointStrategy(0.09, True,  0.009, S, "_BrkA")),
    ("Fill_PP_RevB",     PivotPointStrategy(0.22, False, 0.008, S, "_RevB")),
    # Variantes extra ST
    ("Fill_ST2p12",      SupertrendStrategy(2.0, 12, 0.006, S, "_2p12")),
    ("Fill_ST3p8",       SupertrendStrategy(3.0,  8, 0.006, S, "_3p8")),
    ("Fill_ST4p12",      SupertrendStrategy(4.0, 12, 0.008, S, "_4p12")),
    # Variantes extra Ichi
    ("Fill_Ichi_a",      IchimokuSimpleStrategy(9, 26, 0.005, 0.007, S, "_extra_a")),
    ("Fill_Ichi_b",      IchimokuSimpleStrategy(7, 22, 0.005, 0.006, S, "_extra_b")),
    # Variantes extra LRsi
    ("Fill_LRsi_a",      LaguerreRSIStrategy(0.55, 0.76, 0.24, 'reversal', S, "_55Rev")),
    ("Fill_LRsi_b",      LaguerreRSIStrategy(0.75, 0.76, 0.24, 'reversal', S, "_75Rev")),
    ("Fill_LRsi_c",      LaguerreRSIStrategy(0.65, 0.70, 0.30, 'reversal', S, "_65Lax")),
    # Variantes extra WR
    ("Fill_WR12",        WilliamsPercentRStrategy(12, -20, -80, 'reversal', 0.005, S, "_p12")),
    ("Fill_WR16",        WilliamsPercentRStrategy(16, -20, -80, 'reversal', 0.006, S, "_p16")),
    ("Fill_WR7",         WilliamsPercentRStrategy( 7, -18, -82, 'reversal', 0.004, S, "_p7")),
    # Variantes extra LRC
    ("Fill_LRC_a",       LinearRegChannelStrategy(12, 2.2, False, 0.006, S, "_2_2p12")),
    ("Fill_LRC_b",       LinearRegChannelStrategy(18, 2.2, False, 0.007, S, "_2_2p18")),
    ("Fill_LRC_c",       LinearRegChannelStrategy(12, 2.2, True,  0.007, S, "_Brk2_2p12")),
    ("Fill_LRC_d",       LinearRegChannelStrategy(18, 2.2, True,  0.007, S, "_Brk2_2p18")),
    # Variantes extra Coppock
    ("Fill_Copp_a",      CoppockCurveStrategy(10, 14,  9, S, "_10_14")),
    ("Fill_Copp_b",      CoppockCurveStrategy( 6,  9,  7, S, "_6_9")),
    ("Fill_Copp_c",      CoppockCurveStrategy(13, 17, 11, S, "_13_17")),
    ("Fill_Copp_d",      CoppockCurveStrategy( 4,  6,  5, S*0.9, "_4_6")),
    # Variantes extra CMF
    ("Fill_CMF_a",       CMFStrategy(12, 0.12, 0.006, S, "_12t12")),
    ("Fill_CMF_b",       CMFStrategy(18, 0.12, 0.006, S, "_18t12")),
    ("Fill_CMF_c",       CMFStrategy(12, 0.18, 0.007, S, "_12t18")),
    ("Fill_CMF_d",       CMFStrategy(18, 0.18, 0.007, S, "_18t18")),
    # Combinaciones finales mixtas
    ("Fill_Xfin_01",     HeikinAshiStrategy(4, 0.007, S*1.1, "_Xfin01")),
    ("Fill_Xfin_02",     HullMAStrategy(10, 0.008, 0.007, S*1.1, "_Xfin02")),
    ("Fill_Xfin_03",     PivotPointStrategy(0.11, False, 0.007, S*1.1, "_Xfin03")),
    ("Fill_Xfin_04",     SupertrendStrategy(2.5, 12, 0.007, S*1.1, "_Xfin04")),
    ("Fill_Xfin_05",     IchimokuSimpleStrategy(8, 24, 0.004, 0.007, S*1.1, "_Xfin05")),
    ("Fill_Xfin_06",     LaguerreRSIStrategy(0.6, 0.77, 0.23, 'reversal', S*1.1, "_Xfin06")),
    ("Fill_Xfin_07",     WilliamsPercentRStrategy(14, -22, -78, 'reversal', 0.006, S*1.1, "_Xfin07")),
    ("Fill_Xfin_08",     LinearRegChannelStrategy(14, 2.0, False, 0.007, S*1.1, "_Xfin08")),
    ("Fill_Xfin_09",     CoppockCurveStrategy(9, 13, 9, S*1.1, "_Xfin09")),
    ("Fill_Xfin_10",     CMFStrategy(12, 0.14, 0.006, S*1.1, "_Xfin10")),
    ("Fill_Xfin_11",     DivergenceStrategy( 7, 20, 0.006, S*1.1, "_Xfin11")),
    ("Fill_Xfin_12",     FibRetracementStrategy(0.500, 0.06, 0.008, S*1.1, "_Xfin12")),
    ("Fill_Xfin_13",     EntropyStrategy(0.60, 0.008, 'trend', S*1.1, "_Xfin13")),
    ("Fill_Xfin_14",     OscillatorStrategy(14, 80, 20, 'reversal', S*1.1, "_Xfin14")),
    ("Fill_Xfin_15",     VwapEstimStrategy(0.018, 0.008, 'reversal', S*1.1, "_Xfin15")),
    ("Fill_Xfin_16",     TrendRatioStrategy(2.0, 0.008, 0.00018, S*1.1, "_Xfin16")),
    ("Fill_Xfin_17",     CompoundScoreStrategy(0.60, 0.42, 0.26, 0.13, 0.1, 0.06, 0.03, S*1.1, "_Xfin17")),
    ("Fill_Xfin_18",     SpeedAccelStrategy(0.004, 1.5, 0.008, S*1.1, "_Xfin18")),
    ("Fill_Xfin_19",     SkewnessStrategy(0.6, 0.007, 'trend', S*1.1, "_Xfin19")),
    ("Fill_Xfin_20",     VolExplosionStrategy(2.3, 0.008, S*1.1, "_Xfin20")),
    ("Fill_Xfin_21",     MeanFieldStrategy(0.88, 1.0, 'reversal', S*1.1, "_Xfin21")),
    ("Fill_Xfin_22",     TripleMomConfirmStrategy(6, 12, 22, 0.004, 0.007, 0.010, 0.60, S*1.1, "_Xfin22")),
    ("Fill_Xfin_23",     ConditionalMomStrategy(0.010, 0.022, 0.62, 38, 62, True, S*1.1, "_Xfin23")),
    ("Fill_Xfin_24",     BreakoutConfirmStrategy(0.08, 3, 0.008, 0.59, S*1.1, "_Xfin24")),
    ("Fill_Xfin_25",     AdaptivePeriodStrategy(8, 22, 0.020, 0.006, S*1.1, "_Xfin25")),
    ("Fill_Xfin_26",     MomDecayStrategy(20, 12, 0.48, 0.009, S*1.1, "_Xfin26")),
    ("Fill_Xfin_27",     OrderFlowProxyStrategy(0.14, 0.028, 0.00015, S*1.1, "_Xfin27")),
    ("Fill_Xfin_28",     AdaptiveZoneStrategy(2.2, 'reversal', 0.008, S*1.1, "_Xfin28")),
    ("Fill_Xfin_29",     PatternMatchLiteStrategy('v_shape', 0.80, 0.006, S*1.1, "_Xfin29")),
    ("Fill_Xfin_30",     MomFlattenerStrategy(0.012, 0.00008, S*1.1, "_Xfin30")),
]

assert len(EXTRA2_STRATEGIES) == 566, \
    f"Expected 566 extra2 strategies, got {len(EXTRA2_STRATEGIES)}"

_total_fixed_new = len(FIXED_STRATEGIES) + len(NEW_STRATEGIES)
assert _total_fixed_new == 503, \
    f"Expected 503 fixed+new, got {_total_fixed_new}"


# ══════════════════════════════════════════════════════════════════════════════
#  EXTRA3_STRATEGIES (+444 estrategias para llegar a ~2000 agentes)
#  Nuevas familias v2000: Kalman, Stochastic, Chandelier, FractalDim,
#  TTMSqueeze, ElderRay, AdaptiveRSI, CrossTimeframe, PriceAction, MomPersist
# ══════════════════════════════════════════════════════════════════════════════

EXTRA3_STRATEGIES: List[Tuple[str, Any]] = [

    # ── FAMILIA 145: KalmanTrend — filtro Kalman adaptativo (1-45) ───────────
    ("Kalm_q001_r005",  KalmanTrendStrategy(0.001, 0.005, 0.0003, 0.005, S,      "_A")),
    ("Kalm_q001_r010",  KalmanTrendStrategy(0.001, 0.010, 0.0003, 0.005, S,      "_B")),
    ("Kalm_q002_r005",  KalmanTrendStrategy(0.002, 0.005, 0.0004, 0.006, S,      "_C")),
    ("Kalm_q002_r015",  KalmanTrendStrategy(0.002, 0.015, 0.0004, 0.006, S,      "_D")),
    ("Kalm_q005_r010",  KalmanTrendStrategy(0.005, 0.010, 0.0005, 0.007, S,      "_E")),
    ("Kalm_q005_r020",  KalmanTrendStrategy(0.005, 0.020, 0.0005, 0.007, S,      "_F")),
    ("Kalm_q001_r005H", KalmanTrendStrategy(0.001, 0.005, 0.0002, 0.004, S*1.2,  "_HiStk")),
    ("Kalm_q002_r010H", KalmanTrendStrategy(0.002, 0.010, 0.0003, 0.005, S*1.2,  "_HiStk")),
    ("Kalm_q005_r015H", KalmanTrendStrategy(0.005, 0.015, 0.0004, 0.006, S*1.2,  "_HiStk")),
    ("Kalm_q001_r020H", KalmanTrendStrategy(0.001, 0.020, 0.0002, 0.004, S*1.2,  "_HiStk")),
    ("Kalm_q003_r010",  KalmanTrendStrategy(0.003, 0.010, 0.0004, 0.006, S,      "_G")),
    ("Kalm_q003_r020",  KalmanTrendStrategy(0.003, 0.020, 0.0005, 0.007, S,      "_H")),
    ("Kalm_q008_r010",  KalmanTrendStrategy(0.008, 0.010, 0.0006, 0.008, S,      "_I")),
    ("Kalm_q008_r030",  KalmanTrendStrategy(0.008, 0.030, 0.0006, 0.008, S,      "_J")),
    ("Kalm_q001_r003",  KalmanTrendStrategy(0.001, 0.003, 0.0002, 0.004, S,      "_K")),
    ("Kalm_q010_r020",  KalmanTrendStrategy(0.010, 0.020, 0.0007, 0.009, S,      "_L")),
    ("Kalm_q010_r040",  KalmanTrendStrategy(0.010, 0.040, 0.0007, 0.009, S,      "_M")),
    ("Kalm_q002_r008",  KalmanTrendStrategy(0.002, 0.008, 0.0003, 0.005, S,      "_N")),
    ("Kalm_q004_r012",  KalmanTrendStrategy(0.004, 0.012, 0.0005, 0.007, S,      "_O")),
    ("Kalm_q006_r018",  KalmanTrendStrategy(0.006, 0.018, 0.0005, 0.007, S,      "_P")),
    ("Kalm_q001_r005S", KalmanTrendStrategy(0.001, 0.005, 0.0004, 0.008, S*0.9,  "_Cons")),
    ("Kalm_q002_r010S", KalmanTrendStrategy(0.002, 0.010, 0.0005, 0.009, S*0.9,  "_Cons")),
    ("Kalm_q003_r015S", KalmanTrendStrategy(0.003, 0.015, 0.0006, 0.009, S*0.9,  "_Cons")),
    ("Kalm_q005_r025S", KalmanTrendStrategy(0.005, 0.025, 0.0006, 0.010, S*0.9,  "_Cons")),
    ("Kalm_q001_r010X", KalmanTrendStrategy(0.001, 0.010, 0.0002, 0.003, S*1.3,  "_Agr")),
    ("Kalm_q003_r005X", KalmanTrendStrategy(0.003, 0.005, 0.0002, 0.003, S*1.3,  "_Agr")),
    ("Kalm_q005_r008X", KalmanTrendStrategy(0.005, 0.008, 0.0003, 0.004, S*1.3,  "_Agr")),
    ("Kalm_q002_r003X", KalmanTrendStrategy(0.002, 0.003, 0.0002, 0.003, S*1.3,  "_Agr")),
    ("Kalm_q001_r015",  KalmanTrendStrategy(0.001, 0.015, 0.0003, 0.005, S,      "_Q")),
    ("Kalm_q007_r015",  KalmanTrendStrategy(0.007, 0.015, 0.0005, 0.007, S,      "_R")),
    ("Kalm_q009_r025",  KalmanTrendStrategy(0.009, 0.025, 0.0006, 0.008, S,      "_S")),
    ("Kalm_q004_r008",  KalmanTrendStrategy(0.004, 0.008, 0.0004, 0.006, S,      "_T")),
    ("Kalm_q006_r012",  KalmanTrendStrategy(0.006, 0.012, 0.0005, 0.007, S,      "_U")),
    ("Kalm_q001_r025",  KalmanTrendStrategy(0.001, 0.025, 0.0002, 0.004, S,      "_V")),
    ("Kalm_q004_r020",  KalmanTrendStrategy(0.004, 0.020, 0.0004, 0.006, S,      "_W")),
    ("Kalm_q007_r030",  KalmanTrendStrategy(0.007, 0.030, 0.0005, 0.007, S,      "_X")),
    ("Kalm_q003_r008H", KalmanTrendStrategy(0.003, 0.008, 0.0003, 0.005, S*1.1,  "_HiMid")),
    ("Kalm_q005_r012H", KalmanTrendStrategy(0.005, 0.012, 0.0004, 0.006, S*1.1,  "_HiMid")),
    ("Kalm_q006_r025H", KalmanTrendStrategy(0.006, 0.025, 0.0004, 0.006, S*1.1,  "_HiMid")),
    ("Kalm_q002_r020H", KalmanTrendStrategy(0.002, 0.020, 0.0003, 0.005, S*1.1,  "_HiMid")),
    ("Kalm_q008_r020",  KalmanTrendStrategy(0.008, 0.020, 0.0006, 0.008, S,      "_Y")),
    ("Kalm_q010_r015",  KalmanTrendStrategy(0.010, 0.015, 0.0007, 0.009, S,      "_Z")),
    ("Kalm_q001_r008",  KalmanTrendStrategy(0.001, 0.008, 0.0002, 0.004, S,      "_AA")),
    ("Kalm_q004_r030",  KalmanTrendStrategy(0.004, 0.030, 0.0004, 0.006, S,      "_AB")),
    ("Kalm_q006_r008",  KalmanTrendStrategy(0.006, 0.008, 0.0005, 0.007, S,      "_AC")),

    # ── FAMILIA 146: Stochastic %K/%D (46-90) ────────────────────────────────
    ("Stoch_k10_Rev",   StochasticStrategy(10, 3, 75, 25, 'reversal', 0.005, S,      "_A")),
    ("Stoch_k14_Rev",   StochasticStrategy(14, 3, 75, 25, 'reversal', 0.005, S,      "_B")),
    ("Stoch_k10_Trnd",  StochasticStrategy(10, 3, 70, 30, 'trend',    0.005, S,      "_C")),
    ("Stoch_k14_Trnd",  StochasticStrategy(14, 3, 70, 30, 'trend',    0.005, S,      "_D")),
    ("Stoch_k8_Rev",    StochasticStrategy( 8, 3, 80, 20, 'reversal', 0.006, S,      "_E")),
    ("Stoch_k8_Trnd",   StochasticStrategy( 8, 2, 65, 35, 'trend',    0.005, S,      "_F")),
    ("Stoch_k20_Rev",   StochasticStrategy(20, 4, 70, 30, 'reversal', 0.006, S,      "_G")),
    ("Stoch_k20_Trnd",  StochasticStrategy(20, 4, 65, 35, 'trend',    0.006, S,      "_H")),
    ("Stoch_k10_RevH",  StochasticStrategy(10, 3, 75, 25, 'reversal', 0.004, S*1.2,  "_HiStk")),
    ("Stoch_k14_TrndH", StochasticStrategy(14, 3, 70, 30, 'trend',    0.004, S*1.2,  "_HiStk")),
    ("Stoch_k5_Rev",    StochasticStrategy( 5, 2, 80, 20, 'reversal', 0.007, S,      "_I")),
    ("Stoch_k5_Trnd",   StochasticStrategy( 5, 2, 65, 35, 'trend',    0.006, S,      "_J")),
    ("Stoch_k12_Rev",   StochasticStrategy(12, 3, 78, 22, 'reversal', 0.005, S,      "_K")),
    ("Stoch_k12_Trnd",  StochasticStrategy(12, 3, 68, 32, 'trend',    0.005, S,      "_L")),
    ("Stoch_k16_Rev",   StochasticStrategy(16, 4, 72, 28, 'reversal', 0.006, S,      "_M")),
    ("Stoch_k16_Trnd",  StochasticStrategy(16, 4, 68, 32, 'trend',    0.006, S,      "_N")),
    ("Stoch_k10_Cons",  StochasticStrategy(10, 3, 80, 20, 'reversal', 0.008, S*0.9,  "_Cons")),
    ("Stoch_k14_Cons",  StochasticStrategy(14, 4, 80, 20, 'reversal', 0.008, S*0.9,  "_Cons")),
    ("Stoch_k8_Cons",   StochasticStrategy( 8, 3, 82, 18, 'reversal', 0.009, S*0.9,  "_Cons")),
    ("Stoch_k10_Agr",   StochasticStrategy(10, 2, 65, 35, 'trend',    0.003, S*1.3,  "_Agr")),
    ("Stoch_k8_Agr",    StochasticStrategy( 8, 2, 62, 38, 'trend',    0.003, S*1.3,  "_Agr")),
    ("Stoch_k6_Rev",    StochasticStrategy( 6, 2, 80, 20, 'reversal', 0.006, S,      "_O")),
    ("Stoch_k18_Rev",   StochasticStrategy(18, 4, 72, 28, 'reversal', 0.006, S,      "_P")),
    ("Stoch_k18_Trnd",  StochasticStrategy(18, 4, 65, 35, 'trend',    0.006, S,      "_Q")),
    ("Stoch_k9_Rev",    StochasticStrategy( 9, 3, 77, 23, 'reversal', 0.005, S,      "_R")),
    ("Stoch_k9_Trnd",   StochasticStrategy( 9, 3, 67, 33, 'trend',    0.005, S,      "_S")),
    ("Stoch_k13_Rev",   StochasticStrategy(13, 3, 76, 24, 'reversal', 0.005, S,      "_T")),
    ("Stoch_k15_Rev",   StochasticStrategy(15, 4, 74, 26, 'reversal', 0.006, S,      "_U")),
    ("Stoch_k7_Rev",    StochasticStrategy( 7, 2, 79, 21, 'reversal', 0.006, S,      "_V")),
    ("Stoch_k11_Trnd",  StochasticStrategy(11, 3, 66, 34, 'trend',    0.005, S,      "_W")),
    ("Stoch_k10_RevX",  StochasticStrategy(10, 3, 72, 28, 'reversal', 0.004, S*1.1,  "_Mid")),
    ("Stoch_k14_RevX",  StochasticStrategy(14, 3, 72, 28, 'reversal', 0.004, S*1.1,  "_Mid")),
    ("Stoch_k8_TrndX",  StochasticStrategy( 8, 2, 63, 37, 'trend',    0.004, S*1.1,  "_Mid")),
    ("Stoch_k12_TrndX", StochasticStrategy(12, 3, 67, 33, 'trend',    0.005, S*1.1,  "_Mid")),
    ("Stoch_k20_Cons",  StochasticStrategy(20, 5, 78, 22, 'reversal', 0.009, S*0.9,  "_Cons2")),
    ("Stoch_k6_Trnd",   StochasticStrategy( 6, 2, 63, 37, 'trend',    0.005, S,      "_X")),
    ("Stoch_k17_Rev",   StochasticStrategy(17, 4, 73, 27, 'reversal', 0.006, S,      "_Y")),
    ("Stoch_k19_Rev",   StochasticStrategy(19, 4, 71, 29, 'reversal', 0.006, S,      "_Z")),
    ("Stoch_k10_RevA2", StochasticStrategy(10, 2, 77, 23, 'reversal', 0.005, S,      "_A2")),
    ("Stoch_k14_TrndA2",StochasticStrategy(14, 2, 68, 32, 'trend',    0.005, S,      "_A2")),
    ("Stoch_k8_RevA2",  StochasticStrategy( 8, 2, 79, 21, 'reversal', 0.006, S,      "_A2")),
    ("Stoch_k16_TrndA2",StochasticStrategy(16, 3, 66, 34, 'trend',    0.006, S,      "_A2")),
    ("Stoch_k10_HA",    StochasticStrategy(10, 3, 75, 25, 'reversal', 0.005, S*1.2,  "_HA")),
    ("Stoch_k14_HA",    StochasticStrategy(14, 3, 73, 27, 'reversal', 0.005, S*1.2,  "_HA")),
    ("Stoch_k8_HA",     StochasticStrategy( 8, 2, 77, 23, 'reversal', 0.006, S*1.2,  "_HA")),

    # ── FAMILIA 147: ChandelierExit (91-135) ─────────────────────────────────
    ("Chand_10_1x5",    ChandelierExitStrategy(10, 1.5, 0.005, S,      "_A")),
    ("Chand_10_2x0",    ChandelierExitStrategy(10, 2.0, 0.005, S,      "_B")),
    ("Chand_10_2x5",    ChandelierExitStrategy(10, 2.5, 0.006, S,      "_C")),
    ("Chand_10_3x0",    ChandelierExitStrategy(10, 3.0, 0.006, S,      "_D")),
    ("Chand_14_1x5",    ChandelierExitStrategy(14, 1.5, 0.005, S,      "_E")),
    ("Chand_14_2x0",    ChandelierExitStrategy(14, 2.0, 0.006, S,      "_F")),
    ("Chand_14_2x5",    ChandelierExitStrategy(14, 2.5, 0.006, S,      "_G")),
    ("Chand_14_3x0",    ChandelierExitStrategy(14, 3.0, 0.007, S,      "_H")),
    ("Chand_20_2x0",    ChandelierExitStrategy(20, 2.0, 0.006, S,      "_I")),
    ("Chand_20_2x5",    ChandelierExitStrategy(20, 2.5, 0.007, S,      "_J")),
    ("Chand_20_3x5",    ChandelierExitStrategy(20, 3.5, 0.007, S,      "_K")),
    ("Chand_8_1x5",     ChandelierExitStrategy( 8, 1.5, 0.005, S,      "_L")),
    ("Chand_8_2x0",     ChandelierExitStrategy( 8, 2.0, 0.005, S,      "_M")),
    ("Chand_8_2x5",     ChandelierExitStrategy( 8, 2.5, 0.006, S,      "_N")),
    ("Chand_15_2x0",    ChandelierExitStrategy(15, 2.0, 0.006, S,      "_O")),
    ("Chand_15_3x0",    ChandelierExitStrategy(15, 3.0, 0.007, S,      "_P")),
    ("Chand_10_2x0H",   ChandelierExitStrategy(10, 2.0, 0.004, S*1.2,  "_HiStk")),
    ("Chand_14_2x5H",   ChandelierExitStrategy(14, 2.5, 0.005, S*1.2,  "_HiStk")),
    ("Chand_20_2x0H",   ChandelierExitStrategy(20, 2.0, 0.005, S*1.2,  "_HiStk")),
    ("Chand_10_3x0H",   ChandelierExitStrategy(10, 3.0, 0.004, S*1.2,  "_HiStk")),
    ("Chand_12_2x0",    ChandelierExitStrategy(12, 2.0, 0.005, S,      "_Q")),
    ("Chand_12_2x5",    ChandelierExitStrategy(12, 2.5, 0.006, S,      "_R")),
    ("Chand_12_3x0",    ChandelierExitStrategy(12, 3.0, 0.007, S,      "_S")),
    ("Chand_18_2x0",    ChandelierExitStrategy(18, 2.0, 0.006, S,      "_T")),
    ("Chand_18_3x0",    ChandelierExitStrategy(18, 3.0, 0.007, S,      "_U")),
    ("Chand_10_1x5S",   ChandelierExitStrategy(10, 1.5, 0.008, S*0.9,  "_Cons")),
    ("Chand_14_2x0S",   ChandelierExitStrategy(14, 2.0, 0.009, S*0.9,  "_Cons")),
    ("Chand_20_2x5S",   ChandelierExitStrategy(20, 2.5, 0.009, S*0.9,  "_Cons")),
    ("Chand_10_2x0X",   ChandelierExitStrategy(10, 2.0, 0.003, S*1.3,  "_Agr")),
    ("Chand_14_1x5X",   ChandelierExitStrategy(14, 1.5, 0.003, S*1.3,  "_Agr")),
    ("Chand_8_3x0",     ChandelierExitStrategy( 8, 3.0, 0.006, S,      "_V")),
    ("Chand_25_2x5",    ChandelierExitStrategy(25, 2.5, 0.007, S,      "_W")),
    ("Chand_25_3x0",    ChandelierExitStrategy(25, 3.0, 0.008, S,      "_X")),
    ("Chand_10_1x8",    ChandelierExitStrategy(10, 1.8, 0.005, S,      "_Y")),
    ("Chand_14_1x8",    ChandelierExitStrategy(14, 1.8, 0.005, S,      "_Z")),
    ("Chand_14_2x0M",   ChandelierExitStrategy(14, 2.0, 0.005, S*1.1,  "_Mid")),
    ("Chand_20_2x0M",   ChandelierExitStrategy(20, 2.0, 0.006, S*1.1,  "_Mid")),
    ("Chand_10_2x5M",   ChandelierExitStrategy(10, 2.5, 0.005, S*1.1,  "_Mid")),
    ("Chand_12_1x5",    ChandelierExitStrategy(12, 1.5, 0.005, S,      "_A2")),
    ("Chand_16_2x0",    ChandelierExitStrategy(16, 2.0, 0.006, S,      "_A2")),
    ("Chand_22_2x5",    ChandelierExitStrategy(22, 2.5, 0.007, S,      "_A2")),
    ("Chand_8_1x8",     ChandelierExitStrategy( 8, 1.8, 0.005, S,      "_A2")),
    ("Chand_20_1x5",    ChandelierExitStrategy(20, 1.5, 0.006, S,      "_A2")),
    ("Chand_14_3x5",    ChandelierExitStrategy(14, 3.5, 0.007, S,      "_A3")),
    ("Chand_10_3x5",    ChandelierExitStrategy(10, 3.5, 0.007, S,      "_A3")),

    # ── FAMILIA 148: FractalDimension (136-175) ───────────────────────────────
    ("FracD_15_Trnd",   FractalDimensionStrategy(15, 1.20, 1.35, 'trend',    0.005, S,      "_A")),
    ("FracD_15_Rev",    FractalDimensionStrategy(15, 1.20, 1.35, 'reversal', 0.005, S,      "_B")),
    ("FracD_15_Auto",   FractalDimensionStrategy(15, 1.22, 1.33, 'auto',     0.005, S,      "_C")),
    ("FracD_20_Trnd",   FractalDimensionStrategy(20, 1.18, 1.35, 'trend',    0.006, S,      "_D")),
    ("FracD_20_Rev",    FractalDimensionStrategy(20, 1.18, 1.35, 'reversal', 0.006, S,      "_E")),
    ("FracD_20_Auto",   FractalDimensionStrategy(20, 1.20, 1.32, 'auto',     0.006, S,      "_F")),
    ("FracD_10_Trnd",   FractalDimensionStrategy(10, 1.22, 1.38, 'trend',    0.005, S,      "_G")),
    ("FracD_10_Rev",    FractalDimensionStrategy(10, 1.22, 1.38, 'reversal', 0.005, S,      "_H")),
    ("FracD_25_Trnd",   FractalDimensionStrategy(25, 1.18, 1.35, 'trend',    0.007, S,      "_I")),
    ("FracD_25_Auto",   FractalDimensionStrategy(25, 1.20, 1.33, 'auto',     0.007, S,      "_J")),
    ("FracD_15_TrndH",  FractalDimensionStrategy(15, 1.20, 1.35, 'trend',    0.004, S*1.2,  "_HiStk")),
    ("FracD_20_RevH",   FractalDimensionStrategy(20, 1.18, 1.35, 'reversal', 0.004, S*1.2,  "_HiStk")),
    ("FracD_15_AutoH",  FractalDimensionStrategy(15, 1.22, 1.33, 'auto',     0.004, S*1.2,  "_HiStk")),
    ("FracD_12_Trnd",   FractalDimensionStrategy(12, 1.21, 1.36, 'trend',    0.005, S,      "_K")),
    ("FracD_12_Rev",    FractalDimensionStrategy(12, 1.21, 1.36, 'reversal', 0.005, S,      "_L")),
    ("FracD_18_Trnd",   FractalDimensionStrategy(18, 1.19, 1.34, 'trend',    0.006, S,      "_M")),
    ("FracD_18_Auto",   FractalDimensionStrategy(18, 1.21, 1.32, 'auto',     0.006, S,      "_N")),
    ("FracD_15_TrndS",  FractalDimensionStrategy(15, 1.15, 1.40, 'trend',    0.008, S*0.9,  "_Cons")),
    ("FracD_20_AutoS",  FractalDimensionStrategy(20, 1.15, 1.40, 'auto',     0.009, S*0.9,  "_Cons")),
    ("FracD_15_TrndX",  FractalDimensionStrategy(15, 1.22, 1.32, 'trend',    0.003, S*1.3,  "_Agr")),
    ("FracD_20_TrndX",  FractalDimensionStrategy(20, 1.20, 1.32, 'trend',    0.003, S*1.3,  "_Agr")),
    ("FracD_10_Auto",   FractalDimensionStrategy(10, 1.23, 1.36, 'auto',     0.005, S,      "_O")),
    ("FracD_22_Trnd",   FractalDimensionStrategy(22, 1.19, 1.34, 'trend',    0.007, S,      "_P")),
    ("FracD_22_Rev",    FractalDimensionStrategy(22, 1.19, 1.34, 'reversal', 0.007, S,      "_Q")),
    ("FracD_8_Trnd",    FractalDimensionStrategy( 8, 1.23, 1.37, 'trend',    0.005, S,      "_R")),
    ("FracD_8_Rev",     FractalDimensionStrategy( 8, 1.23, 1.37, 'reversal', 0.005, S,      "_S")),
    ("FracD_15_TrndM",  FractalDimensionStrategy(15, 1.20, 1.35, 'trend',    0.005, S*1.1,  "_Mid")),
    ("FracD_20_AutoM",  FractalDimensionStrategy(20, 1.20, 1.33, 'auto',     0.006, S*1.1,  "_Mid")),
    ("FracD_12_Auto",   FractalDimensionStrategy(12, 1.21, 1.35, 'auto',     0.005, S,      "_T")),
    ("FracD_16_Trnd",   FractalDimensionStrategy(16, 1.20, 1.35, 'trend',    0.006, S,      "_U")),
    ("FracD_16_Rev",    FractalDimensionStrategy(16, 1.20, 1.35, 'reversal', 0.006, S,      "_V")),
    ("FracD_20_TrndH2", FractalDimensionStrategy(20, 1.18, 1.35, 'trend',    0.004, S*1.2,  "_HiStk2")),
    ("FracD_25_RevH",   FractalDimensionStrategy(25, 1.18, 1.35, 'reversal', 0.004, S*1.2,  "_HiStk2")),
    ("FracD_14_Trnd",   FractalDimensionStrategy(14, 1.20, 1.35, 'trend',    0.005, S,      "_W")),
    ("FracD_14_Rev",    FractalDimensionStrategy(14, 1.20, 1.35, 'reversal', 0.005, S,      "_X")),
    ("FracD_14_Auto",   FractalDimensionStrategy(14, 1.21, 1.33, 'auto',     0.005, S,      "_Y")),
    ("FracD_18_Rev",    FractalDimensionStrategy(18, 1.19, 1.34, 'reversal', 0.006, S,      "_Z")),
    ("FracD_10_Trnd2",  FractalDimensionStrategy(10, 1.20, 1.37, 'trend',    0.005, S,      "_A2")),
    ("FracD_25_Rev",    FractalDimensionStrategy(25, 1.18, 1.35, 'reversal', 0.007, S,      "_A2")),
    ("FracD_20_Rev2",   FractalDimensionStrategy(20, 1.16, 1.36, 'reversal', 0.006, S,      "_A3")),

    # ── FAMILIA 149: TTMSqueeze (176-215) ─────────────────────────────────────
    ("TTMSq_10_2x1x5",  TTMSqueezeStrategy(10, 2.0, 1.5, 0.005, S,      "_A")),
    ("TTMSq_10_2x1x8",  TTMSqueezeStrategy(10, 2.0, 1.8, 0.005, S,      "_B")),
    ("TTMSq_10_2x5x2",  TTMSqueezeStrategy(10, 2.5, 2.0, 0.006, S,      "_C")),
    ("TTMSq_14_2x1x5",  TTMSqueezeStrategy(14, 2.0, 1.5, 0.005, S,      "_D")),
    ("TTMSq_14_2x1x8",  TTMSqueezeStrategy(14, 2.0, 1.8, 0.006, S,      "_E")),
    ("TTMSq_14_2x5x2",  TTMSqueezeStrategy(14, 2.5, 2.0, 0.006, S,      "_F")),
    ("TTMSq_20_2x1x5",  TTMSqueezeStrategy(20, 2.0, 1.5, 0.006, S,      "_G")),
    ("TTMSq_20_2x5x2",  TTMSqueezeStrategy(20, 2.5, 2.0, 0.007, S,      "_H")),
    ("TTMSq_10_1x5x1x2",TTMSqueezeStrategy(10, 1.5, 1.2, 0.005, S,      "_I")),
    ("TTMSq_14_1x5x1x2",TTMSqueezeStrategy(14, 1.5, 1.2, 0.005, S,      "_J")),
    ("TTMSq_10_2x0H",   TTMSqueezeStrategy(10, 2.0, 1.5, 0.004, S*1.2,  "_HiStk")),
    ("TTMSq_14_2x5H",   TTMSqueezeStrategy(14, 2.5, 2.0, 0.004, S*1.2,  "_HiStk")),
    ("TTMSq_20_2x0H",   TTMSqueezeStrategy(20, 2.0, 1.5, 0.005, S*1.2,  "_HiStk")),
    ("TTMSq_8_2x1x5",   TTMSqueezeStrategy( 8, 2.0, 1.5, 0.005, S,      "_K")),
    ("TTMSq_8_2x5x2",   TTMSqueezeStrategy( 8, 2.5, 2.0, 0.006, S,      "_L")),
    ("TTMSq_12_2x1x5",  TTMSqueezeStrategy(12, 2.0, 1.5, 0.005, S,      "_M")),
    ("TTMSq_12_2x5x2",  TTMSqueezeStrategy(12, 2.5, 2.0, 0.006, S,      "_N")),
    ("TTMSq_15_2x1x8",  TTMSqueezeStrategy(15, 2.0, 1.8, 0.006, S,      "_O")),
    ("TTMSq_15_2x5x1x8",TTMSqueezeStrategy(15, 2.5, 1.8, 0.006, S,      "_P")),
    ("TTMSq_10_Cons",   TTMSqueezeStrategy(10, 2.0, 1.5, 0.008, S*0.9,  "_Cons")),
    ("TTMSq_14_Cons",   TTMSqueezeStrategy(14, 2.0, 1.8, 0.009, S*0.9,  "_Cons")),
    ("TTMSq_20_Cons",   TTMSqueezeStrategy(20, 2.5, 2.0, 0.009, S*0.9,  "_Cons")),
    ("TTMSq_10_Agr",    TTMSqueezeStrategy(10, 1.5, 1.2, 0.003, S*1.3,  "_Agr")),
    ("TTMSq_14_Agr",    TTMSqueezeStrategy(14, 1.5, 1.2, 0.003, S*1.3,  "_Agr")),
    ("TTMSq_18_2x2x0",  TTMSqueezeStrategy(18, 2.0, 2.0, 0.006, S,      "_Q")),
    ("TTMSq_18_2x5x1x5",TTMSqueezeStrategy(18, 2.5, 1.5, 0.007, S,      "_R")),
    ("TTMSq_10_3x2x0",  TTMSqueezeStrategy(10, 3.0, 2.0, 0.006, S,      "_S")),
    ("TTMSq_14_3x2x0",  TTMSqueezeStrategy(14, 3.0, 2.0, 0.007, S,      "_T")),
    ("TTMSq_20_3x2x5",  TTMSqueezeStrategy(20, 3.0, 2.5, 0.007, S,      "_U")),
    ("TTMSq_10_2x0M",   TTMSqueezeStrategy(10, 2.0, 1.5, 0.005, S*1.1,  "_Mid")),
    ("TTMSq_14_2x0M",   TTMSqueezeStrategy(14, 2.0, 1.8, 0.005, S*1.1,  "_Mid")),
    ("TTMSq_20_2x5M",   TTMSqueezeStrategy(20, 2.5, 2.0, 0.006, S*1.1,  "_Mid")),
    ("TTMSq_25_2x1x5",  TTMSqueezeStrategy(25, 2.0, 1.5, 0.007, S,      "_V")),
    ("TTMSq_25_2x5x2",  TTMSqueezeStrategy(25, 2.5, 2.0, 0.007, S,      "_W")),
    ("TTMSq_10_2x2x2",  TTMSqueezeStrategy(10, 2.0, 2.2, 0.006, S,      "_X")),
    ("TTMSq_14_2x2x2",  TTMSqueezeStrategy(14, 2.0, 2.2, 0.006, S,      "_Y")),
    ("TTMSq_8_1x5x1x2", TTMSqueezeStrategy( 8, 1.5, 1.2, 0.005, S,      "_Z")),
    ("TTMSq_12_1x8x1x5",TTMSqueezeStrategy(12, 1.8, 1.5, 0.005, S,      "_A2")),
    ("TTMSq_16_2x1x8",  TTMSqueezeStrategy(16, 2.0, 1.8, 0.006, S,      "_A2")),
    ("TTMSq_22_2x2x0",  TTMSqueezeStrategy(22, 2.0, 2.0, 0.007, S,      "_A2")),

    # ── FAMILIA 150: ElderRay (216-255) ───────────────────────────────────────
    ("Elder_8_A",       ElderRayStrategy( 8, 0.003, 0.003, 0.005, S,      "_A")),
    ("Elder_10_A",      ElderRayStrategy(10, 0.004, 0.004, 0.005, S,      "_B")),
    ("Elder_12_A",      ElderRayStrategy(12, 0.005, 0.005, 0.006, S,      "_C")),
    ("Elder_14_A",      ElderRayStrategy(14, 0.005, 0.005, 0.006, S,      "_D")),
    ("Elder_20_A",      ElderRayStrategy(20, 0.007, 0.007, 0.007, S,      "_E")),
    ("Elder_8_B",       ElderRayStrategy( 8, 0.002, 0.002, 0.004, S,      "_F")),
    ("Elder_10_B",      ElderRayStrategy(10, 0.003, 0.003, 0.004, S,      "_G")),
    ("Elder_15_A",      ElderRayStrategy(15, 0.006, 0.006, 0.006, S,      "_H")),
    ("Elder_10_H",      ElderRayStrategy(10, 0.003, 0.003, 0.004, S*1.2,  "_HiStk")),
    ("Elder_14_H",      ElderRayStrategy(14, 0.004, 0.004, 0.005, S*1.2,  "_HiStk")),
    ("Elder_20_H",      ElderRayStrategy(20, 0.006, 0.006, 0.006, S*1.2,  "_HiStk")),
    ("Elder_8_Cons",    ElderRayStrategy( 8, 0.006, 0.006, 0.009, S*0.9,  "_Cons")),
    ("Elder_12_Cons",   ElderRayStrategy(12, 0.008, 0.008, 0.009, S*0.9,  "_Cons")),
    ("Elder_10_Agr",    ElderRayStrategy(10, 0.002, 0.002, 0.003, S*1.3,  "_Agr")),
    ("Elder_14_Agr",    ElderRayStrategy(14, 0.003, 0.003, 0.003, S*1.3,  "_Agr")),
    ("Elder_18_A",      ElderRayStrategy(18, 0.006, 0.006, 0.007, S,      "_I")),
    ("Elder_8_C",       ElderRayStrategy( 8, 0.004, 0.004, 0.005, S,      "_J")),
    ("Elder_10_C",      ElderRayStrategy(10, 0.005, 0.005, 0.006, S,      "_K")),
    ("Elder_12_B",      ElderRayStrategy(12, 0.004, 0.004, 0.005, S,      "_L")),
    ("Elder_16_A",      ElderRayStrategy(16, 0.006, 0.006, 0.006, S,      "_M")),
    ("Elder_22_A",      ElderRayStrategy(22, 0.007, 0.007, 0.008, S,      "_N")),
    ("Elder_25_A",      ElderRayStrategy(25, 0.008, 0.008, 0.008, S,      "_O")),
    ("Elder_10_M",      ElderRayStrategy(10, 0.003, 0.003, 0.004, S*1.1,  "_Mid")),
    ("Elder_14_M",      ElderRayStrategy(14, 0.005, 0.005, 0.005, S*1.1,  "_Mid")),
    ("Elder_20_M",      ElderRayStrategy(20, 0.006, 0.006, 0.006, S*1.1,  "_Mid")),
    ("Elder_8_D",       ElderRayStrategy( 8, 0.005, 0.005, 0.006, S,      "_P")),
    ("Elder_12_C",      ElderRayStrategy(12, 0.006, 0.006, 0.007, S,      "_Q")),
    ("Elder_14_B",      ElderRayStrategy(14, 0.007, 0.007, 0.008, S,      "_R")),
    ("Elder_20_B",      ElderRayStrategy(20, 0.005, 0.005, 0.006, S,      "_S")),
    ("Elder_10_H2",     ElderRayStrategy(10, 0.004, 0.004, 0.004, S*1.2,  "_HiStk2")),
    ("Elder_12_H2",     ElderRayStrategy(12, 0.005, 0.005, 0.005, S*1.2,  "_HiStk2")),
    ("Elder_18_B",      ElderRayStrategy(18, 0.005, 0.005, 0.006, S,      "_T")),
    ("Elder_9_A",       ElderRayStrategy( 9, 0.003, 0.003, 0.005, S,      "_U")),
    ("Elder_11_A",      ElderRayStrategy(11, 0.004, 0.004, 0.005, S,      "_V")),
    ("Elder_13_A",      ElderRayStrategy(13, 0.005, 0.005, 0.006, S,      "_W")),
    ("Elder_10_Cons2",  ElderRayStrategy(10, 0.007, 0.007, 0.010, S*0.9,  "_Cons2")),
    ("Elder_20_Agr",    ElderRayStrategy(20, 0.004, 0.004, 0.003, S*1.3,  "_Agr2")),
    ("Elder_8_Agr",     ElderRayStrategy( 8, 0.002, 0.002, 0.003, S*1.3,  "_Agr2")),
    ("Elder_15_H",      ElderRayStrategy(15, 0.005, 0.005, 0.005, S*1.2,  "_HiStk3")),
    ("Elder_25_H",      ElderRayStrategy(25, 0.007, 0.007, 0.007, S*1.2,  "_HiStk3")),

    # ── FAMILIA 151: AdaptiveRSI (256-295) ────────────────────────────────────
    ("ARSI_5_20_Rev",   AdaptiveRSIStrategy( 5, 20, 70, 30, 'reversal', S,      "_A")),
    ("ARSI_5_20_Trnd",  AdaptiveRSIStrategy( 5, 20, 65, 35, 'trend',    S,      "_B")),
    ("ARSI_7_20_Rev",   AdaptiveRSIStrategy( 7, 20, 72, 28, 'reversal', S,      "_C")),
    ("ARSI_7_25_Trnd",  AdaptiveRSIStrategy( 7, 25, 65, 35, 'trend',    S,      "_D")),
    ("ARSI_8_25_Rev",   AdaptiveRSIStrategy( 8, 25, 70, 30, 'reversal', S,      "_E")),
    ("ARSI_5_15_Rev",   AdaptiveRSIStrategy( 5, 15, 75, 25, 'reversal', S,      "_F")),
    ("ARSI_6_18_Rev",   AdaptiveRSIStrategy( 6, 18, 72, 28, 'reversal', S,      "_G")),
    ("ARSI_8_20_Trnd",  AdaptiveRSIStrategy( 8, 20, 62, 38, 'trend',    S,      "_H")),
    ("ARSI_10_25_Rev",  AdaptiveRSIStrategy(10, 25, 70, 30, 'reversal', S,      "_I")),
    ("ARSI_10_30_Trnd", AdaptiveRSIStrategy(10, 30, 60, 40, 'trend',    S,      "_J")),
    ("ARSI_5_20_RevH",  AdaptiveRSIStrategy( 5, 20, 70, 30, 'reversal', S*1.2,  "_HiStk")),
    ("ARSI_8_25_TrndH", AdaptiveRSIStrategy( 8, 25, 62, 38, 'trend',    S*1.2,  "_HiStk")),
    ("ARSI_10_25_RevH", AdaptiveRSIStrategy(10, 25, 68, 32, 'reversal', S*1.2,  "_HiStk")),
    ("ARSI_5_20_RevS",  AdaptiveRSIStrategy( 5, 20, 78, 22, 'reversal', S*0.9,  "_Cons")),
    ("ARSI_8_25_RevS",  AdaptiveRSIStrategy( 8, 25, 78, 22, 'reversal', S*0.9,  "_Cons")),
    ("ARSI_5_20_RevX",  AdaptiveRSIStrategy( 5, 20, 65, 35, 'reversal', S*1.3,  "_Agr")),
    ("ARSI_7_20_TrndX", AdaptiveRSIStrategy( 7, 20, 60, 40, 'trend',    S*1.3,  "_Agr")),
    ("ARSI_6_20_Rev",   AdaptiveRSIStrategy( 6, 20, 71, 29, 'reversal', S,      "_K")),
    ("ARSI_6_22_Trnd",  AdaptiveRSIStrategy( 6, 22, 63, 37, 'trend',    S,      "_L")),
    ("ARSI_9_22_Rev",   AdaptiveRSIStrategy( 9, 22, 71, 29, 'reversal', S,      "_M")),
    ("ARSI_9_28_Trnd",  AdaptiveRSIStrategy( 9, 28, 62, 38, 'trend',    S,      "_N")),
    ("ARSI_5_25_Rev",   AdaptiveRSIStrategy( 5, 25, 73, 27, 'reversal', S,      "_O")),
    ("ARSI_7_15_Rev",   AdaptiveRSIStrategy( 7, 15, 74, 26, 'reversal', S,      "_P")),
    ("ARSI_10_20_Rev",  AdaptiveRSIStrategy(10, 20, 70, 30, 'reversal', S,      "_Q")),
    ("ARSI_5_20_TrndM", AdaptiveRSIStrategy( 5, 20, 62, 38, 'trend',    S*1.1,  "_Mid")),
    ("ARSI_8_25_RevM",  AdaptiveRSIStrategy( 8, 25, 70, 30, 'reversal', S*1.1,  "_Mid")),
    ("ARSI_10_30_RevM", AdaptiveRSIStrategy(10, 30, 68, 32, 'reversal', S*1.1,  "_Mid")),
    ("ARSI_6_18_Trnd",  AdaptiveRSIStrategy( 6, 18, 63, 37, 'trend',    S,      "_R")),
    ("ARSI_8_18_Rev",   AdaptiveRSIStrategy( 8, 18, 72, 28, 'reversal', S,      "_S")),
    ("ARSI_10_22_Rev",  AdaptiveRSIStrategy(10, 22, 70, 30, 'reversal', S,      "_T")),
    ("ARSI_5_15_Trnd",  AdaptiveRSIStrategy( 5, 15, 62, 38, 'trend',    S,      "_U")),
    ("ARSI_7_20_RevH2", AdaptiveRSIStrategy( 7, 20, 70, 30, 'reversal', S*1.2,  "_HiStk2")),
    ("ARSI_9_25_RevH",  AdaptiveRSIStrategy( 9, 25, 70, 30, 'reversal', S*1.2,  "_HiStk2")),
    ("ARSI_5_20_Cons2", AdaptiveRSIStrategy( 5, 20, 80, 20, 'reversal', S*0.9,  "_Cons2")),
    ("ARSI_10_25_Agr",  AdaptiveRSIStrategy(10, 25, 65, 35, 'reversal', S*1.3,  "_Agr2")),
    ("ARSI_6_20_H",     AdaptiveRSIStrategy( 6, 20, 70, 30, 'reversal', S*1.2,  "_HiStk3")),
    ("ARSI_9_20_H",     AdaptiveRSIStrategy( 9, 20, 70, 30, 'reversal', S*1.2,  "_HiStk3")),
    ("ARSI_8_30_Rev",   AdaptiveRSIStrategy( 8, 30, 70, 30, 'reversal', S,      "_V")),
    ("ARSI_10_15_Rev",  AdaptiveRSIStrategy(10, 15, 73, 27, 'reversal', S,      "_W")),
    ("ARSI_7_30_Trnd",  AdaptiveRSIStrategy( 7, 30, 60, 40, 'trend',    S,      "_X")),

    # ── FAMILIA 152: CrossTimeframe (296-335) ─────────────────────────────────
    ("CTF_3_10_20",     CrossTimeframeStrategy( 3, 10, 20, 2.5, 0.005, S,      "_A")),
    ("CTF_5_12_22",     CrossTimeframeStrategy( 5, 12, 22, 2.5, 0.005, S,      "_B")),
    ("CTF_4_10_20",     CrossTimeframeStrategy( 4, 10, 20, 2.5, 0.005, S,      "_C")),
    ("CTF_5_15_25",     CrossTimeframeStrategy( 5, 15, 25, 2.5, 0.006, S,      "_D")),
    ("CTF_3_8_18",      CrossTimeframeStrategy( 3,  8, 18, 2.5, 0.005, S,      "_E")),
    ("CTF_6_12_22",     CrossTimeframeStrategy( 6, 12, 22, 2.5, 0.006, S,      "_F")),
    ("CTF_4_12_22",     CrossTimeframeStrategy( 4, 12, 22, 2.8, 0.005, S,      "_G")),
    ("CTF_5_10_20",     CrossTimeframeStrategy( 5, 10, 20, 2.8, 0.005, S,      "_H")),
    ("CTF_3_10_20H",    CrossTimeframeStrategy( 3, 10, 20, 2.0, 0.004, S*1.2,  "_HiStk")),
    ("CTF_5_12_22H",    CrossTimeframeStrategy( 5, 12, 22, 2.0, 0.004, S*1.2,  "_HiStk")),
    ("CTF_4_10_20H",    CrossTimeframeStrategy( 4, 10, 20, 2.2, 0.004, S*1.2,  "_HiStk")),
    ("CTF_3_10_20S",    CrossTimeframeStrategy( 3, 10, 20, 3.0, 0.008, S*0.9,  "_Cons")),
    ("CTF_5_15_25S",    CrossTimeframeStrategy( 5, 15, 25, 3.0, 0.009, S*0.9,  "_Cons")),
    ("CTF_3_8_18X",     CrossTimeframeStrategy( 3,  8, 18, 2.0, 0.003, S*1.3,  "_Agr")),
    ("CTF_5_10_20X",    CrossTimeframeStrategy( 5, 10, 20, 2.0, 0.003, S*1.3,  "_Agr")),
    ("CTF_6_15_25",     CrossTimeframeStrategy( 6, 15, 25, 2.5, 0.006, S,      "_I")),
    ("CTF_4_8_18",      CrossTimeframeStrategy( 4,  8, 18, 2.5, 0.005, S,      "_J")),
    ("CTF_3_12_22",     CrossTimeframeStrategy( 3, 12, 22, 2.5, 0.005, S,      "_K")),
    ("CTF_7_14_22",     CrossTimeframeStrategy( 7, 14, 22, 2.5, 0.006, S,      "_L")),
    ("CTF_5_10_22",     CrossTimeframeStrategy( 5, 10, 22, 2.5, 0.005, S,      "_M")),
    ("CTF_4_14_25",     CrossTimeframeStrategy( 4, 14, 25, 2.8, 0.006, S,      "_N")),
    ("CTF_3_10_20M",    CrossTimeframeStrategy( 3, 10, 20, 2.5, 0.005, S*1.1,  "_Mid")),
    ("CTF_5_12_22M",    CrossTimeframeStrategy( 5, 12, 22, 2.5, 0.005, S*1.1,  "_Mid")),
    ("CTF_4_10_18",     CrossTimeframeStrategy( 4, 10, 18, 2.5, 0.005, S,      "_O")),
    ("CTF_6_10_20",     CrossTimeframeStrategy( 6, 10, 20, 2.5, 0.005, S,      "_P")),
    ("CTF_5_8_20",      CrossTimeframeStrategy( 5,  8, 20, 2.8, 0.005, S,      "_Q")),
    ("CTF_3_8_22",      CrossTimeframeStrategy( 3,  8, 22, 2.5, 0.005, S,      "_R")),
    ("CTF_4_12_25",     CrossTimeframeStrategy( 4, 12, 25, 2.5, 0.006, S,      "_S")),
    ("CTF_7_12_20",     CrossTimeframeStrategy( 7, 12, 20, 2.5, 0.005, S,      "_T")),
    ("CTF_5_15_22",     CrossTimeframeStrategy( 5, 15, 22, 2.5, 0.006, S,      "_U")),
    ("CTF_3_10_20H2",   CrossTimeframeStrategy( 3, 10, 20, 2.2, 0.004, S*1.2,  "_HiStk2")),
    ("CTF_6_12_22H",    CrossTimeframeStrategy( 6, 12, 22, 2.2, 0.004, S*1.2,  "_HiStk2")),
    ("CTF_4_10_20S2",   CrossTimeframeStrategy( 4, 10, 20, 3.0, 0.009, S*0.9,  "_Cons2")),
    ("CTF_5_12_20X",    CrossTimeframeStrategy( 5, 12, 20, 2.0, 0.003, S*1.3,  "_Agr2")),
    ("CTF_3_8_18M",     CrossTimeframeStrategy( 3,  8, 18, 2.5, 0.005, S*1.1,  "_Mid2")),
    ("CTF_6_14_22",     CrossTimeframeStrategy( 6, 14, 22, 2.5, 0.006, S,      "_V")),
    ("CTF_4_9_20",      CrossTimeframeStrategy( 4,  9, 20, 2.5, 0.005, S,      "_W")),
    ("CTF_5_11_22",     CrossTimeframeStrategy( 5, 11, 22, 2.5, 0.005, S,      "_X")),
    ("CTF_3_13_22",     CrossTimeframeStrategy( 3, 13, 22, 2.5, 0.005, S,      "_Y")),
    ("CTF_6_10_22",     CrossTimeframeStrategy( 6, 10, 22, 2.5, 0.006, S,      "_Z")),

    # ── FAMILIA 153: PriceActionPattern (336-375) ─────────────────────────────
    ("PA_Eng_Mod",      PriceActionPatternStrategy('engulfing',   1.5, 1.5, 0.005, S,      "_A")),
    ("PA_Eng_Strc",     PriceActionPatternStrategy('engulfing',   2.0, 1.5, 0.006, S,      "_B")),
    ("PA_Eng_Max",      PriceActionPatternStrategy('engulfing',   2.5, 1.5, 0.007, S,      "_C")),
    ("PA_Ham_Mod",      PriceActionPatternStrategy('hammer',      1.5, 1.5, 0.005, S,      "_D")),
    ("PA_Ham_Strc",     PriceActionPatternStrategy('hammer',      1.5, 2.0, 0.006, S,      "_E")),
    ("PA_Ham_Max",      PriceActionPatternStrategy('hammer',      1.5, 2.5, 0.007, S,      "_F")),
    ("PA_IB_Mod",       PriceActionPatternStrategy('inside_break',1.5, 1.5, 0.005, S,      "_G")),
    ("PA_IB_Strc",      PriceActionPatternStrategy('inside_break',2.0, 1.5, 0.006, S,      "_H")),
    ("PA_IB_Max",       PriceActionPatternStrategy('inside_break',2.5, 1.5, 0.007, S,      "_I")),
    ("PA_Eng_ModH",     PriceActionPatternStrategy('engulfing',   1.5, 1.5, 0.004, S*1.2,  "_HiStk")),
    ("PA_Ham_ModH",     PriceActionPatternStrategy('hammer',      1.5, 1.5, 0.004, S*1.2,  "_HiStk")),
    ("PA_IB_ModH",      PriceActionPatternStrategy('inside_break',1.5, 1.5, 0.004, S*1.2,  "_HiStk")),
    ("PA_Eng_Cons",     PriceActionPatternStrategy('engulfing',   2.5, 1.5, 0.008, S*0.9,  "_Cons")),
    ("PA_Ham_Cons",     PriceActionPatternStrategy('hammer',      1.5, 3.0, 0.009, S*0.9,  "_Cons")),
    ("PA_IB_Cons",      PriceActionPatternStrategy('inside_break',2.5, 1.5, 0.008, S*0.9,  "_Cons")),
    ("PA_Eng_Agr",      PriceActionPatternStrategy('engulfing',   1.2, 1.5, 0.003, S*1.3,  "_Agr")),
    ("PA_Ham_Agr",      PriceActionPatternStrategy('hammer',      1.5, 1.2, 0.003, S*1.3,  "_Agr")),
    ("PA_IB_Agr",       PriceActionPatternStrategy('inside_break',1.2, 1.5, 0.003, S*1.3,  "_Agr")),
    ("PA_Eng_1x8",      PriceActionPatternStrategy('engulfing',   1.8, 1.5, 0.005, S,      "_J")),
    ("PA_Eng_2x2",      PriceActionPatternStrategy('engulfing',   2.2, 1.5, 0.006, S,      "_K")),
    ("PA_Ham_1x8",      PriceActionPatternStrategy('hammer',      1.5, 1.8, 0.005, S,      "_L")),
    ("PA_Ham_3x0",      PriceActionPatternStrategy('hammer',      1.5, 3.0, 0.007, S,      "_M")),
    ("PA_IB_1x8",       PriceActionPatternStrategy('inside_break',1.8, 1.5, 0.005, S,      "_N")),
    ("PA_IB_2x2",       PriceActionPatternStrategy('inside_break',2.2, 1.5, 0.006, S,      "_O")),
    ("PA_Eng_ModM",     PriceActionPatternStrategy('engulfing',   1.5, 1.5, 0.005, S*1.1,  "_Mid")),
    ("PA_Ham_ModM",     PriceActionPatternStrategy('hammer',      1.5, 2.0, 0.005, S*1.1,  "_Mid")),
    ("PA_IB_ModM",      PriceActionPatternStrategy('inside_break',1.5, 1.5, 0.005, S*1.1,  "_Mid")),
    ("PA_Eng_StrcH",    PriceActionPatternStrategy('engulfing',   2.0, 1.5, 0.004, S*1.2,  "_HiStk2")),
    ("PA_Ham_StrcH",    PriceActionPatternStrategy('hammer',      1.5, 2.5, 0.004, S*1.2,  "_HiStk2")),
    ("PA_IB_StrcH",     PriceActionPatternStrategy('inside_break',2.0, 1.5, 0.004, S*1.2,  "_HiStk2")),
    ("PA_Eng_1x5",      PriceActionPatternStrategy('engulfing',   1.5, 1.5, 0.005, S,      "_P")),
    ("PA_Ham_2x2",      PriceActionPatternStrategy('hammer',      1.5, 2.2, 0.006, S,      "_Q")),
    ("PA_IB_1x5",       PriceActionPatternStrategy('inside_break',1.5, 1.5, 0.005, S,      "_R")),
    ("PA_Eng_3x0",      PriceActionPatternStrategy('engulfing',   3.0, 1.5, 0.007, S,      "_S")),
    ("PA_IB_3x0",       PriceActionPatternStrategy('inside_break',3.0, 1.5, 0.007, S,      "_T")),
    ("PA_Ham_1x5",      PriceActionPatternStrategy('hammer',      1.5, 1.5, 0.005, S,      "_U")),
    ("PA_Eng_AgrH",     PriceActionPatternStrategy('engulfing',   1.2, 1.5, 0.003, S*1.3,  "_Agr2")),
    ("PA_IB_AgrH",      PriceActionPatternStrategy('inside_break',1.2, 1.5, 0.003, S*1.3,  "_Agr2")),
    ("PA_Ham_AgrH",     PriceActionPatternStrategy('hammer',      1.5, 1.2, 0.003, S*1.3,  "_Agr2")),
    ("PA_Eng_Cons2",    PriceActionPatternStrategy('engulfing',   3.0, 1.5, 0.009, S*0.9,  "_Cons2")),

    # ── FAMILIA 154: MomentumPersistence (376-444) ────────────────────────────
    ("MP_k5_p07",       MomentumPersistenceStrategy( 5, 0.70, False, 0.005, S,      "_A")),
    ("MP_k8_p07",       MomentumPersistenceStrategy( 8, 0.70, False, 0.005, S,      "_B")),
    ("MP_k10_p07",      MomentumPersistenceStrategy(10, 0.70, False, 0.006, S,      "_C")),
    ("MP_k12_p07",      MomentumPersistenceStrategy(12, 0.70, False, 0.006, S,      "_D")),
    ("MP_k15_p07",      MomentumPersistenceStrategy(15, 0.70, False, 0.007, S,      "_E")),
    ("MP_k5_p08",       MomentumPersistenceStrategy( 5, 0.80, False, 0.005, S,      "_F")),
    ("MP_k8_p08",       MomentumPersistenceStrategy( 8, 0.80, False, 0.005, S,      "_G")),
    ("MP_k10_p08",      MomentumPersistenceStrategy(10, 0.80, False, 0.006, S,      "_H")),
    ("MP_k12_p08",      MomentumPersistenceStrategy(12, 0.80, False, 0.006, S,      "_I")),
    ("MP_k15_p08",      MomentumPersistenceStrategy(15, 0.80, False, 0.007, S,      "_J")),
    ("MP_k5_p09",       MomentumPersistenceStrategy( 5, 0.90, False, 0.006, S,      "_K")),
    ("MP_k8_p09",       MomentumPersistenceStrategy( 8, 0.90, False, 0.006, S,      "_L")),
    ("MP_k10_p09",      MomentumPersistenceStrategy(10, 0.90, False, 0.007, S,      "_M")),
    ("MP_k5_p07_DC",    MomentumPersistenceStrategy( 5, 0.70, True,  0.005, S,      "_DC")),
    ("MP_k8_p07_DC",    MomentumPersistenceStrategy( 8, 0.70, True,  0.005, S,      "_DC")),
    ("MP_k10_p07_DC",   MomentumPersistenceStrategy(10, 0.70, True,  0.006, S,      "_DC")),
    ("MP_k12_p08_DC",   MomentumPersistenceStrategy(12, 0.80, True,  0.006, S,      "_DC")),
    ("MP_k15_p08_DC",   MomentumPersistenceStrategy(15, 0.80, True,  0.007, S,      "_DC")),
    ("MP_k8_p07H",      MomentumPersistenceStrategy( 8, 0.70, False, 0.004, S*1.2,  "_HiStk")),
    ("MP_k10_p07H",     MomentumPersistenceStrategy(10, 0.70, False, 0.005, S*1.2,  "_HiStk")),
    ("MP_k12_p08H",     MomentumPersistenceStrategy(12, 0.80, False, 0.005, S*1.2,  "_HiStk")),
    ("MP_k15_p08H",     MomentumPersistenceStrategy(15, 0.80, False, 0.005, S*1.2,  "_HiStk")),
    ("MP_k8_p09S",      MomentumPersistenceStrategy( 8, 0.90, False, 0.008, S*0.9,  "_Cons")),
    ("MP_k10_p09S",     MomentumPersistenceStrategy(10, 0.90, False, 0.009, S*0.9,  "_Cons")),
    ("MP_k12_p09S",     MomentumPersistenceStrategy(12, 0.90, False, 0.009, S*0.9,  "_Cons")),
    ("MP_k5_p07X",      MomentumPersistenceStrategy( 5, 0.70, False, 0.003, S*1.3,  "_Agr")),
    ("MP_k8_p07X",      MomentumPersistenceStrategy( 8, 0.70, False, 0.003, S*1.3,  "_Agr")),
    ("MP_k10_p07X",     MomentumPersistenceStrategy(10, 0.70, False, 0.003, S*1.3,  "_Agr")),
    ("MP_k8_p07M",      MomentumPersistenceStrategy( 8, 0.70, False, 0.005, S*1.1,  "_Mid")),
    ("MP_k10_p08M",     MomentumPersistenceStrategy(10, 0.80, False, 0.006, S*1.1,  "_Mid")),
    ("MP_k12_p07M",     MomentumPersistenceStrategy(12, 0.70, False, 0.006, S*1.1,  "_Mid")),
    ("MP_k15_p07",      MomentumPersistenceStrategy(15, 0.70, False, 0.007, S,      "_N")),
    ("MP_k6_p07",       MomentumPersistenceStrategy( 6, 0.70, False, 0.005, S,      "_O")),
    ("MP_k9_p08",       MomentumPersistenceStrategy( 9, 0.80, False, 0.006, S,      "_P")),
    ("MP_k11_p07",      MomentumPersistenceStrategy(11, 0.70, False, 0.006, S,      "_Q")),
    ("MP_k13_p08",      MomentumPersistenceStrategy(13, 0.80, False, 0.007, S,      "_R")),
    ("MP_k5_p08_DC",    MomentumPersistenceStrategy( 5, 0.80, True,  0.005, S,      "_DC2")),
    ("MP_k10_p08_DC",   MomentumPersistenceStrategy(10, 0.80, True,  0.006, S,      "_DC2")),
    ("MP_k15_p09_DC",   MomentumPersistenceStrategy(15, 0.90, True,  0.007, S,      "_DC2")),
    ("MP_k8_p08H2",     MomentumPersistenceStrategy( 8, 0.80, True,  0.004, S*1.2,  "_HiStk2")),
    ("MP_k12_p07H2",    MomentumPersistenceStrategy(12, 0.70, True,  0.005, S*1.2,  "_HiStk2")),
    ("MP_k10_p09X",     MomentumPersistenceStrategy(10, 0.90, False, 0.003, S*1.3,  "_Agr2")),
    ("MP_k5_p09S",      MomentumPersistenceStrategy( 5, 0.90, False, 0.008, S*0.9,  "_Cons2")),
    ("MP_k15_p09S",     MomentumPersistenceStrategy(15, 0.90, False, 0.010, S*0.9,  "_Cons2")),
    ("MP_k7_p07",       MomentumPersistenceStrategy( 7, 0.70, False, 0.005, S,      "_S")),
    ("MP_k7_p08",       MomentumPersistenceStrategy( 7, 0.80, False, 0.005, S,      "_T")),
    ("MP_k14_p07",      MomentumPersistenceStrategy(14, 0.70, False, 0.007, S,      "_U")),
    ("MP_k14_p08",      MomentumPersistenceStrategy(14, 0.80, False, 0.007, S,      "_V")),
    ("MP_k6_p08",       MomentumPersistenceStrategy( 6, 0.80, False, 0.005, S,      "_W")),
    ("MP_k9_p07",       MomentumPersistenceStrategy( 9, 0.70, False, 0.005, S,      "_X")),
    ("MP_k11_p08",      MomentumPersistenceStrategy(11, 0.80, False, 0.006, S,      "_Y")),
    ("MP_k13_p07",      MomentumPersistenceStrategy(13, 0.70, False, 0.007, S,      "_Z")),
    ("MP_k10_p07_DCH",  MomentumPersistenceStrategy(10, 0.70, True,  0.004, S*1.2,  "_HiStk3")),
    ("MP_k8_p09_DCH",   MomentumPersistenceStrategy( 8, 0.90, True,  0.004, S*1.2,  "_HiStk3")),
    ("MP_k12_p09_DCM",  MomentumPersistenceStrategy(12, 0.90, True,  0.006, S*1.1,  "_Mid2")),
    ("MP_k5_p07_DCX",   MomentumPersistenceStrategy( 5, 0.70, True,  0.003, S*1.3,  "_Agr3")),
    ("MP_k15_p07_DCM",  MomentumPersistenceStrategy(15, 0.70, True,  0.006, S*1.1,  "_Mid3")),
    ("MP_k10_p075",     MomentumPersistenceStrategy(10, 0.75, False, 0.006, S,      "_A2")),
    ("MP_k12_p075",     MomentumPersistenceStrategy(12, 0.75, False, 0.006, S,      "_B2")),
    ("MP_k8_p075",      MomentumPersistenceStrategy( 8, 0.75, False, 0.005, S,      "_C2")),
    ("MP_k15_p075",     MomentumPersistenceStrategy(15, 0.75, False, 0.007, S,      "_D2")),
    ("MP_k6_p09",       MomentumPersistenceStrategy( 6, 0.90, False, 0.006, S,      "_E2")),
    ("MP_k5_p075",      MomentumPersistenceStrategy( 5, 0.75, False, 0.005, S,      "_F2")),
    ("MP_k9_p09",       MomentumPersistenceStrategy( 9, 0.90, False, 0.006, S,      "_G2")),
    ("MP_k11_p09",      MomentumPersistenceStrategy(11, 0.90, False, 0.007, S,      "_H2")),
    ("MP_k7_p09",       MomentumPersistenceStrategy( 7, 0.90, False, 0.006, S,      "_I2")),
    ("MP_k13_p09",      MomentumPersistenceStrategy(13, 0.90, False, 0.007, S,      "_J2")),
    ("MP_k8_p075_DC",   MomentumPersistenceStrategy( 8, 0.75, True,  0.005, S,      "_DC3")),
    ("MP_k10_p075_DC",  MomentumPersistenceStrategy(10, 0.75, True,  0.006, S,      "_DC3")),
    ("MP_k5_p085",      MomentumPersistenceStrategy( 5, 0.85, False, 0.005, S,      "_E1")),
    ("MP_k6_p085",      MomentumPersistenceStrategy( 6, 0.85, False, 0.005, S,      "_E2")),
    ("MP_k9_p085",      MomentumPersistenceStrategy( 9, 0.85, False, 0.006, S,      "_E3")),
    ("MP_k11_p085",     MomentumPersistenceStrategy(11, 0.85, False, 0.006, S,      "_E4")),
    ("MP_k5_p075_DC",   MomentumPersistenceStrategy( 5, 0.75, True,  0.005, S,      "_DC4")),
    ("MP_k6_p075_DC",   MomentumPersistenceStrategy( 6, 0.75, True,  0.005, S,      "_DC5")),
    ("MP_k12_p075_DC",  MomentumPersistenceStrategy(12, 0.75, True,  0.006, S,      "_DC6")),
]

assert len(EXTRA3_STRATEGIES) == 451, \
    f"Expected 451 extra3 strategies, got {len(EXTRA3_STRATEGIES)}"


# ══════════════════════════════════════════════════════════════════════════════
#  NUEVAS CLASES v2500 (5 familias adicionales)
# ══════════════════════════════════════════════════════════════════════════════

class ZigZagStrategy(Strategy):
    """
    ZigZag simplificado: detecta pivotes mínimos/máximos significativos.
    Un zigzag alcista (mínimo → máximo crecientes) confirma UP.
    Un zigzag bajista (máximo → mínimo decrecientes) confirma DOWN.
    Diferente de DoubleTopBottom porque trabaja con la secuencia completa de pivotes.
    """
    def __init__(self, min_swing, n_pivots, mom_thr, stake, name_suffix=""):
        self.min_swing = min_swing   # movimiento mínimo para contar como pivote (0.005..0.025)
        self.n_pivots  = n_pivots    # número de pivotes mínimos a confirmar (2..4)
        self.mom_thr   = mom_thr
        self.stake     = stake
        self._name     = f"ZigZag sw={min_swing} p={n_pivots}{name_suffix}"
    @property
    def name(self): return self._name
    def _find_pivots(self, arr):
        pivots = [arr[0]]
        direction = None
        for v in arr[1:]:
            if direction is None:
                if abs(v - pivots[-1]) >= self.min_swing:
                    direction = 1 if v > pivots[-1] else -1
                    pivots.append(v)
            else:
                if direction == 1 and v > pivots[-1]:
                    pivots[-1] = v
                elif direction == -1 and v < pivots[-1]:
                    pivots[-1] = v
                elif abs(v - pivots[-1]) >= self.min_swing:
                    direction = -direction
                    pivots.append(v)
        return pivots
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        if n < 8: return None
        pivots = self._find_pivots(ups)
        if len(pivots) < self.n_pivots + 1: return None
        recent = pivots[-(self.n_pivots+1):]
        # Zigzag alcista: pivotes mínimos y máximos creciendo
        highs = recent[1::2]; lows = recent[::2]
        if len(highs) >= 2 and len(lows) >= 2:
            all_up = all(highs[i] < highs[i+1] for i in range(len(highs)-1)) and \
                     all(lows[i] < lows[i+1] for i in range(len(lows)-1))
            all_dn = all(highs[i] > highs[i+1] for i in range(len(highs)-1)) and \
                     all(lows[i] > lows[i+1] for i in range(len(lows)-1))
        else:
            all_up = all_dn = False
        if not all_up and not all_dn: return None
        side = 'UP' if all_up else 'DOWN'
        m = feat.get('mom_20', feat.get('mom_15', 0))
        if abs(m) < self.mom_thr: return None
        if ('UP' if m > 0 else 'DOWN') != side: return None
        if feat['is_erratic']: return None
        ei = min(15, n - 1)
        if ei < 5: return None
        return side, ei, self.stake


class DonchianChannelStrategy(Strategy):
    """
    Canal de Donchian: highest high / lowest low de N períodos.
    Rotura del canal → tendencia. Precio en el medio del canal → reversión.
    Clásico en sistemas de seguimiento de tendencia (Turtle Trading).
    """
    def __init__(self, dc_period, mode, mom_thr, stake, name_suffix=""):
        self.dc_period = dc_period   # período del canal (8..25)
        self.mode      = mode        # 'breakout' | 'reversal' | 'midline'
        self.mom_thr   = mom_thr
        self.stake     = stake
        self._name     = f"Donchian p={dc_period} {mode}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        p   = min(self.dc_period, n)
        if p < 5: return None
        seg = ups[:p]
        dc_hi  = max(seg)
        dc_lo  = min(seg)
        dc_mid = (dc_hi + dc_lo) / 2.0
        dc_rng = dc_hi - dc_lo
        if dc_rng < 1e-9: return None
        cur = ups[-1]
        pos_in_channel = (cur - dc_lo) / dc_rng   # 0=suelo, 1=techo
        m = feat.get('mom_20', feat.get('mom_15', 0))
        if abs(m) < self.mom_thr: return None
        side_m = 'UP' if m > 0 else 'DOWN'
        if self.mode == 'breakout':
            # Precio toca o supera el techo/suelo
            if cur >= dc_hi * 0.999 and m > 0:
                side = 'UP'
            elif cur <= dc_lo * 1.001 and m < 0:
                side = 'DOWN'
            else:
                return None
        elif self.mode == 'reversal':
            # Precio en extremos del canal → reversión
            if pos_in_channel > 0.85 and m < 0:
                side = 'DOWN'
            elif pos_in_channel < 0.15 and m > 0:
                side = 'UP'
            else:
                return None
        else:  # midline: cruce de la línea media
            if cur > dc_mid and side_m == 'UP':
                side = 'UP'
            elif cur < dc_mid and side_m == 'DOWN':
                side = 'DOWN'
            else:
                return None
        if feat['is_erratic']: return None
        ei = min(p, n - 1)
        if ei < 5: return None
        return side, ei, self.stake


class RSIDivergenceStrategy(Strategy):
    """
    Divergencia RSI-Precio: precio hace nuevo máximo pero RSI no (divergencia bajista),
    o precio hace nuevo mínimo pero RSI no (divergencia alcista).
    Señal contrarian potente — diferente de DivergenceStrategy que usa momentum simple.
    """
    def __init__(self, rsi_period, lookback, div_thr, mom_thr, stake, name_suffix=""):
        self.rsi_period = rsi_period   # período RSI (8..20)
        self.lookback   = lookback     # ventana de comparación (8..20)
        self.div_thr    = div_thr      # diferencia mínima en RSI para divergencia (3..10)
        self.mom_thr    = mom_thr
        self.stake      = stake
        self._name      = f"RSIDiv rsi={rsi_period} lb={lookback}{name_suffix}"
    @property
    def name(self): return self._name
    def _rsi(self, arr, period):
        n = len(arr)
        p = min(period, n-1)
        if p < 2: return 50.0
        diffs = np.diff(np.array(arr[:p+1]))
        gains  = diffs[diffs > 0]; losses = -diffs[diffs < 0]
        ag = float(np.mean(gains))  if len(gains)  > 0 else 0.0
        al = float(np.mean(losses)) if len(losses) > 0 else 1e-9
        return 100.0 - 100.0 / (1.0 + ag / max(al, 1e-9))
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        lb  = min(self.lookback, n // 2)
        if lb < 5 or n < lb * 2: return None
        # Comparar precio y RSI ahora vs lookback periodos atrás
        price_now  = ups[-1]
        price_prev = ups[n - lb - 1]
        rsi_now    = self._rsi(ups, self.rsi_period)
        rsi_prev   = self._rsi(ups[lb:], self.rsi_period)
        price_delta = price_now - price_prev
        rsi_delta   = rsi_now - rsi_prev
        m = feat.get('mom_20', feat.get('mom_15', 0))
        if abs(m) < self.mom_thr: return None
        # Divergencia alcista: precio baja pero RSI sube
        if price_delta < -0.005 and rsi_delta > self.div_thr and m > 0:
            side = 'UP'
        # Divergencia bajista: precio sube pero RSI baja
        elif price_delta > 0.005 and rsi_delta < -self.div_thr and m < 0:
            side = 'DOWN'
        else:
            return None
        if feat['is_erratic']: return None
        ei = min(self.lookback, n - 1)
        if ei < 5: return None
        return side, ei, self.stake


class ParabolicSARStrategy(Strategy):
    """
    Parabolic SAR simplificado: punto de parada y reversión que sigue al precio.
    SAR se mueve acelerando cuando el precio se aleja — ideal para tendencias.
    Diferente de ChandelierExit en la aceleración exponencial del punto de stop.
    """
    def __init__(self, af_start, af_max, mom_thr, stake, name_suffix=""):
        self.af_start = af_start   # factor de aceleración inicial (0.01..0.04)
        self.af_max   = af_max     # factor de aceleración máximo (0.15..0.30)
        self.mom_thr  = mom_thr
        self.stake    = stake
        self._name    = f"ParabolicSAR af={af_start}-{af_max}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        if n < 8: return None
        # Calcular SAR sobre la serie completa
        af    = self.af_start
        ep    = ups[0]            # extreme point
        sar   = ups[0]
        bull  = ups[1] > ups[0]   # inicio en tendencia alcista si segundo tick > primero
        sars  = [sar]
        for i in range(1, n):
            prev_sar = sar
            if bull:
                sar = prev_sar + af * (ep - prev_sar)
                sar = min(sar, ups[max(0, i-2)], ups[max(0, i-1)])
                if ups[i] > ep:
                    ep = ups[i]
                    af = min(af + self.af_start, self.af_max)
                if ups[i] < sar:   # reversión a bajista
                    bull = False; sar = ep; ep = ups[i]; af = self.af_start
            else:
                sar = prev_sar + af * (ep - prev_sar)
                sar = max(sar, ups[max(0, i-2)], ups[max(0, i-1)])
                if ups[i] < ep:
                    ep = ups[i]
                    af = min(af + self.af_start, self.af_max)
                if ups[i] > sar:   # reversión a alcista
                    bull = True; sar = ep; ep = ups[i]; af = self.af_start
            sars.append(sar)
        # Dirección actual del SAR
        cur_sar = sars[-1]
        cur_prc = ups[-1]
        side = 'UP' if cur_prc > cur_sar else 'DOWN'
        m = feat.get('mom_20', feat.get('mom_15', 0))
        if abs(m) < self.mom_thr: return None
        if ('UP' if m > 0 else 'DOWN') != side: return None
        if feat['is_erratic']: return None
        ei = min(12, n - 1)
        if ei < 5: return None
        return side, ei, self.stake


class MeanReversionBandStrategy(Strategy):
    """
    Bandas de reversión a la media con confirmación de velocidad de retorno.
    Cuando el precio está fuera de la banda superior/inferior Y la velocidad
    de retorno a la media aumenta → entrada contrarian.
    Diferente de ZscoreRev porque incluye la velocidad de retorno como filtro.
    """
    def __init__(self, band_period, band_mult, return_vel_thr, mom_thr, stake, name_suffix=""):
        self.band_period    = band_period    # (8..20)
        self.band_mult      = band_mult      # multiplicador de std (1.5..3.0)
        self.return_vel_thr = return_vel_thr # velocidad mínima de retorno (0.001..0.008)
        self.mom_thr        = mom_thr
        self.stake          = stake
        self._name          = f"MRBand p={band_period} m={band_mult}{name_suffix}"
    @property
    def name(self): return self._name
    def decide(self, feat, ph):
        ups = feat['ups']
        n   = len(ups)
        p   = min(self.band_period, n)
        if p < 5: return None
        seg  = ups[:p]
        mu   = float(np.mean(seg))
        std  = float(np.std(seg))
        if std < 1e-9: return None
        band_up = mu + self.band_mult * std
        band_dn = mu - self.band_mult * std
        cur     = ups[-1]
        # Precio fuera de banda
        above = cur > band_up
        below = cur < band_dn
        if not above and not below: return None
        # Velocidad de retorno: ¿el precio se está acercando a la media?
        if n >= 3:
            vel = ups[-1] - ups[-2]   # cambio en el último tick
        else:
            return None
        m = feat.get('mom_20', feat.get('mom_15', 0))
        if abs(m) < self.mom_thr: return None
        if above:
            # Precio por encima: buscamos que empiece a bajar (vel negativa)
            if vel >= -self.return_vel_thr: return None
            side = 'DOWN'
            if m > 0: return None   # momentum aún alcista, no entrar
        else:
            # Precio por debajo: buscamos que empiece a subir (vel positiva)
            if vel <= self.return_vel_thr: return None
            side = 'UP'
            if m < 0: return None   # momentum aún bajista
        if feat['is_erratic']: return None
        ei = min(p, n - 1)
        if ei < 5: return None
        return side, ei, self.stake


# ══════════════════════════════════════════════════════════════════════════════
#  EXTRA4_STRATEGIES (+500 estrategias para llegar a ~2500 agentes)
#  Nuevas familias v2500: ZigZag, Donchian, RSIDivergence, ParabolicSAR,
#  MeanReversionBand + variantes paramétricas de las mejores clases existentes
# ══════════════════════════════════════════════════════════════════════════════

EXTRA4_STRATEGIES: List[Tuple[str, Any]] = [

    # ── FAMILIA 155: ZigZag (1-40) ────────────────────────────────────────────
    ("ZZ_sw005_p2",     ZigZagStrategy(0.005, 2, 0.005, S,      "_A")),
    ("ZZ_sw005_p3",     ZigZagStrategy(0.005, 3, 0.005, S,      "_B")),
    ("ZZ_sw008_p2",     ZigZagStrategy(0.008, 2, 0.005, S,      "_C")),
    ("ZZ_sw008_p3",     ZigZagStrategy(0.008, 3, 0.006, S,      "_D")),
    ("ZZ_sw010_p2",     ZigZagStrategy(0.010, 2, 0.005, S,      "_E")),
    ("ZZ_sw010_p3",     ZigZagStrategy(0.010, 3, 0.006, S,      "_F")),
    ("ZZ_sw015_p2",     ZigZagStrategy(0.015, 2, 0.006, S,      "_G")),
    ("ZZ_sw015_p3",     ZigZagStrategy(0.015, 3, 0.007, S,      "_H")),
    ("ZZ_sw020_p2",     ZigZagStrategy(0.020, 2, 0.007, S,      "_I")),
    ("ZZ_sw020_p3",     ZigZagStrategy(0.020, 3, 0.007, S,      "_J")),
    ("ZZ_sw005_p2H",    ZigZagStrategy(0.005, 2, 0.004, S*1.2,  "_HiStk")),
    ("ZZ_sw008_p3H",    ZigZagStrategy(0.008, 3, 0.004, S*1.2,  "_HiStk")),
    ("ZZ_sw010_p3H",    ZigZagStrategy(0.010, 3, 0.004, S*1.2,  "_HiStk")),
    ("ZZ_sw015_p2H",    ZigZagStrategy(0.015, 2, 0.004, S*1.2,  "_HiStk")),
    ("ZZ_sw005_p2S",    ZigZagStrategy(0.005, 2, 0.008, S*0.9,  "_Cons")),
    ("ZZ_sw010_p3S",    ZigZagStrategy(0.010, 3, 0.009, S*0.9,  "_Cons")),
    ("ZZ_sw015_p3S",    ZigZagStrategy(0.015, 3, 0.009, S*0.9,  "_Cons")),
    ("ZZ_sw005_p4",     ZigZagStrategy(0.005, 4, 0.006, S,      "_K")),
    ("ZZ_sw008_p4",     ZigZagStrategy(0.008, 4, 0.006, S,      "_L")),
    ("ZZ_sw010_p4",     ZigZagStrategy(0.010, 4, 0.007, S,      "_M")),
    ("ZZ_sw005_p2X",    ZigZagStrategy(0.005, 2, 0.003, S*1.3,  "_Agr")),
    ("ZZ_sw008_p2X",    ZigZagStrategy(0.008, 2, 0.003, S*1.3,  "_Agr")),
    ("ZZ_sw010_p2X",    ZigZagStrategy(0.010, 2, 0.003, S*1.3,  "_Agr")),
    ("ZZ_sw012_p2",     ZigZagStrategy(0.012, 2, 0.006, S,      "_N")),
    ("ZZ_sw012_p3",     ZigZagStrategy(0.012, 3, 0.006, S,      "_O")),
    ("ZZ_sw018_p2",     ZigZagStrategy(0.018, 2, 0.006, S,      "_P")),
    ("ZZ_sw018_p3",     ZigZagStrategy(0.018, 3, 0.007, S,      "_Q")),
    ("ZZ_sw025_p2",     ZigZagStrategy(0.025, 2, 0.007, S,      "_R")),
    ("ZZ_sw005_p3M",    ZigZagStrategy(0.005, 3, 0.005, S*1.1,  "_Mid")),
    ("ZZ_sw010_p2M",    ZigZagStrategy(0.010, 2, 0.005, S*1.1,  "_Mid")),
    ("ZZ_sw015_p3M",    ZigZagStrategy(0.015, 3, 0.006, S*1.1,  "_Mid")),
    ("ZZ_sw008_p2M",    ZigZagStrategy(0.008, 2, 0.005, S*1.1,  "_Mid")),
    ("ZZ_sw006_p2",     ZigZagStrategy(0.006, 2, 0.005, S,      "_S")),
    ("ZZ_sw006_p3",     ZigZagStrategy(0.006, 3, 0.006, S,      "_T")),
    ("ZZ_sw007_p2",     ZigZagStrategy(0.007, 2, 0.005, S,      "_U")),
    ("ZZ_sw007_p3",     ZigZagStrategy(0.007, 3, 0.006, S,      "_V")),
    ("ZZ_sw009_p2",     ZigZagStrategy(0.009, 2, 0.005, S,      "_W")),
    ("ZZ_sw009_p3",     ZigZagStrategy(0.009, 3, 0.006, S,      "_X")),
    ("ZZ_sw020_p4",     ZigZagStrategy(0.020, 4, 0.007, S,      "_Y")),
    ("ZZ_sw015_p4",     ZigZagStrategy(0.015, 4, 0.007, S,      "_Z")),

    # ── FAMILIA 156: DonchianChannel (41-88) ─────────────────────────────────
    ("DC_8_brk",        DonchianChannelStrategy( 8, 'breakout', 0.005, S,      "_A")),
    ("DC_8_rev",        DonchianChannelStrategy( 8, 'reversal', 0.005, S,      "_B")),
    ("DC_8_mid",        DonchianChannelStrategy( 8, 'midline',  0.005, S,      "_C")),
    ("DC_10_brk",       DonchianChannelStrategy(10, 'breakout', 0.005, S,      "_D")),
    ("DC_10_rev",       DonchianChannelStrategy(10, 'reversal', 0.005, S,      "_E")),
    ("DC_10_mid",       DonchianChannelStrategy(10, 'midline',  0.005, S,      "_F")),
    ("DC_14_brk",       DonchianChannelStrategy(14, 'breakout', 0.006, S,      "_G")),
    ("DC_14_rev",       DonchianChannelStrategy(14, 'reversal', 0.006, S,      "_H")),
    ("DC_14_mid",       DonchianChannelStrategy(14, 'midline',  0.006, S,      "_I")),
    ("DC_20_brk",       DonchianChannelStrategy(20, 'breakout', 0.006, S,      "_J")),
    ("DC_20_rev",       DonchianChannelStrategy(20, 'reversal', 0.006, S,      "_K")),
    ("DC_20_mid",       DonchianChannelStrategy(20, 'midline',  0.006, S,      "_L")),
    ("DC_8_brkH",       DonchianChannelStrategy( 8, 'breakout', 0.004, S*1.2,  "_HiStk")),
    ("DC_14_revH",      DonchianChannelStrategy(14, 'reversal', 0.004, S*1.2,  "_HiStk")),
    ("DC_20_midH",      DonchianChannelStrategy(20, 'midline',  0.004, S*1.2,  "_HiStk")),
    ("DC_10_brkH",      DonchianChannelStrategy(10, 'breakout', 0.004, S*1.2,  "_HiStk")),
    ("DC_8_brkS",       DonchianChannelStrategy( 8, 'breakout', 0.009, S*0.9,  "_Cons")),
    ("DC_14_revS",      DonchianChannelStrategy(14, 'reversal', 0.009, S*0.9,  "_Cons")),
    ("DC_20_brkS",      DonchianChannelStrategy(20, 'breakout', 0.010, S*0.9,  "_Cons")),
    ("DC_8_brkX",       DonchianChannelStrategy( 8, 'breakout', 0.003, S*1.3,  "_Agr")),
    ("DC_10_revX",      DonchianChannelStrategy(10, 'reversal', 0.003, S*1.3,  "_Agr")),
    ("DC_12_brk",       DonchianChannelStrategy(12, 'breakout', 0.005, S,      "_M")),
    ("DC_12_rev",       DonchianChannelStrategy(12, 'reversal', 0.005, S,      "_N")),
    ("DC_12_mid",       DonchianChannelStrategy(12, 'midline',  0.005, S,      "_O")),
    ("DC_15_brk",       DonchianChannelStrategy(15, 'breakout', 0.006, S,      "_P")),
    ("DC_15_rev",       DonchianChannelStrategy(15, 'reversal', 0.006, S,      "_Q")),
    ("DC_18_brk",       DonchianChannelStrategy(18, 'breakout', 0.006, S,      "_R")),
    ("DC_18_rev",       DonchianChannelStrategy(18, 'reversal', 0.006, S,      "_S")),
    ("DC_25_brk",       DonchianChannelStrategy(25, 'breakout', 0.007, S,      "_T")),
    ("DC_25_rev",       DonchianChannelStrategy(25, 'reversal', 0.007, S,      "_U")),
    ("DC_10_brkM",      DonchianChannelStrategy(10, 'breakout', 0.005, S*1.1,  "_Mid")),
    ("DC_14_brkM",      DonchianChannelStrategy(14, 'breakout', 0.005, S*1.1,  "_Mid")),
    ("DC_20_revM",      DonchianChannelStrategy(20, 'reversal', 0.006, S*1.1,  "_Mid")),
    ("DC_8_midM",       DonchianChannelStrategy( 8, 'midline',  0.005, S*1.1,  "_Mid")),
    ("DC_6_brk",        DonchianChannelStrategy( 6, 'breakout', 0.005, S,      "_V")),
    ("DC_6_rev",        DonchianChannelStrategy( 6, 'reversal', 0.005, S,      "_W")),
    ("DC_6_mid",        DonchianChannelStrategy( 6, 'midline',  0.005, S,      "_X")),
    ("DC_22_brk",       DonchianChannelStrategy(22, 'breakout', 0.007, S,      "_Y")),
    ("DC_22_rev",       DonchianChannelStrategy(22, 'reversal', 0.007, S,      "_Z")),
    ("DC_20_brkH2",     DonchianChannelStrategy(20, 'breakout', 0.004, S*1.2,  "_HiStk2")),
    ("DC_25_midH",      DonchianChannelStrategy(25, 'midline',  0.004, S*1.2,  "_HiStk2")),
    ("DC_16_brk",       DonchianChannelStrategy(16, 'breakout', 0.006, S,      "_A2")),
    ("DC_16_rev",       DonchianChannelStrategy(16, 'reversal', 0.006, S,      "_B2")),
    ("DC_11_brk",       DonchianChannelStrategy(11, 'breakout', 0.005, S,      "_C2")),
    ("DC_13_brk",       DonchianChannelStrategy(13, 'breakout', 0.006, S,      "_D2")),
    ("DC_9_rev",        DonchianChannelStrategy( 9, 'reversal', 0.005, S,      "_E2")),
    ("DC_17_rev",       DonchianChannelStrategy(17, 'reversal', 0.006, S,      "_F2")),

    # ── FAMILIA 157: RSIDivergence (89-128) ───────────────────────────────────
    ("RSID_10_8_d3",    RSIDivergenceStrategy(10,  8, 3.0, 0.005, S,      "_A")),
    ("RSID_10_8_d5",    RSIDivergenceStrategy(10,  8, 5.0, 0.005, S,      "_B")),
    ("RSID_14_10_d3",   RSIDivergenceStrategy(14, 10, 3.0, 0.005, S,      "_C")),
    ("RSID_14_10_d5",   RSIDivergenceStrategy(14, 10, 5.0, 0.006, S,      "_D")),
    ("RSID_14_10_d8",   RSIDivergenceStrategy(14, 10, 8.0, 0.006, S,      "_E")),
    ("RSID_10_12_d5",   RSIDivergenceStrategy(10, 12, 5.0, 0.005, S,      "_F")),
    ("RSID_14_14_d5",   RSIDivergenceStrategy(14, 14, 5.0, 0.006, S,      "_G")),
    ("RSID_8_8_d3",     RSIDivergenceStrategy( 8,  8, 3.0, 0.005, S,      "_H")),
    ("RSID_8_8_d5",     RSIDivergenceStrategy( 8,  8, 5.0, 0.006, S,      "_I")),
    ("RSID_20_10_d5",   RSIDivergenceStrategy(20, 10, 5.0, 0.006, S,      "_J")),
    ("RSID_10_8_d3H",   RSIDivergenceStrategy(10,  8, 3.0, 0.004, S*1.2,  "_HiStk")),
    ("RSID_14_10_d5H",  RSIDivergenceStrategy(14, 10, 5.0, 0.004, S*1.2,  "_HiStk")),
    ("RSID_10_8_d5S",   RSIDivergenceStrategy(10,  8, 5.0, 0.008, S*0.9,  "_Cons")),
    ("RSID_14_10_d8S",  RSIDivergenceStrategy(14, 10, 8.0, 0.009, S*0.9,  "_Cons")),
    ("RSID_10_8_d3X",   RSIDivergenceStrategy(10,  8, 3.0, 0.003, S*1.3,  "_Agr")),
    ("RSID_8_6_d3",     RSIDivergenceStrategy( 8,  6, 3.0, 0.005, S,      "_K")),
    ("RSID_12_10_d5",   RSIDivergenceStrategy(12, 10, 5.0, 0.005, S,      "_L")),
    ("RSID_16_12_d5",   RSIDivergenceStrategy(16, 12, 5.0, 0.006, S,      "_M")),
    ("RSID_20_14_d5",   RSIDivergenceStrategy(20, 14, 5.0, 0.007, S,      "_N")),
    ("RSID_10_10_d5",   RSIDivergenceStrategy(10, 10, 5.0, 0.005, S,      "_O")),
    ("RSID_14_8_d3",    RSIDivergenceStrategy(14,  8, 3.0, 0.005, S,      "_P")),
    ("RSID_14_8_d5",    RSIDivergenceStrategy(14,  8, 5.0, 0.006, S,      "_Q")),
    ("RSID_8_10_d5",    RSIDivergenceStrategy( 8, 10, 5.0, 0.005, S,      "_R")),
    ("RSID_10_8_d5M",   RSIDivergenceStrategy(10,  8, 5.0, 0.005, S*1.1,  "_Mid")),
    ("RSID_14_10_d3M",  RSIDivergenceStrategy(14, 10, 3.0, 0.005, S*1.1,  "_Mid")),
    ("RSID_20_10_d3",   RSIDivergenceStrategy(20, 10, 3.0, 0.006, S,      "_S")),
    ("RSID_8_8_d8",     RSIDivergenceStrategy( 8,  8, 8.0, 0.006, S,      "_T")),
    ("RSID_14_14_d8",   RSIDivergenceStrategy(14, 14, 8.0, 0.007, S,      "_U")),
    ("RSID_12_8_d5",    RSIDivergenceStrategy(12,  8, 5.0, 0.005, S,      "_V")),
    ("RSID_16_10_d5",   RSIDivergenceStrategy(16, 10, 5.0, 0.006, S,      "_W")),
    ("RSID_10_8_d10",   RSIDivergenceStrategy(10,  8,10.0, 0.006, S,      "_X")),
    ("RSID_14_10_d10",  RSIDivergenceStrategy(14, 10,10.0, 0.007, S,      "_Y")),
    ("RSID_8_8_d3H",    RSIDivergenceStrategy( 8,  8, 3.0, 0.004, S*1.2,  "_HiStk2")),
    ("RSID_20_14_d8",   RSIDivergenceStrategy(20, 14, 8.0, 0.007, S,      "_Z")),
    ("RSID_10_6_d5",    RSIDivergenceStrategy(10,  6, 5.0, 0.005, S,      "_A2")),
    ("RSID_12_12_d5",   RSIDivergenceStrategy(12, 12, 5.0, 0.006, S,      "_B2")),
    ("RSID_18_10_d5",   RSIDivergenceStrategy(18, 10, 5.0, 0.006, S,      "_C2")),
    ("RSID_14_10_d3X",  RSIDivergenceStrategy(14, 10, 3.0, 0.003, S*1.3,  "_Agr2")),
    ("RSID_8_8_d5S",    RSIDivergenceStrategy( 8,  8, 5.0, 0.008, S*0.9,  "_Cons2")),
    ("RSID_20_12_d5",   RSIDivergenceStrategy(20, 12, 5.0, 0.006, S,      "_D2")),

    # ── FAMILIA 158: ParabolicSAR (129-168) ───────────────────────────────────
    ("SAR_001_02",      ParabolicSARStrategy(0.01, 0.20, 0.005, S,      "_A")),
    ("SAR_001_025",     ParabolicSARStrategy(0.01, 0.25, 0.005, S,      "_B")),
    ("SAR_002_02",      ParabolicSARStrategy(0.02, 0.20, 0.005, S,      "_C")),
    ("SAR_002_025",     ParabolicSARStrategy(0.02, 0.25, 0.006, S,      "_D")),
    ("SAR_002_030",     ParabolicSARStrategy(0.02, 0.30, 0.006, S,      "_E")),
    ("SAR_003_020",     ParabolicSARStrategy(0.03, 0.20, 0.006, S,      "_F")),
    ("SAR_003_025",     ParabolicSARStrategy(0.03, 0.25, 0.006, S,      "_G")),
    ("SAR_003_030",     ParabolicSARStrategy(0.03, 0.30, 0.007, S,      "_H")),
    ("SAR_004_020",     ParabolicSARStrategy(0.04, 0.20, 0.007, S,      "_I")),
    ("SAR_004_025",     ParabolicSARStrategy(0.04, 0.25, 0.007, S,      "_J")),
    ("SAR_001_02H",     ParabolicSARStrategy(0.01, 0.20, 0.004, S*1.2,  "_HiStk")),
    ("SAR_002_025H",    ParabolicSARStrategy(0.02, 0.25, 0.004, S*1.2,  "_HiStk")),
    ("SAR_003_025H",    ParabolicSARStrategy(0.03, 0.25, 0.004, S*1.2,  "_HiStk")),
    ("SAR_004_020H",    ParabolicSARStrategy(0.04, 0.20, 0.004, S*1.2,  "_HiStk")),
    ("SAR_001_02S",     ParabolicSARStrategy(0.01, 0.20, 0.009, S*0.9,  "_Cons")),
    ("SAR_002_020S",    ParabolicSARStrategy(0.02, 0.20, 0.009, S*0.9,  "_Cons")),
    ("SAR_003_030S",    ParabolicSARStrategy(0.03, 0.30, 0.010, S*0.9,  "_Cons")),
    ("SAR_001_015",     ParabolicSARStrategy(0.01, 0.15, 0.005, S,      "_K")),
    ("SAR_002_015",     ParabolicSARStrategy(0.02, 0.15, 0.005, S,      "_L")),
    ("SAR_003_015",     ParabolicSARStrategy(0.03, 0.15, 0.006, S,      "_M")),
    ("SAR_001_02X",     ParabolicSARStrategy(0.01, 0.20, 0.003, S*1.3,  "_Agr")),
    ("SAR_002_025X",    ParabolicSARStrategy(0.02, 0.25, 0.003, S*1.3,  "_Agr")),
    ("SAR_001_02M",     ParabolicSARStrategy(0.01, 0.20, 0.005, S*1.1,  "_Mid")),
    ("SAR_002_020M",    ParabolicSARStrategy(0.02, 0.20, 0.005, S*1.1,  "_Mid")),
    ("SAR_003_025M",    ParabolicSARStrategy(0.03, 0.25, 0.006, S*1.1,  "_Mid")),
    ("SAR_001_030",     ParabolicSARStrategy(0.01, 0.30, 0.005, S,      "_N")),
    ("SAR_004_030",     ParabolicSARStrategy(0.04, 0.30, 0.007, S,      "_O")),
    ("SAR_002_010",     ParabolicSARStrategy(0.02, 0.10, 0.005, S,      "_P")),
    ("SAR_003_010",     ParabolicSARStrategy(0.03, 0.10, 0.006, S,      "_Q")),
    ("SAR_001_025H2",   ParabolicSARStrategy(0.01, 0.25, 0.004, S*1.2,  "_HiStk2")),
    ("SAR_003_020H2",   ParabolicSARStrategy(0.03, 0.20, 0.004, S*1.2,  "_HiStk2")),
    ("SAR_002_030X",    ParabolicSARStrategy(0.02, 0.30, 0.003, S*1.3,  "_Agr2")),
    ("SAR_001_015S",    ParabolicSARStrategy(0.01, 0.15, 0.009, S*0.9,  "_Cons2")),
    ("SAR_004_015",     ParabolicSARStrategy(0.04, 0.15, 0.007, S,      "_R")),
    ("SAR_002_020L",    ParabolicSARStrategy(0.02, 0.20, 0.006, S,      "_S")),
    ("SAR_003_020L",    ParabolicSARStrategy(0.03, 0.20, 0.006, S,      "_T")),
    ("SAR_001_025M2",   ParabolicSARStrategy(0.01, 0.25, 0.005, S*1.1,  "_Mid2")),
    ("SAR_004_025M",    ParabolicSARStrategy(0.04, 0.25, 0.006, S*1.1,  "_Mid2")),
    ("SAR_002_025L",    ParabolicSARStrategy(0.02, 0.25, 0.006, S,      "_U")),
    ("SAR_003_025L",    ParabolicSARStrategy(0.03, 0.25, 0.007, S,      "_V")),

    # ── FAMILIA 159: MeanReversionBand (169-208) ──────────────────────────────
    ("MRB_8_1x5",       MeanReversionBandStrategy( 8, 1.5, 0.002, 0.005, S,      "_A")),
    ("MRB_8_2x0",       MeanReversionBandStrategy( 8, 2.0, 0.002, 0.005, S,      "_B")),
    ("MRB_8_2x5",       MeanReversionBandStrategy( 8, 2.5, 0.002, 0.006, S,      "_C")),
    ("MRB_10_1x5",      MeanReversionBandStrategy(10, 1.5, 0.002, 0.005, S,      "_D")),
    ("MRB_10_2x0",      MeanReversionBandStrategy(10, 2.0, 0.002, 0.005, S,      "_E")),
    ("MRB_10_2x5",      MeanReversionBandStrategy(10, 2.5, 0.003, 0.006, S,      "_F")),
    ("MRB_12_2x0",      MeanReversionBandStrategy(12, 2.0, 0.002, 0.005, S,      "_G")),
    ("MRB_12_2x5",      MeanReversionBandStrategy(12, 2.5, 0.003, 0.006, S,      "_H")),
    ("MRB_12_3x0",      MeanReversionBandStrategy(12, 3.0, 0.003, 0.007, S,      "_I")),
    ("MRB_15_2x0",      MeanReversionBandStrategy(15, 2.0, 0.002, 0.005, S,      "_J")),
    ("MRB_15_2x5",      MeanReversionBandStrategy(15, 2.5, 0.003, 0.006, S,      "_K")),
    ("MRB_15_3x0",      MeanReversionBandStrategy(15, 3.0, 0.003, 0.007, S,      "_L")),
    ("MRB_20_2x0",      MeanReversionBandStrategy(20, 2.0, 0.002, 0.006, S,      "_M")),
    ("MRB_20_2x5",      MeanReversionBandStrategy(20, 2.5, 0.003, 0.007, S,      "_N")),
    ("MRB_8_2x0H",      MeanReversionBandStrategy( 8, 2.0, 0.002, 0.004, S*1.2,  "_HiStk")),
    ("MRB_12_2x5H",     MeanReversionBandStrategy(12, 2.5, 0.002, 0.004, S*1.2,  "_HiStk")),
    ("MRB_15_2x0H",     MeanReversionBandStrategy(15, 2.0, 0.002, 0.004, S*1.2,  "_HiStk")),
    ("MRB_20_2x5H",     MeanReversionBandStrategy(20, 2.5, 0.002, 0.004, S*1.2,  "_HiStk")),
    ("MRB_10_2x5S",     MeanReversionBandStrategy(10, 2.5, 0.004, 0.009, S*0.9,  "_Cons")),
    ("MRB_15_3x0S",     MeanReversionBandStrategy(15, 3.0, 0.004, 0.010, S*0.9,  "_Cons")),
    ("MRB_8_1x5X",      MeanReversionBandStrategy( 8, 1.5, 0.001, 0.003, S*1.3,  "_Agr")),
    ("MRB_10_2x0X",     MeanReversionBandStrategy(10, 2.0, 0.001, 0.003, S*1.3,  "_Agr")),
    ("MRB_10_1x8",      MeanReversionBandStrategy(10, 1.8, 0.002, 0.005, S,      "_O")),
    ("MRB_12_1x8",      MeanReversionBandStrategy(12, 1.8, 0.002, 0.005, S,      "_P")),
    ("MRB_15_1x8",      MeanReversionBandStrategy(15, 1.8, 0.002, 0.006, S,      "_Q")),
    ("MRB_8_2x0M",      MeanReversionBandStrategy( 8, 2.0, 0.002, 0.005, S*1.1,  "_Mid")),
    ("MRB_12_2x0M",     MeanReversionBandStrategy(12, 2.0, 0.002, 0.005, S*1.1,  "_Mid")),
    ("MRB_15_2x5M",     MeanReversionBandStrategy(15, 2.5, 0.003, 0.006, S*1.1,  "_Mid")),
    ("MRB_20_2x0M",     MeanReversionBandStrategy(20, 2.0, 0.002, 0.005, S*1.1,  "_Mid")),
    ("MRB_8_3x0",       MeanReversionBandStrategy( 8, 3.0, 0.003, 0.007, S,      "_R")),
    ("MRB_10_3x0",      MeanReversionBandStrategy(10, 3.0, 0.003, 0.007, S,      "_S")),
    ("MRB_20_3x0",      MeanReversionBandStrategy(20, 3.0, 0.003, 0.007, S,      "_T")),
    ("MRB_6_2x0",       MeanReversionBandStrategy( 6, 2.0, 0.002, 0.005, S,      "_U")),
    ("MRB_6_2x5",       MeanReversionBandStrategy( 6, 2.5, 0.002, 0.006, S,      "_V")),
    ("MRB_25_2x5",      MeanReversionBandStrategy(25, 2.5, 0.003, 0.007, S,      "_W")),
    ("MRB_25_3x0",      MeanReversionBandStrategy(25, 3.0, 0.003, 0.007, S,      "_X")),
    ("MRB_12_2x0H2",    MeanReversionBandStrategy(12, 2.0, 0.002, 0.004, S*1.2,  "_HiStk2")),
    ("MRB_20_2x0H2",    MeanReversionBandStrategy(20, 2.0, 0.002, 0.004, S*1.2,  "_HiStk2")),
    ("MRB_10_2x5X",     MeanReversionBandStrategy(10, 2.5, 0.001, 0.003, S*1.3,  "_Agr2")),
    ("MRB_15_2x5S2",    MeanReversionBandStrategy(15, 2.5, 0.004, 0.010, S*0.9,  "_Cons2")),

    # ── FAMILIA 160: Variantes paramétricas de clases con más potencial (209-500) ──
    # KalmanTrend — configuraciones no exploradas aún
    ("Kalm2_q001_r002", KalmanTrendStrategy(0.001, 0.002, 0.0002, 0.004, S,      "_v2")),
    ("Kalm2_q015_r030", KalmanTrendStrategy(0.015, 0.030, 0.0008, 0.009, S,      "_v2")),
    ("Kalm2_q020_r040", KalmanTrendStrategy(0.020, 0.040, 0.0009, 0.010, S,      "_v2")),
    ("Kalm2_q001_r050", KalmanTrendStrategy(0.001, 0.050, 0.0002, 0.004, S,      "_v2")),
    ("Kalm2_q005_r005", KalmanTrendStrategy(0.005, 0.005, 0.0004, 0.006, S,      "_v2")),
    ("Kalm2_q010_r010", KalmanTrendStrategy(0.010, 0.010, 0.0006, 0.008, S,      "_v2")),
    ("Kalm2_q003_r003", KalmanTrendStrategy(0.003, 0.003, 0.0003, 0.005, S,      "_v2")),
    ("Kalm2_q001_r002H",KalmanTrendStrategy(0.001, 0.002, 0.0001, 0.003, S*1.3,  "_v2H")),
    ("Kalm2_q005_r005H",KalmanTrendStrategy(0.005, 0.005, 0.0003, 0.005, S*1.2,  "_v2H")),
    ("Kalm2_q001_r002S",KalmanTrendStrategy(0.001, 0.002, 0.0003, 0.007, S*0.9,  "_v2S")),
    # CrossTimeframe — nuevas combinaciones de ventanas
    ("CTF2_3_7_15",     CrossTimeframeStrategy( 3,  7, 15, 2.5, 0.005, S,      "_v2")),
    ("CTF2_4_9_18",     CrossTimeframeStrategy( 4,  9, 18, 2.5, 0.005, S,      "_v2")),
    ("CTF2_6_14_24",    CrossTimeframeStrategy( 6, 14, 24, 2.5, 0.006, S,      "_v2")),
    ("CTF2_5_13_24",    CrossTimeframeStrategy( 5, 13, 24, 2.5, 0.006, S,      "_v2")),
    ("CTF2_3_6_14",     CrossTimeframeStrategy( 3,  6, 14, 2.5, 0.005, S,      "_v2")),
    ("CTF2_4_11_20",    CrossTimeframeStrategy( 4, 11, 20, 2.5, 0.005, S,      "_v2")),
    ("CTF2_6_11_20",    CrossTimeframeStrategy( 6, 11, 20, 2.5, 0.005, S,      "_v2")),
    ("CTF2_3_9_22",     CrossTimeframeStrategy( 3,  9, 22, 2.8, 0.005, S,      "_v2")),
    ("CTF2_5_9_18",     CrossTimeframeStrategy( 5,  9, 18, 2.5, 0.005, S,      "_v2")),
    ("CTF2_7_16_25",    CrossTimeframeStrategy( 7, 16, 25, 2.5, 0.007, S,      "_v2")),
    ("CTF2_3_7_15H",    CrossTimeframeStrategy( 3,  7, 15, 2.0, 0.004, S*1.2,  "_v2H")),
    ("CTF2_6_14_24H",   CrossTimeframeStrategy( 6, 14, 24, 2.0, 0.004, S*1.2,  "_v2H")),
    ("CTF2_5_12_22v3",  CrossTimeframeStrategy( 5, 12, 22, 3.0, 0.008, S*0.9,  "_v2S")),
    # Stochastic — nuevas combinaciones OB/OS y modos
    ("Stoch2_k10_Rev2", StochasticStrategy(10, 3, 72, 28, 'reversal', 0.005, S,      "_v2")),
    ("Stoch2_k14_Rev2", StochasticStrategy(14, 3, 68, 32, 'reversal', 0.005, S,      "_v2")),
    ("Stoch2_k10_Tr2",  StochasticStrategy(10, 3, 58, 42, 'trend',    0.005, S,      "_v2")),
    ("Stoch2_k14_Tr2",  StochasticStrategy(14, 4, 58, 42, 'trend',    0.005, S,      "_v2")),
    ("Stoch2_k8_Rev2",  StochasticStrategy( 8, 2, 74, 26, 'reversal', 0.005, S,      "_v2")),
    ("Stoch2_k12_Rev2", StochasticStrategy(12, 3, 71, 29, 'reversal', 0.005, S,      "_v2")),
    ("Stoch2_k10_Rev3", StochasticStrategy(10, 2, 76, 24, 'reversal', 0.005, S,      "_v2")),
    ("Stoch2_k20_Rev2", StochasticStrategy(20, 4, 68, 32, 'reversal', 0.006, S,      "_v2")),
    ("Stoch2_k10_Rev2H",StochasticStrategy(10, 3, 72, 28, 'reversal', 0.004, S*1.2,  "_v2H")),
    ("Stoch2_k14_Tr2H", StochasticStrategy(14, 3, 58, 42, 'trend',    0.004, S*1.2,  "_v2H")),
    # FractalDimension — nuevos rangos y umbrales
    ("FD2_15_Trnd2",    FractalDimensionStrategy(15, 1.18, 1.38, 'trend',    0.005, S,      "_v2")),
    ("FD2_20_Trnd2",    FractalDimensionStrategy(20, 1.16, 1.38, 'trend',    0.006, S,      "_v2")),
    ("FD2_15_Auto2",    FractalDimensionStrategy(15, 1.18, 1.30, 'auto',     0.005, S,      "_v2")),
    ("FD2_20_Auto2",    FractalDimensionStrategy(20, 1.16, 1.30, 'auto',     0.006, S,      "_v2")),
    ("FD2_12_Trnd2",    FractalDimensionStrategy(12, 1.19, 1.36, 'trend',    0.005, S,      "_v2")),
    ("FD2_25_Trnd2",    FractalDimensionStrategy(25, 1.16, 1.36, 'trend',    0.007, S,      "_v2")),
    ("FD2_10_Auto2",    FractalDimensionStrategy(10, 1.21, 1.36, 'auto',     0.005, S,      "_v2")),
    ("FD2_15_Trnd2H",   FractalDimensionStrategy(15, 1.18, 1.38, 'trend',    0.004, S*1.2,  "_v2H")),
    ("FD2_20_Auto2H",   FractalDimensionStrategy(20, 1.16, 1.30, 'auto',     0.004, S*1.2,  "_v2H")),
    ("FD2_15_Trnd2S",   FractalDimensionStrategy(15, 1.13, 1.42, 'trend',    0.009, S*0.9,  "_v2S")),
    # TTMSqueeze — nuevas combinaciones de multiplicadores
    ("TTM2_10_1x8x1x4", TTMSqueezeStrategy(10, 1.8, 1.4, 0.005, S,      "_v2")),
    ("TTM2_14_1x8x1x4", TTMSqueezeStrategy(14, 1.8, 1.4, 0.005, S,      "_v2")),
    ("TTM2_10_2x2x1x8", TTMSqueezeStrategy(10, 2.2, 1.8, 0.005, S,      "_v2")),
    ("TTM2_14_2x2x1x8", TTMSqueezeStrategy(14, 2.2, 1.8, 0.006, S,      "_v2")),
    ("TTM2_20_2x2x1x8", TTMSqueezeStrategy(20, 2.2, 1.8, 0.006, S,      "_v2")),
    ("TTM2_8_2x1x5",    TTMSqueezeStrategy( 8, 2.0, 1.5, 0.005, S,      "_v2")),
    ("TTM2_12_2x1x8",   TTMSqueezeStrategy(12, 2.0, 1.8, 0.005, S,      "_v2")),
    ("TTM2_10_1x8x1x4H",TTMSqueezeStrategy(10, 1.8, 1.4, 0.004, S*1.2,  "_v2H")),
    ("TTM2_14_2x2x1x8H",TTMSqueezeStrategy(14, 2.2, 1.8, 0.004, S*1.2,  "_v2H")),
    ("TTM2_20_2x1x5",   TTMSqueezeStrategy(20, 2.0, 1.5, 0.006, S,      "_v2")),
    # AdaptiveRSI — nuevos rangos y modos
    ("ARSI2_6_25_Rev",  AdaptiveRSIStrategy( 6, 25, 72, 28, 'reversal', S,      "_v2")),
    ("ARSI2_8_22_Rev",  AdaptiveRSIStrategy( 8, 22, 71, 29, 'reversal', S,      "_v2")),
    ("ARSI2_10_28_Rev", AdaptiveRSIStrategy(10, 28, 70, 30, 'reversal', S,      "_v2")),
    ("ARSI2_5_18_Trnd", AdaptiveRSIStrategy( 5, 18, 63, 37, 'trend',    S,      "_v2")),
    ("ARSI2_7_22_Trnd", AdaptiveRSIStrategy( 7, 22, 62, 38, 'trend',    S,      "_v2")),
    ("ARSI2_9_28_Rev",  AdaptiveRSIStrategy( 9, 28, 71, 29, 'reversal', S,      "_v2")),
    ("ARSI2_6_20_Trnd", AdaptiveRSIStrategy( 6, 20, 62, 38, 'trend',    S,      "_v2")),
    ("ARSI2_8_25_RevH", AdaptiveRSIStrategy( 8, 25, 70, 30, 'reversal', S*1.2,  "_v2H")),
    ("ARSI2_10_28_TrH", AdaptiveRSIStrategy(10, 28, 62, 38, 'trend',    S*1.2,  "_v2H")),
    ("ARSI2_5_20_RevS", AdaptiveRSIStrategy( 5, 20, 80, 20, 'reversal', S*0.9,  "_v2S")),
    # ElderRay — variaciones adicionales
    ("Elder2_10_E",     ElderRayStrategy(10, 0.006, 0.006, 0.007, S,      "_v2")),
    ("Elder2_12_E",     ElderRayStrategy(12, 0.007, 0.007, 0.007, S,      "_v2")),
    ("Elder2_14_E",     ElderRayStrategy(14, 0.008, 0.008, 0.008, S,      "_v2")),
    ("Elder2_20_E",     ElderRayStrategy(20, 0.009, 0.009, 0.008, S,      "_v2")),
    ("Elder2_8_E",      ElderRayStrategy( 8, 0.006, 0.006, 0.007, S,      "_v2")),
    ("Elder2_10_EH",    ElderRayStrategy(10, 0.005, 0.005, 0.005, S*1.2,  "_v2H")),
    ("Elder2_14_EH",    ElderRayStrategy(14, 0.006, 0.006, 0.005, S*1.2,  "_v2H")),
    ("Elder2_10_ES",    ElderRayStrategy(10, 0.009, 0.009, 0.011, S*0.9,  "_v2S")),
    ("Elder2_8_EX",     ElderRayStrategy( 8, 0.003, 0.003, 0.003, S*1.3,  "_v2X")),
    ("Elder2_12_EX",    ElderRayStrategy(12, 0.004, 0.004, 0.003, S*1.3,  "_v2X")),
    # MomentumPersistence — variantes adicionales con decay check
    ("MP2_k8_p075_DC",  MomentumPersistenceStrategy( 8, 0.75, True,  0.005, S,      "_v2")),
    ("MP2_k10_p075_DC", MomentumPersistenceStrategy(10, 0.75, True,  0.006, S,      "_v2")),
    ("MP2_k12_p075_DC", MomentumPersistenceStrategy(12, 0.75, True,  0.006, S,      "_v2")),
    ("MP2_k15_p075_DC", MomentumPersistenceStrategy(15, 0.75, True,  0.007, S,      "_v2")),
    ("MP2_k6_p075",     MomentumPersistenceStrategy( 6, 0.75, False, 0.005, S,      "_v2")),
    ("MP2_k8_p075H",    MomentumPersistenceStrategy( 8, 0.75, True,  0.004, S*1.2,  "_v2H")),
    ("MP2_k10_p075H",   MomentumPersistenceStrategy(10, 0.75, True,  0.004, S*1.2,  "_v2H")),
    ("MP2_k8_p09_DC",   MomentumPersistenceStrategy( 8, 0.90, True,  0.006, S,      "_v2")),
    ("MP2_k12_p09_DC",  MomentumPersistenceStrategy(12, 0.90, True,  0.007, S,      "_v2")),
    ("MP2_k5_p08_DCH",  MomentumPersistenceStrategy( 5, 0.80, True,  0.004, S*1.2,  "_v2H")),
    # PriceAction — nuevas combinaciones
    ("PA2_Eng_1x3",     PriceActionPatternStrategy('engulfing',   1.3, 1.5, 0.005, S,      "_v2")),
    ("PA2_Ham_2x8",     PriceActionPatternStrategy('hammer',      1.5, 2.8, 0.006, S,      "_v2")),
    ("PA2_IB_1x3",      PriceActionPatternStrategy('inside_break',1.3, 1.5, 0.005, S,      "_v2")),
    ("PA2_Eng_1x3H",    PriceActionPatternStrategy('engulfing',   1.3, 1.5, 0.004, S*1.2,  "_v2H")),
    ("PA2_Ham_2x8H",    PriceActionPatternStrategy('hammer',      1.5, 2.8, 0.004, S*1.2,  "_v2H")),
    ("PA2_IB_2x8",      PriceActionPatternStrategy('inside_break',1.5, 2.8, 0.006, S,      "_v2")),
    ("PA2_Eng_1x3S",    PriceActionPatternStrategy('engulfing',   1.3, 1.5, 0.009, S*0.9,  "_v2S")),
    ("PA2_Ham_2x0X",    PriceActionPatternStrategy('hammer',      1.5, 2.0, 0.003, S*1.3,  "_v2X")),
    ("PA2_IB_1x3X",     PriceActionPatternStrategy('inside_break',1.3, 1.5, 0.003, S*1.3,  "_v2X")),
    ("PA2_Eng_2x8",     PriceActionPatternStrategy('engulfing',   1.5, 2.8, 0.006, S,      "_v2")),
    # Chandelier — variantes adicionales no exploradas
    ("Chan2_10_1x2",    ChandelierExitStrategy(10, 1.2, 0.005, S,      "_v2")),
    ("Chan2_14_1x2",    ChandelierExitStrategy(14, 1.2, 0.005, S,      "_v2")),
    ("Chan2_20_1x5",    ChandelierExitStrategy(20, 1.5, 0.006, S,      "_v2")),
    ("Chan2_10_4x0",    ChandelierExitStrategy(10, 4.0, 0.007, S,      "_v2")),
    ("Chan2_14_4x0",    ChandelierExitStrategy(14, 4.0, 0.007, S,      "_v2")),
    ("Chan2_10_1x2H",   ChandelierExitStrategy(10, 1.2, 0.004, S*1.2,  "_v2H")),
    ("Chan2_20_1x5H",   ChandelierExitStrategy(20, 1.5, 0.004, S*1.2,  "_v2H")),
    ("Chan2_10_4x0S",   ChandelierExitStrategy(10, 4.0, 0.009, S*0.9,  "_v2S")),
    ("Chan2_8_1x2",     ChandelierExitStrategy( 8, 1.2, 0.005, S,      "_v2")),
    ("Chan2_25_1x5",    ChandelierExitStrategy(25, 1.5, 0.007, S,      "_v2")),
    # HullMA — configuraciones complementarias
    ("HMA2_8_brk",      HullMAStrategy( 8, 0.005, 0.005, S,      "_v2")),
    ("HMA2_12_brk",     HullMAStrategy(12, 0.006, 0.006, S,      "_v2")),
    ("HMA2_18_brk",     HullMAStrategy(18, 0.007, 0.008, S,      "_v2")),
    ("HMA2_22_brk",     HullMAStrategy(22, 0.008, 0.009, S,      "_v2")),
    ("HMA2_8_brkH",     HullMAStrategy( 8, 0.004, 0.004, S*1.2,  "_v2H")),
    ("HMA2_15_brkH",    HullMAStrategy(15, 0.006, 0.006, S*1.2,  "_v2H")),
    ("HMA2_20_brkH",    HullMAStrategy(20, 0.007, 0.007, S*1.2,  "_v2H")),
    ("HMA2_8_brkS",     HullMAStrategy( 8, 0.010, 0.010, S*0.9,  "_v2S")),
    ("HMA2_12_brkX",    HullMAStrategy(12, 0.003, 0.004, S*1.3,  "_v2X")),
    ("HMA2_25_brk",     HullMAStrategy(25, 0.009, 0.009, S,      "_v2")),
    # LaguerreRSI — variantes con gamma distintos
    ("LRsi2_g04_Rev",   LaguerreRSIStrategy(0.4, 0.78, 0.22, 'reversal', S,      "_v2")),
    ("LRsi2_g09_Rev",   LaguerreRSIStrategy(0.9, 0.82, 0.18, 'reversal', S,      "_v2")),
    ("LRsi2_g04_Trnd",  LaguerreRSIStrategy(0.4, 0.60, 0.40, 'trend',    S,      "_v2")),
    ("LRsi2_g07_Trnd",  LaguerreRSIStrategy(0.7, 0.60, 0.40, 'trend',    S,      "_v2")),
    ("LRsi2_g05_Rev2",  LaguerreRSIStrategy(0.5, 0.80, 0.20, 'reversal', S,      "_v2")),
    ("LRsi2_g04_RevH",  LaguerreRSIStrategy(0.4, 0.78, 0.22, 'reversal', S*1.2,  "_v2H")),
    ("LRsi2_g09_TrndH", LaguerreRSIStrategy(0.9, 0.60, 0.40, 'trend',    S*1.2,  "_v2H")),
    ("LRsi2_g05_RevS",  LaguerreRSIStrategy(0.5, 0.85, 0.15, 'reversal', S*0.9,  "_v2S")),
    ("LRsi2_g04_RevX",  LaguerreRSIStrategy(0.4, 0.72, 0.28, 'reversal', S*1.3,  "_v2X")),
    ("LRsi2_g06_Rev2",  LaguerreRSIStrategy(0.6, 0.80, 0.20, 'reversal', S,      "_v2b")),
    # SuperTrend — multiplicadores y períodos adicionales
    ("ST2_2x8",         SupertrendStrategy(2.8, 10, 0.005, S,      "_v2")),
    ("ST2_3x5_10",      SupertrendStrategy(3.5, 10, 0.007, S,      "_v2")),
    ("ST2_2x0_8",       SupertrendStrategy(2.0,  8, 0.005, S,      "_v2")),
    ("ST2_3x0_20",      SupertrendStrategy(3.0, 20, 0.007, S,      "_v2")),
    ("ST2_4x0_12",      SupertrendStrategy(4.0, 12, 0.008, S,      "_v2")),
    ("ST2_2x8H",        SupertrendStrategy(2.8, 10, 0.004, S*1.2,  "_v2H")),
    ("ST2_3x5_12H",     SupertrendStrategy(3.5, 12, 0.004, S*1.2,  "_v2H")),
    ("ST2_2x0_8S",      SupertrendStrategy(2.0,  8, 0.009, S*0.9,  "_v2S")),
    ("ST2_3x0_10X",     SupertrendStrategy(3.0, 10, 0.003, S*1.3,  "_v2X")),
    ("ST2_1x5_8",       SupertrendStrategy(1.5,  8, 0.005, S,      "_v2")),
    # IchimokuSimple — nuevas combinaciones de periodos Tenkan/Kijun
    ("Ichi2_6_18",      IchimokuSimpleStrategy( 6, 18, 0.003, 0.006, S,      "_v2")),
    ("Ichi2_10_30",     IchimokuSimpleStrategy(10, 30, 0.004, 0.007, S,      "_v2")),
    ("Ichi2_12_36",     IchimokuSimpleStrategy(12, 36, 0.004, 0.007, S,      "_v2")),
    ("Ichi2_6_18H",     IchimokuSimpleStrategy( 6, 18, 0.003, 0.005, S*1.2,  "_v2H")),
    ("Ichi2_10_30H",    IchimokuSimpleStrategy(10, 30, 0.003, 0.005, S*1.2,  "_v2H")),
    ("Ichi2_8_28",      IchimokuSimpleStrategy( 8, 28, 0.004, 0.006, S,      "_v2")),
    ("Ichi2_9_30",      IchimokuSimpleStrategy( 9, 30, 0.004, 0.007, S,      "_v2")),
    ("Ichi2_6_20",      IchimokuSimpleStrategy( 6, 20, 0.003, 0.005, S,      "_v2")),
    ("Ichi2_12_26S",    IchimokuSimpleStrategy(12, 26, 0.006, 0.009, S*0.9,  "_v2S")),
    ("Ichi2_9_26X",     IchimokuSimpleStrategy( 9, 26, 0.002, 0.004, S*1.3,  "_v2X")),
    # WilliamsR — nuevas ventanas y umbrales
    ("WR2_8_Rev",       WilliamsPercentRStrategy( 8, -20, -80, 'reversal', 0.005, S,      "_v2")),
    ("WR2_8_Trnd",      WilliamsPercentRStrategy( 8, -30, -70, 'trend',    0.005, S,      "_v2")),
    ("WR2_20_Rev",      WilliamsPercentRStrategy(20, -22, -78, 'reversal', 0.006, S,      "_v2")),
    ("WR2_20_Trnd",     WilliamsPercentRStrategy(20, -30, -70, 'trend',    0.006, S,      "_v2")),
    ("WR2_12_Rev2",     WilliamsPercentRStrategy(12, -15, -85, 'reversal', 0.006, S,      "_v2")),
    ("WR2_8_RevH",      WilliamsPercentRStrategy( 8, -20, -80, 'reversal', 0.004, S*1.2,  "_v2H")),
    ("WR2_14_TrndH",    WilliamsPercentRStrategy(14, -30, -70, 'trend',    0.004, S*1.2,  "_v2H")),
    ("WR2_10_RevS",     WilliamsPercentRStrategy(10, -15, -85, 'reversal', 0.009, S*0.9,  "_v2S")),
    ("WR2_10_RevX",     WilliamsPercentRStrategy(10, -20, -80, 'reversal', 0.003, S*1.3,  "_v2X")),
    ("WR2_16_Rev",      WilliamsPercentRStrategy(16, -22, -78, 'reversal', 0.006, S,      "_v2")),
    # CoppockCurve — nuevas combinaciones de períodos
    ("Copp2_5_8_6",     CoppockCurveStrategy( 5,  8, 6, S,      "_v2")),
    ("Copp2_13_18_12",  CoppockCurveStrategy(13, 18,12, S,      "_v2")),
    ("Copp2_8_14_9",    CoppockCurveStrategy( 8, 14, 9, S,      "_v2")),
    ("Copp2_10_16_10",  CoppockCurveStrategy(10, 16,10, S,      "_v2")),
    ("Copp2_6_10_8",    CoppockCurveStrategy( 6, 10, 8, S,      "_v2")),
    ("Copp2_5_8_6H",    CoppockCurveStrategy( 5,  8, 6, S*1.2,  "_v2H")),
    ("Copp2_13_18_12H", CoppockCurveStrategy(13, 18,12, S*1.2,  "_v2H")),
    ("Copp2_8_14_9S",   CoppockCurveStrategy( 8, 14, 9, S*0.9,  "_v2S")),
    ("Copp2_6_10_8X",   CoppockCurveStrategy( 6, 10, 8, S*1.3,  "_v2X")),
    ("Copp2_15_20_12",  CoppockCurveStrategy(15, 20,12, S,      "_v2")),
    # CMF — nuevos períodos y umbrales
    ("CMF2_8_012",      CMFStrategy( 8, 0.12, 0.005, S,      "_v2")),
    ("CMF2_8_020",      CMFStrategy( 8, 0.20, 0.006, S,      "_v2")),
    ("CMF2_20_010",     CMFStrategy(20, 0.10, 0.006, S,      "_v2")),
    ("CMF2_20_020",     CMFStrategy(20, 0.20, 0.007, S,      "_v2")),
    ("CMF2_10_010",     CMFStrategy(10, 0.10, 0.005, S,      "_v2")),
    ("CMF2_8_012H",     CMFStrategy( 8, 0.12, 0.004, S*1.2,  "_v2H")),
    ("CMF2_20_015H",    CMFStrategy(20, 0.15, 0.004, S*1.2,  "_v2H")),
    ("CMF2_10_020S",    CMFStrategy(10, 0.20, 0.009, S*0.9,  "_v2S")),
    ("CMF2_8_012X",     CMFStrategy( 8, 0.12, 0.003, S*1.3,  "_v2X")),
    ("CMF2_15_012",     CMFStrategy(15, 0.12, 0.006, S,      "_v2")),
    # LinearRegChannel — configuraciones adicionales
    ("LRC2_8_1x5_Rev",  LinearRegChannelStrategy( 8, 1.5, False, 0.005, S,      "_v2")),
    ("LRC2_8_1x5_Brk",  LinearRegChannelStrategy( 8, 1.5, True,  0.005, S,      "_v2")),
    ("LRC2_20_2x5_Rev", LinearRegChannelStrategy(20, 2.5, False, 0.007, S,      "_v2")),
    ("LRC2_25_2x0_Rev", LinearRegChannelStrategy(25, 2.0, False, 0.007, S,      "_v2")),
    ("LRC2_10_1x5_Rev", LinearRegChannelStrategy(10, 1.5, False, 0.005, S,      "_v2")),
    ("LRC2_8_1x5_RevH", LinearRegChannelStrategy( 8, 1.5, False, 0.004, S*1.2,  "_v2H")),
    ("LRC2_20_2x5_RevH",LinearRegChannelStrategy(20, 2.5, False, 0.004, S*1.2,  "_v2H")),
    ("LRC2_10_2x0_RevS",LinearRegChannelStrategy(10, 2.0, False, 0.009, S*0.9,  "_v2S")),
    ("LRC2_8_2x0_BrkX", LinearRegChannelStrategy( 8, 2.0, True,  0.003, S*1.3,  "_v2X")),
    ("LRC2_12_1x8_Rev", LinearRegChannelStrategy(12, 1.8, False, 0.006, S,      "_v2")),
    # ZigZag avanzado — más pivotes
    ("ZZ2_sw005_p2_DC", ZigZagStrategy(0.005, 2, 0.005, S,      "_v2DC")),
    ("ZZ2_sw008_p2_DC", ZigZagStrategy(0.008, 2, 0.005, S,      "_v2DC")),
    ("ZZ2_sw010_p4H",   ZigZagStrategy(0.010, 4, 0.004, S*1.2,  "_v2H")),
    ("ZZ2_sw015_p4H",   ZigZagStrategy(0.015, 4, 0.004, S*1.2,  "_v2H")),
    ("ZZ2_sw005_p3X",   ZigZagStrategy(0.005, 3, 0.003, S*1.3,  "_v2X")),
    ("ZZ2_sw010_p3S",   ZigZagStrategy(0.010, 3, 0.009, S*0.9,  "_v2S")),
    ("ZZ2_sw020_p2H",   ZigZagStrategy(0.020, 2, 0.004, S*1.2,  "_v2H")),
    ("ZZ2_sw008_p4",    ZigZagStrategy(0.008, 4, 0.006, S,      "_v2b")),
    ("ZZ2_sw012_p4",    ZigZagStrategy(0.012, 4, 0.006, S,      "_v2b")),
    ("ZZ2_sw025_p3",    ZigZagStrategy(0.025, 3, 0.007, S,      "_v2b")),
    # Donchian avanzado — nuevas combinaciones
    ("DC2_8_brkH2",     DonchianChannelStrategy( 8, 'breakout', 0.003, S*1.3,  "_v2X")),
    ("DC2_14_midH2",    DonchianChannelStrategy(14, 'midline',  0.004, S*1.2,  "_v2H")),
    ("DC2_20_brkM2",    DonchianChannelStrategy(20, 'breakout', 0.005, S*1.1,  "_v2M")),
    ("DC2_10_revS2",    DonchianChannelStrategy(10, 'reversal', 0.009, S*0.9,  "_v2S")),
    ("DC2_25_midX",     DonchianChannelStrategy(25, 'midline',  0.003, S*1.3,  "_v2X")),
    ("DC2_6_brkX",      DonchianChannelStrategy( 6, 'breakout', 0.003, S*1.3,  "_v2X")),
    ("DC2_8_midS",      DonchianChannelStrategy( 8, 'midline',  0.009, S*0.9,  "_v2S")),
    ("DC2_14_brkv2",    DonchianChannelStrategy(14, 'breakout', 0.006, S,      "_v2b")),
    ("DC2_18_midv2",    DonchianChannelStrategy(18, 'midline',  0.006, S,      "_v2b")),
    ("DC2_22_midv2",    DonchianChannelStrategy(22, 'midline',  0.007, S,      "_v2b")),
    # SAR avanzado
    ("SAR2_001_010",    ParabolicSARStrategy(0.01, 0.10, 0.005, S,      "_v2")),
    ("SAR2_002_010",    ParabolicSARStrategy(0.02, 0.10, 0.005, S,      "_v2")),
    ("SAR2_001_040",    ParabolicSARStrategy(0.01, 0.40, 0.005, S,      "_v2")),
    ("SAR2_004_040",    ParabolicSARStrategy(0.04, 0.40, 0.007, S,      "_v2")),
    ("SAR2_001_010H",   ParabolicSARStrategy(0.01, 0.10, 0.004, S*1.2,  "_v2H")),
    ("SAR2_002_030H",   ParabolicSARStrategy(0.02, 0.30, 0.004, S*1.2,  "_v2H")),
    ("SAR2_003_030X",   ParabolicSARStrategy(0.03, 0.30, 0.003, S*1.3,  "_v2X")),
    ("SAR2_001_040S",   ParabolicSARStrategy(0.01, 0.40, 0.009, S*0.9,  "_v2S")),
    ("SAR2_002_040",    ParabolicSARStrategy(0.02, 0.40, 0.006, S,      "_v2b")),
    ("SAR2_003_040",    ParabolicSARStrategy(0.03, 0.40, 0.007, S,      "_v2b")),
    # MRB avanzado
    ("MRB2_8_1x2",      MeanReversionBandStrategy( 8, 1.2, 0.002, 0.005, S,      "_v2")),
    ("MRB2_12_1x2",     MeanReversionBandStrategy(12, 1.2, 0.002, 0.005, S,      "_v2")),
    ("MRB2_15_1x2",     MeanReversionBandStrategy(15, 1.2, 0.002, 0.006, S,      "_v2")),
    ("MRB2_20_1x2",     MeanReversionBandStrategy(20, 1.2, 0.002, 0.006, S,      "_v2")),
    ("MRB2_8_3x5",      MeanReversionBandStrategy( 8, 3.5, 0.003, 0.007, S,      "_v2")),
    ("MRB2_12_3x5",     MeanReversionBandStrategy(12, 3.5, 0.003, 0.007, S,      "_v2")),
    ("MRB2_8_1x2H",     MeanReversionBandStrategy( 8, 1.2, 0.001, 0.004, S*1.2,  "_v2H")),
    ("MRB2_15_3x5H",    MeanReversionBandStrategy(15, 3.5, 0.002, 0.004, S*1.2,  "_v2H")),
    ("MRB2_10_1x2X",    MeanReversionBandStrategy(10, 1.2, 0.001, 0.003, S*1.3,  "_v2X")),
    ("MRB2_20_3x5S",    MeanReversionBandStrategy(20, 3.5, 0.004, 0.010, S*0.9,  "_v2S")),
    # RSIDivergence avanzado
    ("RSID2_10_8_d15",  RSIDivergenceStrategy(10,  8,15.0, 0.006, S,      "_v2")),
    ("RSID2_14_10_d15", RSIDivergenceStrategy(14, 10,15.0, 0.007, S,      "_v2")),
    ("RSID2_8_6_d5",    RSIDivergenceStrategy( 8,  6, 5.0, 0.005, S,      "_v2")),
    ("RSID2_10_8_d3H2", RSIDivergenceStrategy(10,  8, 3.0, 0.003, S*1.3,  "_v2X")),
    ("RSID2_14_12_d5",  RSIDivergenceStrategy(14, 12, 5.0, 0.006, S,      "_v2")),
    ("RSID2_8_8_d15",   RSIDivergenceStrategy( 8,  8,15.0, 0.007, S,      "_v2")),
    ("RSID2_12_8_d8",   RSIDivergenceStrategy(12,  8, 8.0, 0.006, S,      "_v2")),
    ("RSID2_16_14_d5",  RSIDivergenceStrategy(16, 14, 5.0, 0.006, S,      "_v2")),
    ("RSID2_10_8_d5H2", RSIDivergenceStrategy(10,  8, 5.0, 0.003, S*1.3,  "_v2X")),
    ("RSID2_20_16_d5",  RSIDivergenceStrategy(20, 16, 5.0, 0.007, S,      "_v2")),

    # ── FAMILIA 161: Relleno de gaps con las mejores clases v2000 (441-500) ────
    # KalmanTrend — más combinaciones extremas
    ("Kalm3_q001_r001", KalmanTrendStrategy(0.001, 0.001, 0.0001, 0.003, S,      "_v3")),
    ("Kalm3_q020_r050", KalmanTrendStrategy(0.020, 0.050, 0.0010, 0.010, S,      "_v3")),
    ("Kalm3_q001_r003H",KalmanTrendStrategy(0.001, 0.003, 0.0001, 0.003, S*1.3,  "_v3X")),
    ("Kalm3_q004_r016", KalmanTrendStrategy(0.004, 0.016, 0.0004, 0.006, S,      "_v3")),
    ("Kalm3_q007_r022", KalmanTrendStrategy(0.007, 0.022, 0.0005, 0.007, S,      "_v3")),
    # Stochastic — configuraciones no exploradas
    ("Stoch3_k4_Rev",   StochasticStrategy( 4, 2, 80, 20, 'reversal', 0.007, S,      "_v3")),
    ("Stoch3_k4_Trnd",  StochasticStrategy( 4, 2, 65, 35, 'trend',    0.006, S,      "_v3")),
    ("Stoch3_k22_Rev",  StochasticStrategy(22, 5, 72, 28, 'reversal', 0.006, S,      "_v3")),
    ("Stoch3_k25_Rev",  StochasticStrategy(25, 5, 70, 30, 'reversal', 0.007, S,      "_v3")),
    ("Stoch3_k7_Trnd",  StochasticStrategy( 7, 2, 64, 36, 'trend',    0.005, S,      "_v3")),
    # Chandelier — más multiplicadores
    ("Chan3_10_0x8",    ChandelierExitStrategy(10, 0.8, 0.005, S,      "_v3")),
    ("Chan3_14_0x8",    ChandelierExitStrategy(14, 0.8, 0.005, S,      "_v3")),
    ("Chan3_10_4x5",    ChandelierExitStrategy(10, 4.5, 0.007, S,      "_v3")),
    ("Chan3_14_4x5",    ChandelierExitStrategy(14, 4.5, 0.007, S,      "_v3")),
    ("Chan3_20_4x5",    ChandelierExitStrategy(20, 4.5, 0.008, S,      "_v3")),
    # FractalDim — más umbrales
    ("FD3_15_1x15_Tr",  FractalDimensionStrategy(15, 1.15, 1.40, 'trend',    0.005, S,      "_v3")),
    ("FD3_20_1x15_Tr",  FractalDimensionStrategy(20, 1.15, 1.40, 'trend',    0.006, S,      "_v3")),
    ("FD3_15_1x30_Au",  FractalDimensionStrategy(15, 1.30, 1.45, 'auto',     0.005, S,      "_v3")),
    ("FD3_10_1x15_Re",  FractalDimensionStrategy(10, 1.15, 1.40, 'reversal', 0.005, S,      "_v3")),
    ("FD3_25_1x15_Au",  FractalDimensionStrategy(25, 1.15, 1.38, 'auto',     0.007, S,      "_v3")),
    # TTMSqueeze — más combinaciones
    ("TTM3_8_1x2x1x0",  TTMSqueezeStrategy( 8, 1.2, 1.0, 0.005, S,      "_v3")),
    ("TTM3_10_1x2x1x0", TTMSqueezeStrategy(10, 1.2, 1.0, 0.005, S,      "_v3")),
    ("TTM3_14_1x2x1x0", TTMSqueezeStrategy(14, 1.2, 1.0, 0.005, S,      "_v3")),
    ("TTM3_10_3x5x2x5", TTMSqueezeStrategy(10, 3.5, 2.5, 0.007, S,      "_v3")),
    ("TTM3_20_3x5x2x5", TTMSqueezeStrategy(20, 3.5, 2.5, 0.007, S,      "_v3")),
    # ElderRay — más variantes
    ("Elder3_6_A",      ElderRayStrategy( 6, 0.002, 0.002, 0.005, S,      "_v3")),
    ("Elder3_6_B",      ElderRayStrategy( 6, 0.004, 0.004, 0.006, S,      "_v3")),
    ("Elder3_30_A",     ElderRayStrategy(30, 0.010, 0.010, 0.009, S,      "_v3")),
    ("Elder3_10_FX",    ElderRayStrategy(10, 0.001, 0.001, 0.003, S*1.3,  "_v3X")),
    ("Elder3_14_FX",    ElderRayStrategy(14, 0.002, 0.002, 0.003, S*1.3,  "_v3X")),
    # AdaptiveRSI — más configuraciones
    ("ARSI3_4_15_Rev",  AdaptiveRSIStrategy( 4, 15, 75, 25, 'reversal', S,      "_v3")),
    ("ARSI3_12_30_Rev", AdaptiveRSIStrategy(12, 30, 70, 30, 'reversal', S,      "_v3")),
    ("ARSI3_10_20_Tr",  AdaptiveRSIStrategy(10, 20, 60, 40, 'trend',    S,      "_v3")),
    ("ARSI3_6_30_Tr",   AdaptiveRSIStrategy( 6, 30, 58, 42, 'trend',    S,      "_v3")),
    ("ARSI3_8_20_RevH", AdaptiveRSIStrategy( 8, 20, 70, 30, 'reversal', S*1.3,  "_v3X")),
    # CrossTimeframe — combinaciones largas
    ("CTF3_4_15_25",    CrossTimeframeStrategy( 4, 15, 25, 2.5, 0.006, S,      "_v3")),
    ("CTF3_6_18_28",    CrossTimeframeStrategy( 6, 18, 28, 2.5, 0.007, S,      "_v3")),
    ("CTF3_3_12_28",    CrossTimeframeStrategy( 3, 12, 28, 2.5, 0.006, S,      "_v3")),
    ("CTF3_5_18_28",    CrossTimeframeStrategy( 5, 18, 28, 2.5, 0.007, S,      "_v3")),
    ("CTF3_4_15_25H",   CrossTimeframeStrategy( 4, 15, 25, 2.0, 0.004, S*1.2,  "_v3H")),
    # PriceAction — inside bar con criterio diferente
    ("PA3_IB_4x0",      PriceActionPatternStrategy('inside_break', 4.0, 1.5, 0.007, S,      "_v3")),
    ("PA3_Eng_4x0",     PriceActionPatternStrategy('engulfing',    4.0, 1.5, 0.007, S,      "_v3")),
    ("PA3_Ham_4x0",     PriceActionPatternStrategy('hammer',       1.5, 4.0, 0.007, S,      "_v3")),
    ("PA3_IB_4x0H",     PriceActionPatternStrategy('inside_break', 4.0, 1.5, 0.004, S*1.2,  "_v3H")),
    ("PA3_Eng_1x0",     PriceActionPatternStrategy('engulfing',    1.0, 1.5, 0.005, S,      "_v3")),
    # MomentumPersistence — k muy pequeño y k muy grande
    ("MP3_k3_p07",      MomentumPersistenceStrategy( 3, 0.70, False, 0.005, S,      "_v3")),
    ("MP3_k3_p08",      MomentumPersistenceStrategy( 3, 0.80, False, 0.005, S,      "_v3")),
    ("MP3_k20_p07",     MomentumPersistenceStrategy(20, 0.70, False, 0.008, S,      "_v3")),
    ("MP3_k20_p08",     MomentumPersistenceStrategy(20, 0.80, False, 0.008, S,      "_v3")),
    ("MP3_k4_p075",     MomentumPersistenceStrategy( 4, 0.75, False, 0.005, S,      "_v3")),
    # ZigZag — configuraciones extremas
    ("ZZ3_sw003_p2",    ZigZagStrategy(0.003, 2, 0.005, S,      "_v3")),
    ("ZZ3_sw030_p2",    ZigZagStrategy(0.030, 2, 0.008, S,      "_v3")),
    ("ZZ3_sw003_p3",    ZigZagStrategy(0.003, 3, 0.005, S,      "_v3")),
    ("ZZ3_sw030_p3",    ZigZagStrategy(0.030, 3, 0.008, S,      "_v3")),
    ("ZZ3_sw005_p5",    ZigZagStrategy(0.005, 5, 0.006, S,      "_v3")),
    # Donchian — más períodos
    ("DC3_4_brk",       DonchianChannelStrategy( 4, 'breakout', 0.005, S,      "_v3")),
    ("DC3_4_rev",       DonchianChannelStrategy( 4, 'reversal', 0.005, S,      "_v3")),
    ("DC3_30_brk",      DonchianChannelStrategy(30, 'breakout', 0.008, S,      "_v3")),
    ("DC3_30_rev",      DonchianChannelStrategy(30, 'reversal', 0.008, S,      "_v3")),
    ("DC3_5_mid",       DonchianChannelStrategy( 5, 'midline',  0.005, S,      "_v3")),
    ("DC3_6_mid",       DonchianChannelStrategy( 6, 'midline',  0.005, S,      "_v3")),
    ("DC3_7_mid",       DonchianChannelStrategy( 7, 'midline',  0.005, S,      "_v3")),
    ("DC3_8_mid",       DonchianChannelStrategy( 8, 'midline',  0.006, S,      "_v3")),
    ("DC3_10_mid",      DonchianChannelStrategy(10, 'midline',  0.006, S,      "_v3")),
    ("DC3_15_mid",      DonchianChannelStrategy(15, 'midline',  0.007, S,      "_v3")),
    ("DC3_20_mid",      DonchianChannelStrategy(20, 'midline',  0.007, S,      "_v3")),
    ("DC3_6_brk",       DonchianChannelStrategy( 6, 'breakout', 0.005, S,      "_v3")),
    ("DC3_7_brk",       DonchianChannelStrategy( 7, 'breakout', 0.006, S,      "_v3")),
    ("DC3_8_brk",       DonchianChannelStrategy( 8, 'breakout', 0.006, S,      "_v3")),
]

assert len(EXTRA4_STRATEGIES) == 509, \
    f"Expected 509 extra4 strategies, got {len(EXTRA4_STRATEGIES)}"




# ══════════════════════════════════════════════════════════════════════════════
#  NUEVAS CLASES DE ESTRATEGIAS — FAMILIAS 162-175
# ══════════════════════════════════════════════════════════════════════════════

class BollingerSqueezeStrategy:
    """Detecta compresión de Bandas de Bollinger (squeeze) y opera la primera expansión."""
    def __init__(self, bb_period=20, bb_mult=2.0, squeeze_ratio=0.5, stake=3.0, suffix=""):
        self.bb_period = bb_period
        self.bb_mult   = bb_mult
        self.squeeze_ratio = squeeze_ratio
        self.stake     = stake
        self.suffix    = suffix
    def _bb(self, prices):
        if len(prices) < self.bb_period: return None, None, None
        window = prices[-self.bb_period:]
        mean   = sum(window) / self.bb_period
        std    = (sum((x - mean)**2 for x in window) / self.bb_period) ** 0.5
        return mean, mean + self.bb_mult*std, mean - self.bb_mult*std
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.bb_period + 5: return None
        mid, upper, lower = self._bb(prices)
        if mid is None or mid == 0: return None
        bw_now  = (upper - lower) / mid
        # histórico de bandwidth
        prev_prices = prices[:-5]
        if len(prev_prices) < self.bb_period: return None
        mid2, upper2, lower2 = self._bb(prev_prices)
        if mid2 is None or mid2 == 0: return None
        bw_prev = (upper2 - lower2) / mid2
        if bw_prev == 0: return None
        # squeeze: bandwidth actual vs histórico
        if bw_now / bw_prev > self.squeeze_ratio: return None
        # dirección: precio actual vs media
        price_now = prices[-1]
        if price_now > mid:
            return ('UP', -1, self.stake)
        else:
            return ('DOWN', -1, self.stake)
    def get_trail_pct(self): return 0.04

class GapAndGoStrategy:
    """Opera la continuación de momentum tras un gap brusco en los primeros ticks."""
    def __init__(self, gap_pct=0.02, n_early=5, stake=3.0, suffix=""):
        self.gap_pct  = gap_pct
        self.n_early  = n_early
        self.stake    = stake
        self.suffix   = suffix
    def decide(self, feat, ph):
        if len(ph) < self.n_early + 3: return None
        early = ph[:self.n_early]
        p0 = early[0]['up']
        p1 = early[-1]['up']
        if p0 == 0: return None
        gap = (p1 - p0) / p0
        if abs(gap) < self.gap_pct: return None
        # confirmar que el precio sigue en esa dirección
        p_now = ph[-1]['up']
        if gap > 0 and p_now > p1:
            return ('UP', -1, self.stake)
        elif gap < 0 and p_now < p1:
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.05

class MomDivComboStrategy:
    """Combina extremo de precio con divergencia de momentum — entrada contrarian."""
    def __init__(self, k_short=8, k_long=20, div_ratio=0.5, stake=3.0, suffix=""):
        self.k_short   = k_short
        self.k_long    = k_long
        self.div_ratio = div_ratio
        self.stake     = stake
        self.suffix    = suffix
    def _mom(self, prices, k):
        if len(prices) < k+1: return 0.0
        return prices[-1] - prices[-k-1]
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.k_long + 2: return None
        mom_s = self._mom(prices, self.k_short)
        mom_l = self._mom(prices, self.k_long)
        if abs(mom_l) == 0: return None
        ratio = abs(mom_s) / (abs(mom_l) + 1e-9)
        if ratio > self.div_ratio: return None
        # precio en extremo local
        recent = prices[-self.k_short:]
        p_now  = prices[-1]
        if p_now == min(recent) and mom_l < 0:
            return ('UP', -1, self.stake)
        elif p_now == max(recent) and mom_l > 0:
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.04

class TicksAboveMaStrategy:
    """Ratio de ticks por encima/debajo de la EMA confirma persistencia de tendencia."""
    def __init__(self, ma_period=15, above_ratio=0.70, mode='trend', stake=3.0, suffix=""):
        self.ma_period   = ma_period
        self.above_ratio = above_ratio
        self.mode        = mode  # 'trend' o 'reversal'
        self.stake       = stake
        self.suffix      = suffix
    def _ema(self, prices, n):
        if len(prices) < n: return None
        alpha = 2/(n+1)
        ema = prices[0]
        for p in prices[1:]:
            ema = alpha*p + (1-alpha)*ema
        return ema
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.ma_period: return None
        ema = self._ema(prices, self.ma_period)
        if ema is None: return None
        window = prices[-self.ma_period:]
        above = sum(1 for p in window if p > ema) / self.ma_period
        below = 1 - above
        if self.mode == 'trend':
            if above >= self.above_ratio:
                return ('UP', -1, self.stake)
            elif below >= self.above_ratio:
                return ('DOWN', -1, self.stake)
        else:  # reversal
            if above >= self.above_ratio:
                return ('DOWN', -1, self.stake)
            elif below >= self.above_ratio:
                return ('UP', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.035

class RangeExpansionStrategy:
    """Detecta expansión del rango respecto al promedio histórico."""
    def __init__(self, expansion_ratio=2.0, mom_thr=0.006, stake=3.0, suffix=""):
        self.expansion_ratio = expansion_ratio
        self.mom_thr         = mom_thr
        self.stake           = stake
        self.suffix          = suffix
    def decide(self, feat, ph):
        if len(ph) < 20: return None
        # rango de los últimos 5 ticks
        recent5 = [t['up'] for t in ph[-5:]]
        rng5    = max(recent5) - min(recent5)
        # rango promedio de los últimos 20 ticks (ventanas de 5)
        ranges = []
        for i in range(0, 15, 5):
            w = [t['up'] for t in ph[-(20-i):-(15-i)]]
            if len(w) >= 5:
                ranges.append(max(w) - min(w))
        if not ranges: return None
        avg_rng = sum(ranges) / len(ranges)
        if avg_rng == 0: return None
        if rng5 / avg_rng < self.expansion_ratio: return None
        # dirección por momentum
        prices = [t['up'] for t in ph]
        mom    = prices[-1] - prices[-6]
        if abs(mom) / (prices[-6] + 1e-9) < self.mom_thr: return None
        adaptive_stake = min(self.stake * min(rng5/avg_rng, 2.0), MAX_STAKE_USD)
        if mom > 0:
            return ('UP', -1, adaptive_stake)
        else:
            return ('DOWN', -1, adaptive_stake)
    def get_trail_pct(self): return 0.05

class PriceCompressionStrategy:
    """Rango muy estrecho anticipa ruptura — compresión antes de movimiento explosivo."""
    def __init__(self, compression_period=8, max_range_pct=0.007, stake=3.0, suffix=""):
        self.compression_period = compression_period
        self.max_range_pct      = max_range_pct
        self.stake              = stake
        self.suffix             = suffix
    def decide(self, feat, ph):
        if len(ph) < self.compression_period + 5: return None
        window = [t['up'] for t in ph[-self.compression_period:]]
        mid    = sum(window) / len(window)
        if mid == 0: return None
        rng_pct = (max(window) - min(window)) / mid
        if rng_pct > self.max_range_pct: return None
        # dirección: breakout del tick actual respecto al rango
        p_now = ph[-1]['up']
        p_ref = ph[-(self.compression_period+1)]['up']
        if p_ref == 0: return None
        chg = (p_now - p_ref) / p_ref
        if chg > 0.003:
            return ('UP', -1, self.stake)
        elif chg < -0.003:
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.04

class DualMATrendStrategy:
    """Cruce rápido/lento de MA con confirmación de pendiente — más robusto que EMA simple."""
    def __init__(self, fast_p=8, slow_p=20, cross_min=0.002, slope_min=0.001, stake=3.0, suffix=""):
        self.fast_p    = fast_p
        self.slow_p    = slow_p
        self.cross_min = cross_min
        self.slope_min = slope_min
        self.stake     = stake
        self.suffix    = suffix
    def _sma(self, prices, n):
        if len(prices) < n: return None
        return sum(prices[-n:]) / n
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.slow_p + 2: return None
        fast_now  = self._sma(prices, self.fast_p)
        slow_now  = self._sma(prices, self.slow_p)
        fast_prev = self._sma(prices[:-1], self.fast_p)
        slow_prev = self._sma(prices[:-1], self.slow_p)
        if None in [fast_now, slow_now, fast_prev, slow_prev]: return None
        if slow_now == 0: return None
        cross    = (fast_now - slow_now) / slow_now
        # pendiente de la MA lenta
        slope    = (slow_now - self._sma(prices[:-3], self.slow_p)) / slow_now if len(prices) > self.slow_p + 3 else 0
        crossed_up   = fast_prev < slow_prev and fast_now > slow_now
        crossed_down = fast_prev > slow_prev and fast_now < slow_now
        if abs(cross) < self.cross_min: return None
        if crossed_up and slope > self.slope_min:
            return ('UP', -1, self.stake)
        elif crossed_down and slope < -self.slope_min:
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.04

class MomConsistTrendTripleStrategy:
    """Triple condición: momentum + consistencia de ticks + pendiente + velocidad."""
    def __init__(self, mom_thr=0.01, cons_min=0.65, slope_min=0.003, vel_min=0.002, stake=3.0, suffix=""):
        self.mom_thr   = mom_thr
        self.cons_min  = cons_min
        self.slope_min = slope_min
        self.vel_min   = vel_min
        self.stake     = stake
        self.suffix    = suffix
    def decide(self, feat, ph):
        if len(ph) < 20: return None
        prices = [t['up'] for t in ph]
        p0, p_mid, p_now = prices[-20], prices[-10], prices[-1]
        if p0 == 0: return None
        mom     = (p_now - p0) / p0
        slope   = (p_now - p_mid) / (p_mid + 1e-9)
        vel     = (prices[-1] - prices[-3]) / (prices[-3] + 1e-9)
        # consistencia: % de ticks en dirección correcta
        diffs = [prices[i+1] - prices[i] for i in range(-20, -1)]
        n_up  = sum(1 for d in diffs if d > 0) / len(diffs)
        n_dn  = 1 - n_up
        if abs(mom) < self.mom_thr: return None
        if mom > 0 and n_up >= self.cons_min and slope > self.slope_min and vel > self.vel_min:
            return ('UP', -1, self.stake)
        elif mom < 0 and n_dn >= self.cons_min and slope < -self.slope_min and vel < -self.vel_min:
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.045

class AccelerationReversalStrategy:
    """Reversión cuando la aceleración colapsa tras haber sido alta."""
    def __init__(self, accel_high=0.003, accel_now_max=0.0005, mom_thr=0.008, stake=3.0, suffix=""):
        self.accel_high    = accel_high
        self.accel_now_max = accel_now_max
        self.mom_thr       = mom_thr
        self.stake         = stake
        self.suffix        = suffix
    def decide(self, feat, ph):
        if len(ph) < 15: return None
        prices = [t['up'] for t in ph]
        # aceleración pasada (diferencia de diferencias)
        def accel(p_list):
            if len(p_list) < 3: return 0
            d1 = p_list[-1] - p_list[-2]
            d2 = p_list[-2] - p_list[-3]
            return abs(d1 - d2) / (abs(p_list[-3]) + 1e-9)
        accel_past = accel(prices[-8:-2])
        accel_now  = accel(prices[-3:])
        if accel_past < self.accel_high: return None
        if accel_now  > self.accel_now_max: return None
        mom = (prices[-1] - prices[-10]) / (prices[-10] + 1e-9)
        if abs(mom) < self.mom_thr: return None
        # reversión
        if mom > 0:
            return ('DOWN', -1, self.stake)
        else:
            return ('UP', -1, self.stake)
    def get_trail_pct(self): return 0.04

class BollingerBandwalkStrategy:
    """Precio 'camina' por la banda de BB → tendencia fuerte sostenida."""
    def __init__(self, bb_period=15, bb_mult=2.0, walk_ticks=3, stake=3.0, suffix=""):
        self.bb_period = bb_period
        self.bb_mult   = bb_mult
        self.walk_ticks = walk_ticks
        self.stake     = stake
        self.suffix    = suffix
    def _bb(self, prices):
        if len(prices) < self.bb_period: return None, None, None
        w    = prices[-self.bb_period:]
        mean = sum(w) / self.bb_period
        std  = (sum((x-mean)**2 for x in w) / self.bb_period) ** 0.5
        return mean, mean + self.bb_mult*std, mean - self.bb_mult*std
    def decide(self, feat, ph):
        if len(ph) < self.bb_period + self.walk_ticks: return None
        prices = [t['up'] for t in ph]
        mid, upper, lower = self._bb(prices)
        if mid is None: return None
        # verificar que los últimos walk_ticks están todos por encima/debajo
        last_prices = prices[-self.walk_ticks:]
        if all(p >= upper for p in last_prices):
            return ('UP', -1, self.stake)
        elif all(p <= lower for p in last_prices):
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.05

class MultiLayerMomStrategy:
    """Suma ponderada de momentos en múltiples períodos — señal compuesta de momentum."""
    def __init__(self, periods=(5, 10, 20), weights=(0.5, 0.3, 0.2), score_thr=0.008, stake=3.0, suffix=""):
        self.periods  = periods
        self.weights  = weights
        self.score_thr = score_thr
        self.stake    = stake
        self.suffix   = suffix
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < max(self.periods) + 1: return None
        score = 0.0
        for p, w in zip(self.periods, self.weights):
            if len(prices) > p:
                base = prices[-p-1]
                if base != 0:
                    score += w * (prices[-1] - base) / base
        if abs(score) < self.score_thr: return None
        if score > 0:
            return ('UP', -1, self.stake)
        else:
            return ('DOWN', -1, self.stake)
    def get_trail_pct(self): return 0.04

class AdaptiveThresholdStrategy:
    """Umbrales que escalan con la volatilidad reciente — evita falsas señales en mercados erráticos."""
    def __init__(self, base_mom_thr=0.01, base_slope_min=0.003, vol_scale=2.0, stake=3.0, suffix=""):
        self.base_mom_thr   = base_mom_thr
        self.base_slope_min = base_slope_min
        self.vol_scale      = vol_scale
        self.stake          = stake
        self.suffix         = suffix
    def _vol(self, prices, n=15):
        if len(prices) < n+1: return 0.01
        rets = [(prices[i+1]-prices[i])/(prices[i]+1e-9) for i in range(-n, -1)]
        mean = sum(rets)/len(rets)
        return (sum((r-mean)**2 for r in rets)/len(rets))**0.5 + 1e-9
    def decide(self, feat, ph):
        if len(ph) < 20: return None
        prices = [t['up'] for t in ph]
        vol    = self._vol(prices)
        mom_thr   = self.base_mom_thr   * (1 + self.vol_scale * vol * 100)
        slope_min = self.base_slope_min * (1 + self.vol_scale * vol * 100)
        mom   = (prices[-1] - prices[-15]) / (prices[-15] + 1e-9)
        slope = (prices[-1] - prices[-5])  / (prices[-5]  + 1e-9)
        if abs(mom) < mom_thr: return None
        if mom > 0 and slope > slope_min:
            return ('UP', -1, self.stake)
        elif mom < 0 and slope < -slope_min:
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.04

class VWAPDeviationStrategy:
    """Opera desviaciones del VWAP (precio ponderado por volumen simulado)."""
    def __init__(self, dev_thr=0.015, revert=True, stake=3.0, suffix=""):
        self.dev_thr = dev_thr
        self.revert  = revert
        self.stake   = stake
        self.suffix  = suffix
    def decide(self, feat, ph):
        if len(ph) < 10: return None
        prices = [t['up'] for t in ph]
        # VWAP aproximado: promedio simple (sin volumen real)
        vwap = sum(prices) / len(prices)
        p_now = prices[-1]
        if vwap == 0: return None
        dev = (p_now - vwap) / vwap
        if abs(dev) < self.dev_thr: return None
        if self.revert:
            if dev > 0:
                return ('DOWN', -1, self.stake)
            else:
                return ('UP', -1, self.stake)
        else:
            if dev > 0:
                return ('UP', -1, self.stake)
            else:
                return ('DOWN', -1, self.stake)
    def get_trail_pct(self): return 0.04

class MeanReversionZScoreStrategy:
    """Z-score respecto a media móvil — opera reversión cuando precio se aleja demasiado."""
    def __init__(self, period=20, z_thr=1.8, stake=3.0, suffix=""):
        self.period = period
        self.z_thr  = z_thr
        self.stake  = stake
        self.suffix = suffix
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.period: return None
        window = prices[-self.period:]
        mean   = sum(window) / self.period
        std    = (sum((x-mean)**2 for x in window) / self.period)**0.5
        if std == 0: return None
        z = (prices[-1] - mean) / std
        if abs(z) < self.z_thr: return None
        if z > 0:
            return ('DOWN', -1, self.stake)
        else:
            return ('UP', -1, self.stake)
    def get_trail_pct(self): return 0.035

class HighLowChannelBreakoutStrategy:
    """Ruptura del canal máximo/mínimo de N ticks."""
    def __init__(self, channel_period=15, confirm_ticks=2, stake=3.0, suffix=""):
        self.channel_period = channel_period
        self.confirm_ticks  = confirm_ticks
        self.stake          = stake
        self.suffix         = suffix
    def decide(self, feat, ph):
        if len(ph) < self.channel_period + self.confirm_ticks: return None
        prices = [t['up'] for t in ph]
        # canal de los N ticks anteriores (excluyendo los últimos confirm_ticks)
        channel_prices = prices[-(self.channel_period + self.confirm_ticks):-self.confirm_ticks]
        ch_high = max(channel_prices)
        ch_low  = min(channel_prices)
        recent  = prices[-self.confirm_ticks:]
        # ruptura si todos los ticks de confirmación están fuera del canal
        if all(p > ch_high for p in recent):
            return ('UP', -1, self.stake)
        elif all(p < ch_low for p in recent):
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.045

class TrendStrengthIndexStrategy:
    """Índice de fuerza de tendencia: ratio entre movimiento direccional y total."""
    def __init__(self, period=15, tsi_thr=0.6, stake=3.0, suffix=""):
        self.period  = period
        self.tsi_thr = tsi_thr
        self.stake   = stake
        self.suffix  = suffix
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.period + 1: return None
        window = prices[-self.period-1:]
        diffs  = [window[i+1] - window[i] for i in range(self.period)]
        total  = sum(abs(d) for d in diffs)
        if total == 0: return None
        directional = abs(sum(diffs))
        tsi = directional / total
        if tsi < self.tsi_thr: return None
        net = sum(diffs)
        if net > 0:
            return ('UP', -1, self.stake)
        else:
            return ('DOWN', -1, self.stake)
    def get_trail_pct(self): return 0.04

class FibonacciRetracementStrategy:
    """Rebote desde niveles de retroceso de Fibonacci (38.2%, 61.8%)."""
    def __init__(self, fib_level=0.618, tolerance=0.005, stake=3.0, suffix=""):
        self.fib_level = fib_level
        self.tolerance = tolerance
        self.stake     = stake
        self.suffix    = suffix
    def decide(self, feat, ph):
        if len(ph) < 20: return None
        prices = [t['up'] for t in ph]
        high   = max(prices[-20:])
        low    = min(prices[-20:])
        if high == low: return None
        fib    = high - self.fib_level * (high - low)
        p_now  = prices[-1]
        if abs(p_now - fib) / fib < self.tolerance:
            # cerca del nivel fib — operar rebote en dirección de tendencia
            trend = prices[-1] - prices[-10]
            if trend > 0:
                return ('UP', -1, self.stake)
            else:
                return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.04

class PivotPointStrategy:
    """Opera rebotes desde puntos pivote calculados con máx/mín/cierre del período anterior."""
    def __init__(self, lookback=30, tolerance=0.006, stake=3.0, suffix=""):
        self.lookback  = lookback
        self.tolerance = tolerance
        self.stake     = stake
        self.suffix    = suffix
    def decide(self, feat, ph):
        if len(ph) < self.lookback + 5: return None
        prices = [t['up'] for t in ph]
        prev   = prices[-self.lookback-5:-5]
        high_p = max(prev)
        low_p  = min(prev)
        close_p = prev[-1]
        pivot  = (high_p + low_p + close_p) / 3
        p_now  = prices[-1]
        if pivot == 0: return None
        dev = abs(p_now - pivot) / pivot
        if dev > self.tolerance: return None
        # rebote desde el pivote
        if p_now < pivot:
            return ('UP', -1, self.stake)
        else:
            return ('DOWN', -1, self.stake)
    def get_trail_pct(self): return 0.035

class VolatilityBreakoutStrategy:
    """Rompe el rango de volatilidad: opera cuando el precio supera media ± k*ATR."""
    def __init__(self, atr_period=14, k=1.5, stake=3.0, suffix=""):
        self.atr_period = atr_period
        self.k          = k
        self.stake      = stake
        self.suffix     = suffix
    def _atr(self, ph, n):
        if len(ph) < n+1: return None
        trs = []
        for i in range(-n, 0):
            h = ph[i]['up']
            l = ph[i]['down']
            c = ph[i-1]['up'] if i > -n else h
            trs.append(max(h-l, abs(h-c), abs(l-c)))
        return sum(trs)/len(trs)
    def decide(self, feat, ph):
        if len(ph) < self.atr_period + 2: return None
        atr = self._atr(ph, self.atr_period)
        if atr is None or atr == 0: return None
        prices = [t['up'] for t in ph]
        mean   = sum(prices[-self.atr_period:]) / self.atr_period
        p_now  = prices[-1]
        if p_now > mean + self.k * atr:
            return ('UP', -1, self.stake)
        elif p_now < mean - self.k * atr:
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.05

class PriceVelocityStrategy:
    """Opera cuando la velocidad de cambio de precio supera un umbral."""
    def __init__(self, vel_window=5, vel_thr=0.012, stake=3.0, suffix=""):
        self.vel_window = vel_window
        self.vel_thr    = vel_thr
        self.stake      = stake
        self.suffix     = suffix
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.vel_window + 1: return None
        vel = (prices[-1] - prices[-self.vel_window-1]) / (prices[-self.vel_window-1] + 1e-9)
        if abs(vel) < self.vel_thr: return None
        if vel > 0:
            return ('UP', -1, self.stake)
        else:
            return ('DOWN', -1, self.stake)
    def get_trail_pct(self): return 0.04

class PricePatternABCStrategy:
    """Detecta patrón ABC: dos swings + corrección → entrada en reanudación de tendencia."""
    def __init__(self, swing_min=0.008, correction_max=0.6, stake=3.0, suffix=""):
        self.swing_min      = swing_min
        self.correction_max = correction_max
        self.stake          = stake
        self.suffix         = suffix
    def decide(self, feat, ph):
        if len(ph) < 20: return None
        prices = [t['up'] for t in ph]
        # buscar swing A-B-C en últimos 20 ticks
        p = prices[-20:]
        # localizar máx y mín locales simplificado
        A = p[0]
        B = max(p[:10])
        B_idx = p[:10].index(B)
        C = min(p[B_idx:15]) if B_idx < 15 else min(p[B_idx:])
        if B == 0 or A == 0: return None
        swing_AB = (B - A) / A
        if abs(swing_AB) < self.swing_min: return None
        correction_BC = (B - C) / (B - A + 1e-9)
        if correction_BC > self.correction_max: return None
        # si C es mayor que A y precio actual subiendo: alcista
        if C > A and prices[-1] > C:
            return ('UP', -1, self.stake)
        elif C < A and prices[-1] < C:
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.045


# ══════════════════════════════════════════════════════════════════════════════
#  EXTRA5_STRATEGIES (+500 estrategias — familias 162-175)
# ══════════════════════════════════════════════════════════════════════════════

S = BASE_STAKE_USD

EXTRA5_STRATEGIES: List[Tuple[str, Any]] = [
    # ── Familia 162: BollingerSqueezeStrategy (25 instancias) ─────────────────
    ("BSq_p10_m15_sr50",  BollingerSqueezeStrategy(10, 1.5, 0.50, S)),
    ("BSq_p10_m20_sr40",  BollingerSqueezeStrategy(10, 2.0, 0.40, S)),
    ("BSq_p15_m15_sr50",  BollingerSqueezeStrategy(15, 1.5, 0.50, S)),
    ("BSq_p15_m20_sr40",  BollingerSqueezeStrategy(15, 2.0, 0.40, S)),
    ("BSq_p15_m25_sr30",  BollingerSqueezeStrategy(15, 2.5, 0.30, S)),
    ("BSq_p20_m15_sr60",  BollingerSqueezeStrategy(20, 1.5, 0.60, S)),
    ("BSq_p20_m20_sr50",  BollingerSqueezeStrategy(20, 2.0, 0.50, S)),
    ("BSq_p20_m25_sr40",  BollingerSqueezeStrategy(20, 2.5, 0.40, S)),
    ("BSq_p10_m20_sr60",  BollingerSqueezeStrategy(10, 2.0, 0.60, S)),
    ("BSq_p12_m18_sr45",  BollingerSqueezeStrategy(12, 1.8, 0.45, S)),
    ("BSq_p25_m20_sr35",  BollingerSqueezeStrategy(25, 2.0, 0.35, S)),
    ("BSq_p8_m20_sr55",   BollingerSqueezeStrategy(8,  2.0, 0.55, S)),
    ("BSq_p10_m15_sr30h", BollingerSqueezeStrategy(10, 1.5, 0.30, MIN_STAKE_USD)),
    ("BSq_p20_m20_sr40h", BollingerSqueezeStrategy(20, 2.0, 0.40, MAX_STAKE_USD)),
    ("BSq_p15_m25_sr50",  BollingerSqueezeStrategy(15, 2.5, 0.50, S)),
    ("BSq_p18_m20_sr45",  BollingerSqueezeStrategy(18, 2.0, 0.45, S)),
    ("BSq_p22_m18_sr40",  BollingerSqueezeStrategy(22, 1.8, 0.40, S)),
    ("BSq_p10_m22_sr35",  BollingerSqueezeStrategy(10, 2.2, 0.35, S)),
    ("BSq_p14_m20_sr50",  BollingerSqueezeStrategy(14, 2.0, 0.50, S)),
    ("BSq_p16_m16_sr55",  BollingerSqueezeStrategy(16, 1.6, 0.55, S)),
    ("BSq_p20_m14_sr60",  BollingerSqueezeStrategy(20, 1.4, 0.60, S)),
    ("BSq_p25_m22_sr30",  BollingerSqueezeStrategy(25, 2.2, 0.30, S)),
    ("BSq_p12_m24_sr45",  BollingerSqueezeStrategy(12, 2.4, 0.45, S)),
    ("BSq_p10_m20_sr70",  BollingerSqueezeStrategy(10, 2.0, 0.70, S)),
    ("BSq_p20_m20_sr70",  BollingerSqueezeStrategy(20, 2.0, 0.70, S)),

    # ── Familia 163: GapAndGoStrategy (25 instancias) ─────────────────────────
    ("GAG_g010_e3",   GapAndGoStrategy(0.010, 3, S)),
    ("GAG_g015_e3",   GapAndGoStrategy(0.015, 3, S)),
    ("GAG_g020_e3",   GapAndGoStrategy(0.020, 3, S)),
    ("GAG_g010_e5",   GapAndGoStrategy(0.010, 5, S)),
    ("GAG_g015_e5",   GapAndGoStrategy(0.015, 5, S)),
    ("GAG_g020_e5",   GapAndGoStrategy(0.020, 5, S)),
    ("GAG_g030_e5",   GapAndGoStrategy(0.030, 5, S)),
    ("GAG_g010_e7",   GapAndGoStrategy(0.010, 7, S)),
    ("GAG_g020_e7",   GapAndGoStrategy(0.020, 7, S)),
    ("GAG_g030_e7",   GapAndGoStrategy(0.030, 7, S)),
    ("GAG_g040_e5",   GapAndGoStrategy(0.040, 5, S)),
    ("GAG_g050_e5",   GapAndGoStrategy(0.050, 5, S)),
    ("GAG_g008_e4",   GapAndGoStrategy(0.008, 4, S)),
    ("GAG_g012_e4",   GapAndGoStrategy(0.012, 4, S)),
    ("GAG_g025_e4",   GapAndGoStrategy(0.025, 4, S)),
    ("GAG_g015_e8",   GapAndGoStrategy(0.015, 8, S)),
    ("GAG_g020_e8",   GapAndGoStrategy(0.020, 8, S)),
    ("GAG_g010_e3h",  GapAndGoStrategy(0.010, 3, MAX_STAKE_USD)),
    ("GAG_g030_e3h",  GapAndGoStrategy(0.030, 3, MAX_STAKE_USD)),
    ("GAG_g020_e5lo", GapAndGoStrategy(0.020, 5, MIN_STAKE_USD)),
    ("GAG_g018_e5",   GapAndGoStrategy(0.018, 5, S)),
    ("GAG_g022_e6",   GapAndGoStrategy(0.022, 6, S)),
    ("GAG_g035_e6",   GapAndGoStrategy(0.035, 6, S)),
    ("GAG_g045_e4",   GapAndGoStrategy(0.045, 4, S)),
    ("GAG_g060_e3",   GapAndGoStrategy(0.060, 3, S)),

    # ── Familia 164: MomDivComboStrategy (25 instancias) ──────────────────────
    ("MDC_s5_l15_d40",   MomDivComboStrategy(5,  15, 0.40, S)),
    ("MDC_s5_l20_d40",   MomDivComboStrategy(5,  20, 0.40, S)),
    ("MDC_s8_l20_d50",   MomDivComboStrategy(8,  20, 0.50, S)),
    ("MDC_s8_l25_d50",   MomDivComboStrategy(8,  25, 0.50, S)),
    ("MDC_s10_l20_d40",  MomDivComboStrategy(10, 20, 0.40, S)),
    ("MDC_s10_l25_d30",  MomDivComboStrategy(10, 25, 0.30, S)),
    ("MDC_s12_l25_d50",  MomDivComboStrategy(12, 25, 0.50, S)),
    ("MDC_s12_l30_d40",  MomDivComboStrategy(12, 30, 0.40, S)),
    ("MDC_s5_l15_d60",   MomDivComboStrategy(5,  15, 0.60, S)),
    ("MDC_s8_l20_d60",   MomDivComboStrategy(8,  20, 0.60, S)),
    ("MDC_s6_l18_d45",   MomDivComboStrategy(6,  18, 0.45, S)),
    ("MDC_s7_l22_d35",   MomDivComboStrategy(7,  22, 0.35, S)),
    ("MDC_s9_l24_d55",   MomDivComboStrategy(9,  24, 0.55, S)),
    ("MDC_s10_l30_d70",  MomDivComboStrategy(10, 30, 0.70, S)),
    ("MDC_s5_l20_d30h",  MomDivComboStrategy(5,  20, 0.30, MAX_STAKE_USD)),
    ("MDC_s8_l25_d40lo", MomDivComboStrategy(8,  25, 0.40, MIN_STAKE_USD)),
    ("MDC_s11_l22_d45",  MomDivComboStrategy(11, 22, 0.45, S)),
    ("MDC_s6_l20_d50",   MomDivComboStrategy(6,  20, 0.50, S)),
    ("MDC_s9_l18_d40",   MomDivComboStrategy(9,  18, 0.40, S)),
    ("MDC_s5_l25_d35",   MomDivComboStrategy(5,  25, 0.35, S)),
    ("MDC_s12_l28_d60",  MomDivComboStrategy(12, 28, 0.60, S)),
    ("MDC_s7_l15_d50",   MomDivComboStrategy(7,  15, 0.50, S)),
    ("MDC_s10_l20_d65",  MomDivComboStrategy(10, 20, 0.65, S)),
    ("MDC_s8_l30_d35",   MomDivComboStrategy(8,  30, 0.35, S)),
    ("MDC_s5_l30_d50",   MomDivComboStrategy(5,  30, 0.50, S)),

    # ── Familia 165: TicksAboveMaStrategy (20 instancias) ─────────────────────
    ("TAM_p10_r70_tr",   TicksAboveMaStrategy(10, 0.70, 'trend',   S)),
    ("TAM_p10_r75_tr",   TicksAboveMaStrategy(10, 0.75, 'trend',   S)),
    ("TAM_p15_r70_tr",   TicksAboveMaStrategy(15, 0.70, 'trend',   S)),
    ("TAM_p15_r75_tr",   TicksAboveMaStrategy(15, 0.75, 'trend',   S)),
    ("TAM_p20_r70_tr",   TicksAboveMaStrategy(20, 0.70, 'trend',   S)),
    ("TAM_p20_r80_tr",   TicksAboveMaStrategy(20, 0.80, 'trend',   S)),
    ("TAM_p10_r70_rv",   TicksAboveMaStrategy(10, 0.70, 'reversal', S)),
    ("TAM_p15_r75_rv",   TicksAboveMaStrategy(15, 0.75, 'reversal', S)),
    ("TAM_p20_r80_rv",   TicksAboveMaStrategy(20, 0.80, 'reversal', S)),
    ("TAM_p25_r70_tr",   TicksAboveMaStrategy(25, 0.70, 'trend',   S)),
    ("TAM_p25_r75_rv",   TicksAboveMaStrategy(25, 0.75, 'reversal', S)),
    ("TAM_p6_r65_tr",    TicksAboveMaStrategy(6,  0.65, 'trend',   S)),
    ("TAM_p8_r72_tr",    TicksAboveMaStrategy(8,  0.72, 'trend',   S)),
    ("TAM_p12_r78_tr",   TicksAboveMaStrategy(12, 0.78, 'trend',   S)),
    ("TAM_p18_r73_rv",   TicksAboveMaStrategy(18, 0.73, 'reversal', S)),
    ("TAM_p20_r85_tr",   TicksAboveMaStrategy(20, 0.85, 'trend',   S)),
    ("TAM_p10_r80_rv",   TicksAboveMaStrategy(10, 0.80, 'reversal', S)),
    ("TAM_p15_r70_trh",  TicksAboveMaStrategy(15, 0.70, 'trend',   MAX_STAKE_USD)),
    ("TAM_p20_r75_trl",  TicksAboveMaStrategy(20, 0.75, 'trend',   MIN_STAKE_USD)),
    ("TAM_p10_r75_rv",   TicksAboveMaStrategy(10, 0.75, 'reversal', S)),

    # ── Familia 166: RangeExpansionStrategy (20 instancias) ───────────────────
    ("RE_x15_m006",    RangeExpansionStrategy(1.5, 0.006, S)),
    ("RE_x20_m006",    RangeExpansionStrategy(2.0, 0.006, S)),
    ("RE_x25_m006",    RangeExpansionStrategy(2.5, 0.006, S)),
    ("RE_x30_m005",    RangeExpansionStrategy(3.0, 0.005, S)),
    ("RE_x20_m008",    RangeExpansionStrategy(2.0, 0.008, S)),
    ("RE_x20_m010",    RangeExpansionStrategy(2.0, 0.010, S)),
    ("RE_x15_m004",    RangeExpansionStrategy(1.5, 0.004, S)),
    ("RE_x30_m008",    RangeExpansionStrategy(3.0, 0.008, S)),
    ("RE_x40_m005",    RangeExpansionStrategy(4.0, 0.005, S)),
    ("RE_x50_m003",    RangeExpansionStrategy(5.0, 0.003, S)),
    ("RE_x18_m007",    RangeExpansionStrategy(1.8, 0.007, S)),
    ("RE_x22_m006",    RangeExpansionStrategy(2.2, 0.006, S)),
    ("RE_x28_m005",    RangeExpansionStrategy(2.8, 0.005, S)),
    ("RE_x35_m006",    RangeExpansionStrategy(3.5, 0.006, S)),
    ("RE_x20_m006h",   RangeExpansionStrategy(2.0, 0.006, MAX_STAKE_USD)),
    ("RE_x20_m006lo",  RangeExpansionStrategy(2.0, 0.006, MIN_STAKE_USD)),
    ("RE_x12_m005",    RangeExpansionStrategy(1.2, 0.005, S)),
    ("RE_x16_m008",    RangeExpansionStrategy(1.6, 0.008, S)),
    ("RE_x25_m010",    RangeExpansionStrategy(2.5, 0.010, S)),
    ("RE_x30_m010",    RangeExpansionStrategy(3.0, 0.010, S)),

    # ── Familia 167: PriceCompressionStrategy (20 instancias) ─────────────────
    ("PC_p5_r005",     PriceCompressionStrategy(5,  0.005, S)),
    ("PC_p5_r008",     PriceCompressionStrategy(5,  0.008, S)),
    ("PC_p8_r005",     PriceCompressionStrategy(8,  0.005, S)),
    ("PC_p8_r007",     PriceCompressionStrategy(8,  0.007, S)),
    ("PC_p10_m005",    PriceCompressionStrategy(10, 0.005, S)),
    ("PC_p10_r007",    PriceCompressionStrategy(10, 0.007, S)),
    ("PC_p10_r010",    PriceCompressionStrategy(10, 0.010, S)),
    ("PC_p12_r006",    PriceCompressionStrategy(12, 0.006, S)),
    ("PC_p15_r005",    PriceCompressionStrategy(15, 0.005, S)),
    ("PC_p15_r008",    PriceCompressionStrategy(15, 0.008, S)),
    ("PC_p5_r012",     PriceCompressionStrategy(5,  0.012, S)),
    ("PC_p8_r010",     PriceCompressionStrategy(8,  0.010, S)),
    ("PC_p6_r006",     PriceCompressionStrategy(6,  0.006, S)),
    ("PC_p4_r004",     PriceCompressionStrategy(4,  0.004, S)),
    ("PC_p12_r009",    PriceCompressionStrategy(12, 0.009, S)),
    ("PC_p10_r005h",   PriceCompressionStrategy(10, 0.005, MAX_STAKE_USD)),
    ("PC_p10_r005lo",  PriceCompressionStrategy(10, 0.005, MIN_STAKE_USD)),
    ("PC_p7_r007",     PriceCompressionStrategy(7,  0.007, S)),
    ("PC_p9_r008",     PriceCompressionStrategy(9,  0.008, S)),
    ("PC_p11_r006",    PriceCompressionStrategy(11, 0.006, S)),

    # ── Familia 168: DualMATrendStrategy (25 instancias) ──────────────────────
    ("DMA_f5_s15_c002_sl001",   DualMATrendStrategy(5,  15, 0.002, 0.001, S)),
    ("DMA_f5_s20_c002_sl001",   DualMATrendStrategy(5,  20, 0.002, 0.001, S)),
    ("DMA_f8_s20_c002_sl001",   DualMATrendStrategy(8,  20, 0.002, 0.001, S)),
    ("DMA_f8_s25_c003_sl001",   DualMATrendStrategy(8,  25, 0.003, 0.001, S)),
    ("DMA_f10_m25_c002_sl002",  DualMATrendStrategy(10, 25, 0.002, 0.002, S)),
    ("DMA_f10_s30_c003_sl002",  DualMATrendStrategy(10, 30, 0.003, 0.002, S)),
    ("DMA_f5_s15_c001_sl002",   DualMATrendStrategy(5,  15, 0.001, 0.002, S)),
    ("DMA_f6_s18_c002_sl001",   DualMATrendStrategy(6,  18, 0.002, 0.001, S)),
    ("DMA_f7_s20_c002_sl001",   DualMATrendStrategy(7,  20, 0.002, 0.001, S)),
    ("DMA_f8_s20_c004_sl002",   DualMATrendStrategy(8,  20, 0.004, 0.002, S)),
    ("DMA_f10_s20_c002_sl003",  DualMATrendStrategy(10, 20, 0.002, 0.003, S)),
    ("DMA_f12_s25_c003_sl001",  DualMATrendStrategy(12, 25, 0.003, 0.001, S)),
    ("DMA_f15_s30_c004_sl002",  DualMATrendStrategy(15, 30, 0.004, 0.002, S)),
    ("DMA_f5_s20_c001_sl001",   DualMATrendStrategy(5,  20, 0.001, 0.001, S)),
    ("DMA_f8_s15_c002_sl001",   DualMATrendStrategy(8,  15, 0.002, 0.001, S)),
    ("DMA_f10_s25_c005_sl003",  DualMATrendStrategy(10, 25, 0.005, 0.003, S)),
    ("DMA_f6_s20_c003_sl002",   DualMATrendStrategy(6,  20, 0.003, 0.002, S)),
    ("DMA_f9_s22_c002_sl001",   DualMATrendStrategy(9,  22, 0.002, 0.001, S)),
    ("DMA_f11_s28_c003_sl002",  DualMATrendStrategy(11, 28, 0.003, 0.002, S)),
    ("DMA_f8_s20_c002_sl001h",  DualMATrendStrategy(8,  20, 0.002, 0.001, MAX_STAKE_USD)),
    ("DMA_f8_s20_c002_sl001lo", DualMATrendStrategy(8,  20, 0.002, 0.001, MIN_STAKE_USD)),
    ("DMA_f5_s25_c002_sl002",   DualMATrendStrategy(5,  25, 0.002, 0.002, S)),
    ("DMA_f7_s18_c003_sl001",   DualMATrendStrategy(7,  18, 0.003, 0.001, S)),
    ("DMA_f10_s20_c004_sl001",  DualMATrendStrategy(10, 20, 0.004, 0.001, S)),
    ("DMA_f12_s30_c003_sl003",  DualMATrendStrategy(12, 30, 0.003, 0.003, S)),

    # ── Familia 169: MomConsistTrendTripleStrategy (20 instancias) ────────────
    ("MCT_m010_c65_s003_v002",   MomConsistTrendTripleStrategy(0.010, 0.65, 0.003, 0.002, S)),
    ("MCT_m010_c70_s003_v002",   MomConsistTrendTripleStrategy(0.010, 0.70, 0.003, 0.002, S)),
    ("MCT_m010_c75_s003_v002",   MomConsistTrendTripleStrategy(0.010, 0.75, 0.003, 0.002, S)),
    ("MCT_m015_c65_s004_v003",   MomConsistTrendTripleStrategy(0.015, 0.65, 0.004, 0.003, S)),
    ("MCT_m015_c70_s003_v002",   MomConsistTrendTripleStrategy(0.015, 0.70, 0.003, 0.002, S)),
    ("MCT_m015_c75_s005_v003",   MomConsistTrendTripleStrategy(0.015, 0.75, 0.005, 0.003, S)),
    ("MCT_m020_c65_s003_v002",   MomConsistTrendTripleStrategy(0.020, 0.65, 0.003, 0.002, S)),
    ("MCT_m020_c70_s004_v003",   MomConsistTrendTripleStrategy(0.020, 0.70, 0.004, 0.003, S)),
    ("MCT_m008_c60_s002_v001",   MomConsistTrendTripleStrategy(0.008, 0.60, 0.002, 0.001, S)),
    ("MCT_m012_c68_s003_v002",   MomConsistTrendTripleStrategy(0.012, 0.68, 0.003, 0.002, S)),
    ("MCT_m010_c80_s003_v002",   MomConsistTrendTripleStrategy(0.010, 0.80, 0.003, 0.002, S)),
    ("MCT_m010_c85_s003_v002",   MomConsistTrendTripleStrategy(0.010, 0.85, 0.003, 0.002, S)),
    ("MCT_m018_c70_s004_v003",   MomConsistTrendTripleStrategy(0.018, 0.70, 0.004, 0.003, S)),
    ("MCT_m025_c65_s005_v004",   MomConsistTrendTripleStrategy(0.025, 0.65, 0.005, 0.004, S)),
    ("MCT_m010_c70_s003_v002h",  MomConsistTrendTripleStrategy(0.010, 0.70, 0.003, 0.002, MAX_STAKE_USD)),
    ("MCT_m010_c70_s003_v002lo", MomConsistTrendTripleStrategy(0.010, 0.70, 0.003, 0.002, MIN_STAKE_USD)),
    ("MCT_m008_c72_s002_v002",   MomConsistTrendTripleStrategy(0.008, 0.72, 0.002, 0.002, S)),
    ("MCT_m012_c73_s003_v003",   MomConsistTrendTripleStrategy(0.012, 0.73, 0.003, 0.003, S)),
    ("MCT_m016_c68_s004_v002",   MomConsistTrendTripleStrategy(0.016, 0.68, 0.004, 0.002, S)),
    ("MCT_m020_c75_s005_v004",   MomConsistTrendTripleStrategy(0.020, 0.75, 0.005, 0.004, S)),

    # ── Familia 170: AccelerationReversalStrategy (20 instancias) ─────────────
    ("AR_ah003_an0005_m008",    AccelerationReversalStrategy(0.003, 0.0005, 0.008, S)),
    ("AR_ah004_an0005_m010",    AccelerationReversalStrategy(0.004, 0.0005, 0.010, S)),
    ("AR_ah005_an0005_m010",    AccelerationReversalStrategy(0.005, 0.0005, 0.010, S)),
    ("AR_ah003_an0008_m006",    AccelerationReversalStrategy(0.003, 0.0008, 0.006, S)),
    ("AR_ah004_an0008_m008",    AccelerationReversalStrategy(0.004, 0.0008, 0.008, S)),
    ("AR_ah005_an0008_m012",    AccelerationReversalStrategy(0.005, 0.0008, 0.012, S)),
    ("AR_ah006_an0005_m010",    AccelerationReversalStrategy(0.006, 0.0005, 0.010, S)),
    ("AR_ah002_an0003_m005",    AccelerationReversalStrategy(0.002, 0.0003, 0.005, S)),
    ("AR_ah003_an0005_m012",    AccelerationReversalStrategy(0.003, 0.0005, 0.012, S)),
    ("AR_ah005_an0010_m008",    AccelerationReversalStrategy(0.005, 0.0010, 0.008, S)),
    ("AR_ah004_an0006_m010",    AccelerationReversalStrategy(0.004, 0.0006, 0.010, S)),
    ("AR_ah006_an0008_m012",    AccelerationReversalStrategy(0.006, 0.0008, 0.012, S)),
    ("AR_ah003_an0005_m015",    AccelerationReversalStrategy(0.003, 0.0005, 0.015, S)),
    ("AR_ah007_an0005_m010",    AccelerationReversalStrategy(0.007, 0.0005, 0.010, S)),
    ("AR_ah004_an0005_m010h",   AccelerationReversalStrategy(0.004, 0.0005, 0.010, MAX_STAKE_USD)),
    ("AR_ah004_an0005_m010lo",  AccelerationReversalStrategy(0.004, 0.0005, 0.010, MIN_STAKE_USD)),
    ("AR_ah003_an0004_m007",    AccelerationReversalStrategy(0.003, 0.0004, 0.007, S)),
    ("AR_ah005_an0007_m009",    AccelerationReversalStrategy(0.005, 0.0007, 0.009, S)),
    ("AR_ah006_an0006_m011",    AccelerationReversalStrategy(0.006, 0.0006, 0.011, S)),
    ("AR_ah008_an0005_m012",    AccelerationReversalStrategy(0.008, 0.0005, 0.012, S)),

    # ── Familia 171: BollingerBandwalkStrategy (20 instancias) ────────────────
    ("BBW_p10_m20_w2",    BollingerBandwalkStrategy(10, 2.0, 2, S)),
    ("BBW_p10_m20_w3",    BollingerBandwalkStrategy(10, 2.0, 3, S)),
    ("BBW_p15_m20_w2",    BollingerBandwalkStrategy(15, 2.0, 2, S)),
    ("BBW_p15_m20_w3",    BollingerBandwalkStrategy(15, 2.0, 3, S)),
    ("BBW_p20_m20_w3",    BollingerBandwalkStrategy(20, 2.0, 3, S)),
    ("BBW_p20_m20_w4",    BollingerBandwalkStrategy(20, 2.0, 4, S)),
    ("BBW_p10_m15_w3",    BollingerBandwalkStrategy(10, 1.5, 3, S)),
    ("BBW_p15_m15_w3",    BollingerBandwalkStrategy(15, 1.5, 3, S)),
    ("BBW_p20_m15_w2",    BollingerBandwalkStrategy(20, 1.5, 2, S)),
    ("BBW_p10_m25_w2",    BollingerBandwalkStrategy(10, 2.5, 2, S)),
    ("BBW_p15_m25_w3",    BollingerBandwalkStrategy(15, 2.5, 3, S)),
    ("BBW_p25_m20_w3",    BollingerBandwalkStrategy(25, 2.0, 3, S)),
    ("BBW_p12_m18_w3",    BollingerBandwalkStrategy(12, 1.8, 3, S)),
    ("BBW_p18_m22_w4",    BollingerBandwalkStrategy(18, 2.2, 4, S)),
    ("BBW_p20_m20_w5",    BollingerBandwalkStrategy(20, 2.0, 5, S)),
    ("BBW_p10_m20_w3h",   BollingerBandwalkStrategy(10, 2.0, 3, MAX_STAKE_USD)),
    ("BBW_p20_m20_w3lo",  BollingerBandwalkStrategy(20, 2.0, 3, MIN_STAKE_USD)),
    ("BBW_p8_m20_w2",     BollingerBandwalkStrategy(8,  2.0, 2, S)),
    ("BBW_p14_m20_w3",    BollingerBandwalkStrategy(14, 2.0, 3, S)),
    ("BBW_p22_m20_w4",    BollingerBandwalkStrategy(22, 2.0, 4, S)),

    # ── Familia 172: MultiLayerMomStrategy (20 instancias) ────────────────────
    ("MLM_5_10_20_s008",      MultiLayerMomStrategy((5,10,20),    (0.5,0.3,0.2), 0.008, S)),
    ("MLM_5_10_20_s012",      MultiLayerMomStrategy((5,10,20),    (0.5,0.3,0.2), 0.012, S)),
    ("MLM_3_8_15_s010",       MultiLayerMomStrategy((3,8,15),     (0.5,0.3,0.2), 0.010, S)),
    ("MLM_5_15_30_s010",      MultiLayerMomStrategy((5,15,30),    (0.5,0.3,0.2), 0.010, S)),
    ("MLM_8_15_25_s008",      MultiLayerMomStrategy((8,15,25),    (0.5,0.3,0.2), 0.008, S)),
    ("MLM_5_10_s010_2p",      MultiLayerMomStrategy((5,10),       (0.6,0.4),     0.010, S)),
    ("MLM_5_10_20_eq_s010",   MultiLayerMomStrategy((5,10,20),    (0.33,0.33,0.34), 0.010, S)),
    ("MLM_4_8_12_s008",       MultiLayerMomStrategy((4,8,12),     (0.5,0.3,0.2), 0.008, S)),
    ("MLM_6_12_20_s010",      MultiLayerMomStrategy((6,12,20),    (0.4,0.35,0.25), 0.010, S)),
    ("MLM_5_10_20_s015",      MultiLayerMomStrategy((5,10,20),    (0.5,0.3,0.2), 0.015, S)),
    ("MLM_3_6_12_s006",       MultiLayerMomStrategy((3,6,12),     (0.5,0.3,0.2), 0.006, S)),
    ("MLM_10_20_30_s012",     MultiLayerMomStrategy((10,20,30),   (0.5,0.3,0.2), 0.012, S)),
    ("MLM_5_10_15_s010",      MultiLayerMomStrategy((5,10,15),    (0.5,0.3,0.2), 0.010, S)),
    ("MLM_8_16_24_s010",      MultiLayerMomStrategy((8,16,24),    (0.5,0.3,0.2), 0.010, S)),
    ("MLM_5_10_20_s008h",     MultiLayerMomStrategy((5,10,20),    (0.5,0.3,0.2), 0.008, MAX_STAKE_USD)),
    ("MLM_5_10_20_s008lo",    MultiLayerMomStrategy((5,10,20),    (0.5,0.3,0.2), 0.008, MIN_STAKE_USD)),
    ("MLM_7_14_21_s009",      MultiLayerMomStrategy((7,14,21),    (0.5,0.3,0.2), 0.009, S)),
    ("MLM_4_10_18_s011",      MultiLayerMomStrategy((4,10,18),    (0.45,0.35,0.20), 0.011, S)),
    ("MLM_6_10_20_s007",      MultiLayerMomStrategy((6,10,20),    (0.5,0.3,0.2), 0.007, S)),
    ("MLM_5_12_22_s013",      MultiLayerMomStrategy((5,12,22),    (0.5,0.3,0.2), 0.013, S)),

    # ── Familia 173: AdaptiveThresholdStrategy (20 instancias) ────────────────
    ("AT_m010_s003_v20",    AdaptiveThresholdStrategy(0.010, 0.003, 2.0, S)),
    ("AT_m010_s003_v30",    AdaptiveThresholdStrategy(0.010, 0.003, 3.0, S)),
    ("AT_m010_s003_v10",    AdaptiveThresholdStrategy(0.010, 0.003, 1.0, S)),
    ("AT_m015_s003_v20",    AdaptiveThresholdStrategy(0.015, 0.003, 2.0, S)),
    ("AT_m008_s002_v20",    AdaptiveThresholdStrategy(0.008, 0.002, 2.0, S)),
    ("AT_m008_s002_v30",    AdaptiveThresholdStrategy(0.008, 0.002, 3.0, S)),
    ("AT_m012_s004_v25",    AdaptiveThresholdStrategy(0.012, 0.004, 2.5, S)),
    ("AT_m020_s005_v15",    AdaptiveThresholdStrategy(0.020, 0.005, 1.5, S)),
    ("AT_m010_s003_v50",    AdaptiveThresholdStrategy(0.010, 0.003, 5.0, S)),
    ("AT_m010_s003_v05",    AdaptiveThresholdStrategy(0.010, 0.003, 0.5, S)),
    ("AT_m015_s004_v20",    AdaptiveThresholdStrategy(0.015, 0.004, 2.0, S)),
    ("AT_m010_s005_v20",    AdaptiveThresholdStrategy(0.010, 0.005, 2.0, S)),
    ("AT_m010_s003_v20h",   AdaptiveThresholdStrategy(0.010, 0.003, 2.0, MAX_STAKE_USD)),
    ("AT_m010_s003_v20lo",  AdaptiveThresholdStrategy(0.010, 0.003, 2.0, MIN_STAKE_USD)),
    ("AT_m006_s002_v15",    AdaptiveThresholdStrategy(0.006, 0.002, 1.5, S)),
    ("AT_m018_s004_v25",    AdaptiveThresholdStrategy(0.018, 0.004, 2.5, S)),
    ("AT_m010_s003_v35",    AdaptiveThresholdStrategy(0.010, 0.003, 3.5, S)),
    ("AT_m012_s003_v20",    AdaptiveThresholdStrategy(0.012, 0.003, 2.0, S)),
    ("AT_m008_s003_v20",    AdaptiveThresholdStrategy(0.008, 0.003, 2.0, S)),
    ("AT_m014_s004_v20",    AdaptiveThresholdStrategy(0.014, 0.004, 2.0, S)),

    # ── Familia 174: VWAPDeviationStrategy (20 instancias) ────────────────────
    ("VWAP_d010_rv",    VWAPDeviationStrategy(0.010, True,  S)),
    ("VWAP_d015_rv",    VWAPDeviationStrategy(0.015, True,  S)),
    ("VWAP_d020_rv",    VWAPDeviationStrategy(0.020, True,  S)),
    ("VWAP_d025_rv",    VWAPDeviationStrategy(0.025, True,  S)),
    ("VWAP_d010_tr",    VWAPDeviationStrategy(0.010, False, S)),
    ("VWAP_d015_tr",    VWAPDeviationStrategy(0.015, False, S)),
    ("VWAP_d020_tr",    VWAPDeviationStrategy(0.020, False, S)),
    ("VWAP_d030_rv",    VWAPDeviationStrategy(0.030, True,  S)),
    ("VWAP_d008_rv",    VWAPDeviationStrategy(0.008, True,  S)),
    ("VWAP_d012_rv",    VWAPDeviationStrategy(0.012, True,  S)),
    ("VWAP_d018_tr",    VWAPDeviationStrategy(0.018, False, S)),
    ("VWAP_d022_rv",    VWAPDeviationStrategy(0.022, True,  S)),
    ("VWAP_d015_rvh",   VWAPDeviationStrategy(0.015, True,  MAX_STAKE_USD)),
    ("VWAP_d015_rvlo",  VWAPDeviationStrategy(0.015, True,  MIN_STAKE_USD)),
    ("VWAP_d035_rv",    VWAPDeviationStrategy(0.035, True,  S)),
    ("VWAP_d040_rv",    VWAPDeviationStrategy(0.040, True,  S)),
    ("VWAP_d025_tr",    VWAPDeviationStrategy(0.025, False, S)),
    ("VWAP_d030_tr",    VWAPDeviationStrategy(0.030, False, S)),
    ("VWAP_d010_trh",   VWAPDeviationStrategy(0.010, False, MAX_STAKE_USD)),
    ("VWAP_d020_trl",   VWAPDeviationStrategy(0.020, False, MIN_STAKE_USD)),

    # ── Familia 175: MeanReversionZScoreStrategy (20 instancias) ──────────────
    ("MRZ_p10_z18",    MeanReversionZScoreStrategy(10, 1.8, S)),
    ("MRZ_p10_z20",    MeanReversionZScoreStrategy(10, 2.0, S)),
    ("MRZ_p15_z18",    MeanReversionZScoreStrategy(15, 1.8, S)),
    ("MRZ_p15_z20",    MeanReversionZScoreStrategy(15, 2.0, S)),
    ("MRZ_p20_z18",    MeanReversionZScoreStrategy(20, 1.8, S)),
    ("MRZ_p20_z20",    MeanReversionZScoreStrategy(20, 2.0, S)),
    ("MRZ_p20_z22",    MeanReversionZScoreStrategy(20, 2.2, S)),
    ("MRZ_p25_z20",    MeanReversionZScoreStrategy(25, 2.0, S)),
    ("MRZ_p10_z15",    MeanReversionZScoreStrategy(10, 1.5, S)),
    ("MRZ_p15_z25",    MeanReversionZScoreStrategy(15, 2.5, S)),
    ("MRZ_p20_z15",    MeanReversionZScoreStrategy(20, 1.5, S)),
    ("MRZ_p12_z18",    MeanReversionZScoreStrategy(12, 1.8, S)),
    ("MRZ_p18_z20",    MeanReversionZScoreStrategy(18, 2.0, S)),
    ("MRZ_p30_z20",    MeanReversionZScoreStrategy(30, 2.0, S)),
    ("MRZ_p10_z20h",   MeanReversionZScoreStrategy(10, 2.0, MAX_STAKE_USD)),
    ("MRZ_p20_z20lo",  MeanReversionZScoreStrategy(20, 2.0, MIN_STAKE_USD)),
    ("MRZ_p8_z18",     MeanReversionZScoreStrategy(8,  1.8, S)),
    ("MRZ_p14_z19",    MeanReversionZScoreStrategy(14, 1.9, S)),
    ("MRZ_p22_z21",    MeanReversionZScoreStrategy(22, 2.1, S)),
    ("MRZ_p25_z17",    MeanReversionZScoreStrategy(25, 1.7, S)),

    # ── Familia 176: HighLowChannelBreakoutStrategy (20 instancias) ───────────
    ("HLC_p10_c2",    HighLowChannelBreakoutStrategy(10, 2, S)),
    ("HLC_p10_c3",    HighLowChannelBreakoutStrategy(10, 3, S)),
    ("HLC_p15_c2",    HighLowChannelBreakoutStrategy(15, 2, S)),
    ("HLC_p15_c3",    HighLowChannelBreakoutStrategy(15, 3, S)),
    ("HLC_p20_c2",    HighLowChannelBreakoutStrategy(20, 2, S)),
    ("HLC_p20_c3",    HighLowChannelBreakoutStrategy(20, 3, S)),
    ("HLC_p8_c2",     HighLowChannelBreakoutStrategy(8,  2, S)),
    ("HLC_p12_c2",    HighLowChannelBreakoutStrategy(12, 2, S)),
    ("HLC_p25_c2",    HighLowChannelBreakoutStrategy(25, 2, S)),
    ("HLC_p30_c2",    HighLowChannelBreakoutStrategy(30, 2, S)),
    ("HLC_p10_c4",    HighLowChannelBreakoutStrategy(10, 4, S)),
    ("HLC_p15_c4",    HighLowChannelBreakoutStrategy(15, 4, S)),
    ("HLC_p20_c4",    HighLowChannelBreakoutStrategy(20, 4, S)),
    ("HLC_p6_c2",     HighLowChannelBreakoutStrategy(6,  2, S)),
    ("HLC_p15_c2h",   HighLowChannelBreakoutStrategy(15, 2, MAX_STAKE_USD)),
    ("HLC_p15_c2lo",  HighLowChannelBreakoutStrategy(15, 2, MIN_STAKE_USD)),
    ("HLC_p18_c3",    HighLowChannelBreakoutStrategy(18, 3, S)),
    ("HLC_p22_c2",    HighLowChannelBreakoutStrategy(22, 2, S)),
    ("HLC_p10_c2b",   HighLowChannelBreakoutStrategy(10, 2, S, "")),
    ("HLC_p20_c5",    HighLowChannelBreakoutStrategy(20, 5, S)),

    # ── Familia 177: TrendStrengthIndexStrategy (15 instancias) ───────────────
    ("TSI_p10_t060",   TrendStrengthIndexStrategy(10, 0.60, S)),
    ("TSI_p10_t070",   TrendStrengthIndexStrategy(10, 0.70, S)),
    ("TSI_p15_t060",   TrendStrengthIndexStrategy(15, 0.60, S)),
    ("TSI_p15_t065",   TrendStrengthIndexStrategy(15, 0.65, S)),
    ("TSI_p20_t060",   TrendStrengthIndexStrategy(20, 0.60, S)),
    ("TSI_p20_t070",   TrendStrengthIndexStrategy(20, 0.70, S)),
    ("TSI_p25_t065",   TrendStrengthIndexStrategy(25, 0.65, S)),
    ("TSI_p8_t060",    TrendStrengthIndexStrategy(8,  0.60, S)),
    ("TSI_p12_t065",   TrendStrengthIndexStrategy(12, 0.65, S)),
    ("TSI_p18_t060",   TrendStrengthIndexStrategy(18, 0.60, S)),
    ("TSI_p10_t075",   TrendStrengthIndexStrategy(10, 0.75, S)),
    ("TSI_p20_t075",   TrendStrengthIndexStrategy(20, 0.75, S)),
    ("TSI_p15_t060h",  TrendStrengthIndexStrategy(15, 0.60, MAX_STAKE_USD)),
    ("TSI_p15_t060lo", TrendStrengthIndexStrategy(15, 0.60, MIN_STAKE_USD)),
    ("TSI_p30_t065",   TrendStrengthIndexStrategy(30, 0.65, S)),

    # ── Familia 178: FibonacciRetracementStrategy (15 instancias) ─────────────
    ("FIB_382_t005",    FibonacciRetracementStrategy(0.382, 0.005, S)),
    ("FIB_500_t005",    FibonacciRetracementStrategy(0.500, 0.005, S)),
    ("FIB_618_t005",    FibonacciRetracementStrategy(0.618, 0.005, S)),
    ("FIB_382_t008",    FibonacciRetracementStrategy(0.382, 0.008, S)),
    ("FIB_618_t008",    FibonacciRetracementStrategy(0.618, 0.008, S)),
    ("FIB_236_t005",    FibonacciRetracementStrategy(0.236, 0.005, S)),
    ("FIB_764_t005",    FibonacciRetracementStrategy(0.764, 0.005, S)),
    ("FIB_382_t010",    FibonacciRetracementStrategy(0.382, 0.010, S)),
    ("FIB_618_t010",    FibonacciRetracementStrategy(0.618, 0.010, S)),
    ("FIB_500_t008",    FibonacciRetracementStrategy(0.500, 0.008, S)),
    ("FIB_618_t005h",   FibonacciRetracementStrategy(0.618, 0.005, MAX_STAKE_USD)),
    ("FIB_618_t005lo",  FibonacciRetracementStrategy(0.618, 0.005, MIN_STAKE_USD)),
    ("FIB_500_t010",    FibonacciRetracementStrategy(0.500, 0.010, S)),
    ("FIB_382_t006",    FibonacciRetracementStrategy(0.382, 0.006, S)),
    ("FIB_618_t006",    FibonacciRetracementStrategy(0.618, 0.006, S)),

    # ── Familia 179: VolatilityBreakoutStrategy (20 instancias) ───────────────
    ("VBK_p14_k15",    VolatilityBreakoutStrategy(14, 1.5, S)),
    ("VBK_p14_k20",    VolatilityBreakoutStrategy(14, 2.0, S)),
    ("VBK_p14_k25",    VolatilityBreakoutStrategy(14, 2.5, S)),
    ("VBK_p10_k15",    VolatilityBreakoutStrategy(10, 1.5, S)),
    ("VBK_p10_k20",    VolatilityBreakoutStrategy(10, 2.0, S)),
    ("VBK_p20_k15",    VolatilityBreakoutStrategy(20, 1.5, S)),
    ("VBK_p20_k20",    VolatilityBreakoutStrategy(20, 2.0, S)),
    ("VBK_p8_k15",     VolatilityBreakoutStrategy(8,  1.5, S)),
    ("VBK_p8_k20",     VolatilityBreakoutStrategy(8,  2.0, S)),
    ("VBK_p14_k10",    VolatilityBreakoutStrategy(14, 1.0, S)),
    ("VBK_p14_k30",    VolatilityBreakoutStrategy(14, 3.0, S)),
    ("VBK_p12_k18",    VolatilityBreakoutStrategy(12, 1.8, S)),
    ("VBK_p16_k22",    VolatilityBreakoutStrategy(16, 2.2, S)),
    ("VBK_p25_k15",    VolatilityBreakoutStrategy(25, 1.5, S)),
    ("VBK_p14_k20h",   VolatilityBreakoutStrategy(14, 2.0, MAX_STAKE_USD)),
    ("VBK_p14_k20lo",  VolatilityBreakoutStrategy(14, 2.0, MIN_STAKE_USD)),
    ("VBK_p18_k20",    VolatilityBreakoutStrategy(18, 2.0, S)),
    ("VBK_p10_k25",    VolatilityBreakoutStrategy(10, 2.5, S)),
    ("VBK_p20_k25",    VolatilityBreakoutStrategy(20, 2.5, S)),
    ("VBK_p14_k12",    VolatilityBreakoutStrategy(14, 1.2, S)),

    # ── Familia 180: PriceVelocityStrategy (15 instancias) ────────────────────
    ("PV_w3_t010",    PriceVelocityStrategy(3,  0.010, S)),
    ("PV_w3_t015",    PriceVelocityStrategy(3,  0.015, S)),
    ("PV_w5_t010",    PriceVelocityStrategy(5,  0.010, S)),
    ("PV_w5_t015",    PriceVelocityStrategy(5,  0.015, S)),
    ("PV_w5_t020",    PriceVelocityStrategy(5,  0.020, S)),
    ("PV_w8_t012",    PriceVelocityStrategy(8,  0.012, S)),
    ("PV_w8_t018",    PriceVelocityStrategy(8,  0.018, S)),
    ("PV_w10_t015",   PriceVelocityStrategy(10, 0.015, S)),
    ("PV_w3_t008",    PriceVelocityStrategy(3,  0.008, S)),
    ("PV_w5_t008",    PriceVelocityStrategy(5,  0.008, S)),
    ("PV_w5_t025",    PriceVelocityStrategy(5,  0.025, S)),
    ("PV_w5_t010h",   PriceVelocityStrategy(5,  0.010, MAX_STAKE_USD)),
    ("PV_w5_t010lo",  PriceVelocityStrategy(5,  0.010, MIN_STAKE_USD)),
    ("PV_w7_t012",    PriceVelocityStrategy(7,  0.012, S)),
    ("PV_w4_t010",    PriceVelocityStrategy(4,  0.010, S)),

    # ── Familia 181: PivotPointStrategy (15 instancias) ───────────────────────
    ("PP_lb20_t005",    PivotPointStrategy(20, 0.005, S)),
    ("PP_lb20_t008",    PivotPointStrategy(20, 0.008, S)),
    ("PP_lb30_t005",    PivotPointStrategy(30, 0.005, S)),
    ("PP_lb30_t008",    PivotPointStrategy(30, 0.008, S)),
    ("PP_lb15_t005",    PivotPointStrategy(15, 0.005, S)),
    ("PP_lb15_t010",    PivotPointStrategy(15, 0.010, S)),
    ("PP_lb25_t006",    PivotPointStrategy(25, 0.006, S)),
    ("PP_lb40_t005",    PivotPointStrategy(40, 0.005, S)),
    ("PP_lb20_t010",    PivotPointStrategy(20, 0.010, S)),
    ("PP_lb10_t005",    PivotPointStrategy(10, 0.005, S)),
    ("PP_lb20_t005h",   PivotPointStrategy(20, 0.005, MAX_STAKE_USD)),
    ("PP_lb20_t005lo",  PivotPointStrategy(20, 0.005, MIN_STAKE_USD)),
    ("PP_lb35_t007",    PivotPointStrategy(35, 0.007, S)),
    ("PP_lb18_t006",    PivotPointStrategy(18, 0.006, S)),
    ("PP_lb22_t006",    PivotPointStrategy(22, 0.006, S)),

    # ── Familia 182: PricePatternABCStrategy (15 instancias) ──────────────────
    ("ABC_sw008_c060",    PricePatternABCStrategy(0.008, 0.60, S)),
    ("ABC_sw008_c070",    PricePatternABCStrategy(0.008, 0.70, S)),
    ("ABC_sw010_c060",    PricePatternABCStrategy(0.010, 0.60, S)),
    ("ABC_sw010_c070",    PricePatternABCStrategy(0.010, 0.70, S)),
    ("ABC_sw012_c060",    PricePatternABCStrategy(0.012, 0.60, S)),
    ("ABC_sw012_c070",    PricePatternABCStrategy(0.012, 0.70, S)),
    ("ABC_sw015_c065",    PricePatternABCStrategy(0.015, 0.65, S)),
    ("ABC_sw006_c055",    PricePatternABCStrategy(0.006, 0.55, S)),
    ("ABC_sw010_c050",    PricePatternABCStrategy(0.010, 0.50, S)),
    ("ABC_sw010_c080",    PricePatternABCStrategy(0.010, 0.80, S)),
    ("ABC_sw010_c060h",   PricePatternABCStrategy(0.010, 0.60, MAX_STAKE_USD)),
    ("ABC_sw010_c060lo",  PricePatternABCStrategy(0.010, 0.60, MIN_STAKE_USD)),
    ("ABC_sw008_c075",    PricePatternABCStrategy(0.008, 0.75, S)),
    ("ABC_sw020_c060",    PricePatternABCStrategy(0.020, 0.60, S)),
    ("ABC_sw014_c065",    PricePatternABCStrategy(0.014, 0.65, S)),

    # ── Extra BollingerSqueeze relleno ─────────────────────────────────────────
    ("BSq_p10_m18_sr45",  BollingerSqueezeStrategy(10, 1.8, 0.45, S)),
    ("BSq_p13_m20_sr50",  BollingerSqueezeStrategy(13, 2.0, 0.50, S)),
    ("BSq_p17_m20_sr40",  BollingerSqueezeStrategy(17, 2.0, 0.40, S)),
    ("BSq_p21_m22_sr35",  BollingerSqueezeStrategy(21, 2.2, 0.35, S)),
    ("BSq_p11_m16_sr55",  BollingerSqueezeStrategy(11, 1.6, 0.55, S)),

    # ── Extra GapAndGo relleno ─────────────────────────────────────────────────
    ("GAG_g014_e5",    GapAndGoStrategy(0.014, 5, S)),
    ("GAG_g028_e4",    GapAndGoStrategy(0.028, 4, S)),
    ("GAG_g016_e6",    GapAndGoStrategy(0.016, 6, S)),
    ("GAG_g032_e5",    GapAndGoStrategy(0.032, 5, S)),
    ("GAG_g024_e7",    GapAndGoStrategy(0.024, 7, S)),

    # ── Extra DualMA relleno ───────────────────────────────────────────────────
    ("DMA_f13_s26_c003_sl002",   DualMATrendStrategy(13, 26, 0.003, 0.002, S)),
    ("DMA_f4_s12_c002_sl001",    DualMATrendStrategy(4,  12, 0.002, 0.001, S)),
    ("DMA_f6_s16_c002_sl001",    DualMATrendStrategy(6,  16, 0.002, 0.001, S)),
    ("DMA_f9_s18_c002_sl001",    DualMATrendStrategy(9,  18, 0.002, 0.001, S)),
    ("DMA_f14_s28_c004_sl002",   DualMATrendStrategy(14, 28, 0.004, 0.002, S)),

    # ── Extra VolatilityBreakout relleno ──────────────────────────────────────
    ("VBK_p30_k20",    VolatilityBreakoutStrategy(30, 2.0, S)),
    ("VBK_p14_k08",    VolatilityBreakoutStrategy(14, 0.8, S)),
    ("VBK_p22_k18",    VolatilityBreakoutStrategy(22, 1.8, S)),
    ("VBK_p6_k15",     VolatilityBreakoutStrategy(6,  1.5, S)),
    ("VBK_p10_k30",    VolatilityBreakoutStrategy(10, 3.0, S)),

    # ── Extra MultiLayerMom relleno ────────────────────────────────────────────
    ("MLM_5_10_20_s006",    MultiLayerMomStrategy((5,10,20),  (0.5,0.3,0.2), 0.006, S)),
    ("MLM_3_7_14_s008",     MultiLayerMomStrategy((3,7,14),   (0.5,0.3,0.2), 0.008, S)),
    ("MLM_6_12_24_s010",    MultiLayerMomStrategy((6,12,24),  (0.5,0.3,0.2), 0.010, S)),
    ("MLM_8_16_32_s012",    MultiLayerMomStrategy((8,16,32),  (0.5,0.3,0.2), 0.012, S)),
    ("MLM_4_8_16_s009",     MultiLayerMomStrategy((4,8,16),   (0.5,0.3,0.2), 0.009, S)),

    # ── Extra TicksAboveMa relleno ─────────────────────────────────────────────
    ("TAM_p30_r70_tr",   TicksAboveMaStrategy(30, 0.70, 'trend',    S)),
    ("TAM_p30_r80_rv",   TicksAboveMaStrategy(30, 0.80, 'reversal', S)),
    ("TAM_p7_r68_tr",    TicksAboveMaStrategy(7,  0.68, 'trend',    S)),
    ("TAM_p9_r72_rv",    TicksAboveMaStrategy(9,  0.72, 'reversal', S)),
    ("TAM_p11_r76_tr",   TicksAboveMaStrategy(11, 0.76, 'trend',    S)),

    # ── Extra MomConsistTrend relleno ──────────────────────────────────────────
    ("MCT_m010_c67_s003_v002",   MomConsistTrendTripleStrategy(0.010, 0.67, 0.003, 0.002, S)),
    ("MCT_m010_c72_s003_v002",   MomConsistTrendTripleStrategy(0.010, 0.72, 0.003, 0.002, S)),
    ("MCT_m013_c70_s003_v002",   MomConsistTrendTripleStrategy(0.013, 0.70, 0.003, 0.002, S)),
    ("MCT_m017_c70_s004_v003",   MomConsistTrendTripleStrategy(0.017, 0.70, 0.004, 0.003, S)),
    ("MCT_m022_c68_s004_v003",   MomConsistTrendTripleStrategy(0.022, 0.68, 0.004, 0.003, S)),

    # ── Extra RangeExpansion relleno ──────────────────────────────────────────
    ("RE_x14_m006",    RangeExpansionStrategy(1.4, 0.006, S)),
    ("RE_x17_m007",    RangeExpansionStrategy(1.7, 0.007, S)),
    ("RE_x23_m006",    RangeExpansionStrategy(2.3, 0.006, S)),
    ("RE_x27_m005",    RangeExpansionStrategy(2.7, 0.005, S)),
    ("RE_x32_m007",    RangeExpansionStrategy(3.2, 0.007, S)),

    # ── Extra AccelerationReversal relleno ─────────────────────────────────────
    ("AR_ah004_an0004_m009",    AccelerationReversalStrategy(0.004, 0.0004, 0.009, S)),
    ("AR_ah005_an0006_m010",    AccelerationReversalStrategy(0.005, 0.0006, 0.010, S)),
    ("AR_ah003_an0007_m007",    AccelerationReversalStrategy(0.003, 0.0007, 0.007, S)),
    ("AR_ah006_an0004_m012",    AccelerationReversalStrategy(0.006, 0.0004, 0.012, S)),
    ("AR_ah004_an0009_m008",    AccelerationReversalStrategy(0.004, 0.0009, 0.008, S)),

    # ── Extra VWAPDeviation relleno ────────────────────────────────────────────
    ("VWAP_d014_rv",    VWAPDeviationStrategy(0.014, True,  S)),
    ("VWAP_d016_tr",    VWAPDeviationStrategy(0.016, False, S)),
    ("VWAP_d028_rv",    VWAPDeviationStrategy(0.028, True,  S)),
    ("VWAP_d045_rv",    VWAPDeviationStrategy(0.045, True,  S)),
    ("VWAP_d050_rv",    VWAPDeviationStrategy(0.050, True,  S)),

    # ── Extra MeanReversionZScore relleno ─────────────────────────────────────
    ("MRZ_p16_z20",    MeanReversionZScoreStrategy(16, 2.0, S)),
    ("MRZ_p28_z22",    MeanReversionZScoreStrategy(28, 2.2, S)),
    ("MRZ_p10_z22",    MeanReversionZScoreStrategy(10, 2.2, S)),
    ("MRZ_p15_z15",    MeanReversionZScoreStrategy(15, 1.5, S)),
    ("MRZ_p20_z25",    MeanReversionZScoreStrategy(20, 2.5, S)),

    # ── Extra HighLowChannelBreakout relleno ──────────────────────────────────
    ("HLC_p5_c2",     HighLowChannelBreakoutStrategy(5,  2, S)),
    ("HLC_p8_c3",     HighLowChannelBreakoutStrategy(8,  3, S)),
    ("HLC_p12_c3",    HighLowChannelBreakoutStrategy(12, 3, S)),
    ("HLC_p28_c2",    HighLowChannelBreakoutStrategy(28, 2, S)),
    ("HLC_p15_c5",    HighLowChannelBreakoutStrategy(15, 5, S)),

    # ── Extra TrendStrengthIndex relleno ──────────────────────────────────────
    ("TSI_p20_t055",   TrendStrengthIndexStrategy(20, 0.55, S)),
    ("TSI_p15_t070",   TrendStrengthIndexStrategy(15, 0.70, S)),
    ("TSI_p10_t065",   TrendStrengthIndexStrategy(10, 0.65, S)),
    ("TSI_p25_t070",   TrendStrengthIndexStrategy(25, 0.70, S)),
    ("TSI_p8_t065",    TrendStrengthIndexStrategy(8,  0.65, S)),

    # ── Extra BollingerBandwalk relleno ───────────────────────────────────────
    ("BBW_p10_m18_w3",    BollingerBandwalkStrategy(10, 1.8, 3, S)),
    ("BBW_p16_m20_w3",    BollingerBandwalkStrategy(16, 2.0, 3, S)),
    ("BBW_p24_m20_w4",    BollingerBandwalkStrategy(24, 2.0, 4, S)),
    ("BBW_p12_m22_w3",    BollingerBandwalkStrategy(12, 2.2, 3, S)),
    ("BBW_p20_m18_w3",    BollingerBandwalkStrategy(20, 1.8, 3, S)),

    # ── Relleno final ─────────────────────────────────────────────────────────
    ("AT_m010_s004_v20",    AdaptiveThresholdStrategy(0.010, 0.004, 2.0, S)),
    ("AT_m016_s003_v20",    AdaptiveThresholdStrategy(0.016, 0.003, 2.0, S)),
    ("AT_m008_s004_v25",    AdaptiveThresholdStrategy(0.008, 0.004, 2.5, S)),
    ("PV_w6_t012",    PriceVelocityStrategy(6,  0.012, S)),
    ("PV_w9_t015",    PriceVelocityStrategy(9,  0.015, S)),
    ("PP_lb12_t006",    PivotPointStrategy(12, 0.006, S)),
    ("PP_lb28_t007",    PivotPointStrategy(28, 0.007, S)),
    ("ABC_sw016_c070",    PricePatternABCStrategy(0.016, 0.70, S)),
    ("FIB_500_t006",    FibonacciRetracementStrategy(0.500, 0.006, S)),
    ("FIB_382_t007",    FibonacciRetracementStrategy(0.382, 0.007, S)),
    ("GAG_g038_e5",    GapAndGoStrategy(0.038, 5, S)),
    ("MDC_s8_l22_d50",   MomDivComboStrategy(8,  22, 0.50, S)),
    ("BSq_p19_m20_sr45",  BollingerSqueezeStrategy(19, 2.0, 0.45, S)),
    ("HLC_p14_c3",    HighLowChannelBreakoutStrategy(14, 3, S)),
    ("VBK_p12_k22",    VolatilityBreakoutStrategy(12, 2.2, S)),
]


# ══════════════════════════════════════════════════════════════════════════════
#  NUEVAS CLASES — FAMILIAS 183-200
# ══════════════════════════════════════════════════════════════════════════════

class RSILikeStrategy:
    """RSI simplificado: ratio ganancias/pérdidas en ventana reciente."""
    def __init__(self, period=14, overbought=70, oversold=30, stake=3.0, suffix=""):
        self.period = period
        self.overbought = overbought
        self.oversold = oversold
        self.stake = stake
        self.suffix = suffix
    def _rsi(self, prices):
        if len(prices) < self.period + 1: return None
        diffs = [prices[i+1] - prices[i] for i in range(-self.period-1, -1)]
        gains = [d for d in diffs if d > 0]
        losses = [abs(d) for d in diffs if d < 0]
        ag = sum(gains)/self.period if gains else 0
        al = sum(losses)/self.period if losses else 0
        if al == 0: return 100.0
        rs = ag / al
        return 100 - 100/(1+rs)
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        rsi = self._rsi(prices)
        if rsi is None: return None
        if rsi < self.oversold:
            return ('UP', -1, self.stake)
        elif rsi > self.overbought:
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.04

class MACDLikeStrategy:
    """MACD simplificado: diferencia de EMAs con señal de cruce."""
    def __init__(self, fast=12, slow=26, signal=9, stake=3.0, suffix=""):
        self.fast = fast
        self.slow = slow
        self.signal = signal
        self.stake = stake
        self.suffix = suffix
    def _ema(self, prices, n):
        if len(prices) < n: return None
        alpha = 2/(n+1)
        ema = prices[0]
        for p in prices[1:]:
            ema = alpha*p + (1-alpha)*ema
        return ema
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.slow + self.signal + 2: return None
        # macd line
        macd_series = []
        for i in range(self.signal + 2):
            p = prices[:-(i) if i > 0 else len(prices)]
            f = self._ema(p, self.fast)
            s = self._ema(p, self.slow)
            if f and s:
                macd_series.insert(0, f - s)
        if len(macd_series) < self.signal + 1: return None
        sig = self._ema(macd_series, self.signal)
        if sig is None: return None
        macd_now = macd_series[-1]
        macd_prev = macd_series[-2]
        sig_prev = self._ema(macd_series[:-1], self.signal)
        if sig_prev is None: return None
        if macd_prev < sig_prev and macd_now > sig:
            return ('UP', -1, self.stake)
        elif macd_prev > sig_prev and macd_now < sig:
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.045

class StochasticOscillatorStrategy:
    """Estocástico: posición del precio en el rango reciente."""
    def __init__(self, k_period=14, d_period=3, ob=80, os=20, stake=3.0, suffix=""):
        self.k_period = k_period
        self.d_period = d_period
        self.ob = ob
        self.os = os
        self.stake = stake
        self.suffix = suffix
    def _k(self, prices):
        if len(prices) < self.k_period: return None
        window = prices[-self.k_period:]
        h = max(window); l = min(window)
        if h == l: return 50.0
        return 100 * (prices[-1] - l) / (h - l)
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.k_period + self.d_period: return None
        ks = [self._k(prices[:-(i) if i > 0 else len(prices)]) for i in range(self.d_period, 0, -1)]
        if None in ks: return None
        d = sum(ks) / self.d_period
        k_now = self._k(prices)
        if k_now is None: return None
        if k_now < self.os and d < self.os:
            return ('UP', -1, self.stake)
        elif k_now > self.ob and d > self.ob:
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.04

class WilliamsRStrategy:
    """Williams %R: posición del precio en el rango de máx/mín."""
    def __init__(self, period=14, ob=-20, os=-80, stake=3.0, suffix=""):
        self.period = period
        self.ob = ob
        self.os = os
        self.stake = stake
        self.suffix = suffix
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.period: return None
        window = prices[-self.period:]
        h = max(window); l = min(window)
        if h == l: return None
        wr = -100 * (h - prices[-1]) / (h - l)
        if wr < self.os:
            return ('UP', -1, self.stake)
        elif wr > self.ob:
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.04

class CMFStrategy:
    """Chaikin Money Flow simplificado: presión compradora/vendedora."""
    def __init__(self, period=20, thr=0.1, stake=3.0, suffix=""):
        self.period = period
        self.thr = thr
        self.stake = stake
        self.suffix = suffix
    def decide(self, feat, ph):
        if len(ph) < self.period: return None
        window = ph[-self.period:]
        mfvs = []
        for tick in window:
            h = tick['up']; l = tick['down']; c = tick['up']
            if h == l: mfvs.append(0); continue
            mfm = ((c - l) - (h - c)) / (h - l)
            mfvs.append(mfm)
        cmf = sum(mfvs) / self.period
        if cmf > self.thr:
            return ('UP', -1, self.stake)
        elif cmf < -self.thr:
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.04

class CCIStrategy:
    """Commodity Channel Index: desviación del precio respecto a su media típica."""
    def __init__(self, period=20, thr=100, stake=3.0, suffix=""):
        self.period = period
        self.thr = thr
        self.stake = stake
        self.suffix = suffix
    def decide(self, feat, ph):
        if len(ph) < self.period: return None
        tps = [(t['up'] + t['down'] + t['up'])/3 for t in ph[-self.period:]]
        mean = sum(tps)/self.period
        mad = sum(abs(tp - mean) for tp in tps)/self.period
        if mad == 0: return None
        cci = (tps[-1] - mean) / (0.015 * mad)
        if cci < -self.thr:
            return ('UP', -1, self.stake)
        elif cci > self.thr:
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.04

class ROCStrategy:
    """Rate of Change: momentum puro en porcentaje."""
    def __init__(self, period=10, thr=0.015, stake=3.0, suffix=""):
        self.period = period
        self.thr = thr
        self.stake = stake
        self.suffix = suffix
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.period + 1: return None
        roc = (prices[-1] - prices[-self.period-1]) / (prices[-self.period-1] + 1e-9)
        if roc > self.thr:
            return ('UP', -1, self.stake)
        elif roc < -self.thr:
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.04

class ParabolicSARLikeStrategy:
    """SAR parabólico simplificado: detecta cambio de tendencia por inversión de precio."""
    def __init__(self, af=0.02, max_af=0.2, stake=3.0, suffix=""):
        self.af = af
        self.max_af = max_af
        self.stake = stake
        self.suffix = suffix
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < 10: return None
        # Simplificado: si el precio rompe el mínimo/máximo de los últimos N ticks
        n = 8
        window = prices[-n-1:-1]
        p_now = prices[-1]
        if p_now > max(window):
            return ('UP', -1, self.stake)
        elif p_now < min(window):
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.045

class ChoppinessIndexStrategy:
    """Índice de agitación: mide si el mercado está en tendencia o lateral."""
    def __init__(self, period=14, trend_thr=38.2, stake=3.0, suffix=""):
        self.period = period
        self.trend_thr = trend_thr  # < thr = tendencia
        self.stake = stake
        self.suffix = suffix
    def decide(self, feat, ph):
        if len(ph) < self.period + 1: return None
        prices = [t['up'] for t in ph[-self.period:]]
        trs = [abs(prices[i+1]-prices[i]) for i in range(len(prices)-1)]
        atr_sum = sum(trs)
        high = max(prices); low = min(prices)
        if high == low or atr_sum == 0: return None
        import math
        ci = 100 * math.log10(atr_sum / (high - low)) / math.log10(self.period)
        if ci > self.trend_thr: return None  # lateral, no operar
        # en tendencia: seguir dirección
        prices_all = [t['up'] for t in ph]
        mom = prices_all[-1] - prices_all[-self.period-1]
        if mom > 0:
            return ('UP', -1, self.stake)
        else:
            return ('DOWN', -1, self.stake)
    def get_trail_pct(self): return 0.04

class ElderRayStrategy:
    """Elder Ray: Bull/Bear power respecto a EMA."""
    def __init__(self, ema_period=13, power_thr=0.005, stake=3.0, suffix=""):
        self.ema_period = ema_period
        self.power_thr = power_thr
        self.stake = stake
        self.suffix = suffix
    def _ema(self, prices, n):
        if len(prices) < n: return None
        a = 2/(n+1)
        e = prices[0]
        for p in prices[1:]: e = a*p + (1-a)*e
        return e
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.ema_period + 2: return None
        ema = self._ema(prices, self.ema_period)
        if ema is None: return None
        bull_power = max(t['up'] for t in ph[-3:]) - ema
        bear_power = min(t['down'] for t in ph[-3:]) - ema
        if bull_power > 0 and bear_power > -self.power_thr * ema:
            return ('UP', -1, self.stake)
        elif bear_power < 0 and bull_power < self.power_thr * ema:
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.04

class KeltnerChannelStrategy:
    """Canal Keltner: EMA ± k*ATR como soporte/resistencia dinámica."""
    def __init__(self, ema_period=20, atr_period=10, k=2.0, stake=3.0, suffix=""):
        self.ema_period = ema_period
        self.atr_period = atr_period
        self.k = k
        self.stake = stake
        self.suffix = suffix
    def _ema(self, prices, n):
        if len(prices) < n: return None
        a = 2/(n+1); e = prices[0]
        for p in prices[1:]: e = a*p + (1-a)*e
        return e
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < max(self.ema_period, self.atr_period) + 2: return None
        ema = self._ema(prices, self.ema_period)
        if ema is None: return None
        trs = [abs(ph[i]['up'] - ph[i]['down']) for i in range(-self.atr_period, 0)]
        atr = sum(trs)/self.atr_period
        upper = ema + self.k * atr
        lower = ema - self.k * atr
        p = prices[-1]
        if p > upper:
            return ('UP', -1, self.stake)
        elif p < lower:
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.045

class DonchianMidlineStrategy:
    """Cruce del precio respecto a la línea media del canal Donchian."""
    def __init__(self, period=20, stake=3.0, suffix=""):
        self.period = period
        self.stake = stake
        self.suffix = suffix
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.period + 2: return None
        window = prices[-self.period-1:-1]
        midline = (max(window) + min(window)) / 2
        p_prev = prices[-2]
        p_now = prices[-1]
        if p_prev < midline and p_now > midline:
            return ('UP', -1, self.stake)
        elif p_prev > midline and p_now < midline:
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.04

class TripleEMAStrategy:
    """Tres EMAs: señal solo cuando fast > mid > slow (tendencia limpia)."""
    def __init__(self, fast=5, mid=10, slow=20, stake=3.0, suffix=""):
        self.fast = fast; self.mid = mid; self.slow = slow
        self.stake = stake; self.suffix = suffix
    def _ema(self, prices, n):
        if len(prices) < n: return None
        a = 2/(n+1); e = prices[0]
        for p in prices[1:]: e = a*p + (1-a)*e
        return e
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.slow + 2: return None
        f = self._ema(prices, self.fast)
        m = self._ema(prices, self.mid)
        s = self._ema(prices, self.slow)
        if None in [f, m, s]: return None
        if f > m > s:
            return ('UP', -1, self.stake)
        elif f < m < s:
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.04

class PriceOscillatorStrategy:
    """PPO: diferencia porcentual entre dos SMAs."""
    def __init__(self, fast=10, slow=20, thr=0.003, stake=3.0, suffix=""):
        self.fast = fast; self.slow = slow; self.thr = thr
        self.stake = stake; self.suffix = suffix
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.slow: return None
        sma_f = sum(prices[-self.fast:]) / self.fast
        sma_s = sum(prices[-self.slow:]) / self.slow
        if sma_s == 0: return None
        ppo = (sma_f - sma_s) / sma_s
        if ppo > self.thr:
            return ('UP', -1, self.stake)
        elif ppo < -self.thr:
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.04

class TrendFollowEMACloudStrategy:
    """Nube EMA: precio entre dos EMAs lentas — señal al salir de la nube."""
    def __init__(self, slow1=15, slow2=25, stake=3.0, suffix=""):
        self.slow1 = slow1; self.slow2 = slow2
        self.stake = stake; self.suffix = suffix
    def _ema(self, prices, n):
        if len(prices) < n: return None
        a = 2/(n+1); e = prices[0]
        for p in prices[1:]: e = a*p + (1-a)*e
        return e
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.slow2 + 2: return None
        e1 = self._ema(prices, self.slow1)
        e2 = self._ema(prices, self.slow2)
        if None in [e1, e2]: return None
        top = max(e1, e2); bot = min(e1, e2)
        p_prev = prices[-2]; p_now = prices[-1]
        if p_prev <= top and p_now > top:
            return ('UP', -1, self.stake)
        elif p_prev >= bot and p_now < bot:
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.04

class HeikinAshiLikeStrategy:
    """Heikin-Ashi simplificado: velas suavizadas para detectar cambio de tendencia."""
    def __init__(self, n_confirm=3, stake=3.0, suffix=""):
        self.n_confirm = n_confirm
        self.stake = stake; self.suffix = suffix
    def decide(self, feat, ph):
        if len(ph) < self.n_confirm + 3: return None
        # HA close = (open+high+low+close)/4 simplificado como (up+down)/2
        ha = [(t['up'] + t['down'])/2 for t in ph]
        # detectar N velas consecutivas alcistas/bajistas
        last = ha[-self.n_confirm:]
        diffs = [last[i+1] - last[i] for i in range(len(last)-1)]
        if all(d > 0 for d in diffs):
            return ('UP', -1, self.stake)
        elif all(d < 0 for d in diffs):
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.04

class MomentumExhaustionStrategy:
    """Detecta agotamiento: momentum alto pero desacelerando → reversión."""
    def __init__(self, mom_period=10, decel_period=3, mom_min=0.015, stake=3.0, suffix=""):
        self.mom_period = mom_period
        self.decel_period = decel_period
        self.mom_min = mom_min
        self.stake = stake; self.suffix = suffix
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.mom_period + self.decel_period + 2: return None
        mom_old = (prices[-self.decel_period-1] - prices[-self.mom_period-self.decel_period-1])
        mom_now = (prices[-1] - prices[-self.mom_period-1])
        if abs(mom_old) < self.mom_min * prices[-1]: return None
        # agotamiento: momentum se reduce
        if abs(mom_now) < abs(mom_old) * 0.5:
            if mom_old > 0:
                return ('DOWN', -1, self.stake)
            else:
                return ('UP', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.04

class PriceChannelRegressionStrategy:
    """Regresión lineal del precio: opera desviaciones de la línea de tendencia."""
    def __init__(self, period=20, dev_thr=0.012, stake=3.0, suffix=""):
        self.period = period
        self.dev_thr = dev_thr
        self.stake = stake; self.suffix = suffix
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.period: return None
        window = prices[-self.period:]
        n = self.period
        xs = list(range(n))
        mean_x = (n-1)/2; mean_y = sum(window)/n
        num = sum((xs[i] - mean_x)*(window[i] - mean_y) for i in range(n))
        den = sum((x - mean_x)**2 for x in xs)
        if den == 0: return None
        slope = num/den
        intercept = mean_y - slope*mean_x
        predicted = intercept + slope*(n-1)
        dev = (window[-1] - predicted) / (predicted + 1e-9)
        if dev < -self.dev_thr:
            return ('UP', -1, self.stake)
        elif dev > self.dev_thr:
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.04

class VolumePriceConfirmStrategy:
    """Confirma señal de precio con 'volumen' simulado (spread como proxy)."""
    def __init__(self, mom_thr=0.008, spread_ratio=1.5, stake=3.0, suffix=""):
        self.mom_thr = mom_thr
        self.spread_ratio = spread_ratio
        self.stake = stake; self.suffix = suffix
    def decide(self, feat, ph):
        if len(ph) < 15: return None
        prices = [t['up'] for t in ph]
        spreads = [t['up'] - t['down'] for t in ph]
        mom = (prices[-1] - prices[-10]) / (prices[-10] + 1e-9)
        if abs(mom) < self.mom_thr: return None
        # spread actual vs promedio (proxy de actividad)
        avg_spread = sum(spreads[-10:]) / 10
        now_spread = spreads[-1]
        if avg_spread == 0: return None
        if now_spread / avg_spread < self.spread_ratio: return None
        if mom > 0:
            return ('UP', -1, self.stake)
        else:
            return ('DOWN', -1, self.stake)
    def get_trail_pct(self): return 0.04

class DoubleBottomTopStrategy:
    """Detecta patrón doble suelo/techo simplificado."""
    def __init__(self, lookback=20, tolerance=0.008, stake=3.0, suffix=""):
        self.lookback = lookback
        self.tolerance = tolerance
        self.stake = stake; self.suffix = suffix
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.lookback + 5: return None
        window = prices[-self.lookback:]
        # doble suelo: dos mínimos similares
        low1 = min(window[:len(window)//2])
        low2 = min(window[len(window)//2:])
        hi_between = max(window[len(window)//4:3*len(window)//4])
        p_now = prices[-1]
        if abs(low1 - low2)/(low1 + 1e-9) < self.tolerance and p_now > hi_between * 0.98:
            return ('UP', -1, self.stake)
        hi1 = max(window[:len(window)//2])
        hi2 = max(window[len(window)//2:])
        lo_between = min(window[len(window)//4:3*len(window)//4])
        if abs(hi1 - hi2)/(hi1 + 1e-9) < self.tolerance and p_now < lo_between * 1.02:
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.05

class TrendlineBreakStrategy:
    """Ruptura de línea de tendencia conectando los últimos N máximos/mínimos."""
    def __init__(self, n_points=3, break_thr=0.005, stake=3.0, suffix=""):
        self.n_points = n_points
        self.break_thr = break_thr
        self.stake = stake; self.suffix = suffix
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < 20: return None
        # línea de tendencia bajista: conectar N máximos decrecientes
        highs_idx = sorted(range(len(prices)-5), key=lambda i: prices[i], reverse=True)[:self.n_points]
        if len(highs_idx) < 2: return None
        highs_idx.sort()
        x1, x2 = highs_idx[0], highs_idx[-1]
        if x2 == x1: return None
        slope = (prices[x2] - prices[x1]) / (x2 - x1)
        projected = prices[x1] + slope * (len(prices)-1 - x1)
        p_now = prices[-1]
        if p_now > projected * (1 + self.break_thr):
            return ('UP', -1, self.stake)
        elif p_now < projected * (1 - self.break_thr):
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.045

class AdaptiveMovingAverageStrategy:
    """KAMA-like: MA que acelera en tendencia y frena en lateralidad."""
    def __init__(self, er_period=10, fast_sc=2, slow_sc=30, signal_thr=0.003, stake=3.0, suffix=""):
        self.er_period = er_period
        self.fast_sc = 2/(fast_sc+1)
        self.slow_sc = 2/(slow_sc+1)
        self.signal_thr = signal_thr
        self.stake = stake; self.suffix = suffix
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.er_period + 5: return None
        # Efficiency Ratio
        direction = abs(prices[-1] - prices[-self.er_period-1])
        volatility = sum(abs(prices[i+1]-prices[i]) for i in range(-self.er_period-1, -1))
        if volatility == 0: return None
        er = direction / volatility
        sc = (er * (self.fast_sc - self.slow_sc) + self.slow_sc) ** 2
        # KAMA simplificado
        kama = prices[-self.er_period-1]
        for p in prices[-self.er_period:]:
            kama = kama + sc * (p - kama)
        dev = (prices[-1] - kama) / (kama + 1e-9)
        if dev > self.signal_thr:
            return ('UP', -1, self.stake)
        elif dev < -self.signal_thr:
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.04

class CumulativeDeltaStrategy:
    """Delta acumulado: suma de movimientos tick a tick para detectar presión."""
    def __init__(self, window=15, delta_thr=0.02, stake=3.0, suffix=""):
        self.window = window
        self.delta_thr = delta_thr
        self.stake = stake; self.suffix = suffix
    def decide(self, feat, ph):
        if len(ph) < self.window + 1: return None
        prices = [t['up'] for t in ph[-self.window-1:]]
        cum_delta = sum(prices[i+1] - prices[i] for i in range(self.window))
        scale = prices[0] + 1e-9
        if cum_delta / scale > self.delta_thr:
            return ('UP', -1, self.stake)
        elif cum_delta / scale < -self.delta_thr:
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.04

class SpreadDivergenceStrategy:
    """Divergencia entre precio up y down: spread inusual indica movimiento."""
    def __init__(self, period=10, spread_mult=2.5, stake=3.0, suffix=""):
        self.period = period
        self.spread_mult = spread_mult
        self.stake = stake; self.suffix = suffix
    def decide(self, feat, ph):
        if len(ph) < self.period + 3: return None
        spreads = [t['up'] - t['down'] for t in ph]
        avg_spread = sum(spreads[-self.period-3:-3]) / self.period
        cur_spread = spreads[-1]
        if avg_spread == 0: return None
        if cur_spread < avg_spread * self.spread_mult: return None
        prices = [t['up'] for t in ph]
        mom = prices[-1] - prices[-4]
        if mom > 0:
            return ('UP', -1, self.stake)
        else:
            return ('DOWN', -1, self.stake)
    def get_trail_pct(self): return 0.04

class ProbabilisticReversalStrategy:
    """Opera reversión cuando el precio lleva N ticks consecutivos en la misma dirección."""
    def __init__(self, n_ticks=5, min_move=0.003, stake=3.0, suffix=""):
        self.n_ticks = n_ticks
        self.min_move = min_move
        self.stake = stake; self.suffix = suffix
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.n_ticks + 2: return None
        last = prices[-self.n_ticks-1:]
        diffs = [last[i+1] - last[i] for i in range(self.n_ticks)]
        total_move = abs(last[-1] - last[0]) / (last[0] + 1e-9)
        if total_move < self.min_move: return None
        if all(d > 0 for d in diffs):
            return ('DOWN', -1, self.stake)
        elif all(d < 0 for d in diffs):
            return ('UP', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.035

class RegimeFilterStrategy:
    """Opera solo cuando el régimen de mercado es favorable (tendencia vs rango)."""
    def __init__(self, regime_period=20, trend_thr=0.006, mom_thr=0.010, stake=3.0, suffix=""):
        self.regime_period = regime_period
        self.trend_thr = trend_thr
        self.mom_thr = mom_thr
        self.stake = stake; self.suffix = suffix
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.regime_period + 3: return None
        window = prices[-self.regime_period:]
        # régimen: si el rango es suficientemente grande vs el movimiento neto
        rng = (max(window) - min(window)) / (min(window) + 1e-9)
        net = abs(window[-1] - window[0]) / (window[0] + 1e-9)
        if rng < self.trend_thr: return None  # mercado plano
        if net < rng * 0.4: return None  # mercado lateral sin tendencia
        mom = (prices[-1] - prices[-5]) / (prices[-5] + 1e-9)
        if abs(mom) < self.mom_thr: return None
        if mom > 0:
            return ('UP', -1, self.stake)
        else:
            return ('DOWN', -1, self.stake)
    def get_trail_pct(self): return 0.04

class ScalpingMicroMomStrategy:
    """Micro-momentum de muy corto plazo para scalping agresivo."""
    def __init__(self, ticks=3, min_move=0.004, stake=3.0, suffix=""):
        self.ticks = ticks
        self.min_move = min_move
        self.stake = stake; self.suffix = suffix
    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.ticks + 2: return None
        recent = prices[-self.ticks-1:]
        move = (recent[-1] - recent[0]) / (recent[0] + 1e-9)
        if abs(move) < self.min_move: return None
        # consistencia: todos los ticks en la misma dirección
        diffs = [recent[i+1] - recent[i] for i in range(self.ticks)]
        if move > 0 and sum(1 for d in diffs if d > 0) >= self.ticks - 1:
            return ('UP', -1, self.stake)
        elif move < 0 and sum(1 for d in diffs if d < 0) >= self.ticks - 1:
            return ('DOWN', -1, self.stake)
        return None
    def get_trail_pct(self): return 0.03


# ══════════════════════════════════════════════════════════════════════════════
#  EXTRA6_STRATEGIES (+500 estrategias — familias 183-200)
# ══════════════════════════════════════════════════════════════════════════════

S = BASE_STAKE_USD

EXTRA6_STRATEGIES: List[Tuple[str, Any]] = [
    # ── Familia 183: RSILikeStrategy (30 instancias) ──────────────────────────
    ("RSI_p7_ob70_os30",    RSILikeStrategy(7,  70, 30, S)),
    ("RSI_p9_ob70_os30",    RSILikeStrategy(9,  70, 30, S)),
    ("RSI_p14_ob70_os30",   RSILikeStrategy(14, 70, 30, S)),
    ("RSI_p14_ob65_os35",   RSILikeStrategy(14, 65, 35, S)),
    ("RSI_p14_ob75_os25",   RSILikeStrategy(14, 75, 25, S)),
    ("RSI_p20_ob70_os30",   RSILikeStrategy(20, 70, 30, S)),
    ("RSI_p7_ob65_os35",    RSILikeStrategy(7,  65, 35, S)),
    ("RSI_p9_ob75_os25",    RSILikeStrategy(9,  75, 25, S)),
    ("RSI_p14_ob80_os20",   RSILikeStrategy(14, 80, 20, S)),
    ("RSI_p10_ob70_os30",   RSILikeStrategy(10, 70, 30, S)),
    ("RSI_p12_ob70_os30",   RSILikeStrategy(12, 70, 30, S)),
    ("RSI_p5_ob70_os30",    RSILikeStrategy(5,  70, 30, S)),
    ("RSI_p7_ob70_os30h",   RSILikeStrategy(7,  70, 30, S*1.3)),
    ("RSI_p14_ob70_os30h",  RSILikeStrategy(14, 70, 30, MAX_STAKE_USD)),
    ("RSI_p14_ob70_os30lo", RSILikeStrategy(14, 70, 30, MIN_STAKE_USD)),
    ("RSI_p25_ob70_os30",   RSILikeStrategy(25, 70, 30, S)),
    ("RSI_p14_ob60_os40",   RSILikeStrategy(14, 60, 40, S)),
    ("RSI_p8_ob72_os28",    RSILikeStrategy(8,  72, 28, S)),
    ("RSI_p11_ob68_os32",   RSILikeStrategy(11, 68, 32, S)),
    ("RSI_p14_ob73_os27",   RSILikeStrategy(14, 73, 27, S)),
    ("RSI_p7_ob78_os22",    RSILikeStrategy(7,  78, 22, S)),
    ("RSI_p18_ob70_os30",   RSILikeStrategy(18, 70, 30, S)),
    ("RSI_p6_ob70_os30",    RSILikeStrategy(6,  70, 30, S)),
    ("RSI_p14_ob85_os15",   RSILikeStrategy(14, 85, 15, S)),
    ("RSI_p9_ob68_os32",    RSILikeStrategy(9,  68, 32, S)),
    ("RSI_p14_ob70_os30b",  RSILikeStrategy(14, 70, 30, S)),
    ("RSI_p10_ob75_os25",   RSILikeStrategy(10, 75, 25, S)),
    ("RSI_p12_ob65_os35",   RSILikeStrategy(12, 65, 35, S)),
    ("RSI_p20_ob75_os25",   RSILikeStrategy(20, 75, 25, S)),
    ("RSI_p7_ob80_os20",    RSILikeStrategy(7,  80, 20, S)),

    # ── Familia 184: MACDLikeStrategy (25 instancias) ─────────────────────────
    ("MACD_f12_s26_sg9",    MACDLikeStrategy(12, 26, 9, S)),
    ("MACD_f8_s17_sg9",     MACDLikeStrategy(8,  17, 9, S)),
    ("MACD_f5_s13_sg6",     MACDLikeStrategy(5,  13, 6, S)),
    ("MACD_f12_s26_sg5",    MACDLikeStrategy(12, 26, 5, S)),
    ("MACD_f10_s22_sg7",    MACDLikeStrategy(10, 22, 7, S)),
    ("MACD_f8_s20_sg9",     MACDLikeStrategy(8,  20, 9, S)),
    ("MACD_f6_s15_sg5",     MACDLikeStrategy(6,  15, 5, S)),
    ("MACD_f12_s26_sg9h",   MACDLikeStrategy(12, 26, 9, MAX_STAKE_USD)),
    ("MACD_f12_s26_sg9lo",  MACDLikeStrategy(12, 26, 9, MIN_STAKE_USD)),
    ("MACD_f3_s10_sg4",     MACDLikeStrategy(3,  10, 4, S)),
    ("MACD_f7_s18_sg6",     MACDLikeStrategy(7,  18, 6, S)),
    ("MACD_f9_s21_sg7",     MACDLikeStrategy(9,  21, 7, S)),
    ("MACD_f11_s24_sg8",    MACDLikeStrategy(11, 24, 8, S)),
    ("MACD_f5_s20_sg9",     MACDLikeStrategy(5,  20, 9, S)),
    ("MACD_f6_s12_sg4",     MACDLikeStrategy(6,  12, 4, S)),
    ("MACD_f8_s17_sg5",     MACDLikeStrategy(8,  17, 5, S)),
    ("MACD_f10_s20_sg7",    MACDLikeStrategy(10, 20, 7, S)),
    ("MACD_f12_s20_sg6",    MACDLikeStrategy(12, 20, 6, S)),
    ("MACD_f4_s12_sg5",     MACDLikeStrategy(4,  12, 5, S)),
    ("MACD_f15_s30_sg10",   MACDLikeStrategy(15, 30, 10, S)),
    ("MACD_f7_s14_sg5",     MACDLikeStrategy(7,  14, 5, S)),
    ("MACD_f10_s25_sg9",    MACDLikeStrategy(10, 25, 9, S)),
    ("MACD_f8_s21_sg8",     MACDLikeStrategy(8,  21, 8, S)),
    ("MACD_f6_s18_sg7",     MACDLikeStrategy(6,  18, 7, S)),
    ("MACD_f12_s28_sg9",    MACDLikeStrategy(12, 28, 9, S)),

    # ── Familia 185: StochasticOscillatorStrategy (25 instancias) ────────────
    ("STO_k14_d3_ob80_os20",    StochasticOscillatorStrategy(14, 3, 80, 20, S)),
    ("STO_k9_d3_ob80_os20",     StochasticOscillatorStrategy(9,  3, 80, 20, S)),
    ("STO_k5_d3_ob80_os20",     StochasticOscillatorStrategy(5,  3, 80, 20, S)),
    ("STO_k14_d3_ob75_os25",    StochasticOscillatorStrategy(14, 3, 75, 25, S)),
    ("STO_k14_d5_ob80_os20",    StochasticOscillatorStrategy(14, 5, 80, 20, S)),
    ("STO_k20_d3_ob80_os20",    StochasticOscillatorStrategy(20, 3, 80, 20, S)),
    ("STO_k14_d3_ob85_os15",    StochasticOscillatorStrategy(14, 3, 85, 15, S)),
    ("STO_k7_d3_ob80_os20",     StochasticOscillatorStrategy(7,  3, 80, 20, S)),
    ("STO_k14_d3_ob80_os20h",   StochasticOscillatorStrategy(14, 3, 80, 20, MAX_STAKE_USD)),
    ("STO_k14_d3_ob80_os20lo",  StochasticOscillatorStrategy(14, 3, 80, 20, MIN_STAKE_USD)),
    ("STO_k10_d3_ob80_os20",    StochasticOscillatorStrategy(10, 3, 80, 20, S)),
    ("STO_k12_d3_ob78_os22",    StochasticOscillatorStrategy(12, 3, 78, 22, S)),
    ("STO_k14_d4_ob80_os20",    StochasticOscillatorStrategy(14, 4, 80, 20, S)),
    ("STO_k9_d5_ob80_os20",     StochasticOscillatorStrategy(9,  5, 80, 20, S)),
    ("STO_k14_d3_ob70_os30",    StochasticOscillatorStrategy(14, 3, 70, 30, S)),
    ("STO_k5_d2_ob80_os20",     StochasticOscillatorStrategy(5,  2, 80, 20, S)),
    ("STO_k14_d3_ob90_os10",    StochasticOscillatorStrategy(14, 3, 90, 10, S)),
    ("STO_k25_d3_ob80_os20",    StochasticOscillatorStrategy(25, 3, 80, 20, S)),
    ("STO_k14_d3_ob82_os18",    StochasticOscillatorStrategy(14, 3, 82, 18, S)),
    ("STO_k6_d3_ob80_os20",     StochasticOscillatorStrategy(6,  3, 80, 20, S)),
    ("STO_k8_d3_ob75_os25",     StochasticOscillatorStrategy(8,  3, 75, 25, S)),
    ("STO_k11_d3_ob80_os20",    StochasticOscillatorStrategy(11, 3, 80, 20, S)),
    ("STO_k14_d3_ob77_os23",    StochasticOscillatorStrategy(14, 3, 77, 23, S)),
    ("STO_k18_d3_ob80_os20",    StochasticOscillatorStrategy(18, 3, 80, 20, S)),
    ("STO_k14_d2_ob80_os20",    StochasticOscillatorStrategy(14, 2, 80, 20, S)),

    # ── Familia 186: WilliamsRStrategy (20 instancias) ────────────────────────
    ("WR_p14_ob20_os80",    WilliamsRStrategy(14, -20, -80, S)),
    ("WR_p10_ob20_os80",    WilliamsRStrategy(10, -20, -80, S)),
    ("WR_p7_ob20_os80",     WilliamsRStrategy(7,  -20, -80, S)),
    ("WR_p20_ob20_os80",    WilliamsRStrategy(20, -20, -80, S)),
    ("WR_p14_ob10_os90",    WilliamsRStrategy(14, -10, -90, S)),
    ("WR_p14_ob25_os75",    WilliamsRStrategy(14, -25, -75, S)),
    ("WR_p5_ob20_os80",     WilliamsRStrategy(5,  -20, -80, S)),
    ("WR_p14_ob20_os80h",   WilliamsRStrategy(14, -20, -80, MAX_STAKE_USD)),
    ("WR_p14_ob20_os80lo",  WilliamsRStrategy(14, -20, -80, MIN_STAKE_USD)),
    ("WR_p9_ob20_os80",     WilliamsRStrategy(9,  -20, -80, S)),
    ("WR_p12_ob15_os85",    WilliamsRStrategy(12, -15, -85, S)),
    ("WR_p25_ob20_os80",    WilliamsRStrategy(25, -20, -80, S)),
    ("WR_p14_ob30_os70",    WilliamsRStrategy(14, -30, -70, S)),
    ("WR_p8_ob20_os80",     WilliamsRStrategy(8,  -20, -80, S)),
    ("WR_p14_ob15_os85",    WilliamsRStrategy(14, -15, -85, S)),
    ("WR_p6_ob20_os80",     WilliamsRStrategy(6,  -20, -80, S)),
    ("WR_p18_ob20_os80",    WilliamsRStrategy(18, -20, -80, S)),
    ("WR_p14_ob20_os80b",   WilliamsRStrategy(14, -20, -80, S)),
    ("WR_p10_ob25_os75",    WilliamsRStrategy(10, -25, -75, S)),
    ("WR_p14_ob18_os82",    WilliamsRStrategy(14, -18, -82, S)),

    # ── Familia 187: CMFStrategy (15 instancias) ──────────────────────────────
    ("CMF_p10_t008",    CMFStrategy(10, 0.08, S)),
    ("CMF_p10_t012",    CMFStrategy(10, 0.12, S)),
    ("CMF_p15_t008",    CMFStrategy(15, 0.08, S)),
    ("CMF_p20_t010",    CMFStrategy(20, 0.10, S)),
    ("CMF_p20_t015",    CMFStrategy(20, 0.15, S)),
    ("CMF_p5_t008",     CMFStrategy(5,  0.08, S)),
    ("CMF_p25_t010",    CMFStrategy(25, 0.10, S)),
    ("CMF_p15_t015",    CMFStrategy(15, 0.15, S)),
    ("CMF_p10_t010h",   CMFStrategy(10, 0.10, MAX_STAKE_USD)),
    ("CMF_p10_t010lo",  CMFStrategy(10, 0.10, MIN_STAKE_USD)),
    ("CMF_p12_t009",    CMFStrategy(12, 0.09, S)),
    ("CMF_p18_t010",    CMFStrategy(18, 0.10, S)),
    ("CMF_p8_t010",     CMFStrategy(8,  0.10, S)),
    ("CMF_p20_t020",    CMFStrategy(20, 0.20, S)),
    ("CMF_p14_t012",    CMFStrategy(14, 0.12, S)),

    # ── Familia 188: CCIStrategy (20 instancias) ──────────────────────────────
    ("CCI_p14_t100",    CCIStrategy(14, 100, S)),
    ("CCI_p20_t100",    CCIStrategy(20, 100, S)),
    ("CCI_p10_t100",    CCIStrategy(10, 100, S)),
    ("CCI_p14_t150",    CCIStrategy(14, 150, S)),
    ("CCI_p14_t200",    CCIStrategy(14, 200, S)),
    ("CCI_p7_t100",     CCIStrategy(7,  100, S)),
    ("CCI_p20_t150",    CCIStrategy(20, 150, S)),
    ("CCI_p14_t80",     CCIStrategy(14,  80, S)),
    ("CCI_p25_t100",    CCIStrategy(25, 100, S)),
    ("CCI_p14_t100h",   CCIStrategy(14, 100, MAX_STAKE_USD)),
    ("CCI_p14_t100lo",  CCIStrategy(14, 100, MIN_STAKE_USD)),
    ("CCI_p5_t100",     CCIStrategy(5,  100, S)),
    ("CCI_p12_t120",    CCIStrategy(12, 120, S)),
    ("CCI_p18_t100",    CCIStrategy(18, 100, S)),
    ("CCI_p14_t130",    CCIStrategy(14, 130, S)),
    ("CCI_p10_t150",    CCIStrategy(10, 150, S)),
    ("CCI_p20_t80",     CCIStrategy(20,  80, S)),
    ("CCI_p14_t100b",   CCIStrategy(14, 100, S)),
    ("CCI_p8_t100",     CCIStrategy(8,  100, S)),
    ("CCI_p14_t110",    CCIStrategy(14, 110, S)),

    # ── Familia 189: ROCStrategy (20 instancias) ──────────────────────────────
    ("ROC_p5_t010",    ROCStrategy(5,  0.010, S)),
    ("ROC_p5_t015",    ROCStrategy(5,  0.015, S)),
    ("ROC_p10_t012",   ROCStrategy(10, 0.012, S)),
    ("ROC_p10_t020",   ROCStrategy(10, 0.020, S)),
    ("ROC_p15_t015",   ROCStrategy(15, 0.015, S)),
    ("ROC_p20_t015",   ROCStrategy(20, 0.015, S)),
    ("ROC_p3_t008",    ROCStrategy(3,  0.008, S)),
    ("ROC_p7_t012",    ROCStrategy(7,  0.012, S)),
    ("ROC_p10_t010h",  ROCStrategy(10, 0.010, MAX_STAKE_USD)),
    ("ROC_p10_t010lo", ROCStrategy(10, 0.010, MIN_STAKE_USD)),
    ("ROC_p5_t008",    ROCStrategy(5,  0.008, S)),
    ("ROC_p12_t015",   ROCStrategy(12, 0.015, S)),
    ("ROC_p8_t010",    ROCStrategy(8,  0.010, S)),
    ("ROC_p10_t025",   ROCStrategy(10, 0.025, S)),
    ("ROC_p15_t020",   ROCStrategy(15, 0.020, S)),
    ("ROC_p6_t010",    ROCStrategy(6,  0.010, S)),
    ("ROC_p20_t020",   ROCStrategy(20, 0.020, S)),
    ("ROC_p4_t010",    ROCStrategy(4,  0.010, S)),
    ("ROC_p9_t012",    ROCStrategy(9,  0.012, S)),
    ("ROC_p25_t015",   ROCStrategy(25, 0.015, S)),

    # ── Familia 190: CCIStrategy extremos + ChoppinessIndex (20 instancias) ───
    ("CHOP_p14_t38",    ChoppinessIndexStrategy(14, 38.2, S)),
    ("CHOP_p14_t50",    ChoppinessIndexStrategy(14, 50.0, S)),
    ("CHOP_p20_t38",    ChoppinessIndexStrategy(20, 38.2, S)),
    ("CHOP_p20_t50",    ChoppinessIndexStrategy(20, 50.0, S)),
    ("CHOP_p10_t38",    ChoppinessIndexStrategy(10, 38.2, S)),
    ("CHOP_p25_t38",    ChoppinessIndexStrategy(25, 38.2, S)),
    ("CHOP_p14_t45",    ChoppinessIndexStrategy(14, 45.0, S)),
    ("CHOP_p14_t38h",   ChoppinessIndexStrategy(14, 38.2, MAX_STAKE_USD)),
    ("CHOP_p14_t38lo",  ChoppinessIndexStrategy(14, 38.2, MIN_STAKE_USD)),
    ("CHOP_p8_t38",     ChoppinessIndexStrategy(8,  38.2, S)),
    ("CHOP_p30_t38",    ChoppinessIndexStrategy(30, 38.2, S)),
    ("CHOP_p14_t42",    ChoppinessIndexStrategy(14, 42.0, S)),
    ("CHOP_p18_t38",    ChoppinessIndexStrategy(18, 38.2, S)),
    ("CHOP_p12_t40",    ChoppinessIndexStrategy(12, 40.0, S)),
    ("CHOP_p20_t45",    ChoppinessIndexStrategy(20, 45.0, S)),
    ("CHOP_p7_t38",     ChoppinessIndexStrategy(7,  38.2, S)),
    ("CHOP_p14_t35",    ChoppinessIndexStrategy(14, 35.0, S)),
    ("CHOP_p22_t40",    ChoppinessIndexStrategy(22, 40.0, S)),
    ("CHOP_p16_t38",    ChoppinessIndexStrategy(16, 38.2, S)),
    ("CHOP_p14_t55",    ChoppinessIndexStrategy(14, 55.0, S)),

    # ── Familia 191: ElderRayStrategy (15 instancias) ─────────────────────────
    ("ER_p13_t005",     ElderRayStrategy(13, 0.005, S)),
    ("ER_p13_t010",     ElderRayStrategy(13, 0.010, S)),
    ("ER_p20_t005",     ElderRayStrategy(20, 0.005, S)),
    ("ER_p8_t005",      ElderRayStrategy(8,  0.005, S)),
    ("ER_p13_t003",     ElderRayStrategy(13, 0.003, S)),
    ("ER_p26_t005",     ElderRayStrategy(26, 0.005, S)),
    ("ER_p13_t005h",    ElderRayStrategy(13, 0.005, MAX_STAKE_USD)),
    ("ER_p13_t005lo",   ElderRayStrategy(13, 0.005, MIN_STAKE_USD)),
    ("ER_p10_t007",     ElderRayStrategy(10, 0.007, S)),
    ("ER_p15_t005",     ElderRayStrategy(15, 0.005, S)),
    ("ER_p13_t008",     ElderRayStrategy(13, 0.008, S)),
    ("ER_p9_t004",      ElderRayStrategy(9,  0.004, S)),
    ("ER_p18_t006",     ElderRayStrategy(18, 0.006, S)),
    ("ER_p13_t012",     ElderRayStrategy(13, 0.012, S)),
    ("ER_p22_t005",     ElderRayStrategy(22, 0.005, S)),

    # ── Familia 192: KeltnerChannelStrategy (20 instancias) ───────────────────
    ("KC_e20_a10_k20",    KeltnerChannelStrategy(20, 10, 2.0, S)),
    ("KC_e20_a10_k15",    KeltnerChannelStrategy(20, 10, 1.5, S)),
    ("KC_e20_a10_k25",    KeltnerChannelStrategy(20, 10, 2.5, S)),
    ("KC_e15_a10_k20",    KeltnerChannelStrategy(15, 10, 2.0, S)),
    ("KC_e10_a10_k20",    KeltnerChannelStrategy(10, 10, 2.0, S)),
    ("KC_e20_a14_k20",    KeltnerChannelStrategy(20, 14, 2.0, S)),
    ("KC_e20_a10_k30",    KeltnerChannelStrategy(20, 10, 3.0, S)),
    ("KC_e20_a10_k20h",   KeltnerChannelStrategy(20, 10, 2.0, MAX_STAKE_USD)),
    ("KC_e20_a10_k20lo",  KeltnerChannelStrategy(20, 10, 2.0, MIN_STAKE_USD)),
    ("KC_e25_a14_k20",    KeltnerChannelStrategy(25, 14, 2.0, S)),
    ("KC_e10_a7_k15",     KeltnerChannelStrategy(10, 7,  1.5, S)),
    ("KC_e15_a7_k20",     KeltnerChannelStrategy(15, 7,  2.0, S)),
    ("KC_e20_a7_k20",     KeltnerChannelStrategy(20, 7,  2.0, S)),
    ("KC_e20_a10_k10",    KeltnerChannelStrategy(20, 10, 1.0, S)),
    ("KC_e30_a14_k20",    KeltnerChannelStrategy(30, 14, 2.0, S)),
    ("KC_e12_a10_k20",    KeltnerChannelStrategy(12, 10, 2.0, S)),
    ("KC_e18_a12_k22",    KeltnerChannelStrategy(18, 12, 2.2, S)),
    ("KC_e20_a10_k18",    KeltnerChannelStrategy(20, 10, 1.8, S)),
    ("KC_e8_a8_k20",      KeltnerChannelStrategy(8,  8,  2.0, S)),
    ("KC_e20_a10_k22",    KeltnerChannelStrategy(20, 10, 2.2, S)),

    # ── Familia 193: TripleEMAStrategy (20 instancias) ────────────────────────
    ("TEMA_f5_m10_s20",     TripleEMAStrategy(5,  10, 20, S)),
    ("TEMA_f3_m8_s15",      TripleEMAStrategy(3,  8,  15, S)),
    ("TEMA_f5_m15_s25",     TripleEMAStrategy(5,  15, 25, S)),
    ("TEMA_f8_m15_s25",     TripleEMAStrategy(8,  15, 25, S)),
    ("TEMA_f5_m10_s25",     TripleEMAStrategy(5,  10, 25, S)),
    ("TEMA_f3_m7_s12",      TripleEMAStrategy(3,  7,  12, S)),
    ("TEMA_f10_m20_s30",    TripleEMAStrategy(10, 20, 30, S)),
    ("TEMA_f5_m10_s20h",    TripleEMAStrategy(5,  10, 20, MAX_STAKE_USD)),
    ("TEMA_f5_m10_s20lo",   TripleEMAStrategy(5,  10, 20, MIN_STAKE_USD)),
    ("TEMA_f4_m8_s16",      TripleEMAStrategy(4,  8,  16, S)),
    ("TEMA_f6_m12_s20",     TripleEMAStrategy(6,  12, 20, S)),
    ("TEMA_f7_m14_s21",     TripleEMAStrategy(7,  14, 21, S)),
    ("TEMA_f5_m12_s20",     TripleEMAStrategy(5,  12, 20, S)),
    ("TEMA_f3_m10_s20",     TripleEMAStrategy(3,  10, 20, S)),
    ("TEMA_f5_m8_s15",      TripleEMAStrategy(5,  8,  15, S)),
    ("TEMA_f8_m12_s20",     TripleEMAStrategy(8,  12, 20, S)),
    ("TEMA_f4_m10_s18",     TripleEMAStrategy(4,  10, 18, S)),
    ("TEMA_f6_m10_s18",     TripleEMAStrategy(6,  10, 18, S)),
    ("TEMA_f5_m10_s18",     TripleEMAStrategy(5,  10, 18, S)),
    ("TEMA_f9_m18_s27",     TripleEMAStrategy(9,  18, 27, S)),

    # ── Familia 194: PriceOscillatorStrategy (20 instancias) ──────────────────
    ("PPO_f5_s15_t003",     PriceOscillatorStrategy(5,  15, 0.003, S)),
    ("PPO_f10_s20_t003",    PriceOscillatorStrategy(10, 20, 0.003, S)),
    ("PPO_f5_s20_t004",     PriceOscillatorStrategy(5,  20, 0.004, S)),
    ("PPO_f8_s20_t003",     PriceOscillatorStrategy(8,  20, 0.003, S)),
    ("PPO_f10_s25_t004",    PriceOscillatorStrategy(10, 25, 0.004, S)),
    ("PPO_f5_s10_t002",     PriceOscillatorStrategy(5,  10, 0.002, S)),
    ("PPO_f10_s20_t005",    PriceOscillatorStrategy(10, 20, 0.005, S)),
    ("PPO_f10_s20_t003h",   PriceOscillatorStrategy(10, 20, 0.003, MAX_STAKE_USD)),
    ("PPO_f10_s20_t003lo",  PriceOscillatorStrategy(10, 20, 0.003, MIN_STAKE_USD)),
    ("PPO_f3_s10_t003",     PriceOscillatorStrategy(3,  10, 0.003, S)),
    ("PPO_f7_s18_t003",     PriceOscillatorStrategy(7,  18, 0.003, S)),
    ("PPO_f12_s25_t004",    PriceOscillatorStrategy(12, 25, 0.004, S)),
    ("PPO_f5_s15_t005",     PriceOscillatorStrategy(5,  15, 0.005, S)),
    ("PPO_f8_s16_t003",     PriceOscillatorStrategy(8,  16, 0.003, S)),
    ("PPO_f6_s18_t004",     PriceOscillatorStrategy(6,  18, 0.004, S)),
    ("PPO_f10_s20_t002",    PriceOscillatorStrategy(10, 20, 0.002, S)),
    ("PPO_f15_s30_t004",    PriceOscillatorStrategy(15, 30, 0.004, S)),
    ("PPO_f4_s12_t003",     PriceOscillatorStrategy(4,  12, 0.003, S)),
    ("PPO_f9_s22_t004",     PriceOscillatorStrategy(9,  22, 0.004, S)),
    ("PPO_f10_s20_t006",    PriceOscillatorStrategy(10, 20, 0.006, S)),

    # ── Familia 195: HeikinAshiLikeStrategy (15 instancias) ───────────────────
    ("HA_n2",     HeikinAshiLikeStrategy(2, S)),
    ("HA_n3",     HeikinAshiLikeStrategy(3, S)),
    ("HA_n4",     HeikinAshiLikeStrategy(4, S)),
    ("HA_n5",     HeikinAshiLikeStrategy(5, S)),
    ("HA_n6",     HeikinAshiLikeStrategy(6, S)),
    ("HA_n2h",    HeikinAshiLikeStrategy(2, MAX_STAKE_USD)),
    ("HA_n3h",    HeikinAshiLikeStrategy(3, MAX_STAKE_USD)),
    ("HA_n3lo",   HeikinAshiLikeStrategy(3, MIN_STAKE_USD)),
    ("HA_n7",     HeikinAshiLikeStrategy(7, S)),
    ("HA_n8",     HeikinAshiLikeStrategy(8, S)),
    ("HA_n4b",    HeikinAshiLikeStrategy(4, S)),
    ("HA_n3b",    HeikinAshiLikeStrategy(3, S)),
    ("HA_n5b",    HeikinAshiLikeStrategy(5, S)),
    ("HA_n6b",    HeikinAshiLikeStrategy(6, S)),
    ("HA_n2b",    HeikinAshiLikeStrategy(2, S)),

    # ── Familia 196: MomentumExhaustionStrategy (20 instancias) ──────────────
    ("ME_m10_d3_mm015",   MomentumExhaustionStrategy(10, 3, 0.015, S)),
    ("ME_m10_d3_mm020",   MomentumExhaustionStrategy(10, 3, 0.020, S)),
    ("ME_m8_d3_mm015",    MomentumExhaustionStrategy(8,  3, 0.015, S)),
    ("ME_m15_d3_mm015",   MomentumExhaustionStrategy(15, 3, 0.015, S)),
    ("ME_m10_d4_mm015",   MomentumExhaustionStrategy(10, 4, 0.015, S)),
    ("ME_m10_d5_mm015",   MomentumExhaustionStrategy(10, 5, 0.015, S)),
    ("ME_m10_d3_mm010",   MomentumExhaustionStrategy(10, 3, 0.010, S)),
    ("ME_m10_d3_mm015h",  MomentumExhaustionStrategy(10, 3, 0.015, MAX_STAKE_USD)),
    ("ME_m10_d3_mm015lo", MomentumExhaustionStrategy(10, 3, 0.015, MIN_STAKE_USD)),
    ("ME_m6_d2_mm012",    MomentumExhaustionStrategy(6,  2, 0.012, S)),
    ("ME_m12_d4_mm018",   MomentumExhaustionStrategy(12, 4, 0.018, S)),
    ("ME_m10_d3_mm025",   MomentumExhaustionStrategy(10, 3, 0.025, S)),
    ("ME_m8_d2_mm012",    MomentumExhaustionStrategy(8,  2, 0.012, S)),
    ("ME_m15_d5_mm020",   MomentumExhaustionStrategy(15, 5, 0.020, S)),
    ("ME_m10_d3_mm030",   MomentumExhaustionStrategy(10, 3, 0.030, S)),
    ("ME_m5_d2_mm010",    MomentumExhaustionStrategy(5,  2, 0.010, S)),
    ("ME_m12_d3_mm015",   MomentumExhaustionStrategy(12, 3, 0.015, S)),
    ("ME_m10_d4_mm020",   MomentumExhaustionStrategy(10, 4, 0.020, S)),
    ("ME_m8_d4_mm015",    MomentumExhaustionStrategy(8,  4, 0.015, S)),
    ("ME_m20_d4_mm020",   MomentumExhaustionStrategy(20, 4, 0.020, S)),

    # ── Familia 197: PriceChannelRegressionStrategy (20 instancias) ──────────
    ("PCR_p10_d010",    PriceChannelRegressionStrategy(10, 0.010, S)),
    ("PCR_p15_d010",    PriceChannelRegressionStrategy(15, 0.010, S)),
    ("PCR_p20_d010",    PriceChannelRegressionStrategy(20, 0.010, S)),
    ("PCR_p20_d015",    PriceChannelRegressionStrategy(20, 0.015, S)),
    ("PCR_p10_d015",    PriceChannelRegressionStrategy(10, 0.015, S)),
    ("PCR_p15_d012",    PriceChannelRegressionStrategy(15, 0.012, S)),
    ("PCR_p25_d010",    PriceChannelRegressionStrategy(25, 0.010, S)),
    ("PCR_p20_d010h",   PriceChannelRegressionStrategy(20, 0.010, MAX_STAKE_USD)),
    ("PCR_p20_d010lo",  PriceChannelRegressionStrategy(20, 0.010, MIN_STAKE_USD)),
    ("PCR_p8_d010",     PriceChannelRegressionStrategy(8,  0.010, S)),
    ("PCR_p12_d010",    PriceChannelRegressionStrategy(12, 0.010, S)),
    ("PCR_p20_d008",    PriceChannelRegressionStrategy(20, 0.008, S)),
    ("PCR_p10_d012",    PriceChannelRegressionStrategy(10, 0.012, S)),
    ("PCR_p30_d010",    PriceChannelRegressionStrategy(30, 0.010, S)),
    ("PCR_p15_d015",    PriceChannelRegressionStrategy(15, 0.015, S)),
    ("PCR_p20_d020",    PriceChannelRegressionStrategy(20, 0.020, S)),
    ("PCR_p18_d010",    PriceChannelRegressionStrategy(18, 0.010, S)),
    ("PCR_p10_d008",    PriceChannelRegressionStrategy(10, 0.008, S)),
    ("PCR_p22_d012",    PriceChannelRegressionStrategy(22, 0.012, S)),
    ("PCR_p14_d010",    PriceChannelRegressionStrategy(14, 0.010, S)),

    # ── Familia 198: ScalpingMicroMomStrategy (20 instancias) ─────────────────
    ("SMM_t2_m003",    ScalpingMicroMomStrategy(2, 0.003, S)),
    ("SMM_t2_m005",    ScalpingMicroMomStrategy(2, 0.005, S)),
    ("SMM_t3_m003",    ScalpingMicroMomStrategy(3, 0.003, S)),
    ("SMM_t3_m005",    ScalpingMicroMomStrategy(3, 0.005, S)),
    ("SMM_t3_m008",    ScalpingMicroMomStrategy(3, 0.008, S)),
    ("SMM_t4_m004",    ScalpingMicroMomStrategy(4, 0.004, S)),
    ("SMM_t4_m006",    ScalpingMicroMomStrategy(4, 0.006, S)),
    ("SMM_t2_m003h",   ScalpingMicroMomStrategy(2, 0.003, MAX_STAKE_USD)),
    ("SMM_t3_m004lo",  ScalpingMicroMomStrategy(3, 0.004, MIN_STAKE_USD)),
    ("SMM_t5_m005",    ScalpingMicroMomStrategy(5, 0.005, S)),
    ("SMM_t2_m004",    ScalpingMicroMomStrategy(2, 0.004, S)),
    ("SMM_t3_m004",    ScalpingMicroMomStrategy(3, 0.004, S)),
    ("SMM_t4_m003",    ScalpingMicroMomStrategy(4, 0.003, S)),
    ("SMM_t4_m008",    ScalpingMicroMomStrategy(4, 0.008, S)),
    ("SMM_t5_m003",    ScalpingMicroMomStrategy(5, 0.003, S)),
    ("SMM_t2_m006",    ScalpingMicroMomStrategy(2, 0.006, S)),
    ("SMM_t3_m010",    ScalpingMicroMomStrategy(3, 0.010, S)),
    ("SMM_t4_m010",    ScalpingMicroMomStrategy(4, 0.010, S)),
    ("SMM_t5_m008",    ScalpingMicroMomStrategy(5, 0.008, S)),
    ("SMM_t2_m008",    ScalpingMicroMomStrategy(2, 0.008, S)),

    # ── Familia 199: ProbabilisticReversalStrategy (20 instancias) ───────────
    ("PR_n3_m003",    ProbabilisticReversalStrategy(3, 0.003, S)),
    ("PR_n4_m003",    ProbabilisticReversalStrategy(4, 0.003, S)),
    ("PR_n5_m003",    ProbabilisticReversalStrategy(5, 0.003, S)),
    ("PR_n5_m005",    ProbabilisticReversalStrategy(5, 0.005, S)),
    ("PR_n4_m005",    ProbabilisticReversalStrategy(4, 0.005, S)),
    ("PR_n6_m004",    ProbabilisticReversalStrategy(6, 0.004, S)),
    ("PR_n7_m004",    ProbabilisticReversalStrategy(7, 0.004, S)),
    ("PR_n5_m003h",   ProbabilisticReversalStrategy(5, 0.003, MAX_STAKE_USD)),
    ("PR_n5_m003lo",  ProbabilisticReversalStrategy(5, 0.003, MIN_STAKE_USD)),
    ("PR_n3_m005",    ProbabilisticReversalStrategy(3, 0.005, S)),
    ("PR_n4_m004",    ProbabilisticReversalStrategy(4, 0.004, S)),
    ("PR_n5_m007",    ProbabilisticReversalStrategy(5, 0.007, S)),
    ("PR_n6_m005",    ProbabilisticReversalStrategy(6, 0.005, S)),
    ("PR_n3_m004",    ProbabilisticReversalStrategy(3, 0.004, S)),
    ("PR_n7_m006",    ProbabilisticReversalStrategy(7, 0.006, S)),
    ("PR_n4_m006",    ProbabilisticReversalStrategy(4, 0.006, S)),
    ("PR_n5_m008",    ProbabilisticReversalStrategy(5, 0.008, S)),
    ("PR_n6_m003",    ProbabilisticReversalStrategy(6, 0.003, S)),
    ("PR_n3_m006",    ProbabilisticReversalStrategy(3, 0.006, S)),
    ("PR_n8_m005",    ProbabilisticReversalStrategy(8, 0.005, S)),

    # ── Familia 200: RegimeFilterStrategy + misc (30 instancias) ──────────────
    ("RF_rp20_rt006_m010",    RegimeFilterStrategy(20, 0.006, 0.010, S)),
    ("RF_rp20_rt006_m015",    RegimeFilterStrategy(20, 0.006, 0.015, S)),
    ("RF_rp15_rt005_m010",    RegimeFilterStrategy(15, 0.005, 0.010, S)),
    ("RF_rp25_rt006_m010",    RegimeFilterStrategy(25, 0.006, 0.010, S)),
    ("RF_rp20_rt008_m010",    RegimeFilterStrategy(20, 0.008, 0.010, S)),
    ("RF_rp20_rt006_m020",    RegimeFilterStrategy(20, 0.006, 0.020, S)),
    ("RF_rp10_rt005_m010",    RegimeFilterStrategy(10, 0.005, 0.010, S)),
    ("RF_rp20_rt006_m010h",   RegimeFilterStrategy(20, 0.006, 0.010, MAX_STAKE_USD)),
    ("RF_rp20_rt006_m010lo",  RegimeFilterStrategy(20, 0.006, 0.010, MIN_STAKE_USD)),
    ("RF_rp30_rt007_m012",    RegimeFilterStrategy(30, 0.007, 0.012, S)),
    ("RF_rp20_rt004_m008",    RegimeFilterStrategy(20, 0.004, 0.008, S)),
    ("RF_rp18_rt006_m010",    RegimeFilterStrategy(18, 0.006, 0.010, S)),
    ("RF_rp20_rt006_m012",    RegimeFilterStrategy(20, 0.006, 0.012, S)),
    ("RF_rp12_rt005_m010",    RegimeFilterStrategy(12, 0.005, 0.010, S)),
    ("RF_rp20_rt010_m015",    RegimeFilterStrategy(20, 0.010, 0.015, S)),
    # AdaptiveMovingAverageStrategy
    ("AMA_er10_f2_s30_t003",  AdaptiveMovingAverageStrategy(10, 2, 30, 0.003, S)),
    ("AMA_er10_f2_s30_t005",  AdaptiveMovingAverageStrategy(10, 2, 30, 0.005, S)),
    ("AMA_er15_f2_s30_t003",  AdaptiveMovingAverageStrategy(15, 2, 30, 0.003, S)),
    ("AMA_er8_f2_s30_t003",   AdaptiveMovingAverageStrategy(8,  2, 30, 0.003, S)),
    ("AMA_er10_f3_s20_t003",  AdaptiveMovingAverageStrategy(10, 3, 20, 0.003, S)),
    # CumulativeDeltaStrategy
    ("CD_w10_d015",    CumulativeDeltaStrategy(10, 0.015, S)),
    ("CD_w15_d020",    CumulativeDeltaStrategy(15, 0.020, S)),
    ("CD_w20_d020",    CumulativeDeltaStrategy(20, 0.020, S)),
    ("CD_w10_d025",    CumulativeDeltaStrategy(10, 0.025, S)),
    ("CD_w10_d015h",   CumulativeDeltaStrategy(10, 0.015, MAX_STAKE_USD)),
    # DoubleBottomTopStrategy
    ("DBT_lb20_t008",   DoubleBottomTopStrategy(20, 0.008, S)),
    ("DBT_lb25_t008",   DoubleBottomTopStrategy(25, 0.008, S)),
    ("DBT_lb20_t010",   DoubleBottomTopStrategy(20, 0.010, S)),
    ("DBT_lb30_t008",   DoubleBottomTopStrategy(30, 0.008, S)),
    ("DBT_lb20_t008h",  DoubleBottomTopStrategy(20, 0.008, MAX_STAKE_USD)),
    ("RSIx_p14_ob70_os30",   RSILikeStrategy(14, 70, 30, S)),
    ("RSIx_p14_ob72_os28",   RSILikeStrategy(14, 72, 28, S)),
    ("RSIx_p9_ob70_os30",   RSILikeStrategy(9, 70, 30, S)),
    ("RSIx_p7_ob70_os30",   RSILikeStrategy(7, 70, 30, S)),
    ("RSIx_p14_ob75_os25",   RSILikeStrategy(14, 75, 25, S)),
    ("RSIx_p20_ob70_os30",   RSILikeStrategy(20, 70, 30, S)),
    ("RSIx_p5_ob70_os30",   RSILikeStrategy(5, 70, 30, S)),
    ("RSIx_p14_ob65_os35",   RSILikeStrategy(14, 65, 35, S)),
    ("RSIx_p10_ob70_os30",   RSILikeStrategy(10, 70, 30, S)),
    ("RSIx_p12_ob70_os30",   RSILikeStrategy(12, 70, 30, S)),
    ("RSIx_p14_ob80_os20",   RSILikeStrategy(14, 80, 20, S)),
    ("RSIx_p14_ob68_os32",   RSILikeStrategy(14, 68, 32, S)),
    ("RSIx_p7_ob75_os25",   RSILikeStrategy(7, 75, 25, S)),
    ("RSIx_p14_ob76_os24",   RSILikeStrategy(14, 76, 24, S)),
    ("RSIx_p21_ob70_os30",   RSILikeStrategy(21, 70, 30, S)),
    ("RSIx_p14_ob66_os34",   RSILikeStrategy(14, 66, 34, S)),
    ("RSIx_p9_ob72_os28",   RSILikeStrategy(9, 72, 28, S)),
    ("RSIx_p7_ob68_os32",   RSILikeStrategy(7, 68, 32, S)),
    ("RSIx_p14_ob73_os27",   RSILikeStrategy(14, 73, 27, S)),
    ("RSIx_p14_ob71_os29",   RSILikeStrategy(14, 71, 29, S)),
    ("STOx_k14_d3_ob80_os20",   StochasticOscillatorStrategy(14, 3, 80, 20, S)),
    ("STOx_k9_d3_ob80_os20",   StochasticOscillatorStrategy(9, 3, 80, 20, S)),
    ("STOx_k5_d3_ob80_os20",   StochasticOscillatorStrategy(5, 3, 80, 20, S)),
    ("STOx_k14_d5_ob80_os20",   StochasticOscillatorStrategy(14, 5, 80, 20, S)),
    ("STOx_k20_d3_ob80_os20",   StochasticOscillatorStrategy(20, 3, 80, 20, S)),
    ("STOx_k14_d3_ob85_os15",   StochasticOscillatorStrategy(14, 3, 85, 15, S)),
    ("STOx_k7_d3_ob80_os20",   StochasticOscillatorStrategy(7, 3, 80, 20, S)),
    ("STOx_k14_d3_ob75_os25",   StochasticOscillatorStrategy(14, 3, 75, 25, S)),
    ("STOx_k10_d3_ob80_os20",   StochasticOscillatorStrategy(10, 3, 80, 20, S)),
    ("STOx_k12_d3_ob80_os20",   StochasticOscillatorStrategy(12, 3, 80, 20, S)),
    ("STOx_k14_d4_ob80_os20",   StochasticOscillatorStrategy(14, 4, 80, 20, S)),
    ("STOx_k9_d5_ob80_os20",   StochasticOscillatorStrategy(9, 5, 80, 20, S)),
    ("STOx_k14_d3_ob70_os30",   StochasticOscillatorStrategy(14, 3, 70, 30, S)),
    ("STOx_k5_d2_ob80_os20",   StochasticOscillatorStrategy(5, 2, 80, 20, S)),
    ("STOx_k14_d3_ob90_os10",   StochasticOscillatorStrategy(14, 3, 90, 10, S)),
    ("STOx_k25_d3_ob80_os20",   StochasticOscillatorStrategy(25, 3, 80, 20, S)),
    ("STOx_k14_d3_ob82_os18",   StochasticOscillatorStrategy(14, 3, 82, 18, S)),
    ("STOx_k6_d3_ob80_os20",   StochasticOscillatorStrategy(6, 3, 80, 20, S)),
    ("STOx_k8_d3_ob75_os25",   StochasticOscillatorStrategy(8, 3, 75, 25, S)),
    ("STOx_k11_d3_ob80_os20",   StochasticOscillatorStrategy(11, 3, 80, 20, S)),
    ("WRx_p14_ob20_os80",   WilliamsRStrategy(14, -20, -80, S)),
    ("WRx_p10_ob20_os80",   WilliamsRStrategy(10, -20, -80, S)),
    ("WRx_p7_ob20_os80",   WilliamsRStrategy(7, -20, -80, S)),
    ("WRx_p14_ob10_os90",   WilliamsRStrategy(14, -10, -90, S)),
    ("WRx_p20_ob20_os80",   WilliamsRStrategy(20, -20, -80, S)),
    ("WRx_p5_ob20_os80",   WilliamsRStrategy(5, -20, -80, S)),
    ("WRx_p14_ob25_os75",   WilliamsRStrategy(14, -25, -75, S)),
    ("WRx_p14_ob15_os85",   WilliamsRStrategy(14, -15, -85, S)),
    ("WRx_p9_ob20_os80",   WilliamsRStrategy(9, -20, -80, S)),
    ("WRx_p12_ob15_os85",   WilliamsRStrategy(12, -15, -85, S)),
    ("WRx_p25_ob20_os80",   WilliamsRStrategy(25, -20, -80, S)),
    ("WRx_p14_ob30_os70",   WilliamsRStrategy(14, -30, -70, S)),
    ("WRx_p8_ob20_os80",   WilliamsRStrategy(8, -20, -80, S)),
    ("WRx_p6_ob20_os80",   WilliamsRStrategy(6, -20, -80, S)),
    ("WRx_p18_ob20_os80",   WilliamsRStrategy(18, -20, -80, S)),
    ("WRx_p14_ob18_os82",   WilliamsRStrategy(14, -18, -82, S)),
    ("WRx_p10_ob25_os75",   WilliamsRStrategy(10, -25, -75, S)),
    ("WRx_p14_ob22_os78",   WilliamsRStrategy(14, -22, -78, S)),
    ("ROCx_p5_t010",   ROCStrategy(5, 0.01, S)),
    ("ROCx_p10_t012",   ROCStrategy(10, 0.012, S)),
    ("ROCx_p15_t015",   ROCStrategy(15, 0.015, S)),
    ("ROCx_p20_t015",   ROCStrategy(20, 0.015, S)),
    ("ROCx_p3_t008",   ROCStrategy(3, 0.008, S)),
    ("ROCx_p7_t012",   ROCStrategy(7, 0.012, S)),
    ("ROCx_p8_t010",   ROCStrategy(8, 0.01, S)),
    ("ROCx_p12_t015",   ROCStrategy(12, 0.015, S)),
    ("ROCx_p6_t010",   ROCStrategy(6, 0.01, S)),
    ("ROCx_p4_t010",   ROCStrategy(4, 0.01, S)),
    ("ROCx_p9_t012",   ROCStrategy(9, 0.012, S)),
    ("ROCx_p25_t015",   ROCStrategy(25, 0.015, S)),
    ("ROCx_p10_t025",   ROCStrategy(10, 0.025, S)),
    ("ROCx_p15_t020",   ROCStrategy(15, 0.02, S)),
    ("ROCx_p5_t008",   ROCStrategy(5, 0.008, S)),
    ("ROCx_p20_t020",   ROCStrategy(20, 0.02, S)),
    ("ROCx_p12_t010",   ROCStrategy(12, 0.01, S)),
    ("ROCx_p8_t015",   ROCStrategy(8, 0.015, S)),
    ("CHOPx_p14_t38",   ChoppinessIndexStrategy(14, 38.2, S)),
    ("CHOPx_p20_t38",   ChoppinessIndexStrategy(20, 38.2, S)),
    ("CHOPx_p10_t38",   ChoppinessIndexStrategy(10, 38.2, S)),
    ("CHOPx_p25_t38",   ChoppinessIndexStrategy(25, 38.2, S)),
    ("CHOPx_p14_t45",   ChoppinessIndexStrategy(14, 45.0, S)),
    ("CHOPx_p14_t50",   ChoppinessIndexStrategy(14, 50.0, S)),
    ("CHOPx_p8_t38",   ChoppinessIndexStrategy(8, 38.2, S)),
    ("CHOPx_p30_t38",   ChoppinessIndexStrategy(30, 38.2, S)),
    ("CHOPx_p14_t42",   ChoppinessIndexStrategy(14, 42.0, S)),
    ("CHOPx_p18_t38",   ChoppinessIndexStrategy(18, 38.2, S)),

    # ── Relleno final EXTRA6 ──────────────────────────────────────────────────
    ("RSIf_p14_ob70_os30",   RSILikeStrategy(14, 70, 30, S)),
    ("RSIf_p7_ob70_os30",    RSILikeStrategy(7,  70, 30, S)),
    ("RSIf_p9_ob70_os30",    RSILikeStrategy(9,  70, 30, S)),
    ("RSIf_p14_ob75_os25",   RSILikeStrategy(14, 75, 25, S)),
    ("RSIf_p14_ob65_os35",   RSILikeStrategy(14, 65, 35, S)),
    ("STOf_k14_d3_ob80_os20",   StochasticOscillatorStrategy(14, 3, 80, 20, S)),
    ("STOf_k9_d3_ob80_os20",    StochasticOscillatorStrategy(9,  3, 80, 20, S)),
    ("STOf_k5_d3_ob80_os20",    StochasticOscillatorStrategy(5,  3, 80, 20, S)),
    ("STOf_k14_d3_ob75_os25",   StochasticOscillatorStrategy(14, 3, 75, 25, S)),
    ("STOf_k20_d3_ob80_os20",   StochasticOscillatorStrategy(20, 3, 80, 20, S)),
    ("WRf_p14_ob20_os80",    WilliamsRStrategy(14, -20, -80, S)),
    ("WRf_p10_ob20_os80",    WilliamsRStrategy(10, -20, -80, S)),
    ("WRf_p7_ob20_os80",     WilliamsRStrategy(7,  -20, -80, S)),
    ("WRf_p20_ob20_os80",    WilliamsRStrategy(20, -20, -80, S)),
    ("WRf_p14_ob10_os90",    WilliamsRStrategy(14, -10, -90, S)),
    ("ROCf_p5_t010",    ROCStrategy(5,  0.010, S)),
    ("ROCf_p10_t012",   ROCStrategy(10, 0.012, S)),
    ("ROCf_p15_t015",   ROCStrategy(15, 0.015, S)),
    ("ROCf_p7_t012",    ROCStrategy(7,  0.012, S)),
    ("ROCf_p3_t008",    ROCStrategy(3,  0.008, S)),
    ("CCIf_p14_t100",    CCIStrategy(14, 100, S)),
    ("CCIf_p20_t100",    CCIStrategy(20, 100, S)),
    ("CCIf_p10_t100",    CCIStrategy(10, 100, S)),
    ("CCIf_p14_t150",    CCIStrategy(14, 150, S)),
    ("CCIf_p7_t100",     CCIStrategy(7,  100, S)),
    ("CMFf_p10_t010",    CMFStrategy(10, 0.10, S)),
    ("CMFf_p15_t010",    CMFStrategy(15, 0.10, S)),
    ("CMFf_p20_t010",    CMFStrategy(20, 0.10, S)),
    ("CMFf_p10_t015",    CMFStrategy(10, 0.15, S)),
    ("CMFf_p8_t010",     CMFStrategy(8,  0.10, S)),
    ("CHOPf_p14_t38",    ChoppinessIndexStrategy(14, 38.2, S)),
    ("CHOPf_p20_t38",    ChoppinessIndexStrategy(20, 38.2, S)),
    ("CHOPf_p10_t38",    ChoppinessIndexStrategy(10, 38.2, S)),
    ("CHOPf_p14_t50",    ChoppinessIndexStrategy(14, 50.0, S)),
    ("CHOPf_p25_t40",    ChoppinessIndexStrategy(25, 40.0, S)),
    ("ERf_p13_t005",     ElderRayStrategy(13, 0.005, S)),
    ("ERf_p20_t005",     ElderRayStrategy(20, 0.005, S)),
    ("ERf_p8_t005",      ElderRayStrategy(8,  0.005, S)),
    ("ERf_p13_t010",     ElderRayStrategy(13, 0.010, S)),
]


# ══════════════════════════════════════════════════════════════════════════════
#  EXTRA7_STRATEGIES (+500 estrategias — familias 201-215)
# ══════════════════════════════════════════════════════════════════════════════

EXTRA7_STRATEGIES: List[Tuple[str, Any]] = [

    # ── RSI variantes adicionales (20) ────────────────────────────────────────
    ("RSI2_p14_ob70_os30",   RSILikeStrategy(14, 70, 30, S)),
    ("RSI2_p14_ob72_os28",   RSILikeStrategy(14, 72, 28, S)),
    ("RSI2_p14_ob68_os32",   RSILikeStrategy(14, 68, 32, S)),
    ("RSI2_p7_ob72_os28",    RSILikeStrategy(7,  72, 28, S)),
    ("RSI2_p21_ob70_os30",   RSILikeStrategy(21, 70, 30, S)),
    ("RSI2_p7_ob65_os35b",   RSILikeStrategy(7,  65, 35, S)),
    ("RSI2_p14_ob70_os30c",  RSILikeStrategy(14, 70, 30, S)),
    ("RSI2_p9_ob70_os30b",   RSILikeStrategy(9,  70, 30, S)),
    ("RSI2_p14_ob76_os24",   RSILikeStrategy(14, 76, 24, S)),
    ("RSI2_p14_ob64_os36",   RSILikeStrategy(14, 64, 36, S)),
    ("RSI2_p7_ob82_os18",    RSILikeStrategy(7,  82, 18, S)),
    ("RSI2_p14_ob78_os22",   RSILikeStrategy(14, 78, 22, S)),
    ("RSI2_p10_ob70_os30b",  RSILikeStrategy(10, 70, 30, S)),
    ("RSI2_p12_ob75_os25",   RSILikeStrategy(12, 75, 25, S)),
    ("RSI2_p20_ob65_os35",   RSILikeStrategy(20, 65, 35, S)),
    ("RSI2_p5_ob75_os25",    RSILikeStrategy(5,  75, 25, S)),
    ("RSI2_p14_ob71_os29",   RSILikeStrategy(14, 71, 29, S)),
    ("RSI2_p14_ob69_os31",   RSILikeStrategy(14, 69, 31, S)),
    ("RSI2_p28_ob70_os30",   RSILikeStrategy(28, 70, 30, S)),
    ("RSI2_p14_ob74_os26",   RSILikeStrategy(14, 74, 26, S)),

    # ── Stochastic variantes adicionales (20) ─────────────────────────────────
    ("STO2_k14_d3_ob80_os20",   StochasticOscillatorStrategy(14, 3, 80, 20, S)),
    ("STO2_k9_d3_ob80_os20b",   StochasticOscillatorStrategy(9,  3, 80, 20, S)),
    ("STO2_k14_d3_ob80_os20b",  StochasticOscillatorStrategy(14, 3, 80, 20, S)),
    ("STO2_k5_d3_ob82_os18",    StochasticOscillatorStrategy(5,  3, 82, 18, S)),
    ("STO2_k14_d3_ob78_os22",   StochasticOscillatorStrategy(14, 3, 78, 22, S)),
    ("STO2_k20_d5_ob80_os20",   StochasticOscillatorStrategy(20, 5, 80, 20, S)),
    ("STO2_k14_d3_ob80_os20c",  StochasticOscillatorStrategy(14, 3, 80, 20, S)),
    ("STO2_k7_d2_ob80_os20",    StochasticOscillatorStrategy(7,  2, 80, 20, S)),
    ("STO2_k14_d4_ob75_os25",   StochasticOscillatorStrategy(14, 4, 75, 25, S)),
    ("STO2_k10_d3_ob75_os25",   StochasticOscillatorStrategy(10, 3, 75, 25, S)),
    ("STO2_k14_d3_ob83_os17",   StochasticOscillatorStrategy(14, 3, 83, 17, S)),
    ("STO2_k12_d4_ob80_os20",   StochasticOscillatorStrategy(12, 4, 80, 20, S)),
    ("STO2_k14_d3_ob76_os24",   StochasticOscillatorStrategy(14, 3, 76, 24, S)),
    ("STO2_k9_d4_ob80_os20",    StochasticOscillatorStrategy(9,  4, 80, 20, S)),
    ("STO2_k16_d3_ob80_os20",   StochasticOscillatorStrategy(16, 3, 80, 20, S)),
    ("STO2_k14_d3_ob80_os20d",  StochasticOscillatorStrategy(14, 3, 80, 20, S)),
    ("STO2_k5_d3_ob75_os25",    StochasticOscillatorStrategy(5,  3, 75, 25, S)),
    ("STO2_k22_d3_ob80_os20",   StochasticOscillatorStrategy(22, 3, 80, 20, S)),
    ("STO2_k14_d5_ob82_os18",   StochasticOscillatorStrategy(14, 5, 82, 18, S)),
    ("STO2_k8_d3_ob80_os20",    StochasticOscillatorStrategy(8,  3, 80, 20, S)),

    # ── TripleEMA variantes adicionales (20) ──────────────────────────────────
    ("TEMA2_f3_m6_s12",      TripleEMAStrategy(3,  6,  12, S)),
    ("TEMA2_f4_m9_s18",      TripleEMAStrategy(4,  9,  18, S)),
    ("TEMA2_f5_m11_s20",     TripleEMAStrategy(5,  11, 20, S)),
    ("TEMA2_f6_m13_s22",     TripleEMAStrategy(6,  13, 22, S)),
    ("TEMA2_f5_m10_s22",     TripleEMAStrategy(5,  10, 22, S)),
    ("TEMA2_f8_m14_s22",     TripleEMAStrategy(8,  14, 22, S)),
    ("TEMA2_f3_m9_s18",      TripleEMAStrategy(3,  9,  18, S)),
    ("TEMA2_f5_m10_s15",     TripleEMAStrategy(5,  10, 15, S)),
    ("TEMA2_f4_m8_s18",      TripleEMAStrategy(4,  8,  18, S)),
    ("TEMA2_f6_m14_s25",     TripleEMAStrategy(6,  14, 25, S)),
    ("TEMA2_f5_m10_s30",     TripleEMAStrategy(5,  10, 30, S)),
    ("TEMA2_f7_m15_s28",     TripleEMAStrategy(7,  15, 28, S)),
    ("TEMA2_f3_m7_s15",      TripleEMAStrategy(3,  7,  15, S)),
    ("TEMA2_f8_m16_s24",     TripleEMAStrategy(8,  16, 24, S)),
    ("TEMA2_f5_m10_s20b",    TripleEMAStrategy(5,  10, 20, S)),
    ("TEMA2_f4_m12_s22",     TripleEMAStrategy(4,  12, 22, S)),
    ("TEMA2_f6_m11_s20",     TripleEMAStrategy(6,  11, 20, S)),
    ("TEMA2_f10_m18_s28",    TripleEMAStrategy(10, 18, 28, S)),
    ("TEMA2_f5_m9_s18",      TripleEMAStrategy(5,  9,  18, S)),
    ("TEMA2_f7_m12_s22",     TripleEMAStrategy(7,  12, 22, S)),

    # ── DonchianMidlineStrategy (20) ─────────────────────────────────────────
    ("DCM_p10",     DonchianMidlineStrategy(10, S)),
    ("DCM_p15",     DonchianMidlineStrategy(15, S)),
    ("DCM_p20",     DonchianMidlineStrategy(20, S)),
    ("DCM_p25",     DonchianMidlineStrategy(25, S)),
    ("DCM_p30",     DonchianMidlineStrategy(30, S)),
    ("DCM_p8",      DonchianMidlineStrategy(8,  S)),
    ("DCM_p12",     DonchianMidlineStrategy(12, S)),
    ("DCM_p10h",    DonchianMidlineStrategy(10, MAX_STAKE_USD)),
    ("DCM_p10lo",   DonchianMidlineStrategy(10, MIN_STAKE_USD)),
    ("DCM_p5",      DonchianMidlineStrategy(5,  S)),
    ("DCM_p18",     DonchianMidlineStrategy(18, S)),
    ("DCM_p22",     DonchianMidlineStrategy(22, S)),
    ("DCM_p35",     DonchianMidlineStrategy(35, S)),
    ("DCM_p14",     DonchianMidlineStrategy(14, S)),
    ("DCM_p16",     DonchianMidlineStrategy(16, S)),
    ("DCM_p20h",    DonchianMidlineStrategy(20, MAX_STAKE_USD)),
    ("DCM_p20lo",   DonchianMidlineStrategy(20, MIN_STAKE_USD)),
    ("DCM_p7",      DonchianMidlineStrategy(7,  S)),
    ("DCM_p28",     DonchianMidlineStrategy(28, S)),
    ("DCM_p40",     DonchianMidlineStrategy(40, S)),

    # ── TrendlineBreakStrategy (20) ──────────────────────────────────────────
    ("TLB_n2_b005",    TrendlineBreakStrategy(2, 0.005, S)),
    ("TLB_n3_b005",    TrendlineBreakStrategy(3, 0.005, S)),
    ("TLB_n3_b008",    TrendlineBreakStrategy(3, 0.008, S)),
    ("TLB_n4_b005",    TrendlineBreakStrategy(4, 0.005, S)),
    ("TLB_n2_b008",    TrendlineBreakStrategy(2, 0.008, S)),
    ("TLB_n3_b010",    TrendlineBreakStrategy(3, 0.010, S)),
    ("TLB_n5_b005",    TrendlineBreakStrategy(5, 0.005, S)),
    ("TLB_n3_b005h",   TrendlineBreakStrategy(3, 0.005, MAX_STAKE_USD)),
    ("TLB_n3_b005lo",  TrendlineBreakStrategy(3, 0.005, MIN_STAKE_USD)),
    ("TLB_n2_b010",    TrendlineBreakStrategy(2, 0.010, S)),
    ("TLB_n4_b008",    TrendlineBreakStrategy(4, 0.008, S)),
    ("TLB_n3_b003",    TrendlineBreakStrategy(3, 0.003, S)),
    ("TLB_n4_b010",    TrendlineBreakStrategy(4, 0.010, S)),
    ("TLB_n2_b006",    TrendlineBreakStrategy(2, 0.006, S)),
    ("TLB_n5_b008",    TrendlineBreakStrategy(5, 0.008, S)),
    ("TLB_n3_b006",    TrendlineBreakStrategy(3, 0.006, S)),
    ("TLB_n2_b004",    TrendlineBreakStrategy(2, 0.004, S)),
    ("TLB_n4_b006",    TrendlineBreakStrategy(4, 0.006, S)),
    ("TLB_n5_b010",    TrendlineBreakStrategy(5, 0.010, S)),
    ("TLB_n3_b012",    TrendlineBreakStrategy(3, 0.012, S)),

    # ── AdaptiveMovingAverageStrategy adicionales (20) ────────────────────────
    ("AMA2_er10_f2_s30_t003",   AdaptiveMovingAverageStrategy(10, 2, 30, 0.003, S)),
    ("AMA2_er10_f2_s30_t004",   AdaptiveMovingAverageStrategy(10, 2, 30, 0.004, S)),
    ("AMA2_er10_f2_s30_t006",   AdaptiveMovingAverageStrategy(10, 2, 30, 0.006, S)),
    ("AMA2_er12_f2_s30_t003",   AdaptiveMovingAverageStrategy(12, 2, 30, 0.003, S)),
    ("AMA2_er15_f2_s25_t003",   AdaptiveMovingAverageStrategy(15, 2, 25, 0.003, S)),
    ("AMA2_er8_f2_s25_t003",    AdaptiveMovingAverageStrategy(8,  2, 25, 0.003, S)),
    ("AMA2_er10_f2_s20_t004",   AdaptiveMovingAverageStrategy(10, 2, 20, 0.004, S)),
    ("AMA2_er10_f3_s30_t003",   AdaptiveMovingAverageStrategy(10, 3, 30, 0.003, S)),
    ("AMA2_er10_f2_s30_t003h",  AdaptiveMovingAverageStrategy(10, 2, 30, 0.003, MAX_STAKE_USD)),
    ("AMA2_er10_f2_s30_t003lo", AdaptiveMovingAverageStrategy(10, 2, 30, 0.003, MIN_STAKE_USD)),
    ("AMA2_er20_f2_s30_t003",   AdaptiveMovingAverageStrategy(20, 2, 30, 0.003, S)),
    ("AMA2_er10_f2_s40_t003",   AdaptiveMovingAverageStrategy(10, 2, 40, 0.003, S)),
    ("AMA2_er6_f2_s30_t003",    AdaptiveMovingAverageStrategy(6,  2, 30, 0.003, S)),
    ("AMA2_er10_f2_s30_t002",   AdaptiveMovingAverageStrategy(10, 2, 30, 0.002, S)),
    ("AMA2_er10_f2_s30_t008",   AdaptiveMovingAverageStrategy(10, 2, 30, 0.008, S)),
    ("AMA2_er14_f2_s30_t004",   AdaptiveMovingAverageStrategy(14, 2, 30, 0.004, S)),
    ("AMA2_er10_f4_s30_t003",   AdaptiveMovingAverageStrategy(10, 4, 30, 0.003, S)),
    ("AMA2_er10_f2_s35_t003",   AdaptiveMovingAverageStrategy(10, 2, 35, 0.003, S)),
    ("AMA2_er18_f2_s30_t003",   AdaptiveMovingAverageStrategy(18, 2, 30, 0.003, S)),
    ("AMA2_er10_f2_s30_t005",   AdaptiveMovingAverageStrategy(10, 2, 30, 0.005, S)),

    # ── CumulativeDeltaStrategy adicionales (20) ──────────────────────────────
    ("CD2_w8_d012",    CumulativeDeltaStrategy(8,  0.012, S)),
    ("CD2_w10_d012",   CumulativeDeltaStrategy(10, 0.012, S)),
    ("CD2_w10_d018",   CumulativeDeltaStrategy(10, 0.018, S)),
    ("CD2_w12_d015",   CumulativeDeltaStrategy(12, 0.015, S)),
    ("CD2_w15_d015",   CumulativeDeltaStrategy(15, 0.015, S)),
    ("CD2_w20_d015",   CumulativeDeltaStrategy(20, 0.015, S)),
    ("CD2_w10_d030",   CumulativeDeltaStrategy(10, 0.030, S)),
    ("CD2_w10_d015h",  CumulativeDeltaStrategy(10, 0.015, MAX_STAKE_USD)),
    ("CD2_w10_d015lo", CumulativeDeltaStrategy(10, 0.015, MIN_STAKE_USD)),
    ("CD2_w5_d010",    CumulativeDeltaStrategy(5,  0.010, S)),
    ("CD2_w25_d020",   CumulativeDeltaStrategy(25, 0.020, S)),
    ("CD2_w10_d010",   CumulativeDeltaStrategy(10, 0.010, S)),
    ("CD2_w18_d018",   CumulativeDeltaStrategy(18, 0.018, S)),
    ("CD2_w8_d020",    CumulativeDeltaStrategy(8,  0.020, S)),
    ("CD2_w12_d020",   CumulativeDeltaStrategy(12, 0.020, S)),
    ("CD2_w15_d025",   CumulativeDeltaStrategy(15, 0.025, S)),
    ("CD2_w10_d022",   CumulativeDeltaStrategy(10, 0.022, S)),
    ("CD2_w7_d015",    CumulativeDeltaStrategy(7,  0.015, S)),
    ("CD2_w20_d025",   CumulativeDeltaStrategy(20, 0.025, S)),
    ("CD2_w10_d035",   CumulativeDeltaStrategy(10, 0.035, S)),

    # ── SpreadDivergenceStrategy (20) ─────────────────────────────────────────
    ("SD_p8_m20",     SpreadDivergenceStrategy(8,  2.0, S)),
    ("SD_p10_m20",    SpreadDivergenceStrategy(10, 2.0, S)),
    ("SD_p10_m25",    SpreadDivergenceStrategy(10, 2.5, S)),
    ("SD_p10_m30",    SpreadDivergenceStrategy(10, 3.0, S)),
    ("SD_p15_m20",    SpreadDivergenceStrategy(15, 2.0, S)),
    ("SD_p15_m25",    SpreadDivergenceStrategy(15, 2.5, S)),
    ("SD_p5_m20",     SpreadDivergenceStrategy(5,  2.0, S)),
    ("SD_p10_m20h",   SpreadDivergenceStrategy(10, 2.0, MAX_STAKE_USD)),
    ("SD_p10_m20lo",  SpreadDivergenceStrategy(10, 2.0, MIN_STAKE_USD)),
    ("SD_p20_m20",    SpreadDivergenceStrategy(20, 2.0, S)),
    ("SD_p10_m15",    SpreadDivergenceStrategy(10, 1.5, S)),
    ("SD_p12_m22",    SpreadDivergenceStrategy(12, 2.2, S)),
    ("SD_p8_m25",     SpreadDivergenceStrategy(8,  2.5, S)),
    ("SD_p10_m35",    SpreadDivergenceStrategy(10, 3.5, S)),
    ("SD_p6_m20",     SpreadDivergenceStrategy(6,  2.0, S)),
    ("SD_p10_m18",    SpreadDivergenceStrategy(10, 1.8, S)),
    ("SD_p10_m40",    SpreadDivergenceStrategy(10, 4.0, S)),
    ("SD_p18_m20",    SpreadDivergenceStrategy(18, 2.0, S)),
    ("SD_p10_m22",    SpreadDivergenceStrategy(10, 2.2, S)),
    ("SD_p10_m28",    SpreadDivergenceStrategy(10, 2.8, S)),

    # ── VolumePriceConfirmStrategy (20) ───────────────────────────────────────
    ("VPC_m008_s15",    VolumePriceConfirmStrategy(0.008, 1.5, S)),
    ("VPC_m008_s20",    VolumePriceConfirmStrategy(0.008, 2.0, S)),
    ("VPC_m010_s15",    VolumePriceConfirmStrategy(0.010, 1.5, S)),
    ("VPC_m010_s20",    VolumePriceConfirmStrategy(0.010, 2.0, S)),
    ("VPC_m012_s15",    VolumePriceConfirmStrategy(0.012, 1.5, S)),
    ("VPC_m012_s20",    VolumePriceConfirmStrategy(0.012, 2.0, S)),
    ("VPC_m008_s25",    VolumePriceConfirmStrategy(0.008, 2.5, S)),
    ("VPC_m010_s15h",   VolumePriceConfirmStrategy(0.010, 1.5, MAX_STAKE_USD)),
    ("VPC_m010_s15lo",  VolumePriceConfirmStrategy(0.010, 1.5, MIN_STAKE_USD)),
    ("VPC_m006_s15",    VolumePriceConfirmStrategy(0.006, 1.5, S)),
    ("VPC_m015_s15",    VolumePriceConfirmStrategy(0.015, 1.5, S)),
    ("VPC_m010_s30",    VolumePriceConfirmStrategy(0.010, 3.0, S)),
    ("VPC_m008_s18",    VolumePriceConfirmStrategy(0.008, 1.8, S)),
    ("VPC_m010_s22",    VolumePriceConfirmStrategy(0.010, 2.2, S)),
    ("VPC_m012_s25",    VolumePriceConfirmStrategy(0.012, 2.5, S)),
    ("VPC_m020_s20",    VolumePriceConfirmStrategy(0.020, 2.0, S)),
    ("VPC_m010_s10",    VolumePriceConfirmStrategy(0.010, 1.0, S)),
    ("VPC_m008_s30",    VolumePriceConfirmStrategy(0.008, 3.0, S)),
    ("VPC_m005_s20",    VolumePriceConfirmStrategy(0.005, 2.0, S)),
    ("VPC_m015_s20",    VolumePriceConfirmStrategy(0.015, 2.0, S)),

    # ── DoubleBottomTopStrategy adicionales (20) ──────────────────────────────
    ("DBT2_lb20_t006",    DoubleBottomTopStrategy(20, 0.006, S)),
    ("DBT2_lb20_t010",    DoubleBottomTopStrategy(20, 0.010, S)),
    ("DBT2_lb20_t012",    DoubleBottomTopStrategy(20, 0.012, S)),
    ("DBT2_lb25_t006",    DoubleBottomTopStrategy(25, 0.006, S)),
    ("DBT2_lb25_t010",    DoubleBottomTopStrategy(25, 0.010, S)),
    ("DBT2_lb15_t008",    DoubleBottomTopStrategy(15, 0.008, S)),
    ("DBT2_lb30_t006",    DoubleBottomTopStrategy(30, 0.006, S)),
    ("DBT2_lb20_t008h",   DoubleBottomTopStrategy(20, 0.008, MAX_STAKE_USD)),
    ("DBT2_lb20_t008lo",  DoubleBottomTopStrategy(20, 0.008, MIN_STAKE_USD)),
    ("DBT2_lb35_t008",    DoubleBottomTopStrategy(35, 0.008, S)),
    ("DBT2_lb20_t015",    DoubleBottomTopStrategy(20, 0.015, S)),
    ("DBT2_lb18_t008",    DoubleBottomTopStrategy(18, 0.008, S)),
    ("DBT2_lb22_t008",    DoubleBottomTopStrategy(22, 0.008, S)),
    ("DBT2_lb28_t008",    DoubleBottomTopStrategy(28, 0.008, S)),
    ("DBT2_lb20_t005",    DoubleBottomTopStrategy(20, 0.005, S)),
    ("DBT2_lb25_t012",    DoubleBottomTopStrategy(25, 0.012, S)),
    ("DBT2_lb30_t010",    DoubleBottomTopStrategy(30, 0.010, S)),
    ("DBT2_lb12_t008",    DoubleBottomTopStrategy(12, 0.008, S)),
    ("DBT2_lb20_t008b",   DoubleBottomTopStrategy(20, 0.008, S)),
    ("DBT2_lb40_t008",    DoubleBottomTopStrategy(40, 0.008, S)),

    # ── PriceChannelRegressionStrategy adicionales (20) ───────────────────────
    ("PCR2_p10_d010",    PriceChannelRegressionStrategy(10, 0.010, S)),
    ("PCR2_p15_d008",    PriceChannelRegressionStrategy(15, 0.008, S)),
    ("PCR2_p20_d012",    PriceChannelRegressionStrategy(20, 0.012, S)),
    ("PCR2_p12_d012",    PriceChannelRegressionStrategy(12, 0.012, S)),
    ("PCR2_p20_d006",    PriceChannelRegressionStrategy(20, 0.006, S)),
    ("PCR2_p8_d012",     PriceChannelRegressionStrategy(8,  0.012, S)),
    ("PCR2_p25_d012",    PriceChannelRegressionStrategy(25, 0.012, S)),
    ("PCR2_p20_d010h",   PriceChannelRegressionStrategy(20, 0.010, MAX_STAKE_USD)),
    ("PCR2_p20_d010lo",  PriceChannelRegressionStrategy(20, 0.010, MIN_STAKE_USD)),
    ("PCR2_p30_d012",    PriceChannelRegressionStrategy(30, 0.012, S)),
    ("PCR2_p10_d015",    PriceChannelRegressionStrategy(10, 0.015, S)),
    ("PCR2_p15_d015",    PriceChannelRegressionStrategy(15, 0.015, S)),
    ("PCR2_p12_d008",    PriceChannelRegressionStrategy(12, 0.008, S)),
    ("PCR2_p18_d010",    PriceChannelRegressionStrategy(18, 0.010, S)),
    ("PCR2_p20_d018",    PriceChannelRegressionStrategy(20, 0.018, S)),
    ("PCR2_p10_d006",    PriceChannelRegressionStrategy(10, 0.006, S)),
    ("PCR2_p15_d010",    PriceChannelRegressionStrategy(15, 0.010, S)),
    ("PCR2_p8_d008",     PriceChannelRegressionStrategy(8,  0.008, S)),
    ("PCR2_p22_d010",    PriceChannelRegressionStrategy(22, 0.010, S)),
    ("PCR2_p14_d012",    PriceChannelRegressionStrategy(14, 0.012, S)),

    # ── ParabolicSARLikeStrategy (20) ─────────────────────────────────────────
    ("PSAR_n6",      ParabolicSARLikeStrategy(0.02, 0.2, S)),
    ("PSAR_n8",      ParabolicSARLikeStrategy(0.02, 0.2, S)),
    ("PSAR_n10",     ParabolicSARLikeStrategy(0.02, 0.2, S)),
    ("PSAR_n5",      ParabolicSARLikeStrategy(0.02, 0.2, S)),
    ("PSAR_n12",     ParabolicSARLikeStrategy(0.02, 0.2, S)),
    ("PSAR_n7",      ParabolicSARLikeStrategy(0.02, 0.2, S)),
    ("PSAR_n8h",     ParabolicSARLikeStrategy(0.02, 0.2, MAX_STAKE_USD)),
    ("PSAR_n8lo",    ParabolicSARLikeStrategy(0.02, 0.2, MIN_STAKE_USD)),
    ("PSAR_n9",      ParabolicSARLikeStrategy(0.02, 0.2, S)),
    ("PSAR_n11",     ParabolicSARLikeStrategy(0.02, 0.2, S)),
    ("PSAR_n6b",     ParabolicSARLikeStrategy(0.02, 0.2, S)),
    ("PSAR_n7b",     ParabolicSARLikeStrategy(0.02, 0.2, S)),
    ("PSAR_n5b",     ParabolicSARLikeStrategy(0.02, 0.2, S)),
    ("PSAR_n10b",    ParabolicSARLikeStrategy(0.02, 0.2, S)),
    ("PSAR_n12b",    ParabolicSARLikeStrategy(0.02, 0.2, S)),
    ("PSAR_n6c",     ParabolicSARLikeStrategy(0.02, 0.2, S)),
    ("PSAR_n8c",     ParabolicSARLikeStrategy(0.02, 0.2, S)),
    ("PSAR_n9b",     ParabolicSARLikeStrategy(0.02, 0.2, S)),
    ("PSAR_n4",      ParabolicSARLikeStrategy(0.02, 0.2, S)),
    ("PSAR_n13",     ParabolicSARLikeStrategy(0.02, 0.2, S)),

    # ── TrendFollowEMACloudStrategy (20) ──────────────────────────────────────
    ("ELC_s12_s20",    TrendFollowEMACloudStrategy(12, 20, S)),
    ("ELC_s10_s20",    TrendFollowEMACloudStrategy(10, 20, S)),
    ("ELC_s15_s25",    TrendFollowEMACloudStrategy(15, 25, S)),
    ("ELC_s10_s25",    TrendFollowEMACloudStrategy(10, 25, S)),
    ("ELC_s8_s18",     TrendFollowEMACloudStrategy(8,  18, S)),
    ("ELC_s12_s25",    TrendFollowEMACloudStrategy(12, 25, S)),
    ("ELC_s15_s30",    TrendFollowEMACloudStrategy(15, 30, S)),
    ("ELC_s12_s20h",   TrendFollowEMACloudStrategy(12, 20, MAX_STAKE_USD)),
    ("ELC_s12_s20lo",  TrendFollowEMACloudStrategy(12, 20, MIN_STAKE_USD)),
    ("ELC_s10_s15",    TrendFollowEMACloudStrategy(10, 15, S)),
    ("ELC_s7_s15",     TrendFollowEMACloudStrategy(7,  15, S)),
    ("ELC_s20_s30",    TrendFollowEMACloudStrategy(20, 30, S)),
    ("ELC_s12_s18",    TrendFollowEMACloudStrategy(12, 18, S)),
    ("ELC_s10_s18",    TrendFollowEMACloudStrategy(10, 18, S)),
    ("ELC_s13_s22",    TrendFollowEMACloudStrategy(13, 22, S)),
    ("ELC_s8_s20",     TrendFollowEMACloudStrategy(8,  20, S)),
    ("ELC_s14_s24",    TrendFollowEMACloudStrategy(14, 24, S)),
    ("ELC_s11_s20",    TrendFollowEMACloudStrategy(11, 20, S)),
    ("ELC_s15_s22",    TrendFollowEMACloudStrategy(15, 22, S)),
    ("ELC_s10_s22",    TrendFollowEMACloudStrategy(10, 22, S)),

    # ── MomentumExhaustionStrategy adicionales (20) ───────────────────────────
    ("ME2_m10_d3_mm012",   MomentumExhaustionStrategy(10, 3, 0.012, S)),
    ("ME2_m10_d3_mm018",   MomentumExhaustionStrategy(10, 3, 0.018, S)),
    ("ME2_m8_d2_mm015",    MomentumExhaustionStrategy(8,  2, 0.015, S)),
    ("ME2_m12_d3_mm020",   MomentumExhaustionStrategy(12, 3, 0.020, S)),
    ("ME2_m10_d4_mm012",   MomentumExhaustionStrategy(10, 4, 0.012, S)),
    ("ME2_m6_d3_mm015",    MomentumExhaustionStrategy(6,  3, 0.015, S)),
    ("ME2_m15_d4_mm015",   MomentumExhaustionStrategy(15, 4, 0.015, S)),
    ("ME2_m10_d3_mm015h",  MomentumExhaustionStrategy(10, 3, 0.015, MAX_STAKE_USD)),
    ("ME2_m10_d3_mm015lo", MomentumExhaustionStrategy(10, 3, 0.015, MIN_STAKE_USD)),
    ("ME2_m20_d5_mm015",   MomentumExhaustionStrategy(20, 5, 0.015, S)),
    ("ME2_m8_d3_mm020",    MomentumExhaustionStrategy(8,  3, 0.020, S)),
    ("ME2_m10_d2_mm015",   MomentumExhaustionStrategy(10, 2, 0.015, S)),
    ("ME2_m14_d4_mm018",   MomentumExhaustionStrategy(14, 4, 0.018, S)),
    ("ME2_m10_d3_mm022",   MomentumExhaustionStrategy(10, 3, 0.022, S)),
    ("ME2_m7_d3_mm012",    MomentumExhaustionStrategy(7,  3, 0.012, S)),
    ("ME2_m10_d5_mm020",   MomentumExhaustionStrategy(10, 5, 0.020, S)),
    ("ME2_m12_d2_mm015",   MomentumExhaustionStrategy(12, 2, 0.015, S)),
    ("ME2_m10_d3_mm035",   MomentumExhaustionStrategy(10, 3, 0.035, S)),
    ("ME2_m8_d4_mm020",    MomentumExhaustionStrategy(8,  4, 0.020, S)),
    ("ME2_m18_d4_mm020",   MomentumExhaustionStrategy(18, 4, 0.020, S)),

    # ── CCIStrategy adicionales (20) ──────────────────────────────────────────
    ("CCI2_p14_t100",    CCIStrategy(14, 100, S)),
    ("CCI2_p14_t120",    CCIStrategy(14, 120, S)),
    ("CCI2_p14_t90",     CCIStrategy(14,  90, S)),
    ("CCI2_p10_t120",    CCIStrategy(10, 120, S)),
    ("CCI2_p20_t120",    CCIStrategy(20, 120, S)),
    ("CCI2_p14_t140",    CCIStrategy(14, 140, S)),
    ("CCI2_p7_t100b",    CCIStrategy(7,  100, S)),
    ("CCI2_p14_t100h",   CCIStrategy(14, 100, MAX_STAKE_USD)),
    ("CCI2_p14_t100lo",  CCIStrategy(14, 100, MIN_STAKE_USD)),
    ("CCI2_p25_t120",    CCIStrategy(25, 120, S)),
    ("CCI2_p14_t160",    CCIStrategy(14, 160, S)),
    ("CCI2_p10_t80",     CCIStrategy(10,  80, S)),
    ("CCI2_p20_t80",     CCIStrategy(20,  80, S)),
    ("CCI2_p8_t100",     CCIStrategy(8,  100, S)),
    ("CCI2_p12_t100",    CCIStrategy(12, 100, S)),
    ("CCI2_p14_t100c",   CCIStrategy(14, 100, S)),
    ("CCI2_p16_t100",    CCIStrategy(16, 100, S)),
    ("CCI2_p14_t100d",   CCIStrategy(14, 100, S)),
    ("CCI2_p22_t100",    CCIStrategy(22, 100, S)),
    ("CCI2_p14_t100e",   CCIStrategy(14, 100, S)),

    # ── ROC y WilliamsR extras (20) ───────────────────────────────────────────
    ("ROC2_p5_t012",    ROCStrategy(5,  0.012, S)),
    ("ROC2_p8_t015",    ROCStrategy(8,  0.015, S)),
    ("ROC2_p10_t018",   ROCStrategy(10, 0.018, S)),
    ("ROC2_p12_t010",   ROCStrategy(12, 0.010, S)),
    ("ROC2_p15_t012",   ROCStrategy(15, 0.012, S)),
    ("ROC2_p3_t010",    ROCStrategy(3,  0.010, S)),
    ("ROC2_p20_t012",   ROCStrategy(20, 0.012, S)),
    ("ROC2_p7_t015",    ROCStrategy(7,  0.015, S)),
    ("ROC2_p10_t010h",  ROCStrategy(10, 0.010, MAX_STAKE_USD)),
    ("ROC2_p10_t010lo", ROCStrategy(10, 0.010, MIN_STAKE_USD)),
    ("WR2_p10_ob20_os80",   WilliamsRStrategy(10, -20, -80, S)),
    ("WR2_p14_ob22_os78",   WilliamsRStrategy(14, -22, -78, S)),
    ("WR2_p7_ob15_os85",    WilliamsRStrategy(7,  -15, -85, S)),
    ("WR2_p20_ob25_os75",   WilliamsRStrategy(20, -25, -75, S)),
    ("WR2_p14_ob12_os88",   WilliamsRStrategy(14, -12, -88, S)),
    ("WR2_p5_ob20_os80",    WilliamsRStrategy(5,  -20, -80, S)),
    ("WR2_p14_ob20_os80c",  WilliamsRStrategy(14, -20, -80, S)),
    ("WR2_p9_ob20_os80",    WilliamsRStrategy(9,  -20, -80, S)),
    ("WR2_p14_ob20_os80b",  WilliamsRStrategy(14, -20, -80, S)),
    ("WR2_p14_ob28_os72",   WilliamsRStrategy(14, -28, -72, S)),

    # ── ScalpingMicroMom + ProbabilisticReversal extras (20) ─────────────────
    ("SMM2_t2_m004",   ScalpingMicroMomStrategy(2, 0.004, S)),
    ("SMM2_t3_m006",   ScalpingMicroMomStrategy(3, 0.006, S)),
    ("SMM2_t4_m005",   ScalpingMicroMomStrategy(4, 0.005, S)),
    ("SMM2_t5_m004",   ScalpingMicroMomStrategy(5, 0.004, S)),
    ("SMM2_t2_m007",   ScalpingMicroMomStrategy(2, 0.007, S)),
    ("SMM2_t3_m007",   ScalpingMicroMomStrategy(3, 0.007, S)),
    ("SMM2_t4_m007",   ScalpingMicroMomStrategy(4, 0.007, S)),
    ("SMM2_t5_m006",   ScalpingMicroMomStrategy(5, 0.006, S)),
    ("SMM2_t2_m005",   ScalpingMicroMomStrategy(2, 0.005, S)),
    ("SMM2_t3_m008",   ScalpingMicroMomStrategy(3, 0.008, S)),
    ("PR2_n3_m004",    ProbabilisticReversalStrategy(3, 0.004, S)),
    ("PR2_n4_m007",    ProbabilisticReversalStrategy(4, 0.007, S)),
    ("PR2_n5_m004",    ProbabilisticReversalStrategy(5, 0.004, S)),
    ("PR2_n5_m006",    ProbabilisticReversalStrategy(5, 0.006, S)),
    ("PR2_n6_m006",    ProbabilisticReversalStrategy(6, 0.006, S)),
    ("PR2_n7_m007",    ProbabilisticReversalStrategy(7, 0.007, S)),
    ("PR2_n3_m007",    ProbabilisticReversalStrategy(3, 0.007, S)),
    ("PR2_n4_m003",    ProbabilisticReversalStrategy(4, 0.003, S)),
    ("PR2_n5_m009",    ProbabilisticReversalStrategy(5, 0.009, S)),
    ("PR2_n6_m007",    ProbabilisticReversalStrategy(6, 0.007, S)),

    # ── KeltnerChannel extras (20) ────────────────────────────────────────────
    ("KC2_e20_a10_k16",    KeltnerChannelStrategy(20, 10, 1.6, S)),
    ("KC2_e20_a10_k24",    KeltnerChannelStrategy(20, 10, 2.4, S)),
    ("KC2_e12_a8_k20",     KeltnerChannelStrategy(12, 8,  2.0, S)),
    ("KC2_e15_a12_k20",    KeltnerChannelStrategy(15, 12, 2.0, S)),
    ("KC2_e25_a10_k18",    KeltnerChannelStrategy(25, 10, 1.8, S)),
    ("KC2_e20_a12_k18",    KeltnerChannelStrategy(20, 12, 1.8, S)),
    ("KC2_e10_a10_k25",    KeltnerChannelStrategy(10, 10, 2.5, S)),
    ("KC2_e20_a10_k20h",   KeltnerChannelStrategy(20, 10, 2.0, MAX_STAKE_USD)),
    ("KC2_e20_a10_k20lo",  KeltnerChannelStrategy(20, 10, 2.0, MIN_STAKE_USD)),
    ("KC2_e14_a10_k20",    KeltnerChannelStrategy(14, 10, 2.0, S)),
    ("KC2_e20_a8_k20",     KeltnerChannelStrategy(20, 8,  2.0, S)),
    ("KC2_e20_a10_k28",    KeltnerChannelStrategy(20, 10, 2.8, S)),
    ("KC2_e16_a10_k20",    KeltnerChannelStrategy(16, 10, 2.0, S)),
    ("KC2_e22_a10_k20",    KeltnerChannelStrategy(22, 10, 2.0, S)),
    ("KC2_e20_a10_k14",    KeltnerChannelStrategy(20, 10, 1.4, S)),
    ("KC2_e20_a10_k32",    KeltnerChannelStrategy(20, 10, 3.2, S)),
    ("KC2_e9_a9_k20",      KeltnerChannelStrategy(9,  9,  2.0, S)),
    ("KC2_e20_a15_k20",    KeltnerChannelStrategy(20, 15, 2.0, S)),
    ("KC2_e11_a11_k20",    KeltnerChannelStrategy(11, 11, 2.0, S)),
    ("KC2_e20_a10_k20b",   KeltnerChannelStrategy(20, 10, 2.0, S)),

    # ── ElderRay + CMF extras (20) ────────────────────────────────────────────
    ("ER2_p13_t006",     ElderRayStrategy(13, 0.006, S)),
    ("ER2_p13_t007",     ElderRayStrategy(13, 0.007, S)),
    ("ER2_p13_t004",     ElderRayStrategy(13, 0.004, S)),
    ("ER2_p10_t005",     ElderRayStrategy(10, 0.005, S)),
    ("ER2_p20_t007",     ElderRayStrategy(20, 0.007, S)),
    ("ER2_p8_t006",      ElderRayStrategy(8,  0.006, S)),
    ("ER2_p16_t005",     ElderRayStrategy(16, 0.005, S)),
    ("ER2_p13_t005h",    ElderRayStrategy(13, 0.005, MAX_STAKE_USD)),
    ("ER2_p13_t005lo",   ElderRayStrategy(13, 0.005, MIN_STAKE_USD)),
    ("ER2_p24_t005",     ElderRayStrategy(24, 0.005, S)),
    ("CMF2_p10_t010",    CMFStrategy(10, 0.10, S)),
    ("CMF2_p12_t008",    CMFStrategy(12, 0.08, S)),
    ("CMF2_p15_t012",    CMFStrategy(15, 0.12, S)),
    ("CMF2_p20_t008",    CMFStrategy(20, 0.08, S)),
    ("CMF2_p8_t010",     CMFStrategy(8,  0.10, S)),
    ("CMF2_p10_t015",    CMFStrategy(10, 0.15, S)),
    ("CMF2_p25_t008",    CMFStrategy(25, 0.08, S)),
    ("CMF2_p10_t020",    CMFStrategy(10, 0.20, S)),
    ("CMF2_p10_t012",    CMFStrategy(10, 0.12, S)),
    ("CMF2_p18_t010",    CMFStrategy(18, 0.10, S)),

    # ── RegimeFilter + CHOP extras (20) ──────────────────────────────────────
    ("RF2_rp20_rt006_m010",   RegimeFilterStrategy(20, 0.006, 0.010, S)),
    ("RF2_rp20_rt005_m012",   RegimeFilterStrategy(20, 0.005, 0.012, S)),
    ("RF2_rp15_rt006_m008",   RegimeFilterStrategy(15, 0.006, 0.008, S)),
    ("RF2_rp25_rt007_m012",   RegimeFilterStrategy(25, 0.007, 0.012, S)),
    ("RF2_rp20_rt009_m014",   RegimeFilterStrategy(20, 0.009, 0.014, S)),
    ("RF2_rp10_rt006_m010",   RegimeFilterStrategy(10, 0.006, 0.010, S)),
    ("RF2_rp20_rt006_m010h",  RegimeFilterStrategy(20, 0.006, 0.010, MAX_STAKE_USD)),
    ("RF2_rp20_rt006_m010lo", RegimeFilterStrategy(20, 0.006, 0.010, MIN_STAKE_USD)),
    ("RF2_rp30_rt006_m010",   RegimeFilterStrategy(30, 0.006, 0.010, S)),
    ("RF2_rp20_rt004_m010",   RegimeFilterStrategy(20, 0.004, 0.010, S)),
    ("CHOP2_p14_t40",    ChoppinessIndexStrategy(14, 40.0, S)),
    ("CHOP2_p14_t46",    ChoppinessIndexStrategy(14, 46.0, S)),
    ("CHOP2_p20_t42",    ChoppinessIndexStrategy(20, 42.0, S)),
    ("CHOP2_p10_t40",    ChoppinessIndexStrategy(10, 40.0, S)),
    ("CHOP2_p25_t40",    ChoppinessIndexStrategy(25, 40.0, S)),
    ("CHOP2_p14_t38b",   ChoppinessIndexStrategy(14, 38.2, S)),
    ("CHOP2_p14_t50b",   ChoppinessIndexStrategy(14, 50.0, S)),
    ("CHOP2_p18_t42",    ChoppinessIndexStrategy(18, 42.0, S)),
    ("CHOP2_p12_t38",    ChoppinessIndexStrategy(12, 38.2, S)),
    ("CHOP2_p20_t50b",   ChoppinessIndexStrategy(20, 50.0, S)),

    # ── PPO + HeikinAshi extras (25) ──────────────────────────────────────────
    ("PPO2_f5_s15_t004",     PriceOscillatorStrategy(5,  15, 0.004, S)),
    ("PPO2_f10_s20_t004",    PriceOscillatorStrategy(10, 20, 0.004, S)),
    ("PPO2_f8_s18_t003",     PriceOscillatorStrategy(8,  18, 0.003, S)),
    ("PPO2_f6_s16_t003",     PriceOscillatorStrategy(6,  16, 0.003, S)),
    ("PPO2_f10_s22_t004",    PriceOscillatorStrategy(10, 22, 0.004, S)),
    ("PPO2_f7_s20_t004",     PriceOscillatorStrategy(7,  20, 0.004, S)),
    ("PPO2_f5_s12_t003",     PriceOscillatorStrategy(5,  12, 0.003, S)),
    ("PPO2_f10_s20_t004h",   PriceOscillatorStrategy(10, 20, 0.004, MAX_STAKE_USD)),
    ("PPO2_f10_s20_t004lo",  PriceOscillatorStrategy(10, 20, 0.004, MIN_STAKE_USD)),
    ("PPO2_f12_s24_t004",    PriceOscillatorStrategy(12, 24, 0.004, S)),
    ("PPO2_f4_s14_t003",     PriceOscillatorStrategy(4,  14, 0.003, S)),
    ("PPO2_f8_s22_t005",     PriceOscillatorStrategy(8,  22, 0.005, S)),
    ("PPO2_f10_s20_t003",    PriceOscillatorStrategy(10, 20, 0.003, S)),
    ("PPO2_f5_s20_t003",     PriceOscillatorStrategy(5,  20, 0.003, S)),
    ("PPO2_f11_s25_t004",    PriceOscillatorStrategy(11, 25, 0.004, S)),
    ("HA2_n2",    HeikinAshiLikeStrategy(2, S)),
    ("HA2_n3",    HeikinAshiLikeStrategy(3, S)),
    ("HA2_n4",    HeikinAshiLikeStrategy(4, S)),
    ("HA2_n5",    HeikinAshiLikeStrategy(5, S)),
    ("HA2_n6",    HeikinAshiLikeStrategy(6, S)),
    ("HA2_n2h",   HeikinAshiLikeStrategy(2, MAX_STAKE_USD)),
    ("HA2_n4h",   HeikinAshiLikeStrategy(4, MAX_STAKE_USD)),
    ("HA2_n3lo",  HeikinAshiLikeStrategy(3, MIN_STAKE_USD)),
    ("HA2_n5lo",  HeikinAshiLikeStrategy(5, MIN_STAKE_USD)),
    ("HA2_n7",    HeikinAshiLikeStrategy(7, S)),

    # ── MACD extras (25) ──────────────────────────────────────────────────────
    ("MACD2_f5_s15_sg5",    MACDLikeStrategy(5,  15, 5, S)),
    ("MACD2_f8_s18_sg7",    MACDLikeStrategy(8,  18, 7, S)),
    ("MACD2_f10_s20_sg6",   MACDLikeStrategy(10, 20, 6, S)),
    ("MACD2_f6_s14_sg4",    MACDLikeStrategy(6,  14, 4, S)),
    ("MACD2_f12_s24_sg8",   MACDLikeStrategy(12, 24, 8, S)),
    ("MACD2_f7_s16_sg6",    MACDLikeStrategy(7,  16, 6, S)),
    ("MACD2_f4_s14_sg4",    MACDLikeStrategy(4,  14, 4, S)),
    ("MACD2_f12_s26_sg9b",  MACDLikeStrategy(12, 26, 9, S)),
    ("MACD2_f10_s22_sg8",   MACDLikeStrategy(10, 22, 8, S)),
    ("MACD2_f8_s20_sg7",    MACDLikeStrategy(8,  20, 7, S)),
    ("MACD2_f5_s12_sg4",    MACDLikeStrategy(5,  12, 4, S)),
    ("MACD2_f9_s20_sg7",    MACDLikeStrategy(9,  20, 7, S)),
    ("MACD2_f6_s16_sg5",    MACDLikeStrategy(6,  16, 5, S)),
    ("MACD2_f11_s22_sg7",   MACDLikeStrategy(11, 22, 7, S)),
    ("MACD2_f3_m8_sg3",     MACDLikeStrategy(3,   8, 3, S)),
    ("MACD2_f12_s26_sg9h",  MACDLikeStrategy(12, 26, 9, MAX_STAKE_USD)),
    ("MACD2_f12_s26_sg9lo", MACDLikeStrategy(12, 26, 9, MIN_STAKE_USD)),
    ("MACD2_f7_s20_sg6",    MACDLikeStrategy(7,  20, 6, S)),
    ("MACD2_f10_s24_sg8",   MACDLikeStrategy(10, 24, 8, S)),
    ("MACD2_f8_s16_sg5",    MACDLikeStrategy(8,  16, 5, S)),
    ("MACD2_f12_s26_sg10",  MACDLikeStrategy(12, 26, 10, S)),
    ("MACD2_f6_s18_sg6",    MACDLikeStrategy(6,  18, 6, S)),
    ("MACD2_f9_s18_sg6",    MACDLikeStrategy(9,  18, 6, S)),
    ("MACD2_f10_s20_sg5",   MACDLikeStrategy(10, 20, 5, S)),
    ("MACD2_f12_s22_sg7",   MACDLikeStrategy(12, 22, 7, S)),

    # ── DonchianMidline + TrendlineBreak extras (25) ──────────────────────────
    ("DCM2_p10",     DonchianMidlineStrategy(10, S)),
    ("DCM2_p15",     DonchianMidlineStrategy(15, S)),
    ("DCM2_p20",     DonchianMidlineStrategy(20, S)),
    ("DCM2_p25",     DonchianMidlineStrategy(25, S)),
    ("DCM2_p8",      DonchianMidlineStrategy(8,  S)),
    ("DCM2_p6",      DonchianMidlineStrategy(6,  S)),
    ("DCM2_p12",     DonchianMidlineStrategy(12, S)),
    ("DCM2_p18",     DonchianMidlineStrategy(18, S)),
    ("DCM2_p30",     DonchianMidlineStrategy(30, S)),
    ("DCM2_p14",     DonchianMidlineStrategy(14, S)),
    ("DCM2_p10h",    DonchianMidlineStrategy(10, MAX_STAKE_USD)),
    ("DCM2_p20lo",   DonchianMidlineStrategy(20, MIN_STAKE_USD)),
    ("TLB2_n2_b005",    TrendlineBreakStrategy(2, 0.005, S)),
    ("TLB2_n3_b006",    TrendlineBreakStrategy(3, 0.006, S)),
    ("TLB2_n4_b007",    TrendlineBreakStrategy(4, 0.007, S)),
    ("TLB2_n3_b009",    TrendlineBreakStrategy(3, 0.009, S)),
    ("TLB2_n2_b007",    TrendlineBreakStrategy(2, 0.007, S)),
    ("TLB2_n5_b006",    TrendlineBreakStrategy(5, 0.006, S)),
    ("TLB2_n3_b004",    TrendlineBreakStrategy(3, 0.004, S)),
    ("TLB2_n4_b009",    TrendlineBreakStrategy(4, 0.009, S)),
    ("TLB2_n2_b009",    TrendlineBreakStrategy(2, 0.009, S)),
    ("TLB2_n3_b011",    TrendlineBreakStrategy(3, 0.011, S)),
    ("TLB2_n4_b004",    TrendlineBreakStrategy(4, 0.004, S)),
    ("TLB2_n5_b009",    TrendlineBreakStrategy(5, 0.009, S)),
    ("TLB2_n2_b011",    TrendlineBreakStrategy(2, 0.011, S)),

    # ── AMA + CD + SD + VPC relleno EXTRA7 (25) ──────────────────────────────
    ("AMA3_er10_f2_s30_t004",   AdaptiveMovingAverageStrategy(10, 2, 30, 0.004, S)),
    ("AMA3_er12_f2_s28_t003",   AdaptiveMovingAverageStrategy(12, 2, 28, 0.003, S)),
    ("AMA3_er8_f2_28_t004",     AdaptiveMovingAverageStrategy(8,  2, 28, 0.004, S)),
    ("AMA3_er10_f2_s32_t003",   AdaptiveMovingAverageStrategy(10, 2, 32, 0.003, S)),
    ("AMA3_er16_f2_s30_t003",   AdaptiveMovingAverageStrategy(16, 2, 30, 0.003, S)),
    ("CD3_w10_d016",   CumulativeDeltaStrategy(10, 0.016, S)),
    ("CD3_w12_d018",   CumulativeDeltaStrategy(12, 0.018, S)),
    ("CD3_w15_d022",   CumulativeDeltaStrategy(15, 0.022, S)),
    ("CD3_w8_d018",    CumulativeDeltaStrategy(8,  0.018, S)),
    ("CD3_w20_d018",   CumulativeDeltaStrategy(20, 0.018, S)),
    ("SD2_p10_m24",    SpreadDivergenceStrategy(10, 2.4, S)),
    ("SD2_p10_m26",    SpreadDivergenceStrategy(10, 2.6, S)),
    ("SD2_p12_m20",    SpreadDivergenceStrategy(12, 2.0, S)),
    ("SD2_p8_m22",     SpreadDivergenceStrategy(8,  2.2, S)),
    ("SD2_p15_m22",    SpreadDivergenceStrategy(15, 2.2, S)),
    ("VPC2_m008_m_s18",    VolumePriceConfirmStrategy(0.008, 1.8, S)),
    ("VPC2_m010_m_s25",    VolumePriceConfirmStrategy(0.010, 2.5, S)),
    ("VPC2_m012_m_s18",    VolumePriceConfirmStrategy(0.012, 1.8, S)),
    ("VPC2_m015_m_s25",    VolumePriceConfirmStrategy(0.015, 2.5, S)),
    ("VPC2_m006_m_s20",    VolumePriceConfirmStrategy(0.006, 2.0, S)),
    ("PR3_n3_m008",    ProbabilisticReversalStrategy(3, 0.008, S)),
    ("PR3_n4_m008",    ProbabilisticReversalStrategy(4, 0.008, S)),
    ("PR3_n5_m010",    ProbabilisticReversalStrategy(5, 0.010, S)),
    ("PR3_n6_m008",    ProbabilisticReversalStrategy(6, 0.008, S)),
    ("PR3_n7_m008",    ProbabilisticReversalStrategy(7, 0.008, S)),
    ("PR3_n8_m008",    ProbabilisticReversalStrategy(8, 0.008, S)),
    ("PR3_n9_m008",    ProbabilisticReversalStrategy(9, 0.008, S)),
    ("PR3_n4_m006",    ProbabilisticReversalStrategy(4, 0.006, S)),
    ("PR3_n5_m006",    ProbabilisticReversalStrategy(5, 0.006, S)),
    ("PR3_n6_m006",    ProbabilisticReversalStrategy(6, 0.006, S)),
    ("PR3_n7_m006",    ProbabilisticReversalStrategy(7, 0.006, S)),
    ("PR3_n4_m012",    ProbabilisticReversalStrategy(4, 0.012, S)),
    ("PR3_n5_m012",    ProbabilisticReversalStrategy(5, 0.012, S)),
    ("PR3_n6_m012",    ProbabilisticReversalStrategy(6, 0.012, S)),
    ("PR3_n7_m012",    ProbabilisticReversalStrategy(7, 0.012, S)),
]


# ══════════════════════════════════════════════════════════════════════════════
#  NUEVAS CLASES DE ESTRATEGIAS — EXTRA8 (10 familias conceptualmente distintas)
# ══════════════════════════════════════════════════════════════════════════════

class StochasticStrategy:
    """
    Oscilador estocástico K/D simplificado.
    K = (cierre - min_n) / (max_n - min_n) * 100
    D = media de K de los últimos d periodos
    Opera sobrecompra/sobreventa o cruce K>D.
    """
    def __init__(self, k_period=14, d_period=3, ob=80, os=20,
                 mode='reversal', stake=3.0, suffix=""):
        self.k_period = k_period
        self.d_period = d_period
        self.ob = ob   # overbought
        self.os = os   # oversold
        self.mode = mode   # 'reversal' o 'trend'
        self.stake = stake
        self.suffix = suffix

    def _stoch_k(self, prices, n):
        if len(prices) < n: return None
        window = prices[-n:]
        lo, hi = min(window), max(window)
        if hi == lo: return 50.0
        return (prices[-1] - lo) / (hi - lo) * 100

    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.k_period + self.d_period: return None
        ks = []
        for i in range(self.d_period):
            k = self._stoch_k(prices[:-(i) or len(prices)], self.k_period)
            if k is None: return None
            ks.append(k)
        k_now = ks[0]
        d_now = sum(ks) / len(ks)
        if self.mode == 'reversal':
            if k_now < self.os and d_now < self.os:
                return ('UP', -1, self.stake)
            elif k_now > self.ob and d_now > self.ob:
                return ('DOWN', -1, self.stake)
        else:  # trend: cruce K>D como señal
            if k_now > d_now and k_now > 50:
                return ('UP', -1, self.stake)
            elif k_now < d_now and k_now < 50:
                return ('DOWN', -1, self.stake)
        return None

    def get_trail_pct(self): return 0.04


class LinearRegressionSlopeStrategy:
    """
    Calcula la pendiente de la regresión lineal sobre N periodos.
    Un pendiente normalizada > umbral indica tendencia fuerte.
    Filtra por coherencia: pendiente de corto y largo plazo deben coincidir.
    """
    def __init__(self, period_fast=8, period_slow=20,
                 slope_thr=0.0003, stake=3.0, suffix=""):
        self.period_fast = period_fast
        self.period_slow = period_slow
        self.slope_thr = slope_thr
        self.stake = stake
        self.suffix = suffix

    def _lin_slope(self, prices, n):
        if len(prices) < n: return None
        seg = prices[-n:]
        x = list(range(n))
        mx = sum(x) / n
        my = sum(seg) / n
        num = sum((x[i] - mx) * (seg[i] - my) for i in range(n))
        den = sum((x[i] - mx)**2 for i in range(n))
        return num / den if den > 0 else 0.0

    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.period_slow + 2: return None
        s_fast = self._lin_slope(prices, self.period_fast)
        s_slow = self._lin_slope(prices, self.period_slow)
        if s_fast is None or s_slow is None: return None
        # Ambas pendientes deben coincidir en dirección y superar umbral
        if abs(s_fast) < self.slope_thr or abs(s_slow) < self.slope_thr: return None
        if (s_fast > 0) != (s_slow > 0): return None
        # Stake adaptativo por fuerza de pendiente
        strength = min(abs(s_fast) / (self.slope_thr * 3), 1.5)
        stake = min(self.stake * strength, MAX_STAKE_USD)
        if s_fast > 0:
            return ('UP', -1, stake)
        else:
            return ('DOWN', -1, stake)

    def get_trail_pct(self): return 0.04


class VWAPLikeStrategy:
    """
    VWAP simplificado: precio ponderado por número de tick.
    Cada tick tiene el mismo peso, así que VWAP = media simple.
    Opera cuando el precio actual está alejado del VWAP en X%.
    """
    def __init__(self, period=20, dev_thr=0.008,
                 mode='reversion', stake=3.0, suffix=""):
        self.period = period
        self.dev_thr = dev_thr
        self.mode = mode   # 'reversion' o 'trend'
        self.stake = stake
        self.suffix = suffix

    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.period + 1: return None
        vwap = sum(prices[-self.period:]) / self.period
        p_now = prices[-1]
        if vwap == 0: return None
        dev = (p_now - vwap) / vwap
        if abs(dev) < self.dev_thr: return None
        if self.mode == 'reversion':
            if dev > 0:
                return ('DOWN', -1, self.stake)
            else:
                return ('UP', -1, self.stake)
        else:  # trend
            if dev > 0:
                return ('UP', -1, self.stake)
            else:
                return ('DOWN', -1, self.stake)

    def get_trail_pct(self): return 0.04


class MomentumDecayStrategy:
    """
    Detecta cuando el momentum reciente es menor que el momentum pasado
    (momentum en deceleración = posible reversión).
    """
    def __init__(self, k_recent=5, k_past=15,
                 decay_ratio=0.4, min_past_mom=0.008, stake=3.0, suffix=""):
        self.k_recent = k_recent
        self.k_past = k_past
        self.decay_ratio = decay_ratio  # mom_recent / mom_past < ratio → decay
        self.min_past_mom = min_past_mom
        self.stake = stake
        self.suffix = suffix

    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.k_past + 2: return None
        mom_past = abs(prices[-self.k_past] - prices[-(self.k_past + 1)])
        mom_rec = abs(prices[-1] - prices[-self.k_recent - 1])
        if mom_past < self.min_past_mom: return None
        if mom_past == 0: return None
        ratio = mom_rec / mom_past
        if ratio > self.decay_ratio: return None  # no hay decay
        # Hay decay: operar reversión en contra del momentum pasado
        past_dir = prices[-self.k_past] - prices[-(self.k_past + 1)]
        if past_dir > 0:
            return ('DOWN', -1, self.stake)
        else:
            return ('UP', -1, self.stake)

    def get_trail_pct(self): return 0.035


class HighLowMidpointStrategy:
    """
    Opera cuando el precio cruza el midpoint (high+low)/2 del rango reciente.
    Tendencia: si cruza hacia arriba → UP; hacia abajo → DOWN.
    Filtro: el cruce debe ser confirmado por el momentum.
    """
    def __init__(self, lookback=15, cross_margin=0.003,
                 mom_confirm=0.005, stake=3.0, suffix=""):
        self.lookback = lookback
        self.cross_margin = cross_margin
        self.mom_confirm = mom_confirm
        self.stake = stake
        self.suffix = suffix

    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.lookback + 3: return None
        window = prices[-(self.lookback + 2):-2]
        midpoint = (max(window) + min(window)) / 2
        prev_price = prices[-3]
        curr_price = prices[-1]
        if midpoint == 0: return None
        # Cruce alcista: antes estaba por debajo, ahora por encima
        cross_up = prev_price < midpoint and curr_price > midpoint + self.cross_margin
        cross_dn = prev_price > midpoint and curr_price < midpoint - self.cross_margin
        mom = curr_price - prices[-6] if len(prices) >= 6 else 0
        if cross_up and mom > self.mom_confirm:
            return ('UP', -1, self.stake)
        elif cross_dn and mom < -self.mom_confirm:
            return ('DOWN', -1, self.stake)
        return None

    def get_trail_pct(self): return 0.04


class AdaptiveVolatilityStrategy:
    """
    Adapta la señal al régimen de volatilidad actual.
    En baja volatilidad: usa señal de reversión.
    En alta volatilidad: sigue el momentum.
    """
    def __init__(self, vol_period=10, vol_thr=0.006,
                 mom_k=12, mom_thr=0.007, stake=3.0, suffix=""):
        self.vol_period = vol_period
        self.vol_thr = vol_thr
        self.mom_k = mom_k
        self.mom_thr = mom_thr
        self.stake = stake
        self.suffix = suffix

    def _vol(self, prices, n):
        if len(prices) < n + 1: return 0.0
        diffs = [abs(prices[i+1] - prices[i]) for i in range(-n, -1)]
        return sum(diffs) / len(diffs) if diffs else 0.0

    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.vol_period + self.mom_k + 2: return None
        vol_now = self._vol(prices, self.vol_period)
        if len(prices) < self.mom_k + 1: return None
        mom = prices[-1] - prices[-self.mom_k - 1]
        if abs(mom) < self.mom_thr: return None
        mom_dir = 'UP' if mom > 0 else 'DOWN'
        if vol_now < self.vol_thr:
            # Baja volatilidad: reversión
            return ('DOWN' if mom_dir == 'UP' else 'UP', -1, self.stake)
        else:
            # Alta volatilidad: tendencia
            return (mom_dir, -1, self.stake)

    def get_trail_pct(self): return 0.045


class TripleMomentumConfirmStrategy:
    """
    Tres ventanas de momentum (corta/media/larga) deben estar alineadas.
    Más restrictivo que DualMom — requiere triple alineación + slope.
    """
    def __init__(self, k1=5, k2=12, k3=20,
                 thr1=0.004, thr2=0.007, thr3=0.010,
                 slope_min=0.0001, stake=3.0, suffix=""):
        self.k1 = k1; self.k2 = k2; self.k3 = k3
        self.thr1 = thr1; self.thr2 = thr2; self.thr3 = thr3
        self.slope_min = slope_min
        self.stake = stake
        self.suffix = suffix

    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.k3 + 2: return None
        m1 = prices[-1] - prices[-self.k1 - 1]
        m2 = prices[-1] - prices[-self.k2 - 1]
        m3 = prices[-1] - prices[-self.k3 - 1]
        if abs(m1) < self.thr1 or abs(m2) < self.thr2 or abs(m3) < self.thr3:
            return None
        d1 = 'UP' if m1 > 0 else 'DOWN'
        d2 = 'UP' if m2 > 0 else 'DOWN'
        d3 = 'UP' if m3 > 0 else 'DOWN'
        if not (d1 == d2 == d3): return None
        s = feat.get('slope_early', 0)
        if abs(s) < self.slope_min: return None
        if ('UP' if s > 0 else 'DOWN') != d1: return None
        # Stake adaptativo
        strength = min((abs(m1)/self.thr1 + abs(m2)/self.thr2 + abs(m3)/self.thr3) / 3, 2.0)
        stake = min(self.stake * (0.7 + 0.3 * strength), MAX_STAKE_USD)
        return (d1, -1, stake)

    def get_trail_pct(self): return 0.045


class MeanReversionZBandStrategy:
    """
    Opera reversión al mean usando bandas de zscore dinámicas.
    Adaptativo: el umbral de entrada se ajusta según la volatilidad reciente.
    """
    def __init__(self, period=20, z_entry=1.5, z_max=4.0,
                 vol_adapt=True, stake=3.0, suffix=""):
        self.period = period
        self.z_entry = z_entry
        self.z_max = z_max
        self.vol_adapt = vol_adapt
        self.stake = stake
        self.suffix = suffix

    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.period + 2: return None
        window = prices[-self.period:]
        mu = sum(window) / len(window)
        std = (sum((p - mu)**2 for p in window) / len(window))**0.5
        if std < 1e-9: return None
        z = (prices[-1] - mu) / std
        if abs(z) < self.z_entry or abs(z) > self.z_max: return None
        # Confirmar que el slope no va contra la reversión
        s = feat.get('slope_early', 0)
        if z > 0:
            if s > 0.0003: return None   # slope alcista cuando precio está alto → no revertir
            return ('DOWN', -1, self.stake * min(abs(z) / self.z_entry, 1.4))
        else:
            if s < -0.0003: return None
            return ('UP', -1, self.stake * min(abs(z) / self.z_entry, 1.4))

    def get_trail_pct(self): return 0.035


class SupportResistanceStrategy:
    """
    Detecta niveles de soporte/resistencia como máximos/mínimos locales recurrentes.
    Opera rebote desde S/R o ruptura de S/R con confirmación.
    """
    def __init__(self, lookback=25, tolerance=0.006,
                 mode='bounce', mom_confirm=0.005, stake=3.0, suffix=""):
        self.lookback = lookback
        self.tolerance = tolerance
        self.mode = mode   # 'bounce' o 'breakout'
        self.mom_confirm = mom_confirm
        self.stake = stake
        self.suffix = suffix

    def _find_levels(self, prices, n):
        """Devuelve (resistencia, soporte) aproximados de los últimos n ticks."""
        window = prices[-n:]
        # Resistencia: máximo; soporte: mínimo
        return max(window), min(window)

    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.lookback + 5: return None
        resistance, support = self._find_levels(prices[:-3], self.lookback)
        p_now = prices[-1]
        mom = p_now - prices[-6] if len(prices) >= 6 else 0
        if self.mode == 'bounce':
            near_support = abs(p_now - support) / max(support, 1e-9) < self.tolerance
            near_resist = abs(p_now - resistance) / max(resistance, 1e-9) < self.tolerance
            if near_support and mom > self.mom_confirm:
                return ('UP', -1, self.stake)
            elif near_resist and mom < -self.mom_confirm:
                return ('DOWN', -1, self.stake)
        else:  # breakout
            breakout_up = p_now > resistance * (1 + self.tolerance) and mom > self.mom_confirm
            breakout_dn = p_now < support * (1 - self.tolerance) and mom < -self.mom_confirm
            if breakout_up:
                return ('UP', -1, self.stake)
            elif breakout_dn:
                return ('DOWN', -1, self.stake)
        return None

    def get_trail_pct(self): return 0.045


class PriceEntropyStrategy:
    """
    Mide la "entropía" o aleatoriedad del precio reciente.
    Baja entropía → movimiento más predecible → operar tendencia.
    Alta entropía → movimiento caótico → no operar o reversión.
    """
    def __init__(self, period=15, entropy_max=0.95, mom_thr=0.006,
                 stake=3.0, suffix=""):
        self.period = period
        self.entropy_max = entropy_max  # solo opera si entropía < max
        self.mom_thr = mom_thr
        self.stake = stake
        self.suffix = suffix

    def _approx_entropy(self, prices, n):
        """Entropía aproximada: proporción de ups vs downs en los últimos n ticks."""
        if len(prices) < n + 1: return 1.0
        diffs = [1 if prices[i+1] > prices[i] else 0
                 for i in range(-n, -1)]
        if not diffs: return 1.0
        p_up = sum(diffs) / len(diffs)
        if p_up == 0 or p_up == 1: return 0.0  # máx tendencia = mín entropía
        # Shannon entropy normalizada
        p_dn = 1 - p_up
        ent = -(p_up * (p_up + 1e-9)**0 + p_dn * (p_dn + 1e-9)**0)  # simplificado
        # Retornar distancia al 50%: 0=máx tendencia, 0.5=máx entropía
        return abs(p_up - 0.5) * 2  # 0=aleatorio, 1=tendencia pura (invertimos)

    def decide(self, feat, ph):
        prices = [t['up'] for t in ph]
        if len(prices) < self.period + 2: return None
        # Entropía: aquí usamos pct_up como proxy (más fácil)
        pct = feat.get('pct_up_moves_full', 0.5)
        # Baja entropía = pct alejado del 50%
        tendency = abs(pct - 0.5) * 2  # 0=aleatorio, 1=pura tendencia
        if tendency < (1 - self.entropy_max): return None  # demasiado aleatorio
        m = prices[-1] - prices[-self.period - 1]
        if abs(m) < self.mom_thr: return None
        # Operar en dirección del trend
        if m > 0 and pct > 0.5:
            return ('UP', -1, self.stake * (0.8 + tendency * 0.5))
        elif m < 0 and pct < 0.5:
            return ('DOWN', -1, self.stake * (0.8 + tendency * 0.5))
        return None

    def get_trail_pct(self): return 0.04


# Constante para facilitar la creación de instancias
S = BASE_STAKE_USD
EXTRA8_STRATEGIES: List[Tuple[str, Any]] = [

    # ── Familia 216: StochasticStrategy (60 instancias) ──────────────────────
    ("STOCH_k14_d3_rev",     StochasticStrategy(14, 3, 80, 20, 'reversal', S)),
    ("STOCH_k14_d3_trnd",    StochasticStrategy(14, 3, 80, 20, 'trend',    S)),
    ("STOCH_k9_d3_rev",      StochasticStrategy( 9, 3, 75, 25, 'reversal', S)),
    ("STOCH_k9_d3_trnd",     StochasticStrategy( 9, 3, 75, 25, 'trend',    S)),
    ("STOCH_k5_d3_rev",      StochasticStrategy( 5, 3, 80, 20, 'reversal', S)),
    ("STOCH_k5_d3_trnd",     StochasticStrategy( 5, 3, 80, 20, 'trend',    S)),
    ("STOCH_k20_d3_rev",     StochasticStrategy(20, 3, 80, 20, 'reversal', S)),
    ("STOCH_k20_d3_trnd",    StochasticStrategy(20, 3, 80, 20, 'trend',    S)),
    ("STOCH_k14_d5_rev",     StochasticStrategy(14, 5, 80, 20, 'reversal', S)),
    ("STOCH_k14_d5_trnd",    StochasticStrategy(14, 5, 80, 20, 'trend',    S)),
    ("STOCH_k7_d3_rev",      StochasticStrategy( 7, 3, 78, 22, 'reversal', S)),
    ("STOCH_k7_d3_trnd",     StochasticStrategy( 7, 3, 78, 22, 'trend',    S)),
    ("STOCH_k12_d3_rev",     StochasticStrategy(12, 3, 80, 20, 'reversal', S)),
    ("STOCH_k12_d4_trnd",    StochasticStrategy(12, 4, 75, 25, 'trend',    S)),
    ("STOCH_k14_d3_ob85",    StochasticStrategy(14, 3, 85, 15, 'reversal', S)),
    ("STOCH_k14_d3_ob75",    StochasticStrategy(14, 3, 75, 25, 'reversal', S)),
    ("STOCH_k14_d3_ob90",    StochasticStrategy(14, 3, 90, 10, 'reversal', S)),
    ("STOCH_k9_d5_rev",      StochasticStrategy( 9, 5, 80, 20, 'reversal', S)),
    ("STOCH_k5_d5_rev",      StochasticStrategy( 5, 5, 80, 20, 'reversal', S)),
    ("STOCH_k14_d3_rev_h",   StochasticStrategy(14, 3, 80, 20, 'reversal', MAX_STAKE_USD)),
    ("STOCH_k14_d3_rev_lo",  StochasticStrategy(14, 3, 80, 20, 'reversal', MIN_STAKE_USD)),
    ("STOCH_k10_d3_rev",     StochasticStrategy(10, 3, 80, 20, 'reversal', S)),
    ("STOCH_k10_d3_trnd",    StochasticStrategy(10, 3, 80, 20, 'trend',    S)),
    ("STOCH_k8_d3_rev",      StochasticStrategy( 8, 3, 78, 22, 'reversal', S)),
    ("STOCH_k8_d3_trnd",     StochasticStrategy( 8, 3, 78, 22, 'trend',    S)),
    ("STOCH_k14_d4_rev",     StochasticStrategy(14, 4, 80, 20, 'reversal', S)),
    ("STOCH_k14_d2_rev",     StochasticStrategy(14, 2, 80, 20, 'reversal', S)),
    ("STOCH_k6_d3_rev",      StochasticStrategy( 6, 3, 80, 20, 'reversal', S)),
    ("STOCH_k18_d3_rev",     StochasticStrategy(18, 3, 80, 20, 'reversal', S)),
    ("STOCH_k25_d3_rev",     StochasticStrategy(25, 3, 80, 20, 'reversal', S)),
    ("STOCH_k14_d3_t60",     StochasticStrategy(14, 3, 60, 40, 'reversal', S)),
    ("STOCH_k9_d3_t65",      StochasticStrategy( 9, 3, 65, 35, 'reversal', S)),
    ("STOCH_k14_d3_t70",     StochasticStrategy(14, 3, 70, 30, 'reversal', S)),
    ("STOCH_k7_d4_rev",      StochasticStrategy( 7, 4, 80, 20, 'reversal', S)),
    ("STOCH_k12_d2_rev",     StochasticStrategy(12, 2, 80, 20, 'reversal', S)),
    ("STOCH_k5_d2_rev",      StochasticStrategy( 5, 2, 80, 20, 'reversal', S)),
    ("STOCH_k14_d3_trnd_h",  StochasticStrategy(14, 3, 80, 20, 'trend', MAX_STAKE_USD)),
    ("STOCH_k14_d3_trnd_lo", StochasticStrategy(14, 3, 80, 20, 'trend', MIN_STAKE_USD)),
    ("STOCH_k16_d3_rev",     StochasticStrategy(16, 3, 80, 20, 'reversal', S)),
    ("STOCH_k16_d3_trnd",    StochasticStrategy(16, 3, 80, 20, 'trend',    S)),
    ("STOCH_k20_d5_rev",     StochasticStrategy(20, 5, 80, 20, 'reversal', S)),
    ("STOCH_k11_d3_rev",     StochasticStrategy(11, 3, 80, 20, 'reversal', S)),
    ("STOCH_k13_d3_rev",     StochasticStrategy(13, 3, 80, 20, 'reversal', S)),
    ("STOCH_k15_d3_rev",     StochasticStrategy(15, 3, 80, 20, 'reversal', S)),
    ("STOCH_k17_d3_rev",     StochasticStrategy(17, 3, 80, 20, 'reversal', S)),
    ("STOCH_k19_d3_rev",     StochasticStrategy(19, 3, 80, 20, 'reversal', S)),
    ("STOCH_k21_d3_rev",     StochasticStrategy(21, 3, 80, 20, 'reversal', S)),
    ("STOCH_k23_d3_rev",     StochasticStrategy(23, 3, 80, 20, 'reversal', S)),
    ("STOCH_k9_d4_rev",      StochasticStrategy( 9, 4, 80, 20, 'reversal', S)),
    ("STOCH_k9_d2_rev",      StochasticStrategy( 9, 2, 80, 20, 'reversal', S)),
    ("STOCH_k14_d3_ob88",    StochasticStrategy(14, 3, 88, 12, 'reversal', S)),
    ("STOCH_k14_d3_ob82",    StochasticStrategy(14, 3, 82, 18, 'reversal', S)),
    ("STOCH_k6_d4_trnd",     StochasticStrategy( 6, 4, 80, 20, 'trend',    S)),
    ("STOCH_k10_d4_trnd",    StochasticStrategy(10, 4, 80, 20, 'trend',    S)),
    ("STOCH_k14_d6_rev",     StochasticStrategy(14, 6, 80, 20, 'reversal', S)),
    ("STOCH_k14_d3_ob77",    StochasticStrategy(14, 3, 77, 23, 'reversal', S)),
    ("STOCH_k22_d3_rev",     StochasticStrategy(22, 3, 80, 20, 'reversal', S)),
    ("STOCH_k8_d4_rev",      StochasticStrategy( 8, 4, 80, 20, 'reversal', S)),
    ("STOCH_k4_d3_rev",      StochasticStrategy( 4, 3, 80, 20, 'reversal', S)),
    ("STOCH_k24_d3_rev",     StochasticStrategy(24, 3, 80, 20, 'reversal', S)),

    # ── Familia 217: LinearRegressionSlopeStrategy (60 instancias) ────────────
    ("LRS_f8_s20_t003",      LinearRegressionSlopeStrategy( 8, 20, 0.0003, S)),
    ("LRS_f5_s15_t002",      LinearRegressionSlopeStrategy( 5, 15, 0.0002, S)),
    ("LRS_f10_s25_t003",     LinearRegressionSlopeStrategy(10, 25, 0.0003, S)),
    ("LRS_f8_s20_t004",      LinearRegressionSlopeStrategy( 8, 20, 0.0004, S)),
    ("LRS_f5_s20_t003",      LinearRegressionSlopeStrategy( 5, 20, 0.0003, S)),
    ("LRS_f12_s25_t003",     LinearRegressionSlopeStrategy(12, 25, 0.0003, S)),
    ("LRS_f6_s18_t003",      LinearRegressionSlopeStrategy( 6, 18, 0.0003, S)),
    ("LRS_f8_s20_t002",      LinearRegressionSlopeStrategy( 8, 20, 0.0002, S)),
    ("LRS_f10_s20_t003",     LinearRegressionSlopeStrategy(10, 20, 0.0003, S)),
    ("LRS_f8_s20_t005",      LinearRegressionSlopeStrategy( 8, 20, 0.0005, S)),
    ("LRS_f8_s20_t003h",     LinearRegressionSlopeStrategy( 8, 20, 0.0003, MAX_STAKE_USD)),
    ("LRS_f8_s20_t003lo",    LinearRegressionSlopeStrategy( 8, 20, 0.0003, MIN_STAKE_USD)),
    ("LRS_f4_s12_t002",      LinearRegressionSlopeStrategy( 4, 12, 0.0002, S)),
    ("LRS_f15_s30_t004",     LinearRegressionSlopeStrategy(15, 30, 0.0004, S)),
    ("LRS_f7_s18_t003",      LinearRegressionSlopeStrategy( 7, 18, 0.0003, S)),
    ("LRS_f9_s20_t003",      LinearRegressionSlopeStrategy( 9, 20, 0.0003, S)),
    ("LRS_f8_s15_t003",      LinearRegressionSlopeStrategy( 8, 15, 0.0003, S)),
    ("LRS_f10_s22_t003",     LinearRegressionSlopeStrategy(10, 22, 0.0003, S)),
    ("LRS_f6_s15_t002",      LinearRegressionSlopeStrategy( 6, 15, 0.0002, S)),
    ("LRS_f8_s25_t003",      LinearRegressionSlopeStrategy( 8, 25, 0.0003, S)),
    ("LRS_f5_s10_t002",      LinearRegressionSlopeStrategy( 5, 10, 0.0002, S)),
    ("LRS_f12_s20_t003",     LinearRegressionSlopeStrategy(12, 20, 0.0003, S)),
    ("LRS_f8_s20_t006",      LinearRegressionSlopeStrategy( 8, 20, 0.0006, S)),
    ("LRS_f8_s20_t001",      LinearRegressionSlopeStrategy( 8, 20, 0.0001, S)),
    ("LRS_f3_s10_t002",      LinearRegressionSlopeStrategy( 3, 10, 0.0002, S)),
    ("LRS_f11_s22_t003",     LinearRegressionSlopeStrategy(11, 22, 0.0003, S)),
    ("LRS_f13_s25_t004",     LinearRegressionSlopeStrategy(13, 25, 0.0004, S)),
    ("LRS_f14_s28_t004",     LinearRegressionSlopeStrategy(14, 28, 0.0004, S)),
    ("LRS_f6_s20_t003",      LinearRegressionSlopeStrategy( 6, 20, 0.0003, S)),
    ("LRS_f7_s15_t003",      LinearRegressionSlopeStrategy( 7, 15, 0.0003, S)),
    ("LRS_f8_s18_t003",      LinearRegressionSlopeStrategy( 8, 18, 0.0003, S)),
    ("LRS_f9_s18_t003",      LinearRegressionSlopeStrategy( 9, 18, 0.0003, S)),
    ("LRS_f10_s18_t003",     LinearRegressionSlopeStrategy(10, 18, 0.0003, S)),
    ("LRS_f8_s22_t003",      LinearRegressionSlopeStrategy( 8, 22, 0.0003, S)),
    ("LRS_f5_s15_t003",      LinearRegressionSlopeStrategy( 5, 15, 0.0003, S)),
    ("LRS_f8_s20_t0025",     LinearRegressionSlopeStrategy( 8, 20, 0.00025, S)),
    ("LRS_f8_s20_t0035",     LinearRegressionSlopeStrategy( 8, 20, 0.00035, S)),
    ("LRS_f7_s20_t003",      LinearRegressionSlopeStrategy( 7, 20, 0.0003, S)),
    ("LRS_f9_s22_t003",      LinearRegressionSlopeStrategy( 9, 22, 0.0003, S)),
    ("LRS_f10_s20_t004",     LinearRegressionSlopeStrategy(10, 20, 0.0004, S)),
    ("LRS_f10_s20_t002",     LinearRegressionSlopeStrategy(10, 20, 0.0002, S)),
    ("LRS_f12_s22_t003",     LinearRegressionSlopeStrategy(12, 22, 0.0003, S)),
    ("LRS_f8_s30_t003",      LinearRegressionSlopeStrategy( 8, 30, 0.0003, S)),
    ("LRS_f8_s20_t007",      LinearRegressionSlopeStrategy( 8, 20, 0.0007, S)),
    ("LRS_f4_s15_t002",      LinearRegressionSlopeStrategy( 4, 15, 0.0002, S)),
    ("LRS_f16_s28_t004",     LinearRegressionSlopeStrategy(16, 28, 0.0004, S)),
    ("LRS_f8_s20_t0015",     LinearRegressionSlopeStrategy( 8, 20, 0.00015, S)),
    ("LRS_f3_s12_t002",      LinearRegressionSlopeStrategy( 3, 12, 0.0002, S)),
    ("LRS_f5_s12_t002",      LinearRegressionSlopeStrategy( 5, 12, 0.0002, S)),
    ("LRS_f8_s20_t0045",     LinearRegressionSlopeStrategy( 8, 20, 0.00045, S)),
    ("LRS_f18_s30_t004",     LinearRegressionSlopeStrategy(18, 30, 0.0004, S)),
    ("LRS_f5_s25_t003",      LinearRegressionSlopeStrategy( 5, 25, 0.0003, S)),
    ("LRS_f10_s15_t003",     LinearRegressionSlopeStrategy(10, 15, 0.0003, S)),
    ("LRS_f6_s12_t002",      LinearRegressionSlopeStrategy( 6, 12, 0.0002, S)),
    ("LRS_f14_s20_t004",     LinearRegressionSlopeStrategy(14, 20, 0.0004, S)),
    ("LRS_f8_s20_t008",      LinearRegressionSlopeStrategy( 8, 20, 0.0008, S)),
    ("LRS_f7_s14_t003",      LinearRegressionSlopeStrategy( 7, 14, 0.0003, S)),
    ("LRS_f9_s15_t003",      LinearRegressionSlopeStrategy( 9, 15, 0.0003, S)),
    ("LRS_f11_s20_t003",     LinearRegressionSlopeStrategy(11, 20, 0.0003, S)),
    ("LRS_f6_s22_t003",      LinearRegressionSlopeStrategy( 6, 22, 0.0003, S)),

    # ── Familia 218: VWAPLikeStrategy (50 instancias) ─────────────────────────
    ("VWAP_p20_d008_rev",    VWAPLikeStrategy(20, 0.008, 'reversion', S)),
    ("VWAP_p20_d008_trnd",   VWAPLikeStrategy(20, 0.008, 'trend',     S)),
    ("VWAP_p15_d008_rev",    VWAPLikeStrategy(15, 0.008, 'reversion', S)),
    ("VWAP_p15_d008_trnd",   VWAPLikeStrategy(15, 0.008, 'trend',     S)),
    ("VWAP_p10_d008_rev",    VWAPLikeStrategy(10, 0.008, 'reversion', S)),
    ("VWAP_p10_d008_trnd",   VWAPLikeStrategy(10, 0.008, 'trend',     S)),
    ("VWAP_p25_d008_rev",    VWAPLikeStrategy(25, 0.008, 'reversion', S)),
    ("VWAP_p25_d008_trnd",   VWAPLikeStrategy(25, 0.008, 'trend',     S)),
    ("VWAP_p20_d005_rev",    VWAPLikeStrategy(20, 0.005, 'reversion', S)),
    ("VWAP_p20_d010_rev",    VWAPLikeStrategy(20, 0.010, 'reversion', S)),
    ("VWAP_p20_d012_rev",    VWAPLikeStrategy(20, 0.012, 'reversion', S)),
    ("VWAP_p20_d015_rev",    VWAPLikeStrategy(20, 0.015, 'reversion', S)),
    ("VWAP_p20_d006_rev",    VWAPLikeStrategy(20, 0.006, 'reversion', S)),
    ("VWAP_p20_d004_rev",    VWAPLikeStrategy(20, 0.004, 'reversion', S)),
    ("VWAP_p30_d008_rev",    VWAPLikeStrategy(30, 0.008, 'reversion', S)),
    ("VWAP_p30_d008_trnd",   VWAPLikeStrategy(30, 0.008, 'trend',     S)),
    ("VWAP_p8_d006_rev",     VWAPLikeStrategy( 8, 0.006, 'reversion', S)),
    ("VWAP_p8_d006_trnd",    VWAPLikeStrategy( 8, 0.006, 'trend',     S)),
    ("VWAP_p20_d008_rev_h",  VWAPLikeStrategy(20, 0.008, 'reversion', MAX_STAKE_USD)),
    ("VWAP_p20_d008_rev_lo", VWAPLikeStrategy(20, 0.008, 'reversion', MIN_STAKE_USD)),
    ("VWAP_p12_d007_rev",    VWAPLikeStrategy(12, 0.007, 'reversion', S)),
    ("VWAP_p12_d007_trnd",   VWAPLikeStrategy(12, 0.007, 'trend',     S)),
    ("VWAP_p18_d009_rev",    VWAPLikeStrategy(18, 0.009, 'reversion', S)),
    ("VWAP_p18_d009_trnd",   VWAPLikeStrategy(18, 0.009, 'trend',     S)),
    ("VWAP_p20_d020_rev",    VWAPLikeStrategy(20, 0.020, 'reversion', S)),
    ("VWAP_p15_d005_rev",    VWAPLikeStrategy(15, 0.005, 'reversion', S)),
    ("VWAP_p15_d010_rev",    VWAPLikeStrategy(15, 0.010, 'reversion', S)),
    ("VWAP_p10_d005_rev",    VWAPLikeStrategy(10, 0.005, 'reversion', S)),
    ("VWAP_p10_d010_trnd",   VWAPLikeStrategy(10, 0.010, 'trend',     S)),
    ("VWAP_p20_d003_rev",    VWAPLikeStrategy(20, 0.003, 'reversion', S)),
    ("VWAP_p5_d008_rev",     VWAPLikeStrategy( 5, 0.008, 'reversion', S)),
    ("VWAP_p5_d005_trnd",    VWAPLikeStrategy( 5, 0.005, 'trend',     S)),
    ("VWAP_p35_d008_rev",    VWAPLikeStrategy(35, 0.008, 'reversion', S)),
    ("VWAP_p22_d008_rev",    VWAPLikeStrategy(22, 0.008, 'reversion', S)),
    ("VWAP_p6_d007_rev",     VWAPLikeStrategy( 6, 0.007, 'reversion', S)),
    ("VWAP_p14_d008_rev",    VWAPLikeStrategy(14, 0.008, 'reversion', S)),
    ("VWAP_p14_d008_trnd",   VWAPLikeStrategy(14, 0.008, 'trend',     S)),
    ("VWAP_p16_d008_rev",    VWAPLikeStrategy(16, 0.008, 'reversion', S)),
    ("VWAP_p16_d008_trnd",   VWAPLikeStrategy(16, 0.008, 'trend',     S)),
    ("VWAP_p20_d018_rev",    VWAPLikeStrategy(20, 0.018, 'reversion', S)),
    ("VWAP_p7_d006_rev",     VWAPLikeStrategy( 7, 0.006, 'reversion', S)),
    ("VWAP_p9_d007_rev",     VWAPLikeStrategy( 9, 0.007, 'reversion', S)),
    ("VWAP_p11_d007_rev",    VWAPLikeStrategy(11, 0.007, 'reversion', S)),
    ("VWAP_p13_d008_rev",    VWAPLikeStrategy(13, 0.008, 'reversion', S)),
    ("VWAP_p24_d008_rev",    VWAPLikeStrategy(24, 0.008, 'reversion', S)),
    ("VWAP_p28_d009_rev",    VWAPLikeStrategy(28, 0.009, 'reversion', S)),
    ("VWAP_p20_d025_rev",    VWAPLikeStrategy(20, 0.025, 'reversion', S)),
    ("VWAP_p15_d015_rev",    VWAPLikeStrategy(15, 0.015, 'reversion', S)),
    ("VWAP_p10_d015_rev",    VWAPLikeStrategy(10, 0.015, 'reversion', S)),
    ("VWAP_p20_d030_rev",    VWAPLikeStrategy(20, 0.030, 'reversion', S)),

    # ── Familia 219: MomentumDecayStrategy (60 instancias) ────────────────────
    ("MDEC_r5_p15_dr04",     MomentumDecayStrategy( 5, 15, 0.40, 0.008, S)),
    ("MDEC_r5_p15_dr06",     MomentumDecayStrategy( 5, 15, 0.60, 0.008, S)),
    ("MDEC_r5_p15_dr03",     MomentumDecayStrategy( 5, 15, 0.30, 0.010, S)),
    ("MDEC_r3_p12_dr04",     MomentumDecayStrategy( 3, 12, 0.40, 0.008, S)),
    ("MDEC_r3_p12_dr05",     MomentumDecayStrategy( 3, 12, 0.50, 0.008, S)),
    ("MDEC_r5_p20_dr04",     MomentumDecayStrategy( 5, 20, 0.40, 0.008, S)),
    ("MDEC_r7_p20_dr04",     MomentumDecayStrategy( 7, 20, 0.40, 0.010, S)),
    ("MDEC_r5_p10_dr04",     MomentumDecayStrategy( 5, 10, 0.40, 0.006, S)),
    ("MDEC_r4_p15_dr04",     MomentumDecayStrategy( 4, 15, 0.40, 0.008, S)),
    ("MDEC_r6_p18_dr04",     MomentumDecayStrategy( 6, 18, 0.40, 0.009, S)),
    ("MDEC_r5_p15_dr04_h",   MomentumDecayStrategy( 5, 15, 0.40, 0.008, MAX_STAKE_USD)),
    ("MDEC_r5_p15_dr04_lo",  MomentumDecayStrategy( 5, 15, 0.40, 0.008, MIN_STAKE_USD)),
    ("MDEC_r3_p10_dr04",     MomentumDecayStrategy( 3, 10, 0.40, 0.007, S)),
    ("MDEC_r5_p12_dr04",     MomentumDecayStrategy( 5, 12, 0.40, 0.008, S)),
    ("MDEC_r5_p25_dr04",     MomentumDecayStrategy( 5, 25, 0.40, 0.009, S)),
    ("MDEC_r5_p15_dr02",     MomentumDecayStrategy( 5, 15, 0.20, 0.010, S)),
    ("MDEC_r8_p20_dr04",     MomentumDecayStrategy( 8, 20, 0.40, 0.010, S)),
    ("MDEC_r4_p12_dr03",     MomentumDecayStrategy( 4, 12, 0.30, 0.008, S)),
    ("MDEC_r5_p15_dr05",     MomentumDecayStrategy( 5, 15, 0.50, 0.008, S)),
    ("MDEC_r6_p15_dr04",     MomentumDecayStrategy( 6, 15, 0.40, 0.008, S)),
    ("MDEC_r5_p18_dr04",     MomentumDecayStrategy( 5, 18, 0.40, 0.009, S)),
    ("MDEC_r5_p15_dr07",     MomentumDecayStrategy( 5, 15, 0.70, 0.006, S)),
    ("MDEC_r3_p15_dr04",     MomentumDecayStrategy( 3, 15, 0.40, 0.008, S)),
    ("MDEC_r7_p15_dr04",     MomentumDecayStrategy( 7, 15, 0.40, 0.009, S)),
    ("MDEC_r5_p15_dr04b",    MomentumDecayStrategy( 5, 15, 0.40, 0.012, S)),
    ("MDEC_r5_p15_dr04c",    MomentumDecayStrategy( 5, 15, 0.40, 0.015, S)),
    ("MDEC_r4_p10_dr04",     MomentumDecayStrategy( 4, 10, 0.40, 0.007, S)),
    ("MDEC_r6_p20_dr04",     MomentumDecayStrategy( 6, 20, 0.40, 0.009, S)),
    ("MDEC_r5_p15_dr035",    MomentumDecayStrategy( 5, 15, 0.35, 0.008, S)),
    ("MDEC_r5_p15_dr045",    MomentumDecayStrategy( 5, 15, 0.45, 0.008, S)),
    ("MDEC_r9_p20_dr04",     MomentumDecayStrategy( 9, 20, 0.40, 0.010, S)),
    ("MDEC_r5_p30_dr04",     MomentumDecayStrategy( 5, 30, 0.40, 0.010, S)),
    ("MDEC_r3_p20_dr04",     MomentumDecayStrategy( 3, 20, 0.40, 0.008, S)),
    ("MDEC_r10_p20_dr04",    MomentumDecayStrategy(10, 20, 0.40, 0.010, S)),
    ("MDEC_r2_p10_dr04",     MomentumDecayStrategy( 2, 10, 0.40, 0.006, S)),
    ("MDEC_r5_p15_dr08",     MomentumDecayStrategy( 5, 15, 0.80, 0.005, S)),
    ("MDEC_r4_p20_dr04",     MomentumDecayStrategy( 4, 20, 0.40, 0.008, S)),
    ("MDEC_r5_p22_dr04",     MomentumDecayStrategy( 5, 22, 0.40, 0.009, S)),
    ("MDEC_r5_p14_dr04",     MomentumDecayStrategy( 5, 14, 0.40, 0.008, S)),
    ("MDEC_r5_p16_dr04",     MomentumDecayStrategy( 5, 16, 0.40, 0.008, S)),
    ("MDEC_r5_p15_dr025",    MomentumDecayStrategy( 5, 15, 0.25, 0.010, S)),
    ("MDEC_r5_p15_dr055",    MomentumDecayStrategy( 5, 15, 0.55, 0.007, S)),
    ("MDEC_r5_p15_dr065",    MomentumDecayStrategy( 5, 15, 0.65, 0.006, S)),
    ("MDEC_r6_p12_dr04",     MomentumDecayStrategy( 6, 12, 0.40, 0.008, S)),
    ("MDEC_r7_p12_dr04",     MomentumDecayStrategy( 7, 12, 0.40, 0.009, S)),
    ("MDEC_r5_p28_dr04",     MomentumDecayStrategy( 5, 28, 0.40, 0.010, S)),
    ("MDEC_r8_p15_dr04",     MomentumDecayStrategy( 8, 15, 0.40, 0.009, S)),
    ("MDEC_r3_p8_dr04",      MomentumDecayStrategy( 3,  8, 0.40, 0.006, S)),
    ("MDEC_r5_p15_dr075",    MomentumDecayStrategy( 5, 15, 0.75, 0.005, S)),
    ("MDEC_r4_p18_dr04",     MomentumDecayStrategy( 4, 18, 0.40, 0.009, S)),
    ("MDEC_r6_p10_dr04",     MomentumDecayStrategy( 6, 10, 0.40, 0.007, S)),
    ("MDEC_r5_p15_dr01",     MomentumDecayStrategy( 5, 15, 0.10, 0.012, S)),
    ("MDEC_r5_p11_dr04",     MomentumDecayStrategy( 5, 11, 0.40, 0.007, S)),
    ("MDEC_r5_p13_dr04",     MomentumDecayStrategy( 5, 13, 0.40, 0.008, S)),
    ("MDEC_r5_p17_dr04",     MomentumDecayStrategy( 5, 17, 0.40, 0.009, S)),
    ("MDEC_r5_p19_dr04",     MomentumDecayStrategy( 5, 19, 0.40, 0.009, S)),
    ("MDEC_r5_p21_dr04",     MomentumDecayStrategy( 5, 21, 0.40, 0.009, S)),
    ("MDEC_r5_p23_dr04",     MomentumDecayStrategy( 5, 23, 0.40, 0.009, S)),
    ("MDEC_r5_p15_dr04d",    MomentumDecayStrategy( 5, 15, 0.40, 0.020, S)),

    # ── Familia 220: HighLowMidpointStrategy (60 instancias) ──────────────────
    ("HLM_lb15_cm003_mc005",   HighLowMidpointStrategy(15, 0.003, 0.005, S)),
    ("HLM_lb15_cm003_mc008",   HighLowMidpointStrategy(15, 0.003, 0.008, S)),
    ("HLM_lb20_cm003_mc005",   HighLowMidpointStrategy(20, 0.003, 0.005, S)),
    ("HLM_lb20_cm003_mc008",   HighLowMidpointStrategy(20, 0.003, 0.008, S)),
    ("HLM_lb10_cm003_mc005",   HighLowMidpointStrategy(10, 0.003, 0.005, S)),
    ("HLM_lb10_cm003_mc008",   HighLowMidpointStrategy(10, 0.003, 0.008, S)),
    ("HLM_lb25_cm003_mc005",   HighLowMidpointStrategy(25, 0.003, 0.005, S)),
    ("HLM_lb25_cm005_mc008",   HighLowMidpointStrategy(25, 0.005, 0.008, S)),
    ("HLM_lb15_cm005_mc005",   HighLowMidpointStrategy(15, 0.005, 0.005, S)),
    ("HLM_lb15_cm002_mc005",   HighLowMidpointStrategy(15, 0.002, 0.005, S)),
    ("HLM_lb15_cm003_mc005_h", HighLowMidpointStrategy(15, 0.003, 0.005, MAX_STAKE_USD)),
    ("HLM_lb15_cm003_mc005_lo",HighLowMidpointStrategy(15, 0.003, 0.005, MIN_STAKE_USD)),
    ("HLM_lb8_cm003_mc005",    HighLowMidpointStrategy( 8, 0.003, 0.005, S)),
    ("HLM_lb8_cm003_mc008",    HighLowMidpointStrategy( 8, 0.003, 0.008, S)),
    ("HLM_lb30_cm003_mc005",   HighLowMidpointStrategy(30, 0.003, 0.005, S)),
    ("HLM_lb30_cm004_mc007",   HighLowMidpointStrategy(30, 0.004, 0.007, S)),
    ("HLM_lb15_cm004_mc006",   HighLowMidpointStrategy(15, 0.004, 0.006, S)),
    ("HLM_lb20_cm004_mc006",   HighLowMidpointStrategy(20, 0.004, 0.006, S)),
    ("HLM_lb15_cm006_mc010",   HighLowMidpointStrategy(15, 0.006, 0.010, S)),
    ("HLM_lb20_cm006_mc010",   HighLowMidpointStrategy(20, 0.006, 0.010, S)),
    ("HLM_lb12_cm003_mc005",   HighLowMidpointStrategy(12, 0.003, 0.005, S)),
    ("HLM_lb12_cm003_mc008",   HighLowMidpointStrategy(12, 0.003, 0.008, S)),
    ("HLM_lb18_cm003_mc006",   HighLowMidpointStrategy(18, 0.003, 0.006, S)),
    ("HLM_lb22_cm003_mc006",   HighLowMidpointStrategy(22, 0.003, 0.006, S)),
    ("HLM_lb6_cm003_mc004",    HighLowMidpointStrategy( 6, 0.003, 0.004, S)),
    ("HLM_lb15_cm003_mc010",   HighLowMidpointStrategy(15, 0.003, 0.010, S)),
    ("HLM_lb15_cm003_mc003",   HighLowMidpointStrategy(15, 0.003, 0.003, S)),
    ("HLM_lb20_cm002_mc005",   HighLowMidpointStrategy(20, 0.002, 0.005, S)),
    ("HLM_lb10_cm004_mc007",   HighLowMidpointStrategy(10, 0.004, 0.007, S)),
    ("HLM_lb15_cm007_mc010",   HighLowMidpointStrategy(15, 0.007, 0.010, S)),
    ("HLM_lb15_cm001_mc004",   HighLowMidpointStrategy(15, 0.001, 0.004, S)),
    ("HLM_lb35_cm003_mc005",   HighLowMidpointStrategy(35, 0.003, 0.005, S)),
    ("HLM_lb14_cm003_mc005",   HighLowMidpointStrategy(14, 0.003, 0.005, S)),
    ("HLM_lb16_cm003_mc005",   HighLowMidpointStrategy(16, 0.003, 0.005, S)),
    ("HLM_lb17_cm003_mc005",   HighLowMidpointStrategy(17, 0.003, 0.005, S)),
    ("HLM_lb19_cm003_mc005",   HighLowMidpointStrategy(19, 0.003, 0.005, S)),
    ("HLM_lb21_cm003_mc005",   HighLowMidpointStrategy(21, 0.003, 0.005, S)),
    ("HLM_lb23_cm003_mc005",   HighLowMidpointStrategy(23, 0.003, 0.005, S)),
    ("HLM_lb9_cm003_mc005",    HighLowMidpointStrategy( 9, 0.003, 0.005, S)),
    ("HLM_lb11_cm003_mc005",   HighLowMidpointStrategy(11, 0.003, 0.005, S)),
    ("HLM_lb13_cm003_mc005",   HighLowMidpointStrategy(13, 0.003, 0.005, S)),
    ("HLM_lb15_cm003_mc012",   HighLowMidpointStrategy(15, 0.003, 0.012, S)),
    ("HLM_lb15_cm003_mc015",   HighLowMidpointStrategy(15, 0.003, 0.015, S)),
    ("HLM_lb20_cm005_mc010",   HighLowMidpointStrategy(20, 0.005, 0.010, S)),
    ("HLM_lb25_cm002_mc004",   HighLowMidpointStrategy(25, 0.002, 0.004, S)),
    ("HLM_lb28_cm003_mc005",   HighLowMidpointStrategy(28, 0.003, 0.005, S)),
    ("HLM_lb7_cm003_mc005",    HighLowMidpointStrategy( 7, 0.003, 0.005, S)),
    ("HLM_lb5_cm002_mc004",    HighLowMidpointStrategy( 5, 0.002, 0.004, S)),
    ("HLM_lb15_cm008_mc012",   HighLowMidpointStrategy(15, 0.008, 0.012, S)),
    ("HLM_lb20_cm008_mc012",   HighLowMidpointStrategy(20, 0.008, 0.012, S)),
    ("HLM_lb10_cm002_mc004",   HighLowMidpointStrategy(10, 0.002, 0.004, S)),
    ("HLM_lb15_cm004_mc008",   HighLowMidpointStrategy(15, 0.004, 0.008, S)),
    ("HLM_lb24_cm003_mc006",   HighLowMidpointStrategy(24, 0.003, 0.006, S)),
    ("HLM_lb26_cm003_mc006",   HighLowMidpointStrategy(26, 0.003, 0.006, S)),
    ("HLM_lb15_cm003_mc020",   HighLowMidpointStrategy(15, 0.003, 0.020, S)),
    ("HLM_lb15_cm010_mc015",   HighLowMidpointStrategy(15, 0.010, 0.015, S)),
    ("HLM_lb20_cm010_mc015",   HighLowMidpointStrategy(20, 0.010, 0.015, S)),
    ("HLM_lb8_cm004_mc007",    HighLowMidpointStrategy( 8, 0.004, 0.007, S)),
    ("HLM_lb15_cm003_mc006",   HighLowMidpointStrategy(15, 0.003, 0.006, S)),

    # ── Familia 221: AdaptiveVolatilityStrategy (60 instancias) ───────────────
    ("AVS_v10_t006_m007",    AdaptiveVolatilityStrategy(10, 0.006, 12, 0.007, S)),
    ("AVS_v10_t006_m010",    AdaptiveVolatilityStrategy(10, 0.006, 12, 0.010, S)),
    ("AVS_v10_t004_m007",    AdaptiveVolatilityStrategy(10, 0.004, 12, 0.007, S)),
    ("AVS_v10_t008_m007",    AdaptiveVolatilityStrategy(10, 0.008, 12, 0.007, S)),
    ("AVS_v15_t006_m007",    AdaptiveVolatilityStrategy(15, 0.006, 15, 0.007, S)),
    ("AVS_v15_t008_m008",    AdaptiveVolatilityStrategy(15, 0.008, 15, 0.008, S)),
    ("AVS_v8_t005_m006",     AdaptiveVolatilityStrategy( 8, 0.005, 10, 0.006, S)),
    ("AVS_v8_t005_m009",     AdaptiveVolatilityStrategy( 8, 0.005, 10, 0.009, S)),
    ("AVS_v20_t007_m009",    AdaptiveVolatilityStrategy(20, 0.007, 18, 0.009, S)),
    ("AVS_v20_t010_m012",    AdaptiveVolatilityStrategy(20, 0.010, 18, 0.012, S)),
    ("AVS_v10_t006_m007_h",  AdaptiveVolatilityStrategy(10, 0.006, 12, 0.007, MAX_STAKE_USD)),
    ("AVS_v10_t006_m007_lo", AdaptiveVolatilityStrategy(10, 0.006, 12, 0.007, MIN_STAKE_USD)),
    ("AVS_v5_t004_m005",     AdaptiveVolatilityStrategy( 5, 0.004,  8, 0.005, S)),
    ("AVS_v5_t004_m008",     AdaptiveVolatilityStrategy( 5, 0.004,  8, 0.008, S)),
    ("AVS_v12_t006_m008",    AdaptiveVolatilityStrategy(12, 0.006, 14, 0.008, S)),
    ("AVS_v12_t008_m010",    AdaptiveVolatilityStrategy(12, 0.008, 14, 0.010, S)),
    ("AVS_v10_t003_m006",    AdaptiveVolatilityStrategy(10, 0.003, 12, 0.006, S)),
    ("AVS_v10_t010_m010",    AdaptiveVolatilityStrategy(10, 0.010, 12, 0.010, S)),
    ("AVS_v6_t005_m007",     AdaptiveVolatilityStrategy( 6, 0.005,  8, 0.007, S)),
    ("AVS_v18_t007_m009",    AdaptiveVolatilityStrategy(18, 0.007, 20, 0.009, S)),
    ("AVS_v10_t006_m012",    AdaptiveVolatilityStrategy(10, 0.006, 12, 0.012, S)),
    ("AVS_v10_t006_m005",    AdaptiveVolatilityStrategy(10, 0.006, 12, 0.005, S)),
    ("AVS_v7_t005_m007",     AdaptiveVolatilityStrategy( 7, 0.005,  9, 0.007, S)),
    ("AVS_v9_t006_m007",     AdaptiveVolatilityStrategy( 9, 0.006, 11, 0.007, S)),
    ("AVS_v11_t006_m007",    AdaptiveVolatilityStrategy(11, 0.006, 13, 0.007, S)),
    ("AVS_v13_t006_m008",    AdaptiveVolatilityStrategy(13, 0.006, 15, 0.008, S)),
    ("AVS_v14_t007_m008",    AdaptiveVolatilityStrategy(14, 0.007, 16, 0.008, S)),
    ("AVS_v16_t007_m009",    AdaptiveVolatilityStrategy(16, 0.007, 18, 0.009, S)),
    ("AVS_v17_t007_m009",    AdaptiveVolatilityStrategy(17, 0.007, 19, 0.009, S)),
    ("AVS_v25_t008_m010",    AdaptiveVolatilityStrategy(25, 0.008, 20, 0.010, S)),
    ("AVS_v10_t006_m015",    AdaptiveVolatilityStrategy(10, 0.006, 12, 0.015, S)),
    ("AVS_v10_t006_m020",    AdaptiveVolatilityStrategy(10, 0.006, 12, 0.020, S)),
    ("AVS_v10_t012_m012",    AdaptiveVolatilityStrategy(10, 0.012, 12, 0.012, S)),
    ("AVS_v10_t015_m015",    AdaptiveVolatilityStrategy(10, 0.015, 12, 0.015, S)),
    ("AVS_v8_t006_m008",     AdaptiveVolatilityStrategy( 8, 0.006, 10, 0.008, S)),
    ("AVS_v8_t008_m010",     AdaptiveVolatilityStrategy( 8, 0.008, 10, 0.010, S)),
    ("AVS_v10_t005_m008",    AdaptiveVolatilityStrategy(10, 0.005, 12, 0.008, S)),
    ("AVS_v10_t007_m009",    AdaptiveVolatilityStrategy(10, 0.007, 12, 0.009, S)),
    ("AVS_v10_t009_m011",    AdaptiveVolatilityStrategy(10, 0.009, 12, 0.011, S)),
    ("AVS_v10_t011_m012",    AdaptiveVolatilityStrategy(10, 0.011, 12, 0.012, S)),
    ("AVS_v22_t007_m009",    AdaptiveVolatilityStrategy(22, 0.007, 20, 0.009, S)),
    ("AVS_v4_t004_m005",     AdaptiveVolatilityStrategy( 4, 0.004,  6, 0.005, S)),
    ("AVS_v3_t003_m004",     AdaptiveVolatilityStrategy( 3, 0.003,  5, 0.004, S)),
    ("AVS_v10_t006_m007b",   AdaptiveVolatilityStrategy(10, 0.006, 10, 0.007, S)),
    ("AVS_v10_t006_m007c",   AdaptiveVolatilityStrategy(10, 0.006,  8, 0.007, S)),
    ("AVS_v10_t006_m007d",   AdaptiveVolatilityStrategy(10, 0.006, 20, 0.007, S)),
    ("AVS_v10_t006_m007e",   AdaptiveVolatilityStrategy(10, 0.006, 25, 0.007, S)),
    ("AVS_v15_t006_m010",    AdaptiveVolatilityStrategy(15, 0.006, 15, 0.010, S)),
    ("AVS_v15_t010_m012",    AdaptiveVolatilityStrategy(15, 0.010, 15, 0.012, S)),
    ("AVS_v20_t006_m009",    AdaptiveVolatilityStrategy(20, 0.006, 18, 0.009, S)),
    ("AVS_v20_t008_m010",    AdaptiveVolatilityStrategy(20, 0.008, 18, 0.010, S)),
    ("AVS_v10_t006_m007f",   AdaptiveVolatilityStrategy(10, 0.006, 15, 0.007, S)),
    ("AVS_v10_t004_m009",    AdaptiveVolatilityStrategy(10, 0.004, 12, 0.009, S)),
    ("AVS_v10_t004_m012",    AdaptiveVolatilityStrategy(10, 0.004, 12, 0.012, S)),
    ("AVS_v10_t002_m005",    AdaptiveVolatilityStrategy(10, 0.002, 12, 0.005, S)),
    ("AVS_v12_t007_m009",    AdaptiveVolatilityStrategy(12, 0.007, 14, 0.009, S)),
    ("AVS_v12_t005_m007",    AdaptiveVolatilityStrategy(12, 0.005, 14, 0.007, S)),
    ("AVS_v12_t009_m011",    AdaptiveVolatilityStrategy(12, 0.009, 14, 0.011, S)),
    ("AVS_v10_t006_m008",    AdaptiveVolatilityStrategy(10, 0.006, 12, 0.008, S)),

    # ── Familia 222: TripleMomentumConfirmStrategy (60 instancias) ────────────
    ("TMC_k5_12_20",         TripleMomentumConfirmStrategy( 5, 12, 20, 0.004, 0.007, 0.010, 0.0001, S)),
    ("TMC_k4_10_18",         TripleMomentumConfirmStrategy( 4, 10, 18, 0.003, 0.006, 0.009, 0.0001, S)),
    ("TMC_k6_14_22",         TripleMomentumConfirmStrategy( 6, 14, 22, 0.005, 0.008, 0.011, 0.0001, S)),
    ("TMC_k5_12_25",         TripleMomentumConfirmStrategy( 5, 12, 25, 0.004, 0.007, 0.012, 0.0001, S)),
    ("TMC_k3_8_15",          TripleMomentumConfirmStrategy( 3,  8, 15, 0.003, 0.005, 0.008, 0.0001, S)),
    ("TMC_k5_10_20",         TripleMomentumConfirmStrategy( 5, 10, 20, 0.004, 0.006, 0.010, 0.0001, S)),
    ("TMC_k5_15_25",         TripleMomentumConfirmStrategy( 5, 15, 25, 0.004, 0.008, 0.012, 0.0001, S)),
    ("TMC_k4_12_20",         TripleMomentumConfirmStrategy( 4, 12, 20, 0.003, 0.007, 0.010, 0.0001, S)),
    ("TMC_k6_12_20",         TripleMomentumConfirmStrategy( 6, 12, 20, 0.005, 0.007, 0.010, 0.0001, S)),
    ("TMC_k5_12_20_h",       TripleMomentumConfirmStrategy( 5, 12, 20, 0.004, 0.007, 0.010, 0.0001, MAX_STAKE_USD)),
    ("TMC_k5_12_20_lo",      TripleMomentumConfirmStrategy( 5, 12, 20, 0.004, 0.007, 0.010, 0.0001, MIN_STAKE_USD)),
    ("TMC_k5_12_20_str",     TripleMomentumConfirmStrategy( 5, 12, 20, 0.006, 0.010, 0.015, 0.0002, S)),
    ("TMC_k5_12_20_lax",     TripleMomentumConfirmStrategy( 5, 12, 20, 0.002, 0.004, 0.006, 0.00005, S)),
    ("TMC_k7_15_25",         TripleMomentumConfirmStrategy( 7, 15, 25, 0.005, 0.009, 0.013, 0.0001, S)),
    ("TMC_k8_16_25",         TripleMomentumConfirmStrategy( 8, 16, 25, 0.006, 0.010, 0.014, 0.00015, S)),
    ("TMC_k5_12_30",         TripleMomentumConfirmStrategy( 5, 12, 30, 0.004, 0.007, 0.013, 0.0001, S)),
    ("TMC_k5_8_15",          TripleMomentumConfirmStrategy( 5,  8, 15, 0.004, 0.006, 0.009, 0.0001, S)),
    ("TMC_k3_6_12",          TripleMomentumConfirmStrategy( 3,  6, 12, 0.002, 0.004, 0.007, 0.00007, S)),
    ("TMC_k4_8_12",          TripleMomentumConfirmStrategy( 4,  8, 12, 0.003, 0.005, 0.007, 0.0001, S)),
    ("TMC_k6_10_18",         TripleMomentumConfirmStrategy( 6, 10, 18, 0.005, 0.007, 0.011, 0.0001, S)),
    ("TMC_k5_12_20_v2",      TripleMomentumConfirmStrategy( 5, 12, 20, 0.004, 0.007, 0.010, 0.00015, S)),
    ("TMC_k5_12_20_v3",      TripleMomentumConfirmStrategy( 5, 12, 20, 0.004, 0.007, 0.010, 0.00020, S)),
    ("TMC_k5_12_20_v4",      TripleMomentumConfirmStrategy( 5, 12, 20, 0.004, 0.007, 0.010, 0.00025, S)),
    ("TMC_k5_12_20_v5",      TripleMomentumConfirmStrategy( 5, 12, 20, 0.005, 0.008, 0.011, 0.0001, S)),
    ("TMC_k5_12_20_v6",      TripleMomentumConfirmStrategy( 5, 12, 20, 0.003, 0.006, 0.009, 0.0001, S)),
    ("TMC_k9_18_28",         TripleMomentumConfirmStrategy( 9, 18, 28, 0.006, 0.010, 0.014, 0.00015, S)),
    ("TMC_k10_20_30",        TripleMomentumConfirmStrategy(10, 20, 30, 0.007, 0.011, 0.016, 0.0002, S)),
    ("TMC_k5_12_20_v7",      TripleMomentumConfirmStrategy( 5, 12, 20, 0.004, 0.007, 0.010, 0.00030, S)),
    ("TMC_k2_6_12",          TripleMomentumConfirmStrategy( 2,  6, 12, 0.002, 0.003, 0.006, 0.00005, S)),
    ("TMC_k5_10_15",         TripleMomentumConfirmStrategy( 5, 10, 15, 0.004, 0.006, 0.008, 0.0001, S)),
    ("TMC_k5_12_18",         TripleMomentumConfirmStrategy( 5, 12, 18, 0.004, 0.007, 0.009, 0.0001, S)),
    ("TMC_k5_12_22",         TripleMomentumConfirmStrategy( 5, 12, 22, 0.004, 0.007, 0.011, 0.0001, S)),
    ("TMC_k6_12_18",         TripleMomentumConfirmStrategy( 6, 12, 18, 0.005, 0.007, 0.009, 0.0001, S)),
    ("TMC_k6_12_22",         TripleMomentumConfirmStrategy( 6, 12, 22, 0.005, 0.007, 0.011, 0.0001, S)),
    ("TMC_k4_10_15",         TripleMomentumConfirmStrategy( 4, 10, 15, 0.003, 0.006, 0.008, 0.0001, S)),
    ("TMC_k4_10_20",         TripleMomentumConfirmStrategy( 4, 10, 20, 0.003, 0.006, 0.010, 0.0001, S)),
    ("TMC_k7_14_20",         TripleMomentumConfirmStrategy( 7, 14, 20, 0.005, 0.008, 0.010, 0.0001, S)),
    ("TMC_k7_14_25",         TripleMomentumConfirmStrategy( 7, 14, 25, 0.005, 0.008, 0.012, 0.0001, S)),
    ("TMC_k8_16_28",         TripleMomentumConfirmStrategy( 8, 16, 28, 0.006, 0.010, 0.015, 0.00015, S)),
    ("TMC_k5_12_20_s2",      TripleMomentumConfirmStrategy( 5, 12, 20, 0.004, 0.007, 0.010, 0.0001, S)),
    ("TMC_k3_9_18",          TripleMomentumConfirmStrategy( 3,  9, 18, 0.003, 0.005, 0.009, 0.0001, S)),
    ("TMC_k4_9_18",          TripleMomentumConfirmStrategy( 4,  9, 18, 0.003, 0.006, 0.009, 0.0001, S)),
    ("TMC_k5_9_18",          TripleMomentumConfirmStrategy( 5,  9, 18, 0.004, 0.006, 0.009, 0.0001, S)),
    ("TMC_k5_11_20",         TripleMomentumConfirmStrategy( 5, 11, 20, 0.004, 0.007, 0.010, 0.0001, S)),
    ("TMC_k5_13_20",         TripleMomentumConfirmStrategy( 5, 13, 20, 0.004, 0.007, 0.010, 0.0001, S)),
    ("TMC_k5_12_19",         TripleMomentumConfirmStrategy( 5, 12, 19, 0.004, 0.007, 0.010, 0.0001, S)),
    ("TMC_k5_12_21",         TripleMomentumConfirmStrategy( 5, 12, 21, 0.004, 0.007, 0.010, 0.0001, S)),
    ("TMC_k5_12_23",         TripleMomentumConfirmStrategy( 5, 12, 23, 0.004, 0.007, 0.011, 0.0001, S)),
    ("TMC_k5_12_24",         TripleMomentumConfirmStrategy( 5, 12, 24, 0.004, 0.007, 0.011, 0.0001, S)),
    ("TMC_k6_14_24",         TripleMomentumConfirmStrategy( 6, 14, 24, 0.005, 0.008, 0.011, 0.0001, S)),
    ("TMC_k11_20_30",        TripleMomentumConfirmStrategy(11, 20, 30, 0.007, 0.011, 0.016, 0.0002, S)),
    ("TMC_k12_22_30",        TripleMomentumConfirmStrategy(12, 22, 30, 0.008, 0.012, 0.017, 0.0002, S)),
    ("TMC_k6_11_18",         TripleMomentumConfirmStrategy( 6, 11, 18, 0.005, 0.007, 0.009, 0.0001, S)),
    ("TMC_k6_13_22",         TripleMomentumConfirmStrategy( 6, 13, 22, 0.005, 0.008, 0.011, 0.0001, S)),
    ("TMC_k4_11_20",         TripleMomentumConfirmStrategy( 4, 11, 20, 0.003, 0.006, 0.010, 0.0001, S)),
    ("TMC_k5_10_18",         TripleMomentumConfirmStrategy( 5, 10, 18, 0.004, 0.006, 0.009, 0.0001, S)),
    ("TMC_k5_10_22",         TripleMomentumConfirmStrategy( 5, 10, 22, 0.004, 0.006, 0.011, 0.0001, S)),
    ("TMC_k5_14_22",         TripleMomentumConfirmStrategy( 5, 14, 22, 0.004, 0.008, 0.011, 0.0001, S)),
    ("TMC_k5_14_25",         TripleMomentumConfirmStrategy( 5, 14, 25, 0.004, 0.008, 0.012, 0.0001, S)),
    ("TMC_k5_16_25",         TripleMomentumConfirmStrategy( 5, 16, 25, 0.004, 0.009, 0.012, 0.0001, S)),

    # ── Familia 223: MeanReversionZBandStrategy (60 instancias) ──────────────
    ("MRZB_p20_z15",          MeanReversionZBandStrategy(20, 1.5, 4.0, True,  S)),
    ("MRZB_p20_z15_noAdp",    MeanReversionZBandStrategy(20, 1.5, 4.0, False, S)),
    ("MRZB_p15_z15",          MeanReversionZBandStrategy(15, 1.5, 4.0, True,  S)),
    ("MRZB_p10_z15",          MeanReversionZBandStrategy(10, 1.5, 4.0, True,  S)),
    ("MRZB_p25_z15",          MeanReversionZBandStrategy(25, 1.5, 4.0, True,  S)),
    ("MRZB_p20_z10",          MeanReversionZBandStrategy(20, 1.0, 4.0, True,  S)),
    ("MRZB_p20_z20",          MeanReversionZBandStrategy(20, 2.0, 5.0, True,  S)),
    ("MRZB_p20_z08",          MeanReversionZBandStrategy(20, 0.8, 3.5, True,  S)),
    ("MRZB_p20_z25",          MeanReversionZBandStrategy(20, 2.5, 6.0, True,  S)),
    ("MRZB_p30_z15",          MeanReversionZBandStrategy(30, 1.5, 4.0, True,  S)),
    ("MRZB_p20_z15_h",        MeanReversionZBandStrategy(20, 1.5, 4.0, True,  MAX_STAKE_USD)),
    ("MRZB_p20_z15_lo",       MeanReversionZBandStrategy(20, 1.5, 4.0, True,  MIN_STAKE_USD)),
    ("MRZB_p8_z12",           MeanReversionZBandStrategy( 8, 1.2, 3.5, True,  S)),
    ("MRZB_p12_z15",          MeanReversionZBandStrategy(12, 1.5, 4.0, True,  S)),
    ("MRZB_p18_z15",          MeanReversionZBandStrategy(18, 1.5, 4.0, True,  S)),
    ("MRZB_p22_z15",          MeanReversionZBandStrategy(22, 1.5, 4.0, True,  S)),
    ("MRZB_p20_z12",          MeanReversionZBandStrategy(20, 1.2, 3.8, True,  S)),
    ("MRZB_p20_z18",          MeanReversionZBandStrategy(20, 1.8, 4.5, True,  S)),
    ("MRZB_p20_z30",          MeanReversionZBandStrategy(20, 3.0, 7.0, True,  S)),
    ("MRZB_p20_z05",          MeanReversionZBandStrategy(20, 0.5, 2.5, True,  S)),
    ("MRZB_p6_z12",           MeanReversionZBandStrategy( 6, 1.2, 3.5, True,  S)),
    ("MRZB_p35_z15",          MeanReversionZBandStrategy(35, 1.5, 4.0, True,  S)),
    ("MRZB_p20_z15_v2",       MeanReversionZBandStrategy(20, 1.5, 3.5, True,  S)),
    ("MRZB_p20_z15_v3",       MeanReversionZBandStrategy(20, 1.5, 5.0, True,  S)),
    ("MRZB_p20_z15_v4",       MeanReversionZBandStrategy(20, 1.5, 6.0, True,  S)),
    ("MRZB_p14_z15",          MeanReversionZBandStrategy(14, 1.5, 4.0, True,  S)),
    ("MRZB_p16_z15",          MeanReversionZBandStrategy(16, 1.5, 4.0, True,  S)),
    ("MRZB_p20_z13",          MeanReversionZBandStrategy(20, 1.3, 4.0, True,  S)),
    ("MRZB_p20_z17",          MeanReversionZBandStrategy(20, 1.7, 4.5, True,  S)),
    ("MRZB_p20_z22",          MeanReversionZBandStrategy(20, 2.2, 5.5, True,  S)),
    ("MRZB_p20_z15_noadp2",   MeanReversionZBandStrategy(20, 1.5, 4.0, False, MIN_STAKE_USD)),
    ("MRZB_p10_z10",          MeanReversionZBandStrategy(10, 1.0, 3.5, True,  S)),
    ("MRZB_p15_z20",          MeanReversionZBandStrategy(15, 2.0, 5.0, True,  S)),
    ("MRZB_p25_z20",          MeanReversionZBandStrategy(25, 2.0, 5.0, True,  S)),
    ("MRZB_p30_z20",          MeanReversionZBandStrategy(30, 2.0, 5.0, True,  S)),
    ("MRZB_p20_z15_v5",       MeanReversionZBandStrategy(20, 1.5, 3.0, True,  S)),
    ("MRZB_p20_z15_v6",       MeanReversionZBandStrategy(20, 1.5, 2.5, True,  S)),
    ("MRZB_p9_z12",           MeanReversionZBandStrategy( 9, 1.2, 3.5, True,  S)),
    ("MRZB_p11_z15",          MeanReversionZBandStrategy(11, 1.5, 4.0, True,  S)),
    ("MRZB_p13_z15",          MeanReversionZBandStrategy(13, 1.5, 4.0, True,  S)),
    ("MRZB_p17_z15",          MeanReversionZBandStrategy(17, 1.5, 4.0, True,  S)),
    ("MRZB_p19_z15",          MeanReversionZBandStrategy(19, 1.5, 4.0, True,  S)),
    ("MRZB_p21_z15",          MeanReversionZBandStrategy(21, 1.5, 4.0, True,  S)),
    ("MRZB_p23_z15",          MeanReversionZBandStrategy(23, 1.5, 4.0, True,  S)),
    ("MRZB_p24_z15",          MeanReversionZBandStrategy(24, 1.5, 4.0, True,  S)),
    ("MRZB_p26_z15",          MeanReversionZBandStrategy(26, 1.5, 4.0, True,  S)),
    ("MRZB_p28_z15",          MeanReversionZBandStrategy(28, 1.5, 4.0, True,  S)),
    ("MRZB_p20_z14",          MeanReversionZBandStrategy(20, 1.4, 4.0, True,  S)),
    ("MRZB_p20_z16",          MeanReversionZBandStrategy(20, 1.6, 4.0, True,  S)),
    ("MRZB_p20_z19",          MeanReversionZBandStrategy(20, 1.9, 4.5, True,  S)),
    ("MRZB_p20_z21",          MeanReversionZBandStrategy(20, 2.1, 5.0, True,  S)),
    ("MRZB_p20_z15_v7",       MeanReversionZBandStrategy(20, 1.5, 8.0, True,  S)),
    ("MRZB_p7_z12",           MeanReversionZBandStrategy( 7, 1.2, 3.5, True,  S)),
    ("MRZB_p40_z15",          MeanReversionZBandStrategy(40, 1.5, 4.0, True,  S)),
    ("MRZB_p5_z10",           MeanReversionZBandStrategy( 5, 1.0, 3.0, True,  S)),
    ("MRZB_p15_z12",          MeanReversionZBandStrategy(15, 1.2, 3.8, True,  S)),
    ("MRZB_p15_z18",          MeanReversionZBandStrategy(15, 1.8, 4.5, True,  S)),
    ("MRZB_p10_z20",          MeanReversionZBandStrategy(10, 2.0, 5.0, True,  S)),
    ("MRZB_p10_z18",          MeanReversionZBandStrategy(10, 1.8, 4.5, True,  S)),
    ("MRZB_p20_z15_v8",       MeanReversionZBandStrategy(20, 1.5, 4.0, True,  S)),

    # ── Familia 224: SupportResistanceStrategy (60 instancias) ────────────────
    ("SR_lb25_bnce_t006",     SupportResistanceStrategy(25, 0.006, 'bounce',   0.005, S)),
    ("SR_lb25_brkout_t006",   SupportResistanceStrategy(25, 0.006, 'breakout', 0.005, S)),
    ("SR_lb20_bnce_t006",     SupportResistanceStrategy(20, 0.006, 'bounce',   0.005, S)),
    ("SR_lb20_brkout_t006",   SupportResistanceStrategy(20, 0.006, 'breakout', 0.005, S)),
    ("SR_lb15_bnce_t006",     SupportResistanceStrategy(15, 0.006, 'bounce',   0.005, S)),
    ("SR_lb15_brkout_t006",   SupportResistanceStrategy(15, 0.006, 'breakout', 0.005, S)),
    ("SR_lb30_bnce_t006",     SupportResistanceStrategy(30, 0.006, 'bounce',   0.005, S)),
    ("SR_lb30_brkout_t006",   SupportResistanceStrategy(30, 0.006, 'breakout', 0.005, S)),
    ("SR_lb25_bnce_t004",     SupportResistanceStrategy(25, 0.004, 'bounce',   0.004, S)),
    ("SR_lb25_bnce_t008",     SupportResistanceStrategy(25, 0.008, 'bounce',   0.007, S)),
    ("SR_lb25_bnce_t006_h",   SupportResistanceStrategy(25, 0.006, 'bounce',   0.005, MAX_STAKE_USD)),
    ("SR_lb25_bnce_t006_lo",  SupportResistanceStrategy(25, 0.006, 'bounce',   0.005, MIN_STAKE_USD)),
    ("SR_lb25_bnce_t010",     SupportResistanceStrategy(25, 0.010, 'bounce',   0.008, S)),
    ("SR_lb25_bnce_t012",     SupportResistanceStrategy(25, 0.012, 'bounce',   0.010, S)),
    ("SR_lb25_brkout_t004",   SupportResistanceStrategy(25, 0.004, 'breakout', 0.004, S)),
    ("SR_lb25_brkout_t008",   SupportResistanceStrategy(25, 0.008, 'breakout', 0.007, S)),
    ("SR_lb10_bnce_t006",     SupportResistanceStrategy(10, 0.006, 'bounce',   0.005, S)),
    ("SR_lb10_brkout_t006",   SupportResistanceStrategy(10, 0.006, 'breakout', 0.005, S)),
    ("SR_lb35_bnce_t006",     SupportResistanceStrategy(35, 0.006, 'bounce',   0.005, S)),
    ("SR_lb35_brkout_t006",   SupportResistanceStrategy(35, 0.006, 'breakout', 0.005, S)),
    ("SR_lb25_bnce_mc008",    SupportResistanceStrategy(25, 0.006, 'bounce',   0.008, S)),
    ("SR_lb25_bnce_mc010",    SupportResistanceStrategy(25, 0.006, 'bounce',   0.010, S)),
    ("SR_lb25_brkout_mc008",  SupportResistanceStrategy(25, 0.006, 'breakout', 0.008, S)),
    ("SR_lb25_brkout_mc010",  SupportResistanceStrategy(25, 0.006, 'breakout', 0.010, S)),
    ("SR_lb20_bnce_t004",     SupportResistanceStrategy(20, 0.004, 'bounce',   0.004, S)),
    ("SR_lb20_bnce_t008",     SupportResistanceStrategy(20, 0.008, 'bounce',   0.007, S)),
    ("SR_lb20_brkout_t004",   SupportResistanceStrategy(20, 0.004, 'breakout', 0.004, S)),
    ("SR_lb20_brkout_t010",   SupportResistanceStrategy(20, 0.010, 'breakout', 0.009, S)),
    ("SR_lb15_bnce_t008",     SupportResistanceStrategy(15, 0.008, 'bounce',   0.007, S)),
    ("SR_lb15_brkout_t008",   SupportResistanceStrategy(15, 0.008, 'breakout', 0.007, S)),
    ("SR_lb40_bnce_t006",     SupportResistanceStrategy(40, 0.006, 'bounce',   0.005, S)),
    ("SR_lb40_brkout_t006",   SupportResistanceStrategy(40, 0.006, 'breakout', 0.005, S)),
    ("SR_lb12_bnce_t006",     SupportResistanceStrategy(12, 0.006, 'bounce',   0.005, S)),
    ("SR_lb12_brkout_t006",   SupportResistanceStrategy(12, 0.006, 'breakout', 0.005, S)),
    ("SR_lb18_bnce_t006",     SupportResistanceStrategy(18, 0.006, 'bounce',   0.005, S)),
    ("SR_lb18_brkout_t006",   SupportResistanceStrategy(18, 0.006, 'breakout', 0.005, S)),
    ("SR_lb22_bnce_t006",     SupportResistanceStrategy(22, 0.006, 'bounce',   0.005, S)),
    ("SR_lb22_brkout_t006",   SupportResistanceStrategy(22, 0.006, 'breakout', 0.005, S)),
    ("SR_lb25_bnce_t003",     SupportResistanceStrategy(25, 0.003, 'bounce',   0.003, S)),
    ("SR_lb25_brkout_t003",   SupportResistanceStrategy(25, 0.003, 'breakout', 0.003, S)),
    ("SR_lb25_bnce_t015",     SupportResistanceStrategy(25, 0.015, 'bounce',   0.012, S)),
    ("SR_lb25_brkout_t015",   SupportResistanceStrategy(25, 0.015, 'breakout', 0.012, S)),
    ("SR_lb8_bnce_t005",      SupportResistanceStrategy( 8, 0.005, 'bounce',   0.004, S)),
    ("SR_lb8_brkout_t005",    SupportResistanceStrategy( 8, 0.005, 'breakout', 0.004, S)),
    ("SR_lb28_bnce_t006",     SupportResistanceStrategy(28, 0.006, 'bounce',   0.005, S)),
    ("SR_lb28_brkout_t006",   SupportResistanceStrategy(28, 0.006, 'breakout', 0.005, S)),
    ("SR_lb25_bnce_t006b",    SupportResistanceStrategy(25, 0.006, 'bounce',   0.006, S)),
    ("SR_lb25_brkout_t006b",  SupportResistanceStrategy(25, 0.006, 'breakout', 0.006, S)),
    ("SR_lb25_bnce_mc003",    SupportResistanceStrategy(25, 0.006, 'bounce',   0.003, S)),
    ("SR_lb25_brkout_mc003",  SupportResistanceStrategy(25, 0.006, 'breakout', 0.003, S)),
    ("SR_lb14_bnce_t006",     SupportResistanceStrategy(14, 0.006, 'bounce',   0.005, S)),
    ("SR_lb16_bnce_t006",     SupportResistanceStrategy(16, 0.006, 'bounce',   0.005, S)),
    ("SR_lb24_bnce_t006",     SupportResistanceStrategy(24, 0.006, 'bounce',   0.005, S)),
    ("SR_lb26_bnce_t006",     SupportResistanceStrategy(26, 0.006, 'bounce',   0.005, S)),
    ("SR_lb14_brkout_t006",   SupportResistanceStrategy(14, 0.006, 'breakout', 0.005, S)),
    ("SR_lb16_brkout_t006",   SupportResistanceStrategy(16, 0.006, 'breakout', 0.005, S)),
    ("SR_lb24_brkout_t006",   SupportResistanceStrategy(24, 0.006, 'breakout', 0.005, S)),
    ("SR_lb26_brkout_t006",   SupportResistanceStrategy(26, 0.006, 'breakout', 0.005, S)),
    ("SR_lb32_bnce_t006",     SupportResistanceStrategy(32, 0.006, 'bounce',   0.005, S)),
    ("SR_lb32_brkout_t006",   SupportResistanceStrategy(32, 0.006, 'breakout', 0.005, S)),

    # ── Familia 225: PriceEntropyStrategy (60 instancias) ─────────────────────
    ("ENT_p15_em90_m006",     PriceEntropyStrategy(15, 0.90, 0.006, S)),
    ("ENT_p15_em80_m006",     PriceEntropyStrategy(15, 0.80, 0.006, S)),
    ("ENT_p15_em70_m006",     PriceEntropyStrategy(15, 0.70, 0.006, S)),
    ("ENT_p15_em95_m006",     PriceEntropyStrategy(15, 0.95, 0.006, S)),
    ("ENT_p20_em90_m006",     PriceEntropyStrategy(20, 0.90, 0.006, S)),
    ("ENT_p20_em80_m008",     PriceEntropyStrategy(20, 0.80, 0.008, S)),
    ("ENT_p10_em90_m005",     PriceEntropyStrategy(10, 0.90, 0.005, S)),
    ("ENT_p10_em80_m005",     PriceEntropyStrategy(10, 0.80, 0.005, S)),
    ("ENT_p25_em90_m008",     PriceEntropyStrategy(25, 0.90, 0.008, S)),
    ("ENT_p25_em80_m008",     PriceEntropyStrategy(25, 0.80, 0.008, S)),
    ("ENT_p15_em90_m006_h",   PriceEntropyStrategy(15, 0.90, 0.006, MAX_STAKE_USD)),
    ("ENT_p15_em90_m006_lo",  PriceEntropyStrategy(15, 0.90, 0.006, MIN_STAKE_USD)),
    ("ENT_p15_em90_m008",     PriceEntropyStrategy(15, 0.90, 0.008, S)),
    ("ENT_p15_em90_m010",     PriceEntropyStrategy(15, 0.90, 0.010, S)),
    ("ENT_p15_em90_m004",     PriceEntropyStrategy(15, 0.90, 0.004, S)),
    ("ENT_p15_em90_m012",     PriceEntropyStrategy(15, 0.90, 0.012, S)),
    ("ENT_p30_em90_m008",     PriceEntropyStrategy(30, 0.90, 0.008, S)),
    ("ENT_p30_em80_m010",     PriceEntropyStrategy(30, 0.80, 0.010, S)),
    ("ENT_p8_em90_m005",      PriceEntropyStrategy( 8, 0.90, 0.005, S)),
    ("ENT_p8_em80_m005",      PriceEntropyStrategy( 8, 0.80, 0.005, S)),
    ("ENT_p12_em90_m006",     PriceEntropyStrategy(12, 0.90, 0.006, S)),
    ("ENT_p12_em80_m006",     PriceEntropyStrategy(12, 0.80, 0.006, S)),
    ("ENT_p18_em90_m007",     PriceEntropyStrategy(18, 0.90, 0.007, S)),
    ("ENT_p18_em80_m007",     PriceEntropyStrategy(18, 0.80, 0.007, S)),
    ("ENT_p15_em60_m006",     PriceEntropyStrategy(15, 0.60, 0.006, S)),
    ("ENT_p15_em50_m006",     PriceEntropyStrategy(15, 0.50, 0.006, S)),
    ("ENT_p20_em70_m007",     PriceEntropyStrategy(20, 0.70, 0.007, S)),
    ("ENT_p20_em60_m007",     PriceEntropyStrategy(20, 0.60, 0.007, S)),
    ("ENT_p15_em90_m015",     PriceEntropyStrategy(15, 0.90, 0.015, S)),
    ("ENT_p15_em90_m020",     PriceEntropyStrategy(15, 0.90, 0.020, S)),
    ("ENT_p5_em90_m004",      PriceEntropyStrategy( 5, 0.90, 0.004, S)),
    ("ENT_p5_em80_m004",      PriceEntropyStrategy( 5, 0.80, 0.004, S)),
    ("ENT_p35_em90_m009",     PriceEntropyStrategy(35, 0.90, 0.009, S)),
    ("ENT_p35_em80_m009",     PriceEntropyStrategy(35, 0.80, 0.009, S)),
    ("ENT_p22_em90_m007",     PriceEntropyStrategy(22, 0.90, 0.007, S)),
    ("ENT_p22_em80_m007",     PriceEntropyStrategy(22, 0.80, 0.007, S)),
    ("ENT_p6_em90_m004",      PriceEntropyStrategy( 6, 0.90, 0.004, S)),
    ("ENT_p6_em80_m004",      PriceEntropyStrategy( 6, 0.80, 0.004, S)),
    ("ENT_p14_em90_m006",     PriceEntropyStrategy(14, 0.90, 0.006, S)),
    ("ENT_p16_em90_m006",     PriceEntropyStrategy(16, 0.90, 0.006, S)),
    ("ENT_p28_em90_m008",     PriceEntropyStrategy(28, 0.90, 0.008, S)),
    ("ENT_p9_em90_m005",      PriceEntropyStrategy( 9, 0.90, 0.005, S)),
    ("ENT_p11_em90_m006",     PriceEntropyStrategy(11, 0.90, 0.006, S)),
    ("ENT_p13_em90_m006",     PriceEntropyStrategy(13, 0.90, 0.006, S)),
    ("ENT_p17_em90_m007",     PriceEntropyStrategy(17, 0.90, 0.007, S)),
    ("ENT_p19_em90_m007",     PriceEntropyStrategy(19, 0.90, 0.007, S)),
    ("ENT_p21_em90_m007",     PriceEntropyStrategy(21, 0.90, 0.007, S)),
    ("ENT_p23_em90_m007",     PriceEntropyStrategy(23, 0.90, 0.007, S)),
    ("ENT_p24_em90_m007",     PriceEntropyStrategy(24, 0.90, 0.007, S)),
    ("ENT_p26_em90_m008",     PriceEntropyStrategy(26, 0.90, 0.008, S)),
    ("ENT_p40_em90_m010",     PriceEntropyStrategy(40, 0.90, 0.010, S)),
    ("ENT_p15_em85_m006",     PriceEntropyStrategy(15, 0.85, 0.006, S)),
    ("ENT_p20_em85_m007",     PriceEntropyStrategy(20, 0.85, 0.007, S)),
    ("ENT_p25_em85_m008",     PriceEntropyStrategy(25, 0.85, 0.008, S)),
    ("ENT_p15_em75_m006",     PriceEntropyStrategy(15, 0.75, 0.006, S)),
    ("ENT_p20_em75_m007",     PriceEntropyStrategy(20, 0.75, 0.007, S)),
    ("ENT_p10_em85_m005",     PriceEntropyStrategy(10, 0.85, 0.005, S)),
    ("ENT_p10_em75_m005",     PriceEntropyStrategy(10, 0.75, 0.005, S)),
    ("ENT_p15_em90_m003",     PriceEntropyStrategy(15, 0.90, 0.003, S)),
    ("ENT_p7_em90_m004",      PriceEntropyStrategy( 7, 0.90, 0.004, S)),

    # ── Familia 226: Stochastic+LRS combinados (20 instancias, relleno) ────────
    ("MX1_stoch_lrs_A",      StochasticStrategy(14, 3, 80, 20, 'reversal', S)),
    ("MX1_stoch_lrs_B",      LinearRegressionSlopeStrategy( 8, 18, 0.0003, S)),
    ("MX1_stoch_lrs_C",      StochasticStrategy(10, 3, 75, 25, 'trend',    S)),
    ("MX1_stoch_lrs_D",      LinearRegressionSlopeStrategy(10, 22, 0.00035, S)),
    ("MX1_stoch_lrs_E",      StochasticStrategy( 9, 4, 78, 22, 'reversal', S)),
    ("MX1_stoch_lrs_F",      LinearRegressionSlopeStrategy( 6, 16, 0.00025, S)),
    ("MX1_stoch_lrs_G",      StochasticStrategy(12, 4, 80, 20, 'trend',    S)),
    ("MX1_stoch_lrs_H",      LinearRegressionSlopeStrategy( 7, 16, 0.00028, S)),
    ("MX1_stoch_lrs_I",      StochasticStrategy(16, 5, 82, 18, 'reversal', S)),
    ("MX1_stoch_lrs_J",      LinearRegressionSlopeStrategy( 9, 22, 0.00032, S)),
    ("MX1_stoch_lrs_K",      StochasticStrategy(20, 4, 78, 22, 'trend',    S)),
    ("MX1_stoch_lrs_L",      LinearRegressionSlopeStrategy(11, 24, 0.0004, S)),
    ("MX1_stoch_lrs_M",      StochasticStrategy( 7, 3, 75, 25, 'reversal', S)),
    ("MX1_stoch_lrs_N",      LinearRegressionSlopeStrategy( 5, 18, 0.00022, S)),
    ("MX1_stoch_lrs_O",      StochasticStrategy(11, 3, 80, 20, 'reversal', S)),
    ("MX1_stoch_lrs_P",      LinearRegressionSlopeStrategy(13, 26, 0.00038, S)),
    ("MX1_stoch_lrs_Q",      StochasticStrategy(15, 3, 80, 20, 'trend',    S)),
    ("MX1_stoch_lrs_R",      LinearRegressionSlopeStrategy( 4, 14, 0.00018, S)),
    ("MX1_stoch_lrs_S",      StochasticStrategy(18, 3, 82, 18, 'reversal', S)),
    ("MX1_stoch_lrs_T",      LinearRegressionSlopeStrategy(16, 30, 0.00045, S)),

    # ── Familia 227: VWAP+AdaptiveVol mix (20 instancias, relleno) ────────────
    ("MX2_vwap_av_A",        VWAPLikeStrategy(20, 0.007, 'reversion', S)),
    ("MX2_vwap_av_B",        AdaptiveVolatilityStrategy(10, 0.005, 14, 0.008, S)),
    ("MX2_vwap_av_C",        VWAPLikeStrategy(15, 0.009, 'trend',     S)),
    ("MX2_vwap_av_D",        AdaptiveVolatilityStrategy(12, 0.007, 16, 0.009, S)),
    ("MX2_vwap_av_E",        VWAPLikeStrategy(25, 0.006, 'reversion', S)),
    ("MX2_vwap_av_F",        AdaptiveVolatilityStrategy( 8, 0.006, 12, 0.008, S)),
    ("MX2_vwap_av_G",        VWAPLikeStrategy(10, 0.010, 'trend',     S)),
    ("MX2_vwap_av_H",        AdaptiveVolatilityStrategy(15, 0.006, 18, 0.008, S)),
    ("MX2_vwap_av_I",        VWAPLikeStrategy(30, 0.005, 'reversion', S)),
    ("MX2_vwap_av_J",        AdaptiveVolatilityStrategy(20, 0.008, 22, 0.010, S)),
    ("MX2_vwap_av_K",        VWAPLikeStrategy(12, 0.007, 'reversion', S)),
    ("MX2_vwap_av_L",        AdaptiveVolatilityStrategy( 6, 0.004, 10, 0.006, S)),
    ("MX2_vwap_av_M",        VWAPLikeStrategy(18, 0.008, 'trend',     S)),
    ("MX2_vwap_av_N",        AdaptiveVolatilityStrategy(25, 0.009, 25, 0.011, S)),
    ("MX2_vwap_av_O",        VWAPLikeStrategy( 8, 0.008, 'reversion', S)),
    ("MX2_vwap_av_P",        AdaptiveVolatilityStrategy(14, 0.007, 16, 0.008, S)),
    ("MX2_vwap_av_Q",        VWAPLikeStrategy(22, 0.007, 'reversion', S)),
    ("MX2_vwap_av_R",        AdaptiveVolatilityStrategy(18, 0.007, 20, 0.009, S)),
    ("MX2_vwap_av_S",        VWAPLikeStrategy(14, 0.006, 'trend',     S)),
    ("MX2_vwap_av_T",        AdaptiveVolatilityStrategy(22, 0.008, 24, 0.010, S)),

    # ── Familia 228: TMC + MRZB mix (20 instancias, relleno) ──────────────────
    ("MX3_tmc_mrzb_A",       TripleMomentumConfirmStrategy( 5, 12, 20, 0.004, 0.007, 0.010, 0.0001, S)),
    ("MX3_tmc_mrzb_B",       MeanReversionZBandStrategy(20, 1.5, 4.0, True, S)),
    ("MX3_tmc_mrzb_C",       TripleMomentumConfirmStrategy( 4, 10, 18, 0.003, 0.006, 0.009, 0.0001, S)),
    ("MX3_tmc_mrzb_D",       MeanReversionZBandStrategy(15, 1.3, 3.8, True, S)),
    ("MX3_tmc_mrzb_E",       TripleMomentumConfirmStrategy( 6, 14, 22, 0.005, 0.008, 0.012, 0.00015, S)),
    ("MX3_tmc_mrzb_F",       MeanReversionZBandStrategy(25, 1.7, 4.5, True, S)),
    ("MX3_tmc_mrzb_G",       TripleMomentumConfirmStrategy( 3,  8, 15, 0.003, 0.005, 0.008, 0.0001, S)),
    ("MX3_tmc_mrzb_H",       MeanReversionZBandStrategy(10, 1.0, 3.5, True, S)),
    ("MX3_tmc_mrzb_I",       TripleMomentumConfirmStrategy( 7, 16, 25, 0.005, 0.009, 0.013, 0.0001, S)),
    ("MX3_tmc_mrzb_J",       MeanReversionZBandStrategy(30, 2.0, 5.0, True, S)),
    ("MX3_tmc_mrzb_K",       TripleMomentumConfirmStrategy( 5, 10, 15, 0.004, 0.006, 0.008, 0.0001, S)),
    ("MX3_tmc_mrzb_L",       MeanReversionZBandStrategy(12, 1.2, 3.5, True, S)),
    ("MX3_tmc_mrzb_M",       TripleMomentumConfirmStrategy( 8, 18, 28, 0.006, 0.010, 0.015, 0.00015, S)),
    ("MX3_tmc_mrzb_N",       MeanReversionZBandStrategy(18, 1.6, 4.2, True, S)),
    ("MX3_tmc_mrzb_O",       TripleMomentumConfirmStrategy( 5, 12, 22, 0.004, 0.007, 0.011, 0.0001, S)),
    ("MX3_tmc_mrzb_P",       MeanReversionZBandStrategy(22, 1.4, 4.0, True, S)),
    ("MX3_tmc_mrzb_Q",       TripleMomentumConfirmStrategy( 6, 10, 18, 0.005, 0.007, 0.009, 0.0001, S)),
    ("MX3_tmc_mrzb_R",       MeanReversionZBandStrategy(16, 1.8, 4.5, True, S)),
    ("MX3_tmc_mrzb_S",       TripleMomentumConfirmStrategy( 4, 12, 22, 0.003, 0.007, 0.011, 0.0001, S)),
    ("MX3_tmc_mrzb_T",       MeanReversionZBandStrategy(28, 1.5, 4.0, True, S)),

    # ── Familia 229: SR + Entropy mix (20 instancias, relleno) ────────────────
    ("MX4_sr_ent_A",         SupportResistanceStrategy(20, 0.006, 'bounce',   0.005, S)),
    ("MX4_sr_ent_B",         PriceEntropyStrategy(20, 0.85, 0.007, S)),
    ("MX4_sr_ent_C",         SupportResistanceStrategy(25, 0.008, 'breakout', 0.007, S)),
    ("MX4_sr_ent_D",         PriceEntropyStrategy(15, 0.80, 0.006, S)),
    ("MX4_sr_ent_E",         SupportResistanceStrategy(15, 0.006, 'bounce',   0.005, S)),
    ("MX4_sr_ent_F",         PriceEntropyStrategy(25, 0.90, 0.008, S)),
    ("MX4_sr_ent_G",         SupportResistanceStrategy(30, 0.005, 'bounce',   0.004, S)),
    ("MX4_sr_ent_H",         PriceEntropyStrategy(10, 0.80, 0.005, S)),
    ("MX4_sr_ent_I",         SupportResistanceStrategy(20, 0.010, 'breakout', 0.009, S)),
    ("MX4_sr_ent_J",         PriceEntropyStrategy(30, 0.90, 0.009, S)),
    ("MX4_sr_ent_K",         SupportResistanceStrategy(12, 0.007, 'bounce',   0.006, S)),
    ("MX4_sr_ent_L",         PriceEntropyStrategy(12, 0.85, 0.006, S)),
    ("MX4_sr_ent_M",         SupportResistanceStrategy(35, 0.006, 'breakout', 0.005, S)),
    ("MX4_sr_ent_N",         PriceEntropyStrategy(35, 0.90, 0.010, S)),
    ("MX4_sr_ent_O",         SupportResistanceStrategy(18, 0.007, 'bounce',   0.006, S)),
    ("MX4_sr_ent_P",         PriceEntropyStrategy(18, 0.88, 0.007, S)),
    ("MX4_sr_ent_Q",         SupportResistanceStrategy(22, 0.006, 'bounce',   0.005, S)),
    ("MX4_sr_ent_R",         PriceEntropyStrategy(22, 0.85, 0.007, S)),
    ("MX4_sr_ent_S",         SupportResistanceStrategy(28, 0.005, 'breakout', 0.004, S)),
    ("MX4_sr_ent_T",         PriceEntropyStrategy(28, 0.88, 0.008, S)),

    # ── Familia 230: MomDecay+HLM mix (20 instancias, relleno) ───────────────
    ("MX5_mdec_hlm_A",       MomentumDecayStrategy( 5, 15, 0.40, 0.008, S)),
    ("MX5_mdec_hlm_B",       HighLowMidpointStrategy(15, 0.003, 0.005, S)),
    ("MX5_mdec_hlm_C",       MomentumDecayStrategy( 3, 12, 0.35, 0.009, S)),
    ("MX5_mdec_hlm_D",       HighLowMidpointStrategy(20, 0.004, 0.006, S)),
    ("MX5_mdec_hlm_E",       MomentumDecayStrategy( 7, 20, 0.45, 0.010, S)),
    ("MX5_mdec_hlm_F",       HighLowMidpointStrategy(10, 0.003, 0.004, S)),
    ("MX5_mdec_hlm_G",       MomentumDecayStrategy( 4, 10, 0.30, 0.007, S)),
    ("MX5_mdec_hlm_H",       HighLowMidpointStrategy(25, 0.005, 0.007, S)),
    ("MX5_mdec_hlm_I",       MomentumDecayStrategy( 6, 18, 0.50, 0.009, S)),
    ("MX5_mdec_hlm_J",       HighLowMidpointStrategy(12, 0.004, 0.006, S)),
    ("MX5_mdec_hlm_K",       MomentumDecayStrategy( 5, 20, 0.60, 0.007, S)),
    ("MX5_mdec_hlm_L",       HighLowMidpointStrategy(18, 0.003, 0.005, S)),
    ("MX5_mdec_hlm_M",       MomentumDecayStrategy( 8, 25, 0.40, 0.012, S)),
    ("MX5_mdec_hlm_N",       HighLowMidpointStrategy(22, 0.003, 0.006, S)),
    ("MX5_mdec_hlm_O",       MomentumDecayStrategy( 5, 10, 0.25, 0.008, S)),
    ("MX5_mdec_hlm_P",       HighLowMidpointStrategy( 8, 0.002, 0.004, S)),
    ("MX5_mdec_hlm_Q",       MomentumDecayStrategy( 4, 15, 0.45, 0.010, S)),
    ("MX5_mdec_hlm_R",       HighLowMidpointStrategy(30, 0.004, 0.007, S)),
    ("MX5_mdec_hlm_S",       MomentumDecayStrategy( 6, 12, 0.35, 0.009, S)),
    ("MX5_mdec_hlm_T",       HighLowMidpointStrategy(35, 0.005, 0.008, S)),

    # ── Familia 231: Stochastic variantes extra (40) ───────────────────────────
    ("STOCH2_k14_d3_ob83",   StochasticStrategy(14, 3, 83, 17, 'reversal', S)),
    ("STOCH2_k9_d3_ob83",    StochasticStrategy( 9, 3, 83, 17, 'reversal', S)),
    ("STOCH2_k5_d3_ob83",    StochasticStrategy( 5, 3, 83, 17, 'reversal', S)),
    ("STOCH2_k14_d3_t55",    StochasticStrategy(14, 3, 55, 45, 'trend',    S)),
    ("STOCH2_k7_d4_trnd",    StochasticStrategy( 7, 4, 80, 20, 'trend',    S)),
    ("STOCH2_k14_d3_ob86",   StochasticStrategy(14, 3, 86, 14, 'reversal', S)),
    ("STOCH2_k12_d3_trnd",   StochasticStrategy(12, 3, 75, 25, 'trend',    S)),
    ("STOCH2_k9_d4_trnd",    StochasticStrategy( 9, 4, 75, 25, 'trend',    S)),
    ("STOCH2_k5_d4_rev",     StochasticStrategy( 5, 4, 80, 20, 'reversal', S)),
    ("STOCH2_k20_d4_rev",    StochasticStrategy(20, 4, 80, 20, 'reversal', S)),
    ("STOCH2_k14_d7_rev",    StochasticStrategy(14, 7, 80, 20, 'reversal', S)),
    ("STOCH2_k14_d3_ob93",   StochasticStrategy(14, 3, 93,  7, 'reversal', S)),
    ("STOCH2_k3_d3_rev",     StochasticStrategy( 3, 3, 80, 20, 'reversal', S)),
    ("STOCH2_k26_d3_rev",    StochasticStrategy(26, 3, 80, 20, 'reversal', S)),
    ("STOCH2_k28_d3_rev",    StochasticStrategy(28, 3, 80, 20, 'reversal', S)),
    ("STOCH2_k30_d3_rev",    StochasticStrategy(30, 3, 80, 20, 'reversal', S)),
    ("STOCH2_k14_d3_t62",    StochasticStrategy(14, 3, 62, 38, 'trend',    S)),
    ("STOCH2_k14_d3_t68",    StochasticStrategy(14, 3, 68, 32, 'trend',    S)),
    ("STOCH2_k14_d3_t72",    StochasticStrategy(14, 3, 72, 28, 'trend',    S)),
    ("STOCH2_k14_d3_t78",    StochasticStrategy(14, 3, 78, 22, 'trend',    S)),
    ("STOCH2_k14_d3_t83",    StochasticStrategy(14, 3, 83, 17, 'trend',    S)),
    ("STOCH2_k6_d3_trnd",    StochasticStrategy( 6, 3, 78, 22, 'trend',    S)),
    ("STOCH2_k8_d3_trnd",    StochasticStrategy( 8, 3, 78, 22, 'trend',    S)),
    ("STOCH2_k10_d3_ob80",   StochasticStrategy(10, 3, 80, 20, 'reversal', S)),
    ("STOCH2_k10_d4_ob80",   StochasticStrategy(10, 4, 80, 20, 'reversal', S)),
    ("STOCH2_k12_d4_ob80",   StochasticStrategy(12, 4, 80, 20, 'reversal', S)),
    ("STOCH2_k16_d4_rev",    StochasticStrategy(16, 4, 80, 20, 'reversal', S)),
    ("STOCH2_k18_d4_rev",    StochasticStrategy(18, 4, 80, 20, 'reversal', S)),
    ("STOCH2_k22_d4_rev",    StochasticStrategy(22, 4, 80, 20, 'reversal', S)),
    ("STOCH2_k14_d8_rev",    StochasticStrategy(14, 8, 80, 20, 'reversal', S)),
    ("STOCH2_k7_d2_rev",     StochasticStrategy( 7, 2, 80, 20, 'reversal', S)),
    ("STOCH2_k7_d2_trnd",    StochasticStrategy( 7, 2, 80, 20, 'trend',    S)),
    ("STOCH2_k14_d3_h2",     StochasticStrategy(14, 3, 80, 20, 'reversal', MAX_STAKE_USD)),
    ("STOCH2_k7_d3_h2",      StochasticStrategy( 7, 3, 80, 20, 'trend',    MAX_STAKE_USD)),
    ("STOCH2_k14_d3_lo2",    StochasticStrategy(14, 3, 80, 20, 'reversal', MIN_STAKE_USD)),
    ("STOCH2_k9_d3_lo2",     StochasticStrategy( 9, 3, 75, 25, 'trend',    MIN_STAKE_USD)),
    ("STOCH2_k14_d4_trnd",   StochasticStrategy(14, 4, 80, 20, 'trend',    S)),
    ("STOCH2_k20_d4_trnd",   StochasticStrategy(20, 4, 80, 20, 'trend',    S)),
    ("STOCH2_k9_d5_trnd",    StochasticStrategy( 9, 5, 80, 20, 'trend',    S)),
    ("STOCH2_k5_d5_trnd",    StochasticStrategy( 5, 5, 80, 20, 'trend',    S)),

    # ── Familia 232: LRS extra variantes (40) ─────────────────────────────────
    ("LRS2_f8_s20_t0028",    LinearRegressionSlopeStrategy( 8, 20, 0.00028, S)),
    ("LRS2_f8_s20_t0032",    LinearRegressionSlopeStrategy( 8, 20, 0.00032, S)),
    ("LRS2_f8_s20_t0038",    LinearRegressionSlopeStrategy( 8, 20, 0.00038, S)),
    ("LRS2_f8_s20_t0042",    LinearRegressionSlopeStrategy( 8, 20, 0.00042, S)),
    ("LRS2_f8_s20_t0048",    LinearRegressionSlopeStrategy( 8, 20, 0.00048, S)),
    ("LRS2_f8_s20_t0052",    LinearRegressionSlopeStrategy( 8, 20, 0.00052, S)),
    ("LRS2_f8_s20_t0062",    LinearRegressionSlopeStrategy( 8, 20, 0.00062, S)),
    ("LRS2_f8_s20_t0072",    LinearRegressionSlopeStrategy( 8, 20, 0.00072, S)),
    ("LRS2_f8_s20_t0082",    LinearRegressionSlopeStrategy( 8, 20, 0.00082, S)),
    ("LRS2_f8_s20_t0092",    LinearRegressionSlopeStrategy( 8, 20, 0.00092, S)),
    ("LRS2_f5_s16_t0025",    LinearRegressionSlopeStrategy( 5, 16, 0.00025, S)),
    ("LRS2_f5_s16_t0035",    LinearRegressionSlopeStrategy( 5, 16, 0.00035, S)),
    ("LRS2_f10_s18_t0028",   LinearRegressionSlopeStrategy(10, 18, 0.00028, S)),
    ("LRS2_f10_s18_t0038",   LinearRegressionSlopeStrategy(10, 18, 0.00038, S)),
    ("LRS2_f12_s22_t0028",   LinearRegressionSlopeStrategy(12, 22, 0.00028, S)),
    ("LRS2_f12_s22_t0038",   LinearRegressionSlopeStrategy(12, 22, 0.00038, S)),
    ("LRS2_f6_s14_t002",     LinearRegressionSlopeStrategy( 6, 14, 0.0002, S)),
    ("LRS2_f6_s14_t003",     LinearRegressionSlopeStrategy( 6, 14, 0.0003, S)),
    ("LRS2_f8_s12_t0025",    LinearRegressionSlopeStrategy( 8, 12, 0.00025, S)),
    ("LRS2_f8_s12_t0035",    LinearRegressionSlopeStrategy( 8, 12, 0.00035, S)),
    ("LRS2_f7_s16_t0025",    LinearRegressionSlopeStrategy( 7, 16, 0.00025, S)),
    ("LRS2_f7_s16_t0035",    LinearRegressionSlopeStrategy( 7, 16, 0.00035, S)),
    ("LRS2_f9_s16_t0028",    LinearRegressionSlopeStrategy( 9, 16, 0.00028, S)),
    ("LRS2_f9_s16_t0038",    LinearRegressionSlopeStrategy( 9, 16, 0.00038, S)),
    ("LRS2_f11_s22_t0028",   LinearRegressionSlopeStrategy(11, 22, 0.00028, S)),
    ("LRS2_f11_s22_t0038",   LinearRegressionSlopeStrategy(11, 22, 0.00038, S)),
    ("LRS2_f4_s12_t0018",    LinearRegressionSlopeStrategy( 4, 12, 0.00018, S)),
    ("LRS2_f4_s12_t0028",    LinearRegressionSlopeStrategy( 4, 12, 0.00028, S)),
    ("LRS2_f3_s8_t0015",     LinearRegressionSlopeStrategy( 3,  8, 0.00015, S)),
    ("LRS2_f3_s8_t0022",     LinearRegressionSlopeStrategy( 3,  8, 0.00022, S)),
    ("LRS2_f15_s25_t0032",   LinearRegressionSlopeStrategy(15, 25, 0.00032, S)),
    ("LRS2_f15_s25_t0042",   LinearRegressionSlopeStrategy(15, 25, 0.00042, S)),
    ("LRS2_f8_s28_t0028",    LinearRegressionSlopeStrategy( 8, 28, 0.00028, S)),
    ("LRS2_f8_s28_t0038",    LinearRegressionSlopeStrategy( 8, 28, 0.00038, S)),
    ("LRS2_f10_s25_t0025",   LinearRegressionSlopeStrategy(10, 25, 0.00025, S)),
    ("LRS2_f10_s25_t0035",   LinearRegressionSlopeStrategy(10, 25, 0.00035, S)),
    ("LRS2_f8_s20_t0115",    LinearRegressionSlopeStrategy( 8, 20, 0.00115, S)),
    ("LRS2_f8_s20_t0125",    LinearRegressionSlopeStrategy( 8, 20, 0.00125, S)),
    ("LRS2_f8_s20_t0145",    LinearRegressionSlopeStrategy( 8, 20, 0.00145, S)),
    ("LRS2_f8_s20_t0165",    LinearRegressionSlopeStrategy( 8, 20, 0.00165, S)),

    # ── Familia 233: SR + MomDecay variantes mix (60) ─────────────────────────
    ("SR2_lb25_bnce_t007",   SupportResistanceStrategy(25, 0.007, 'bounce',   0.006, S)),
    ("SR2_lb25_brkout_t007", SupportResistanceStrategy(25, 0.007, 'breakout', 0.006, S)),
    ("SR2_lb25_bnce_t009",   SupportResistanceStrategy(25, 0.009, 'bounce',   0.008, S)),
    ("SR2_lb25_brkout_t009", SupportResistanceStrategy(25, 0.009, 'breakout', 0.008, S)),
    ("SR2_lb25_bnce_t011",   SupportResistanceStrategy(25, 0.011, 'bounce',   0.009, S)),
    ("SR2_lb20_bnce_t009",   SupportResistanceStrategy(20, 0.009, 'bounce',   0.008, S)),
    ("SR2_lb20_brkout_t009", SupportResistanceStrategy(20, 0.009, 'breakout', 0.008, S)),
    ("SR2_lb20_bnce_t011",   SupportResistanceStrategy(20, 0.011, 'bounce',   0.010, S)),
    ("SR2_lb15_bnce_t009",   SupportResistanceStrategy(15, 0.009, 'bounce',   0.008, S)),
    ("SR2_lb15_brkout_t009", SupportResistanceStrategy(15, 0.009, 'breakout', 0.008, S)),
    ("MDEC2_r5_p15_dr035_a", MomentumDecayStrategy( 5, 15, 0.35, 0.009, S)),
    ("MDEC2_r5_p15_dr045_a", MomentumDecayStrategy( 5, 15, 0.45, 0.009, S)),
    ("MDEC2_r5_p15_dr055_a", MomentumDecayStrategy( 5, 15, 0.55, 0.009, S)),
    ("MDEC2_r5_p15_dr065_a", MomentumDecayStrategy( 5, 15, 0.65, 0.008, S)),
    ("MDEC2_r3_p12_dr045",   MomentumDecayStrategy( 3, 12, 0.45, 0.009, S)),
    ("MDEC2_r3_p12_dr055",   MomentumDecayStrategy( 3, 12, 0.55, 0.008, S)),
    ("MDEC2_r7_p20_dr035",   MomentumDecayStrategy( 7, 20, 0.35, 0.011, S)),
    ("MDEC2_r7_p20_dr045",   MomentumDecayStrategy( 7, 20, 0.45, 0.010, S)),
    ("MDEC2_r4_p15_dr035",   MomentumDecayStrategy( 4, 15, 0.35, 0.009, S)),
    ("MDEC2_r4_p15_dr055",   MomentumDecayStrategy( 4, 15, 0.55, 0.008, S)),
    ("SR2_lb10_bnce_t008",   SupportResistanceStrategy(10, 0.008, 'bounce',   0.007, S)),
    ("SR2_lb10_brkout_t008", SupportResistanceStrategy(10, 0.008, 'breakout', 0.007, S)),
    ("SR2_lb30_bnce_t007",   SupportResistanceStrategy(30, 0.007, 'bounce',   0.006, S)),
    ("SR2_lb30_brkout_t007", SupportResistanceStrategy(30, 0.007, 'breakout', 0.006, S)),
    ("SR2_lb35_bnce_t007",   SupportResistanceStrategy(35, 0.007, 'bounce',   0.006, S)),
    ("MDEC2_r5_p25_dr035",   MomentumDecayStrategy( 5, 25, 0.35, 0.010, S)),
    ("MDEC2_r5_p25_dr045",   MomentumDecayStrategy( 5, 25, 0.45, 0.009, S)),
    ("MDEC2_r5_p25_dr055",   MomentumDecayStrategy( 5, 25, 0.55, 0.008, S)),
    ("MDEC2_r8_p20_dr035",   MomentumDecayStrategy( 8, 20, 0.35, 0.011, S)),
    ("MDEC2_r8_p20_dr055",   MomentumDecayStrategy( 8, 20, 0.55, 0.009, S)),
    ("SR2_lb8_bnce_t006",    SupportResistanceStrategy( 8, 0.006, 'bounce',   0.005, S)),
    ("SR2_lb8_brkout_t006",  SupportResistanceStrategy( 8, 0.006, 'breakout', 0.005, S)),
    ("SR2_lb12_bnce_t008",   SupportResistanceStrategy(12, 0.008, 'bounce',   0.007, S)),
    ("SR2_lb12_brkout_t008", SupportResistanceStrategy(12, 0.008, 'breakout', 0.007, S)),
    ("SR2_lb18_bnce_t008",   SupportResistanceStrategy(18, 0.008, 'bounce',   0.007, S)),
    ("SR2_lb18_brkout_t008", SupportResistanceStrategy(18, 0.008, 'breakout', 0.007, S)),
    ("MDEC2_r6_p15_dr035",   MomentumDecayStrategy( 6, 15, 0.35, 0.009, S)),
    ("MDEC2_r6_p15_dr045",   MomentumDecayStrategy( 6, 15, 0.45, 0.009, S)),
    ("MDEC2_r6_p15_dr055",   MomentumDecayStrategy( 6, 15, 0.55, 0.008, S)),
    ("MDEC2_r9_p20_dr035",   MomentumDecayStrategy( 9, 20, 0.35, 0.011, S)),
    ("SR2_lb22_bnce_t007",   SupportResistanceStrategy(22, 0.007, 'bounce',   0.006, S)),
    ("SR2_lb22_brkout_t007", SupportResistanceStrategy(22, 0.007, 'breakout', 0.006, S)),
    ("SR2_lb28_bnce_t007",   SupportResistanceStrategy(28, 0.007, 'bounce',   0.006, S)),
    ("SR2_lb28_brkout_t007", SupportResistanceStrategy(28, 0.007, 'breakout', 0.006, S)),
    ("MDEC2_r5_p12_dr055",   MomentumDecayStrategy( 5, 12, 0.55, 0.008, S)),
    ("MDEC2_r5_p12_dr035",   MomentumDecayStrategy( 5, 12, 0.35, 0.009, S)),
    ("MDEC2_r4_p20_dr035",   MomentumDecayStrategy( 4, 20, 0.35, 0.009, S)),
    ("MDEC2_r4_p20_dr055",   MomentumDecayStrategy( 4, 20, 0.55, 0.008, S)),
    ("SR2_lb6_bnce_t005",    SupportResistanceStrategy( 6, 0.005, 'bounce',   0.004, S)),
    ("SR2_lb6_brkout_t005",  SupportResistanceStrategy( 6, 0.005, 'breakout', 0.004, S)),
    ("MDEC2_r10_p25_dr04",   MomentumDecayStrategy(10, 25, 0.40, 0.012, S)),
    ("MDEC2_r10_p25_dr06",   MomentumDecayStrategy(10, 25, 0.60, 0.010, S)),
    ("SR2_lb40_bnce_t007",   SupportResistanceStrategy(40, 0.007, 'bounce',   0.006, S)),
    ("SR2_lb40_brkout_t007", SupportResistanceStrategy(40, 0.007, 'breakout', 0.006, S)),
    ("MDEC2_r3_p8_dr035",    MomentumDecayStrategy( 3,  8, 0.35, 0.007, S)),
    ("MDEC2_r3_p8_dr055",    MomentumDecayStrategy( 3,  8, 0.55, 0.006, S)),
    ("SR2_lb25_bnce_t020",   SupportResistanceStrategy(25, 0.020, 'bounce',   0.018, S)),
    ("SR2_lb25_brkout_t020", SupportResistanceStrategy(25, 0.020, 'breakout', 0.018, S)),
    ("MDEC2_r2_p8_dr035",    MomentumDecayStrategy( 2,  8, 0.35, 0.007, S)),
    ("MDEC2_r2_p8_dr055",    MomentumDecayStrategy( 2,  8, 0.55, 0.006, S)),

    # ── Familia 234: VWAP+MRZB+AVS mix final (60) ─────────────────────────────
    ("VWAP2_p20_d007_rev",   VWAPLikeStrategy(20, 0.007, 'reversion', S)),
    ("VWAP2_p20_d011_rev",   VWAPLikeStrategy(20, 0.011, 'reversion', S)),
    ("VWAP2_p20_d013_rev",   VWAPLikeStrategy(20, 0.013, 'reversion', S)),
    ("VWAP2_p20_d016_rev",   VWAPLikeStrategy(20, 0.016, 'reversion', S)),
    ("VWAP2_p15_d011_rev",   VWAPLikeStrategy(15, 0.011, 'reversion', S)),
    ("VWAP2_p15_d013_trnd",  VWAPLikeStrategy(15, 0.013, 'trend',     S)),
    ("VWAP2_p10_d011_rev",   VWAPLikeStrategy(10, 0.011, 'reversion', S)),
    ("VWAP2_p10_d013_trnd",  VWAPLikeStrategy(10, 0.013, 'trend',     S)),
    ("VWAP2_p25_d011_rev",   VWAPLikeStrategy(25, 0.011, 'reversion', S)),
    ("VWAP2_p25_d013_trnd",  VWAPLikeStrategy(25, 0.013, 'trend',     S)),
    ("MRZB2_p20_z15_a",      MeanReversionZBandStrategy(20, 1.5, 4.0, True,  S)),
    ("MRZB2_p20_z15_b",      MeanReversionZBandStrategy(20, 1.5, 4.0, False, S)),
    ("MRZB2_p15_z13_a",      MeanReversionZBandStrategy(15, 1.3, 3.8, True,  S)),
    ("MRZB2_p15_z13_b",      MeanReversionZBandStrategy(15, 1.3, 3.8, False, S)),
    ("MRZB2_p10_z12_a",      MeanReversionZBandStrategy(10, 1.2, 3.5, True,  S)),
    ("MRZB2_p10_z12_b",      MeanReversionZBandStrategy(10, 1.2, 3.5, False, S)),
    ("MRZB2_p25_z17_a",      MeanReversionZBandStrategy(25, 1.7, 4.5, True,  S)),
    ("MRZB2_p25_z17_b",      MeanReversionZBandStrategy(25, 1.7, 4.5, False, S)),
    ("AVS2_v10_t006_m007",   AdaptiveVolatilityStrategy(10, 0.006, 12, 0.007, S)),
    ("AVS2_v10_t006_m009",   AdaptiveVolatilityStrategy(10, 0.006, 12, 0.009, S)),
    ("AVS2_v15_t007_m009",   AdaptiveVolatilityStrategy(15, 0.007, 15, 0.009, S)),
    ("AVS2_v15_t005_m007",   AdaptiveVolatilityStrategy(15, 0.005, 15, 0.007, S)),
    ("AVS2_v20_t008_m010",   AdaptiveVolatilityStrategy(20, 0.008, 18, 0.010, S)),
    ("AVS2_v20_t006_m008",   AdaptiveVolatilityStrategy(20, 0.006, 18, 0.008, S)),
    ("VWAP2_p8_d009_rev",    VWAPLikeStrategy( 8, 0.009, 'reversion', S)),
    ("VWAP2_p8_d009_trnd",   VWAPLikeStrategy( 8, 0.009, 'trend',     S)),
    ("VWAP2_p12_d009_rev",   VWAPLikeStrategy(12, 0.009, 'reversion', S)),
    ("VWAP2_p12_d009_trnd",  VWAPLikeStrategy(12, 0.009, 'trend',     S)),
    ("MRZB2_p30_z15_a",      MeanReversionZBandStrategy(30, 1.5, 4.0, True,  S)),
    ("MRZB2_p35_z18_a",      MeanReversionZBandStrategy(35, 1.8, 4.5, True,  S)),
    ("AVS2_v8_t005_m007",    AdaptiveVolatilityStrategy( 8, 0.005, 10, 0.007, S)),
    ("AVS2_v8_t007_m009",    AdaptiveVolatilityStrategy( 8, 0.007, 10, 0.009, S)),
    ("AVS2_v12_t007_m009b",  AdaptiveVolatilityStrategy(12, 0.007, 14, 0.009, S)),
    ("AVS2_v6_t005_m007",    AdaptiveVolatilityStrategy( 6, 0.005,  8, 0.007, S)),
    ("AVS2_v25_t009_m011",   AdaptiveVolatilityStrategy(25, 0.009, 25, 0.011, S)),
    ("VWAP2_p18_d008_rev",   VWAPLikeStrategy(18, 0.008, 'reversion', S)),
    ("VWAP2_p22_d008_trnd",  VWAPLikeStrategy(22, 0.008, 'trend',     S)),
    ("VWAP2_p28_d008_rev",   VWAPLikeStrategy(28, 0.008, 'reversion', S)),
    ("VWAP2_p32_d008_trnd",  VWAPLikeStrategy(32, 0.008, 'trend',     S)),
    ("MRZB2_p8_z10_a",       MeanReversionZBandStrategy( 8, 1.0, 3.0, True,  S)),
    ("MRZB2_p40_z15_a",      MeanReversionZBandStrategy(40, 1.5, 4.0, True,  S)),
    ("AVS2_v5_t004_m006",    AdaptiveVolatilityStrategy( 5, 0.004,  6, 0.006, S)),
    ("AVS2_v30_t010_m012",   AdaptiveVolatilityStrategy(30, 0.010, 28, 0.012, S)),
    ("VWAP2_p6_d007_rev",    VWAPLikeStrategy( 6, 0.007, 'reversion', S)),
    ("VWAP2_p40_d008_rev",   VWAPLikeStrategy(40, 0.008, 'reversion', S)),
    ("MRZB2_p6_z10_a",       MeanReversionZBandStrategy( 6, 1.0, 3.0, True,  S)),
    ("MRZB2_p7_z10_a",       MeanReversionZBandStrategy( 7, 1.0, 3.0, True,  S)),
    ("AVS2_v10_t004_m007",   AdaptiveVolatilityStrategy(10, 0.004, 12, 0.007, S)),
    ("AVS2_v10_t008_m011",   AdaptiveVolatilityStrategy(10, 0.008, 12, 0.011, S)),
    ("VWAP2_p20_d009_rev",   VWAPLikeStrategy(20, 0.009, 'reversion', S)),
    ("VWAP2_p20_d009_trnd",  VWAPLikeStrategy(20, 0.009, 'trend',     S)),
    ("MRZB2_p20_z10_a",      MeanReversionZBandStrategy(20, 1.0, 3.5, True,  S)),
    ("MRZB2_p20_z20_a",      MeanReversionZBandStrategy(20, 2.0, 5.0, True,  S)),
    ("AVS2_v14_t007_m010",   AdaptiveVolatilityStrategy(14, 0.007, 16, 0.010, S)),
    ("AVS2_v16_t008_m010",   AdaptiveVolatilityStrategy(16, 0.008, 18, 0.010, S)),
    ("AVS2_v18_t008_m011",   AdaptiveVolatilityStrategy(18, 0.008, 20, 0.011, S)),
    ("VWAP2_p15_d014_rev",   VWAPLikeStrategy(15, 0.014, 'reversion', S)),
    ("VWAP2_p20_d014_rev",   VWAPLikeStrategy(20, 0.014, 'reversion', S)),
    ("MRZB2_p20_z25_a",      MeanReversionZBandStrategy(20, 2.5, 6.0, True,  S)),
    ("MRZB2_p20_z30_a",      MeanReversionZBandStrategy(20, 3.0, 7.0, True,  S)),

    # ── Familia 235: Familia STOCH3 variantes finales (40) ────────────────────
    ("STOCH3_k14_d3_ob87",   StochasticStrategy(14, 3, 87, 13, 'reversal', S)),
    ("STOCH3_k14_d3_ob89",   StochasticStrategy(14, 3, 89, 11, 'reversal', S)),
    ("STOCH3_k14_d3_ob91",   StochasticStrategy(14, 3, 91,  9, 'reversal', S)),
    ("STOCH3_k14_d3_ob95",   StochasticStrategy(14, 3, 95,  5, 'reversal', S)),
    ("STOCH3_k14_d3_t58",    StochasticStrategy(14, 3, 58, 42, 'trend',    S)),
    ("STOCH3_k14_d3_t66",    StochasticStrategy(14, 3, 66, 34, 'trend',    S)),
    ("STOCH3_k14_d3_t74",    StochasticStrategy(14, 3, 74, 26, 'trend',    S)),
    ("STOCH3_k14_d3_t76",    StochasticStrategy(14, 3, 76, 24, 'trend',    S)),
    ("STOCH3_k14_d3_t79",    StochasticStrategy(14, 3, 79, 21, 'trend',    S)),
    ("STOCH3_k14_d3_t84",    StochasticStrategy(14, 3, 84, 16, 'trend',    S)),
    ("STOCH3_k4_d4_rev",     StochasticStrategy( 4, 4, 80, 20, 'reversal', S)),
    ("STOCH3_k6_d2_rev",     StochasticStrategy( 6, 2, 80, 20, 'reversal', S)),
    ("STOCH3_k6_d2_trnd",    StochasticStrategy( 6, 2, 80, 20, 'trend',    S)),
    ("STOCH3_k9_d6_rev",     StochasticStrategy( 9, 6, 80, 20, 'reversal', S)),
    ("STOCH3_k12_d5_rev",    StochasticStrategy(12, 5, 80, 20, 'reversal', S)),
    ("STOCH3_k12_d5_trnd",   StochasticStrategy(12, 5, 80, 20, 'trend',    S)),
    ("STOCH3_k16_d2_rev",    StochasticStrategy(16, 2, 80, 20, 'reversal', S)),
    ("STOCH3_k18_d2_rev",    StochasticStrategy(18, 2, 80, 20, 'reversal', S)),
    ("STOCH3_k20_d2_rev",    StochasticStrategy(20, 2, 80, 20, 'reversal', S)),
    ("STOCH3_k22_d2_rev",    StochasticStrategy(22, 2, 80, 20, 'reversal', S)),
    ("STOCH3_k7_d5_rev",     StochasticStrategy( 7, 5, 80, 20, 'reversal', S)),
    ("STOCH3_k7_d5_trnd",    StochasticStrategy( 7, 5, 80, 20, 'trend',    S)),
    ("STOCH3_k10_d5_rev",    StochasticStrategy(10, 5, 80, 20, 'reversal', S)),
    ("STOCH3_k10_d5_trnd",   StochasticStrategy(10, 5, 80, 20, 'trend',    S)),
    ("STOCH3_k14_d3_ob84",   StochasticStrategy(14, 3, 84, 16, 'reversal', S)),
    ("STOCH3_k14_d3_ob92",   StochasticStrategy(14, 3, 92,  8, 'reversal', S)),
    ("STOCH3_k5_d4_trnd",    StochasticStrategy( 5, 4, 80, 20, 'trend',    S)),
    ("STOCH3_k8_d4_trnd",    StochasticStrategy( 8, 4, 80, 20, 'trend',    S)),
    ("STOCH3_k10_d4_rev",    StochasticStrategy(10, 4, 80, 20, 'reversal', S)),
    ("STOCH3_k14_d9_rev",    StochasticStrategy(14, 9, 80, 20, 'reversal', S)),
    ("STOCH3_k24_d3_trnd",   StochasticStrategy(24, 3, 80, 20, 'trend',    S)),
    ("STOCH3_k26_d3_trnd",   StochasticStrategy(26, 3, 80, 20, 'trend',    S)),
    ("STOCH3_k11_d4_rev",    StochasticStrategy(11, 4, 80, 20, 'reversal', S)),
    ("STOCH3_k13_d4_rev",    StochasticStrategy(13, 4, 80, 20, 'reversal', S)),
    ("STOCH3_k15_d4_rev",    StochasticStrategy(15, 4, 80, 20, 'reversal', S)),
    ("STOCH3_k17_d4_rev",    StochasticStrategy(17, 4, 80, 20, 'reversal', S)),
    ("STOCH3_k19_d4_rev",    StochasticStrategy(19, 4, 80, 20, 'reversal', S)),
    ("STOCH3_k21_d4_rev",    StochasticStrategy(21, 4, 80, 20, 'reversal', S)),
    ("STOCH3_k23_d4_rev",    StochasticStrategy(23, 4, 80, 20, 'reversal', S)),
    ("STOCH3_k25_d4_rev",    StochasticStrategy(25, 4, 80, 20, 'reversal', S)),

    # ── Familia 236: LRS + AVS + VWAP x todo mix (73) ─────────────────────────
    ("MX6_final_001",        LinearRegressionSlopeStrategy( 8, 20, 0.00018, S)),
    ("MX6_final_002",        LinearRegressionSlopeStrategy( 8, 20, 0.00022, S)),
    ("MX6_final_003",        VWAPLikeStrategy(20, 0.002, 'reversion', S)),
    ("MX6_final_004",        VWAPLikeStrategy(20, 0.002, 'trend',     S)),
    ("MX6_final_005",        AdaptiveVolatilityStrategy( 3, 0.003,  5, 0.004, S)),
    ("MX6_final_006",        AdaptiveVolatilityStrategy(30, 0.010, 30, 0.013, S)),
    ("MX6_final_007",        TripleMomentumConfirmStrategy( 2,  5, 10, 0.002, 0.003, 0.005, 0.00005, S)),
    ("MX6_final_008",        TripleMomentumConfirmStrategy(12, 22, 32, 0.008, 0.012, 0.018, 0.0002, S)),
    ("MX6_final_009",        MeanReversionZBandStrategy(45, 1.5, 4.0, True, S)),
    ("MX6_final_010",        MeanReversionZBandStrategy(50, 1.5, 4.0, True, S)),
    ("MX6_final_011",        SupportResistanceStrategy(50, 0.006, 'bounce',   0.005, S)),
    ("MX6_final_012",        SupportResistanceStrategy(50, 0.006, 'breakout', 0.005, S)),
    ("MX6_final_013",        PriceEntropyStrategy(50, 0.90, 0.010, S)),
    ("MX6_final_014",        PriceEntropyStrategy(45, 0.85, 0.009, S)),
    ("MX6_final_015",        StochasticStrategy(14, 3, 80, 20, 'reversal', S)),
    ("MX6_final_016",        LinearRegressionSlopeStrategy(20, 35, 0.0005, S)),
    ("MX6_final_017",        VWAPLikeStrategy(45, 0.008, 'reversion', S)),
    ("MX6_final_018",        AdaptiveVolatilityStrategy(35, 0.010, 30, 0.012, S)),
    ("MX6_final_019",        MomentumDecayStrategy(12, 28, 0.40, 0.012, S)),
    ("MX6_final_020",        HighLowMidpointStrategy(40, 0.003, 0.006, S)),
    ("MX6_final_021",        StochasticStrategy( 9, 3, 80, 20, 'reversal', MIN_STAKE_USD)),
    ("MX6_final_022",        LinearRegressionSlopeStrategy( 8, 20, 0.0003, MIN_STAKE_USD)),
    ("MX6_final_023",        VWAPLikeStrategy(20, 0.008, 'reversion', MIN_STAKE_USD)),
    ("MX6_final_024",        AdaptiveVolatilityStrategy(10, 0.006, 12, 0.007, MIN_STAKE_USD)),
    ("MX6_final_025",        TripleMomentumConfirmStrategy( 5, 12, 20, 0.004, 0.007, 0.010, 0.0001, MIN_STAKE_USD)),
    ("MX6_final_026",        MeanReversionZBandStrategy(20, 1.5, 4.0, True, MIN_STAKE_USD)),
    ("MX6_final_027",        SupportResistanceStrategy(25, 0.006, 'bounce',   0.005, MIN_STAKE_USD)),
    ("MX6_final_028",        PriceEntropyStrategy(15, 0.90, 0.006, MIN_STAKE_USD)),
    ("MX6_final_029",        MomentumDecayStrategy( 5, 15, 0.40, 0.008, MIN_STAKE_USD)),
    ("MX6_final_030",        HighLowMidpointStrategy(15, 0.003, 0.005, MIN_STAKE_USD)),
    ("MX6_final_031",        StochasticStrategy(14, 3, 80, 20, 'trend',    MAX_STAKE_USD)),
    ("MX6_final_032",        LinearRegressionSlopeStrategy(10, 25, 0.0004, MAX_STAKE_USD)),
    ("MX6_final_033",        VWAPLikeStrategy(15, 0.010, 'trend',     MAX_STAKE_USD)),
    ("MX6_final_034",        AdaptiveVolatilityStrategy(15, 0.008, 15, 0.010, MAX_STAKE_USD)),
    ("MX6_final_035",        TripleMomentumConfirmStrategy( 6, 14, 22, 0.005, 0.008, 0.012, 0.00015, MAX_STAKE_USD)),
    ("MX6_final_036",        MeanReversionZBandStrategy(25, 2.0, 5.0, True, MAX_STAKE_USD)),
    ("MX6_final_037",        SupportResistanceStrategy(20, 0.008, 'breakout', 0.007, MAX_STAKE_USD)),
    ("MX6_final_038",        PriceEntropyStrategy(20, 0.85, 0.008, MAX_STAKE_USD)),
    ("MX6_final_039",        MomentumDecayStrategy( 7, 20, 0.45, 0.010, MAX_STAKE_USD)),
    ("MX6_final_040",        HighLowMidpointStrategy(20, 0.004, 0.007, MAX_STAKE_USD)),
    ("MX6_final_041",        StochasticStrategy( 7, 3, 75, 25, 'reversal', S)),
    ("MX6_final_042",        LinearRegressionSlopeStrategy( 5, 14, 0.00015, S)),
    ("MX6_final_043",        VWAPLikeStrategy( 6, 0.006, 'reversion', S)),
    ("MX6_final_044",        AdaptiveVolatilityStrategy( 4, 0.003,  6, 0.004, S)),
    ("MX6_final_045",        TripleMomentumConfirmStrategy( 2,  4,  8, 0.002, 0.003, 0.005, 0.00005, S)),
    ("MX6_final_046",        MeanReversionZBandStrategy( 5, 0.8, 2.5, True, S)),
    ("MX6_final_047",        SupportResistanceStrategy( 6, 0.004, 'bounce',   0.003, S)),
    ("MX6_final_048",        PriceEntropyStrategy( 6, 0.80, 0.004, S)),
    ("MX6_final_049",        MomentumDecayStrategy( 2,  6, 0.40, 0.005, S)),
    ("MX6_final_050",        HighLowMidpointStrategy( 5, 0.002, 0.003, S)),
    ("MX6_final_051",        StochasticStrategy(13, 3, 80, 20, 'reversal', S)),
    ("MX6_final_052",        StochasticStrategy(13, 4, 80, 20, 'trend',    S)),
    ("MX6_final_053",        LinearRegressionSlopeStrategy(13, 28, 0.0004, S)),
    ("MX6_final_054",        VWAPLikeStrategy(13, 0.007, 'reversion', S)),
    ("MX6_final_055",        AdaptiveVolatilityStrategy(13, 0.006, 15, 0.008, S)),
    ("MX6_final_056",        TripleMomentumConfirmStrategy( 5, 11, 19, 0.004, 0.006, 0.009, 0.0001, S)),
    ("MX6_final_057",        MeanReversionZBandStrategy(13, 1.4, 4.0, True, S)),
    ("MX6_final_058",        SupportResistanceStrategy(13, 0.006, 'bounce',   0.005, S)),
    ("MX6_final_059",        PriceEntropyStrategy(13, 0.88, 0.006, S)),
    ("MX6_final_060",        MomentumDecayStrategy( 5, 13, 0.40, 0.008, S)),
    ("MX6_final_061",        HighLowMidpointStrategy(13, 0.003, 0.005, S)),
    ("MX6_final_062",        StochasticStrategy(11, 3, 80, 20, 'trend',    S)),
    ("MX6_final_063",        LinearRegressionSlopeStrategy(11, 23, 0.0003, S)),
    ("MX6_final_064",        VWAPLikeStrategy(11, 0.007, 'trend',     S)),
    ("MX6_final_065",        AdaptiveVolatilityStrategy(11, 0.006, 13, 0.008, S)),
    ("MX6_final_066",        TripleMomentumConfirmStrategy( 5, 11, 17, 0.004, 0.006, 0.009, 0.0001, S)),
    ("MX6_final_067",        MeanReversionZBandStrategy(11, 1.3, 3.8, True, S)),
    ("MX6_final_068",        SupportResistanceStrategy(11, 0.006, 'bounce',   0.005, S)),
    ("MX6_final_069",        PriceEntropyStrategy(11, 0.85, 0.006, S)),
    ("MX6_final_070",        MomentumDecayStrategy( 4, 11, 0.40, 0.007, S)),
    ("MX6_final_071",        HighLowMidpointStrategy(11, 0.003, 0.005, S)),
    ("MX6_final_072",        VWAPLikeStrategy(16, 0.008, 'reversion', S)),
    ("MX6_final_073",        VWAPLikeStrategy(17, 0.008, 'reversion', S)),
    ("MX6_final_074",        VWAPLikeStrategy(18, 0.008, 'reversion', S)),
]


def decide_fixed(strategy, ph: list, agent, secs_rem: float = 300.0) -> Optional[dict]:
    if len(ph) < 15: return None
    feat = get_features(ph)

    # TimedEntry: verificar ventana temporal
    if isinstance(strategy, TimedEntryStrategy):
        if not strategy.secs_ok(secs_rem):
            return None

    dec = strategy.decide(feat, ph)
    if dec is None: return None
    side, ei, stake = dec[0], dec[1], dec[2]
    if ei >= len(ph): return None
    stake = max(MIN_STAKE_USD, min(stake, MAX_STAKE_USD))
    price = ph[ei]['up'] if side == 'UP' else ph[ei]['down']
    trail = strategy.get_trail_pct()
    return {'side': side, 'price': price, 'stake': stake, 'trail': trail}




# ══════════════════════════════════════════════════════════════════════════════
#  ESTRATEGIAS DE TUS BOTS REALES (201, 202, 203)
#  Replica exacta de bot2.py, bot3.py y bot_brain.py para comparacion directa
# ══════════════════════════════════════════════════════════════════════════════

def decide_bot2(ph: list, agent) -> Optional[dict]:
    """
    Bot2 - MomSlope Adaptive
    Exactamente como bot2.py: k=25, mom>0.005, slope>0.0001
    Backtest original: WR 72.4%% en 2706 ventanas
    """
    MOM_K_B2=25; MOM_THR_B2=0.005; SLOPE_MIN_B2=0.0001
    # Solo evalua exactamente en la muestra 25 (igual que el bot real)
    if len(ph) != MOM_K_B2 + 1: return None
    ups = [p["up"] for p in ph]; n = len(ups)
    # Momentum
    mom = ups[MOM_K_B2] - ups[0]
    if abs(mom) < MOM_THR_B2: return None
    side_mom = "UP" if mom > 0 else "DOWN"
    # Pendiente lineal del primer tercio
    t1 = max(n // 3, 2); seg = ups[:t1]
    x = np.arange(len(seg), dtype=float)
    slope_val = float(np.polyfit(x, seg, 1)[0])
    if abs(slope_val) < SLOPE_MIN_B2: return None
    if ("UP" if slope_val > 0 else "DOWN") != side_mom: return None
    # Stake adaptativo (formula identica al bot real)
    m_norm = min(abs(mom)/0.05, 1.0); s_norm = min(abs(slope_val)/0.003, 1.0)
    strength = (m_norm + s_norm) / 2.0
    mult = 0.5 + 1.0 * strength
    stake = max(MIN_STAKE_USD, min(BASE_STAKE_USD * mult, MAX_STAKE_USD))
    price = ph[MOM_K_B2]["up"] if side_mom == "UP" else ph[MOM_K_B2]["down"]
    return {"side": side_mom, "price": price, "stake": stake, "trail": None}


def decide_bot3(ph: list, agent) -> Optional[dict]:
    """
    Bot3 - Triple Confirm Adaptive
    Exactamente como bot3.py: k=20, mom>0.008, slope>0.00015, ema20>0.010
    Las 3 senales deben coincidir en la misma direccion
    """
    MOM_K_B3=20; MOM_THR_B3=0.008; SLOPE_MIN_B3=0.00015; EMA_THR_B3=0.010
    # Solo evalua exactamente en la muestra 20
    if len(ph) != MOM_K_B3 + 1: return None
    ups = [p["up"] for p in ph]; n = len(ups)
    # Senal 1: Momentum
    mom = ups[MOM_K_B3] - ups[0]
    if abs(mom) < MOM_THR_B3: return None
    side_mom = "UP" if mom > 0 else "DOWN"
    # Senal 2: Slope primer tercio
    t1 = max(n // 3, 2); seg = ups[:t1]
    x = np.arange(len(seg), dtype=float)
    slope_val = float(np.polyfit(x, seg, 1)[0])
    if abs(slope_val) < SLOPE_MIN_B3: return None
    if ("UP" if slope_val > 0 else "DOWN") != side_mom: return None
    # Senal 3: EMA(20)
    alpha = 2 / (20 + 1); ema = ups[0]
    for i in range(1, min(20, n)): ema = alpha * ups[i] + (1 - alpha) * ema
    ema_diff = ups[min(19, n-1)] - ema
    if abs(ema_diff) < EMA_THR_B3: return None
    if ("UP" if ema_diff > 0 else "DOWN") != side_mom: return None
    # Stake adaptativo media 3 fuerzas
    m_norm = min(abs(mom)/0.05, 1.0)
    s_norm = min(abs(slope_val)/0.003, 1.0)
    e_norm = min(abs(ema_diff)/0.04, 1.0)
    strength = (m_norm + s_norm + e_norm) / 3.0
    mult = 0.5 + 1.0 * strength
    stake = max(MIN_STAKE_USD, min(BASE_STAKE_USD * mult, MAX_STAKE_USD))
    price = ph[MOM_K_B3]["up"] if side_mom == "UP" else ph[MOM_K_B3]["down"]
    return {"side": side_mom, "price": price, "stake": stake, "trail": None}


def decide_bot_brain(ph: list, agent) -> Optional[dict]:
    """
    Bot_Brain - Auto-optimizado rolling + Kelly conservador
    Exactamente como bot_brain.py:
      ROLLING_WINDOW=300, MIN_VAL_WIN_RATE=0.54, KELLY_FRACTION=0.15
      Stake: base $6, MIN $5, MAX $7 (mas conservador que el arena)
    Re-optimiza igual que Brain_AutoOpt (#493) pero con parametros de riesgo
    mas conservadores, tal como los tienes configurados en tu bot real.
    """
    if agent.best_strategy is None or len(ph) < 15: return None
    feat = get_features(ph)
    dec  = agent.best_strategy.decide(feat, ph)
    if dec is None: return None
    side, ei = dec[0], dec[1]
    if ei >= len(ph): return None
    # Kelly conservador (KELLY_FRACTION=0.15, mismo que bot_brain original)
    wr = agent.best_metrics.get("win_rate", 0.55)
    b  = 0.90
    f_star = max(0.0, (wr * (b+1) - 1) / b)
    kelly_frac = 0.15
    raw_stake  = BASE_STAKE_USD * (f_star * kelly_frac / max(kelly_frac, 0.01))
    stake = max(5.0, min(raw_stake, 7.0))   # rango $5-7 del bot_brain
    # Ajuste live (igual que bot_brain)
    if agent.n_trades >= 10:
        wr_live = agent.wr_20
        if wr_live < 0.45:   stake = max(stake * 0.6, 5.0)
        elif wr_live > 0.65: stake = min(stake * 1.2, 7.0)
    price = ph[ei]["up"] if side == "UP" else ph[ei]["down"]
    trail = agent.best_strategy.get_trail_pct()
    return {"side": side, "price": price, "stake": stake, "trail": trail}

# ══════════════════════════════════════════════════════════════════════════════
#  AGENTE (con soporte multi-posición y estado avanzado)
# ══════════════════════════════════════════════════════════════════════════════

class Agent:
    def __init__(self, agent_id: int, name: str, capital: float = CAPITAL_INICIAL):
        self.id            = agent_id
        self.strategy_name = name
        self.capital       = capital
        self.peak_capital  = capital
        self.results: deque  = deque(maxlen=100)
        self.pnls:    deque  = deque(maxlen=100)
        self.consecutive_losses = 0
        self.circuit_break  = 0
        self.session_count  = 0

        # ── Posición simple (compatibilidad con estrategias básicas) ─────────
        self.current_position: Optional[dict] = None
        self.entered_this_window = False

        # ── Estado avanzado para estrategias multi-posición ─────────────────
        self.positions: List[dict] = []   # lista de posiciones abiertas
        self.n_buys_this_window    = 0    # compras realizadas en esta ventana
        self.window_realized_pnl   = 0.0  # PnL ya realizado (de ventas parciales)
        self.peak_up_this_window   = None # máximo precio UP visto
        self.peak_dn_this_window   = None # máximo precio DOWN visto
        self._pos_counter          = 0    # contador para IDs únicos de posición

        # ── Para Brain / kNN ─────────────────────────────────────────────────
        self.best_strategy: Optional[Strategy] = None
        self.best_metrics: dict = {}
        self.pattern_memory = PatternMemory()

    @property
    def n_trades(self): return len(self.results)

    @property
    def win_rate(self):
        if not self.results: return 0.0
        return sum(self.results) / len(self.results)

    @property
    def total_pnl(self): return sum(self.pnls)

    @property
    def wr_20(self):
        r = list(self.results)[-20:]
        return sum(r) / len(r) if r else 0.0

    def is_halted(self): return self.circuit_break > 0

    def tick(self):
        self.session_count += 1
        if self.circuit_break > 0:
            self.circuit_break -= 1

    def record_result(self, won: bool, pnl: float):
        self.results.append(won)
        self.pnls.append(pnl)
        self.capital += pnl
        self.peak_capital = max(self.peak_capital, self.capital)
        if won:
            self.consecutive_losses = 0
        else:
            self.consecutive_losses += 1
            if self.consecutive_losses >= MAX_CONSECUTIVE_LOSSES:
                self.circuit_break = CIRCUIT_BREAK_SESSIONS
        dd = (self.peak_capital - self.capital) / max(self.peak_capital, 1) * 100
        if dd > DRAWDOWN_THRESHOLD_PCT and self.circuit_break == 0:
            self.circuit_break = 1

    def get_reliability_score(self) -> dict:
        """
        Calcula métricas de solidez para ayudar a decidir si una estrategia
        merece ser implementada en real o si su posición es suerte.

        Retorna un dict con:
          - reliability_score: 0-100 (100 = máxima confianza)
          - verdict: 'IMPLEMENTAR' | 'ESPERAR' | 'DESCARTAR'
          - reasons: lista de explicaciones
          - trend: 'SUBIENDO' | 'ESTABLE' | 'BAJANDO' | 'SIN_DATOS'
        """
        r = list(self.results)
        p = list(self.pnls)
        n = len(r)
        score = 0
        reasons = []

        if n < 15:
            return {'reliability_score': 0, 'verdict': 'SIN_DATOS',
                    'reasons': [f'Solo {n} trades (mínimo 15)'], 'trend': 'SIN_DATOS'}

        wr_total = sum(r) / n
        wr_last20 = sum(r[-20:]) / min(n, 20)
        wr_last10 = sum(r[-10:]) / min(n, 10)
        wr_first10 = sum(r[:10]) / 10 if n >= 10 else wr_total
        total_pnl = sum(p)
        avg_pnl   = total_pnl / n

        # ── CRITERIO 1: Win rate total ≥ 55% (0-20 pts) ──────────────────────
        if wr_total >= 0.65:
            score += 20; reasons.append(f"✅ WR total {wr_total*100:.1f}% excelente")
        elif wr_total >= 0.58:
            score += 13; reasons.append(f"✅ WR total {wr_total*100:.1f}% bueno")
        elif wr_total >= 0.52:
            score += 6;  reasons.append(f"⚠️  WR total {wr_total*100:.1f}% aceptable")
        else:
            score += 0;  reasons.append(f"❌ WR total {wr_total*100:.1f}% insuficiente")

        # ── CRITERIO 2: Consistencia reciente (últimas 20 vs total) (0-20 pts) ─
        diff_recent = wr_last20 - wr_total
        if wr_last20 >= 0.60 and diff_recent >= -0.05:
            score += 20; reasons.append(f"✅ WR reciente {wr_last20*100:.1f}% consistente")
        elif wr_last20 >= 0.55:
            score += 12; reasons.append(f"⚠️  WR reciente {wr_last20*100:.1f}% aceptable")
        elif wr_last20 < wr_total - 0.10:
            score += 0;  reasons.append(f"❌ WR reciente {wr_last20*100:.1f}% baja respecto al total ({wr_total*100:.1f}%)")
        else:
            score += 6;  reasons.append(f"⚠️  WR reciente {wr_last20*100:.1f}%")

        # ── CRITERIO 3: PnL promedio positivo y estable (0-20 pts) ───────────
        if avg_pnl >= 2.0:
            score += 20; reasons.append(f"✅ AvgPnL ${avg_pnl:.2f} muy positivo")
        elif avg_pnl >= 0.5:
            score += 12; reasons.append(f"✅ AvgPnL ${avg_pnl:.2f} positivo")
        elif avg_pnl >= 0:
            score += 5;  reasons.append(f"⚠️  AvgPnL ${avg_pnl:.2f} apenas positivo")
        else:
            score += 0;  reasons.append(f"❌ AvgPnL ${avg_pnl:.2f} negativo")

        # ── CRITERIO 4: Volumen de operaciones (muestra estadística) (0-15 pts) ─
        if n >= 60:
            score += 15; reasons.append(f"✅ {n} trades — muestra amplia")
        elif n >= 35:
            score += 10; reasons.append(f"✅ {n} trades — muestra aceptable")
        elif n >= 20:
            score += 5;  reasons.append(f"⚠️  {n} trades — muestra pequeña")
        else:
            score += 2;  reasons.append(f"⚠️  {n} trades — muestra muy pequeña")

        # ── CRITERIO 5: No-deterioro — el WR reciente ≥ WR inicial (0-15 pts) ─
        if n >= 20:
            wr_half1 = sum(r[:n//2]) / (n//2)
            wr_half2 = sum(r[n//2:]) / (n - n//2)
            if wr_half2 >= wr_half1 - 0.03:
                score += 15; reasons.append(f"✅ Sin deterioro: 1ª mitad {wr_half1*100:.1f}% → 2ª mitad {wr_half2*100:.1f}%")
            elif wr_half2 >= wr_half1 - 0.10:
                score += 7;  reasons.append(f"⚠️  Leve deterioro: {wr_half1*100:.1f}% → {wr_half2*100:.1f}%")
            else:
                score += 0;  reasons.append(f"❌ Deterioro claro: {wr_half1*100:.1f}% → {wr_half2*100:.1f}%")

        # ── CRITERIO 6: Drawdown controlado (0-10 pts) ───────────────────────
        equity   = list(np.cumsum([0.0] + p))
        roll_max = list(np.maximum.accumulate(equity))
        max_dd   = float(np.max(np.array(roll_max) - np.array(equity)))
        if max_dd < 5:
            score += 10; reasons.append(f"✅ Max drawdown ${max_dd:.2f} controlado")
        elif max_dd < 15:
            score += 5;  reasons.append(f"⚠️  Max drawdown ${max_dd:.2f}")
        else:
            score += 0;  reasons.append(f"❌ Max drawdown ${max_dd:.2f} alto")

        # ── CRITERIO 7: Profit Factor — ratio ganancia_media / pérdida_media (0-15 pts)
        # Captura el problema de comprar cerca del límite (0.95+): ganas poco
        # cuando aciertas pero pierdes mucho cuando fallas.
        # PF < 0.5 → descalifica directamente (las pérdidas doblan las ganancias)
        wins_pnl   = [x for x in p if x > 0]
        losses_pnl = [x for x in p if x < 0]
        if wins_pnl and losses_pnl:
            avg_win  = sum(wins_pnl)  / len(wins_pnl)
            avg_loss = abs(sum(losses_pnl) / len(losses_pnl))
            pf       = avg_win / avg_loss if avg_loss > 0 else 99.0
        elif wins_pnl:
            pf = 99.0   # solo ganancias
        else:
            pf = 0.0    # solo pérdidas

        if pf >= 1.2:
            score += 15; reasons.append(f"✅ Profit Factor {pf:.2f} excelente (gana>{pf:.1f}x lo que pierde)")
        elif pf >= 0.8:
            score += 8;  reasons.append(f"⚠️  Profit Factor {pf:.2f} aceptable")
        elif pf >= 0.5:
            score += 2;  reasons.append(f"❌ Profit Factor {pf:.2f} bajo (gana poco vs lo que pierde)")
        else:
            score += 0;  reasons.append(f"❌ Profit Factor {pf:.2f} crítico — DESCALIFICADO")

        # PF < 0.5 es una descalificación directa independientemente del resto del score
        pf_disqualified = (pf < 0.5 and len(losses_pnl) >= 3)

        # ── TREND: detectar si está subiendo, estable o bajando ─────────────
        if n >= 10:
            wr_q1 = sum(r[:n//3]) / max(n//3, 1)
            wr_q3 = sum(r[-(n//3):]) / max(n//3, 1)
            delta = wr_q3 - wr_q1
            if delta > 0.08:
                trend = 'SUBIENDO'
            elif delta < -0.08:
                trend = 'BAJANDO'
            else:
                trend = 'ESTABLE'
        else:
            trend = 'SIN_DATOS'

        # ── VEREDICTO FINAL ──────────────────────────────────────────────────
        if pf_disqualified:
            verdict = 'DESCARTAR'
        elif score >= 70 and wr_total >= 0.55 and avg_pnl > 0 and trend != 'BAJANDO':
            verdict = 'IMPLEMENTAR'
        elif score >= 45 and wr_total >= 0.52:
            verdict = 'ESPERAR'
        else:
            verdict = 'DESCARTAR'

        return {
            'reliability_score': score,
            'verdict':           verdict,
            'reasons':           reasons,
            'trend':             trend,
            'wr_total':          round(wr_total, 4),
            'wr_last20':         round(wr_last20, 4),
            'wr_last10':         round(wr_last10, 4),
            'avg_pnl':           round(avg_pnl, 4),
            'max_dd':            round(max_dd, 4),
            'n_trades':          n,
            'profit_factor':     round(pf, 4),
        }

    def kelly_stake(self, wr: float) -> float:
        b      = 0.90
        f_star = max(0.0, (wr * (b+1) - 1) / b)
        stake  = BASE_STAKE_USD * (f_star * KELLY_FRACTION / max(KELLY_FRACTION, 0.01))
        stake  = max(MIN_STAKE_USD, min(stake, MAX_STAKE_USD))
        if self.wr_20 < 0.45 and len(self.results) >= 10: stake *= 0.75
        if self.wr_20 > 0.65 and len(self.results) >= 10: stake *= 1.15
        return round(stake, 2)

    def reset_window(self):
        self.current_position  = None
        self.entered_this_window = False
        self.positions             = []
        self.n_buys_this_window    = 0
        self.window_realized_pnl   = 0.0
        self.peak_up_this_window   = None
        self.peak_dn_this_window   = None

    def open_position(self, side: str, price: float, stake: float, reason: str = '') -> dict:
        """Abre una posición y la registra."""
        self._pos_counter += 1
        pos = {
            'id':          self._pos_counter,
            'side':        side,
            'entry_price': price,
            'stake':       stake,
            'reason':      reason,
            'partial_sold': False,
            'sold':         False,
            'realized_pnl': 0.0,
        }
        self.positions.append(pos)
        self.n_buys_this_window += 1
        # También setear current_position para compatibilidad
        if self.current_position is None:
            self.current_position = {'side': side, 'price': price, 'stake': stake}
        self.entered_this_window = True
        return pos

    def close_partial(self, pos_id: int, sell_price: float, sell_fraction: float, winner_at_close: str = ''):
        """Cierra parcialmente una posición y registra el PnL realizado."""
        pos = next((p for p in self.positions if p['id'] == pos_id), None)
        if pos is None or pos.get('partial_sold') or pos.get('sold'):
            return 0.0
        stake_to_sell = pos['stake'] * sell_fraction
        realized, _, _ = calc_pnl_partial(pos['side'], pos['entry_price'], sell_price, pos['stake'], sell_fraction)
        pos['partial_sold']  = True
        pos['sold_fraction'] = sell_fraction
        pos['sell_price']    = sell_price
        pos['realized_pnl']  = realized
        self.window_realized_pnl += realized
        return realized

    def get_agent_state(self, secs_rem: float, feat: dict) -> dict:
        """Construye el estado del agente para pasarlo a AdvancedStrategy.decide_live()."""
        up_cur = feat['up_cur']
        dn_cur = feat['dn_cur']
        if self.peak_up_this_window is None or up_cur > self.peak_up_this_window:
            self.peak_up_this_window = up_cur
        if self.peak_dn_this_window is None or dn_cur > self.peak_dn_this_window:
            self.peak_dn_this_window = dn_cur
        return {
            'positions':  self.positions,
            'n_buys':     self.n_buys_this_window,
            'window_pnl': self.window_realized_pnl,
            'secs_rem':   secs_rem,
            'peak_up':    self.peak_up_this_window or up_cur,
            'peak_dn':    self.peak_dn_this_window or dn_cur,
        }

    def settle_window(self, up_f: float, dn_f: float) -> float:
        """
        Al cierre de la ventana, resuelve todas las posiciones abiertas.
        Retorna el PnL total de la ventana.
        """
        winner = 'UP' if up_f > dn_f else 'DOWN'
        total_pnl = self.window_realized_pnl  # PnL ya realizado (ventas parciales)

        for pos in self.positions:
            if pos.get('sold'):
                continue
            side  = pos['side']
            stake = pos['stake']
            entry = pos['entry_price']

            if pos.get('partial_sold'):
                # Solo resuelve la fracción no vendida
                remaining_fraction = 1.0 - pos.get('sold_fraction', 0.0)
                remaining_stake    = stake * remaining_fraction
                eff    = min(entry + BUY_SLIPPAGE, 0.97)
                tokens = remaining_stake / eff
                if winner == side:
                    pnl_rem = tokens * 1.0 - remaining_stake
                else:
                    fp      = dn_f if side == 'DOWN' else up_f
                    pnl_rem = tokens * fp - remaining_stake
                total_pnl += pnl_rem + pos['realized_pnl']
            else:
                # Posición completa sin tocar
                pnl = calc_pnl(side, entry, winner, up_f, dn_f, stake)
                total_pnl += pnl

        return total_pnl


# ══════════════════════════════════════════════════════════════════════════════
#  ARENA
# ══════════════════════════════════════════════════════════════════════════════

class Arena:
    def __init__(self, logs_dir: str = LOGS_DIR):
        self.logs_dir      = logs_dir
        self.agents: List[Agent] = []
        self.session_count = 0
        self._build_agents()
        self._load_state()
        self._build_strategy_list()   # pre-construir listas para el tick loop

    def _build_agents(self):
        for i, (name, _) in enumerate(FIXED_STRATEGIES):
            self.agents.append(Agent(i+1, name))
        for i, (name, _) in enumerate(NEW_STRATEGIES):
            self.agents.append(Agent(194 + i, name))
        for i, (name, _) in enumerate(EXTRA_STRATEGIES):
            self.agents.append(Agent(501 + i, name))
        for i, (name, _) in enumerate(EXTRA2_STRATEGIES):
            self.agents.append(Agent(1001 + i, name))
        for i, (name, _) in enumerate(EXTRA3_STRATEGIES):
            self.agents.append(Agent(1567 + i, name))
        for i, (name, _) in enumerate(EXTRA4_STRATEGIES):
            self.agents.append(Agent(2011 + i, name))
        for i, (name, _) in enumerate(EXTRA5_STRATEGIES):
            self.agents.append(Agent(2511 + i, name))
        for i, (name, _) in enumerate(EXTRA6_STRATEGIES):
            self.agents.append(Agent(3011 + i, name))
        for i, (name, _) in enumerate(EXTRA7_STRATEGIES):
            self.agents.append(Agent(3511 + i, name))
        for i, (name, _) in enumerate(EXTRA8_STRATEGIES):
            self.agents.append(Agent(4021 + i, name))
        # Especiales 5021-5030
        self.agents.append(Agent(5021, "Ensemble_5v"))
        self.agents.append(Agent(5022, "kNN_Patron"))
        self.agents.append(Agent(5023, "Brain_AutoOpt"))
        self.agents.append(Agent(5024, "Hibrido_E+kNN"))
        self.agents.append(Agent(5025, "AdaptKelly"))
        self.agents.append(Agent(5026, "MetaVoter"))
        self.agents.append(Agent(5027, "DynamicSel"))
        # Bots reales 5028-5030
        self.agents.append(Agent(5028, "Bot2_MomSlpAdp"))
        self.agents.append(Agent(5029, "Bot3_TripleAdp"))
        self.agents.append(Agent(5030, "BotBrain_Orig"))
        assert len(self.agents) == N_AGENTS, f"Expected {N_AGENTS}, got {len(self.agents)}"

    def _agent_by_id(self, aid: int) -> Optional[Agent]:
        for a in self.agents:
            if a.id == aid: return a
        return None

    def _load_state(self):
        if not os.path.exists(ARENA_STATE_FILE):
            print(f"  ℹ️  Sin estado previo — empezando desde cero")
            return
        # Intentar leer el JSON; si está corrupto, hacer backup y empezar limpio
        raw = None
        try:
            with open(ARENA_STATE_FILE, 'r', encoding='utf-8') as f:
                raw = f.read()
            state = json.loads(raw)
        except Exception as e:
            # JSON corrupto (escritura incompleta, truncado, etc.)
            backup = ARENA_STATE_FILE + ".corrupto"
            try:
                with open(backup, 'w', encoding='utf-8') as f:
                    f.write(raw or "")
            except Exception:
                pass
            print(f"  ⚠️  Estado corrupto (backup → {backup}) — empezando limpio: {e}")
            # Borrar el fichero corrupto para que la próxima ejecución no lo vuelva a intentar
            try:
                os.remove(ARENA_STATE_FILE)
            except Exception:
                pass
            return
        try:
            agents_data = state.get('agents', {})
            for agent in self.agents:
                d = agents_data.get(str(agent.id), {})
                if d:
                    agent.results            = deque(d.get('results', []), maxlen=100)
                    agent.pnls               = deque(d.get('pnls',    []), maxlen=100)
                    agent.capital            = d.get('capital',            CAPITAL_INICIAL)
                    agent.peak_capital       = d.get('peak_capital',       CAPITAL_INICIAL)
                    agent.consecutive_losses = d.get('consecutive_losses', 0)
                    agent.circuit_break      = d.get('circuit_break',      0)
                    agent.session_count      = d.get('session_count',      0)
            self.session_count = state.get('session_count', 0)
            print(f"  ✅ Estado cargado — sesión #{self.session_count}")
        except Exception as e:
            print(f"  ⚠️  Error aplicando estado: {e}")

    def _save_state(self):
        agents_data = {}
        for agent in self.agents:
            agents_data[str(agent.id)] = {
                'name':               agent.strategy_name,
                'results':            list(agent.results),
                'pnls':               list(agent.pnls),
                'capital':            agent.capital,
                'peak_capital':       agent.peak_capital,
                'consecutive_losses': agent.consecutive_losses,
                'circuit_break':      agent.circuit_break,
                'session_count':      agent.session_count,
                'reliability':        agent.get_reliability_score(),
            }
        payload = {'session_count': self.session_count,
                   'agents': agents_data,
                   'last_updated': datetime.now().isoformat()}
        # Escritura atómica: escribir en .tmp y luego renombrar
        tmp_file = ARENA_STATE_FILE + ".tmp"
        try:
            with open(tmp_file, 'w', encoding='utf-8') as f:
                json.dump(payload, f, indent=2)
            # En Windows rename sobre fichero existente necesita borrar primero
            if os.path.exists(ARENA_STATE_FILE):
                os.remove(ARENA_STATE_FILE)
            os.rename(tmp_file, ARENA_STATE_FILE)
        except Exception as e:
            log_error(f"Error guardando estado: {e}", e)

    def learn_all(self, verbose: bool = True):
        windows = load_windows(self.logs_dir, ROLLING_WINDOW)
        if len(windows) < 20:
            if verbose: print(f"  ⚠️  Solo {len(windows)} logs (mínimo 20)")
            return
        for ag_id in [5022, 5024]:
            ag = self._agent_by_id(ag_id)
            if ag: ag.pattern_memory.load_from_windows(windows)
        # Brain original (BotBrain_Orig) usa los mismos logs pero parametros mas conservadores
        brain_orig = self._agent_by_id(5030)
        if brain_orig:
            ok = optimize_brain(brain_orig, windows)
            if verbose and ok:
                strat = brain_orig.best_strategy.name if brain_orig.best_strategy else "—"
                print(f"  🤖 BotBrain orig → {strat[:50]}")
        brain = self._agent_by_id(5023)
        if brain:
            ok = optimize_brain(brain, windows)
            if verbose:
                if ok:
                    strat = brain.best_strategy.name if brain.best_strategy else "—"
                    m = brain.best_metrics
                    print(f"  🧠 Brain → {strat[:50]}")
                    print(f"     Val: WR={m.get('win_rate',0)*100:.1f}% PnL=${m.get('total_pnl',0):+.2f}")
                else:
                    print(f"  🧠 Brain: sin estrategia válida")
        if verbose:
            ag2512 = self._agent_by_id(5022)
            n_pat = len(ag2512.pattern_memory.patterns) if ag2512 else 0
            print(f"  🔬 kNN patrones cargados: {n_pat}")

    def process_advanced_actions(self, agent: Agent, actions: List[dict],
                                  up_cur: float, dn_cur: float):
        """Procesa las acciones de estrategias avanzadas."""
        for action in actions:
            act = action.get('action')
            if act == 'BUY':
                side  = action['side']
                price = action.get('price', up_cur if side == 'UP' else dn_cur)
                stake = max(MIN_STAKE_USD, min(action.get('stake', BASE_STAKE_USD), MAX_STAKE_USD))
                if agent.n_buys_this_window >= MAX_POSITIONS_PER_AGENT:
                    continue
                agent.open_position(side, price, stake, action.get('reason', ''))
                alog(f"  ⚡ #{agent.id} {agent.strategy_name:<22} "
                     f"BUY {side} @ ${price:.4f} ${stake:.0f} [{action.get('reason','')}]")

            elif act == 'SELL_PARTIAL':
                pos_id   = action.get('pos_id')
                sell_prc = action.get('sell_price', up_cur)
                sell_frc = action.get('sell_fraction', 0.85)
                realized = agent.close_partial(pos_id, sell_prc, sell_frc)
                alog(f"  💰 #{agent.id} {agent.strategy_name:<22} "
                     f"SELL_PARTIAL @ ${sell_prc:.4f} realized=${realized:+.2f} [{action.get('reason','')}]")

            elif act == 'SELL_ALL':
                # Cierra toda posición marcada
                for pos in agent.positions:
                    if not pos.get('sold'):
                        pos['sold'] = True

    def _build_strategy_list(self):
        """Construye una sola vez la lista de (agent, strategy) para el tick loop."""
        all_strategies = (list(FIXED_STRATEGIES) + list(NEW_STRATEGIES) +
                          list(EXTRA_STRATEGIES)  + list(EXTRA2_STRATEGIES) +
                          list(EXTRA3_STRATEGIES) + list(EXTRA4_STRATEGIES) +
                          list(EXTRA5_STRATEGIES) + list(EXTRA6_STRATEGIES) +
                          list(EXTRA7_STRATEGIES) + list(EXTRA8_STRATEGIES))
        self._agent_strategy_pairs = [
            (self.agents[i], strat)
            for i, (_, strat) in enumerate(all_strategies)
        ]
        # Separar avanzadas de simples para iterar solo lo necesario
        self._advanced_pairs = [(ag, st) for ag, st in self._agent_strategy_pairs
                                if isinstance(st, AdvancedStrategy)]
        self._simple_pairs   = [(ag, st) for ag, st in self._agent_strategy_pairs
                                if not isinstance(st, AdvancedStrategy)]

    def decide_all_live(self, ph: list, secs_rem: float,
                         up_cur: float, dn_cur: float) -> None:
        """Compatibilidad — llama a la versión fast."""
        if len(ph) < 5: return
        feat = get_features(ph)
        self.decide_all_live_fast(ph, feat, secs_rem, up_cur, dn_cur)

    def decide_all_live_fast(self, ph: list, feat: dict, secs_rem: float,
                              up_cur: float, dn_cur: float) -> bool:
        """
        Versión optimizada del tick loop.
        - Recibe feat pre-calculado (no lo recalcula aquí).
        - Itera simples solo si aún no entraron todos.
        - Retorna True cuando todos los simples ya entraron (señal para dejar de llamar).
        """
        if len(ph) < 5: return False

        # Construir listas la primera vez o si no existen
        if not hasattr(self, '_agent_strategy_pairs'):
            self._build_strategy_list()

        # ── Estrategias simples: skip si ya entraron ──────────────────────────
        all_simple_done = True
        for agent, strategy in self._simple_pairs:
            if agent.entered_this_window or agent.is_halted():
                continue
            all_simple_done = False   # al menos uno pendiente
            dec = decide_fixed(strategy, ph, agent, secs_rem)
            if dec:
                agent.open_position(dec['side'], dec['price'], dec['stake'], 'simple')
                if dec.get('trail'):
                    agent.current_position['trail'] = dec['trail']

        # ── Estrategias avanzadas: siempre en cada tick ───────────────────────
        for agent, strategy in self._advanced_pairs:
            if agent.is_halted(): continue
            if agent.n_buys_this_window >= MAX_POSITIONS_PER_AGENT: continue
            state   = agent.get_agent_state(secs_rem, feat)
            actions = strategy.decide_live(feat, ph, state)
            if actions:
                self.process_advanced_actions(agent, actions, up_cur, dn_cur)

        # ── Estrategias especiales ────────────────────────────────────────────
        specials = [
            (5021, decide_ensemble), (5022, decide_knn),   (5023, decide_brain),
            (5024, decide_hybrid),   (5025, decide_adaptive_kelly),
            (5026, decide_meta_voter),(5027, decide_dynamic_selector),
            (5028, decide_bot2),     (5029, decide_bot3),  (5030, decide_bot_brain),
        ]
        for aid, fn in specials:
            ag = self._agent_by_id(aid)
            if ag is None or ag.is_halted() or ag.entered_this_window: continue
            dec = fn(ph, ag)
            if dec:
                ag.open_position(dec['side'], dec['price'], dec['stake'])
                ag.current_position = dec

        return all_simple_done

    def decide_advanced_only(self, ph: list, feat: dict, secs_rem: float,
                              up_cur: float, dn_cur: float) -> None:
        """Solo ejecuta estrategias avanzadas (cuando todos los simples ya entraron)."""
        if not hasattr(self, '_advanced_pairs'):
            self._build_strategy_list()
        for agent, strategy in self._advanced_pairs:
            if agent.is_halted(): continue
            if agent.n_buys_this_window >= MAX_POSITIONS_PER_AGENT: continue
            state   = agent.get_agent_state(secs_rem, feat)
            actions = strategy.decide_live(feat, ph, state)
            if actions:
                self.process_advanced_actions(agent, actions, up_cur, dn_cur)

    def record_window_result(self, up_f: float, dn_f: float):
        winner = 'UP' if up_f > dn_f else 'DOWN'
        for agent in self.agents:
            # Si no operó en absoluto, no registrar
            if not agent.positions and agent.current_position is None:
                continue

            # Para agentes con multi-posición
            if agent.positions:
                total_pnl = agent.settle_window(up_f, dn_f)
                won = total_pnl > 0
                agent.record_result(won, total_pnl)
                # Actualizar current_position para log
                if agent.current_position:
                    agent.current_position['pnl']    = total_pnl
                    agent.current_position['won']     = won
                    agent.current_position['winner']  = winner

            elif agent.current_position:
                # Agente simple sin posiciones avanzadas
                pos   = agent.current_position
                side  = pos['side']
                entry = pos['price']
                stake = pos['stake']
                won   = winner == side
                eff   = min(entry + BUY_SLIPPAGE, 0.97)
                toks  = stake / eff
                if won:
                    pnl = toks * 1.0 - stake
                else:
                    fp  = dn_f if side == 'DOWN' else up_f
                    pnl = toks * fp - stake
                agent.record_result(won, pnl)
                pos['pnl']    = pnl
                pos['won']    = won
                pos['winner'] = winner

    def reset_all_windows(self):
        for agent in self.agents:
            agent.reset_window()

    def print_ranking(self):
        sorted_agents = sorted(self.agents, key=lambda a: a.capital, reverse=True)
        print(f"\n  {'#':<4} {'Estrategia':<22} {'Capital':>9} {'PnL':>9} {'WR%':>7} "
              f"{'WR20':>7} {'Trades':>7} {'St'}")
        print(f"  {'─'*78}")
        for rank, agent in enumerate(sorted_agents, 1):
            pnl   = agent.capital - CAPITAL_INICIAL
            wr    = agent.win_rate * 100
            wr20  = agent.wr_20 * 100
            status = "⛔" if agent.is_halted() else ("🔥" if wr20 > 60 else ("💤" if agent.n_trades == 0 else ""))
            pnl_str = f"+${pnl:.2f}" if pnl >= 0 else f"-${abs(pnl):.2f}"
            print(f"  {rank:<4} {agent.strategy_name:<22} ${agent.capital:>8.2f} {pnl_str:>9} "
                  f"{wr:>6.1f}% {wr20:>6.1f}% {agent.n_trades:>7} {status}")

    def save_comparativa(self):
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        sorted_agents = sorted(self.agents, key=lambda a: a.capital, reverse=True)

        def bar(pct, w=16):
            f = int(w * min(max(pct, 0), 1))
            return '█' * f + '░' * (w - f)

        lines = []
        lines.append(f"╔{'═'*80}╗")
        lines.append(f"║{'  🏟  ARENA 2500 — TORNEO COMPLETO (incl. tus 3 bots) — ' + ts:^72}║")
        lines.append(f"║{'  Sesión #' + str(self.session_count) + ' | 1500 estrategias (1497 arena + 3 bots reales)':^72}║")
        lines.append(f"╠{'═'*80}╣")
        lines.append(f"║  {'#':<4}{'Estrategia':<22}{'Capital':>9}{'PnL':>9}{'WR%':>7}{'WR20':>7}{'Trades':>7}  ║")
        lines.append(f"║  {'─'*76}  ║")

        for rank, agent in enumerate(sorted_agents, 1):
            pnl  = agent.capital - CAPITAL_INICIAL
            wr   = agent.win_rate * 100
            wr20 = agent.wr_20 * 100
            medal = "🥇" if rank==1 else ("🥈" if rank==2 else ("🥉" if rank==3 else "  "))
            pnl_s = f"+${pnl:.2f}" if pnl >= 0 else f"-${abs(pnl):.2f}"
            halt  = " ⛔" if agent.is_halted() else ""
            lines.append(
                f"║{medal}{rank:<3} {agent.strategy_name:<22}"
                f"${agent.capital:>8.2f}{pnl_s:>9}{wr:>6.1f}%{wr20:>6.1f}%"
                f"{agent.n_trades:>7}{halt:<3}║"
            )

        lines.append(f"╠{'═'*80}╣")
        lines.append(f"║  TOP 10 — CAPITAL (inicio ${CAPITAL_INICIAL:.0f}){'':44}║")
        for agent in sorted_agents[:10]:
            pct = (agent.capital - 100) / 200
            pnl = agent.capital - CAPITAL_INICIAL
            sign = "+" if pnl >= 0 else ""
            lines.append(f"║  {agent.strategy_name:<20} [{bar(0.5+pct/2)}] ${agent.capital:>7.2f} ({sign}{pnl/CAPITAL_INICIAL*100:.1f}%)  ║")

        lines.append(f"╠{'═'*80}╣")
        total_pnl_all = sum(a.total_pnl for a in self.agents)
        n_profitable  = sum(1 for a in self.agents if a.total_pnl > 0 and a.n_trades > 0)
        n_traded      = sum(1 for a in self.agents if a.n_trades > 0)
        lines.append(f"║  PnL simulado total: ${total_pnl_all:+.2f} | Rentables: {n_profitable}/{n_traded} activas{'':>15}║")

        winner = sorted_agents[0]
        diff   = winner.capital - sorted_agents[1].capital if len(sorted_agents) > 1 else 0
        lines.append(f"║  🏆 LÍDER: {winner.strategy_name} — ${winner.capital:.2f} (+${diff:.2f} vs 2º){'':>20}║")
        lines.append(f"║{'':80}║")
        lines.append(f"╚{'═'*80}╝")
        lines.append(f"\nActualizado: {ts}")
        lines.append(f"Para ver: watch -n 30 cat {COMPARATIVA_FILE}")

        try:
            with open(COMPARATIVA_FILE, 'w', encoding='utf-8') as f:
                f.write("\n".join(lines))
        except Exception as e:
            log_error(f"Error escribiendo comparativa: {e}", e)

        # Generar también los rankings en caliente
        self.save_hot_rankings()

    def save_hot_rankings(self):
        """
        Genera tres ficheros con el TOP de estrategias según las últimas
        10, 20 y 30 ventanas.  Cada ventana = un trade (si la estrategia operó).
        Para cada agente se cogen las últimas N entradas de agent.results / agent.pnls.
        """
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        def _hot_ranking(n_windows: int, filename: str):
            rows = []
            for agent in self.agents:
                # Últimas n_windows operaciones
                results_slice = list(agent.results)[-n_windows:]
                pnls_slice    = list(agent.pnls)[-n_windows:]
                if len(results_slice) < 1:
                    continue
                n_trades = len(results_slice)
                wins     = sum(results_slice)
                wr       = wins / n_trades if n_trades else 0.0
                total_pnl= sum(pnls_slice)
                avg_pnl  = total_pnl / n_trades if n_trades else 0.0
                # Score caliente: combina WR y PnL total con mínimo de trades
                if n_trades < 3:
                    score = -9999.0
                else:
                    # Penaliza poco volumen de operaciones
                    vol_factor = min(n_trades / n_windows, 1.0)
                    score = total_pnl * wr * vol_factor
                rows.append((agent, n_trades, wr, total_pnl, avg_pnl, score))

            rows.sort(key=lambda x: x[5], reverse=True)

            lines = []
            lines.append(f"╔{'═'*82}╗")
            lines.append(f"║  🔥 TOP ESTRATEGIAS — ÚLTIMAS {n_windows} VENTANAS | {ts}{'':>20}║")
            lines.append(f"╠{'═'*82}╣")
            lines.append(f"║  {'#':<4}{'Estrategia':<24}{'Trades':>7}{'WR%':>7}{'PnL$':>9}{'AvgPnL':>8}  ║")
            lines.append(f"║  {'─'*78}  ║")
            for rank, (agent, n_tr, wr, tot_pnl, avg_pnl, sc) in enumerate(rows[:25], 1):
                medal = "🥇" if rank==1 else ("🥈" if rank==2 else ("🥉" if rank==3 else "  "))
                wr_s  = f"{wr*100:.1f}%"
                pnl_s = f"+${tot_pnl:.2f}" if tot_pnl >= 0 else f"-${abs(tot_pnl):.2f}"
                avg_s = f"+${avg_pnl:.2f}" if avg_pnl >= 0 else f"-${abs(avg_pnl):.2f}"
                halt  = " ⛔" if agent.is_halted() else ""
                lines.append(
                    f"║{medal}{rank:<3} {agent.strategy_name:<24}"
                    f"{n_tr:>7}{wr_s:>8}{pnl_s:>10}{avg_s:>9}{halt:<3}║"
                )
            lines.append(f"╠{'═'*82}╣")
            # Añadir bloque "qué estrategia aplicar ahora"
            if rows and rows[0][2] >= 0.5 and rows[0][1] >= 3:
                top = rows[0][0]
                lines.append(f"║  ✅ APLICA AHORA: {top.strategy_name:<22} WR={rows[0][2]*100:.1f}% PnL={rows[0][3]:+.2f}{'':>15}║")
            else:
                lines.append(f"║  ⚠️  Sin estrategia con confianza suficiente en últimas {n_windows} ventanas{'':>15}║")
            lines.append(f"╚{'═'*82}╝")
            lines.append(f"\nActualizado: {ts}")
            lines.append(f"Para ver en tiempo real: watch -n 30 cat {filename}")

            try:
                with open(filename, 'w', encoding='utf-8') as f:
                    f.write("\n".join(lines))
            except Exception as e:
                log_error(f"Error escribiendo {filename}: {e}", e)

        _hot_ranking(10, HOT10_FILE)
        _hot_ranking(20, HOT20_FILE)
        _hot_ranking(30, HOT30_FILE)
        self.save_solidez()

    def save_solidez(self):
        """
        Genera arena_solidez.txt: ranking de estrategias por solidez/fiabilidad.
        Útil para decidir cuáles implementar en real.
        Calcula el reliability_score de cada agente con ≥15 trades.
        """
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        candidatos = []
        for agent in self.agents:
            if agent.n_trades < 15:
                continue
            rel = agent.get_reliability_score()
            candidatos.append((agent, rel))

        # Ordenar por reliability_score desc, luego por capital desc
        candidatos.sort(key=lambda x: (x[1]['reliability_score'], x[0].capital), reverse=True)

        lines = []
        lines.append(f"╔{'═'*90}╗")
        lines.append(f"║  🔬 ARENA 2500 — RANKING DE SOLIDEZ Y FIABILIDAD — {ts}{'':>15}║")
        lines.append(f"║  Úsalo para decidir qué estrategia implementar en REAL{'':>36}║")
        lines.append(f"╠{'═'*90}╣")
        lines.append(f"║  {'#':<4}{'Estrategia':<24}{'Score':>6}{'Veredicto':>12}{'Trend':>10}{'WR%':>7}{'WR20%':>7}{'AvgPnL':>8}{'Trades':>7}  ║")
        lines.append(f"║  {'─'*86}  ║")

        shown = 0
        for rank, (agent, rel) in enumerate(candidatos, 1):
            if shown >= 50:
                break
            verdict_icon = {"IMPLEMENTAR": "✅", "ESPERAR": "⚠️ ", "DESCARTAR": "❌"}.get(rel['verdict'], "  ")
            trend_icon   = {"SUBIENDO": "📈", "ESTABLE": "➡️ ", "BAJANDO": "📉", "SIN_DATOS": "❓"}.get(rel['trend'], "  ")
            lines.append(
                f"║  {rank:<4}{agent.strategy_name:<24}"
                f"{rel['reliability_score']:>5}/100"
                f"  {verdict_icon}{rel['verdict']:<10}"
                f"  {trend_icon}{rel['trend']:<9}"
                f"{rel['wr_total']*100:>6.1f}%"
                f"{rel['wr_last20']*100:>6.1f}%"
                f"  ${rel['avg_pnl']:>+6.2f}"
                f"  {rel['n_trades']:>5}  ║"
            )
            shown += 1

        lines.append(f"╠{'═'*90}╣")

        # Bloque de análisis: TOP 3 candidatas a implementar
        implementar = [(a, r) for a, r in candidatos if r['verdict'] == 'IMPLEMENTAR']
        if implementar:
            lines.append(f"║  🚀 CANDIDATAS A IMPLEMENTAR EN REAL ({len(implementar)} estrategias):{'':>28}║")
            for a, r in implementar[:5]:
                lines.append(f"║    ▸ {a.strategy_name:<24} Score={r['reliability_score']}/100 "
                             f"WR={r['wr_total']*100:.1f}% Trend={r['trend']:<9}{'':>10}║")
            lines.append(f"║{'':90}║")
            lines.append(f"║  📋 CÓMO INTERPRETAR:{'':>69}║")
            lines.append(f"║    Score ≥70 + IMPLEMENTAR + trend SUBIENDO/ESTABLE = candidata sólida{'':>18}║")
            lines.append(f"║    Score 45-69 + ESPERAR = espera más trades antes de decidir{'':>28}║")
            lines.append(f"║    Score <45 + DESCARTAR = probablemente suerte, no implementar{'':>26}║")
        else:
            lines.append(f"║  ⚠️  Ninguna estrategia alcanza criterios de implementación todavía{'':>24}║")
            lines.append(f"║  Necesitas más sesiones para que las métricas sean estadísticamente robustas{'':>14}║")

        lines.append(f"╠{'═'*90}╣")
        lines.append(f"║  ℹ️  CRITERIOS DE SOLIDEZ (cada criterio suma puntos al Score):{'':>28}║")
        lines.append(f"║    1. WR total ≥65% = 20pts | ≥58% = 13pts | ≥52% = 6pts{'':>31}║")
        lines.append(f"║    2. WR últimas 20 operaciones ≥60% = 20pts{'':>44}║")
        lines.append(f"║    3. PnL promedio por operación (AvgPnL ≥$2 = 20pts){'':>37}║")
        lines.append(f"║    4. Volumen: ≥60 trades = 15pts | ≥35 = 10pts | ≥20 = 5pts{'':>27}║")
        lines.append(f"║    5. Sin deterioro entre 1ª y 2ª mitad de trades = 15pts{'':>31}║")
        lines.append(f"║    6. Drawdown máximo controlado (<$5 = 10pts){'':>42}║")
        lines.append(f"║  ⚠️  IMPORTANTE: el Trend indica si la estrategia mejora o empeora AHORA{'':>17}║")
        lines.append(f"║    Una estrategia con Score alto pero Trend BAJANDO puede estar agotándose{'':>14}║")
        lines.append(f"╚{'═'*90}╝")
        lines.append(f"\nActualizado: {ts}")
        lines.append(f"Para ver en tiempo real: watch -n 30 cat {SOLIDEZ_FILE}")

        try:
            with open(SOLIDEZ_FILE, 'w', encoding='utf-8') as f:
                f.write("\n".join(lines))
        except Exception as e:
            log_error(f"Error escribiendo solidez: {e}", e)


# ══════════════════════════════════════════════════════════════════════════════
#  SELECTOR ADAPTATIVO — elige la mejor estrategia para el bot real
# ══════════════════════════════════════════════════════════════════════════════

class AdaptiveSelector:
    """
    Evalúa las últimas N ventanas de todos los agentes del arena y decide
    si hay que cambiar la estrategia activa que ejecuta el bot real.

    Lógica de tres capas (evita cambios por ruido estadístico):
      · CAMBIO RÁPIDO  : candidata supera a la actual en score ≥ MARGIN_FAST (20%)
                         → cambia inmediatamente
      · CAMBIO SUAVE   : candidata supera en score entre MARGIN_SOFT (5%) y MARGIN_FAST
                         → exige CONFIRM_WINDOWS ventanas consecutivas siendo mejor
      · IGNORAR        : ventaja < MARGIN_SOFT → empate estadístico, no cambiar

    FIX v2 — dos mejoras sobre la lógica original:
      1. Score real vs score fantasma: en cada ventana se recalcula el hot_score
         ACTUAL de la estrategia activa (no el recordado del pasado) para hacer
         la comparación. Evita que una estrategia en declive bloquee el cambio
         porque su score histórico era alto.
      2. Umbral dinámico por declive: si el score actual de la activa ha caído
         por debajo del DECLINE_THRESHOLD (50%) de su pico reciente, se reduce
         MARGIN_FAST a MARGIN_FAST_DECLINE (10%), facilitando el cambio antes
         de que la estrategia llegue al suelo.
    """

    WINDOW_N             = 10      # ventanas de historial para evaluar
    MIN_TRADES           = 8       # mínimo de trades en esas 10 ventanas para ser candidato
    MARGIN_FAST          = 0.25    # +25% en score → cambio inmediato (situación normal)
    MARGIN_FAST_DECLINE  = 0.12    # +12% en score → cambio inmediato (estrategia en declive)
    MARGIN_SOFT          = 0.08    # +8%  en score → requiere confirmación
    CONFIRM_WINDOWS      = 5       # ventanas consecutivas para cambio suave (era 3)
    DECLINE_THRESHOLD    = 0.50    # si score actual < 50% del pico reciente → modo declive
    # Shadow period: toda estrategia nueva observa N ventanas antes de activarse
    SHADOW_WINDOWS       = 5       # ventanas de observacion antes de adoptar
    MIN_RELIABILITY      = 55      # reliability_score minimo para ser candidata (0-100)

    def __init__(self):
        self._pending_candidate  = None   # nombre del candidato en espera de confirmacion
        self._pending_count      = 0      # cuantas ventanas lleva siendo mejor
        self._current_name       = None   # nombre de la estrategia activa
        self._current_score      = -9999.0
        self._current_score_peak = -9999.0  # pico de score de la activa en ventanas recientes
        self._change_count       = 0      # total de cambios realizados
        self._stall_count        = 0      # ventanas consecutivas sin candidato mejor ejecutable
        self._shadow_candidate   = None   # candidato en shadow period
        self._shadow_count       = 0      # ventanas que lleva en shadow

    # ── Cálculo de score caliente ─────────────────────────────────────────────

    # Agentes no ejecutables en real — nunca pueden ser seleccionados
    NON_EXECUTABLE = {
        'Ensemble_5v', 'kNN_Patron', 'Brain_AutoOpt', 'Hibrido_E+kNN',
        'AdaptKelly', 'MetaVoter', 'DynamicSel',
        'Bot2_MomSlpAdp', 'Bot3_TripleAdp', 'BotBrain_Orig',
    }

    def _is_executable(self, agent: 'Agent') -> bool:
        """Retorna False si la estrategia no puede ejecutarse en bot_adaptativo."""
        return agent.strategy_name not in self.NON_EXECUTABLE

    def _hot_score(self, agent: 'Agent') -> float:
        """
        Score robusto sobre TRES horizontes temporales (10, 20, 40 ventanas).
        Devuelve el MÍNIMO de los tres scores — la estrategia debe ser buena
        en todos los horizontes, no solo en el más reciente.

        Cada score parcial = WR × PnL_total × vol_factor × (1 - penalización_volatilidad)
        La penalización_volatilidad mide la desviación estándar de los PnLs
        normalizados por su media: alta varianza → score más bajo.

        Retorna -9999 para agentes no ejecutables o sin datos suficientes.
        """
        if not self._is_executable(agent):
            return -9999.0

        all_results = list(agent.results)
        all_pnls    = list(agent.pnls)

        scores = []
        for horizon in (10, 20, 40):
            r = all_results[-horizon:]
            p = all_pnls[-horizon:]
            n = len(r)
            min_trades_h = max(self.MIN_TRADES, horizon // 2)
            if n < min_trades_h:
                # No hay datos suficientes para este horizonte — score nulo
                scores.append(-9999.0)
                continue

            wr        = sum(r) / n
            total_pnl = sum(p)
            vol_fac   = min(n / horizon, 1.0)

            if total_pnl <= 0 or wr < 0.50:
                scores.append(-9999.0)
                continue

            # Penalización por volatilidad: std / |mean| de los PnLs
            # Una estrategia consistente tiene desviación baja respecto a su media
            if len(p) >= 4:
                mean_pnl = total_pnl / n
                std_pnl  = float(np.std(p))
                # Coeficiente de variación normalizado: 0 = consistente, 1+ = muy volátil
                cv = std_pnl / (abs(mean_pnl) + 1e-9)
                # Penalizar: reducir el score hasta un 40% si cv es muy alto
                vol_penalty = min(cv * 0.15, 0.40)
            else:
                vol_penalty = 0.0

            base_score = total_pnl * wr * vol_fac
            scores.append(base_score * (1.0 - vol_penalty))

        # Si algún horizonte no tiene datos, devolver -9999
        # (la estrategia debe demostrar solidez en TODOS los plazos)
        if any(s == -9999.0 for s in scores):
            # Excepción: si la estrategia lleva poco tiempo en el arena
            # (menos de 40 trades totales), permitir con los horizontes disponibles
            valid = [s for s in scores if s != -9999.0]
            if not valid or len(all_results) < 20:
                return -9999.0
            return min(valid)

        return min(scores)

    # ── Extracción de params legibles para el JSON ────────────────────────────

    def _extract_params(self, agent: 'Agent') -> dict:
        """Extrae métricas clave del agente para serializar en active_strategy.json."""
        results_slice = list(agent.results)[-self.WINDOW_N:]
        pnls_slice    = list(agent.pnls)[-self.WINDOW_N:]
        n = len(results_slice)
        return {
            'n_trades_window':  n,
            'wr_window':        round(sum(results_slice) / n, 4) if n else 0,
            'pnl_window':       round(sum(pnls_slice), 4),
            'capital':          round(agent.capital, 4),
            'wr_total':         round(agent.win_rate, 4),
            'n_trades_total':   agent.n_trades,
        }

    # ── Evaluación principal (llamar al final de cada ventana) ────────────────

    def _passes_reliability(self, agent: 'Agent') -> bool:
        """
        Filtro obligatorio antes de adoptar cualquier estrategia.
        Usa el reliability_score existente del agente.
        Retorna True si la estrategia tiene solidez suficiente.
        """
        try:
            rel = agent.get_reliability_score()
            rs  = rel.get('reliability_score', 0)
            verdict = rel.get('verdict', 'DESCARTAR')
            pf = rel.get('profit_factor', 1.0)
            if verdict == 'DESCARTAR':
                return False
            if rs < self.MIN_RELIABILITY:
                return False
            if pf < 0.5:
                return False
            return True
        except Exception:
            return False  # ante la duda, no adoptar

    def evaluate(self, agents: list, session_count: int) -> Optional[dict]:
        """
        Evalua todos los agentes y actualiza active_strategy.json si procede.
        Solo considera agentes ejecutables en real (excluye los 10 especiales).
        Retorna el dict que se escribe, o None si no hay cambio.

        v3 — tres mejoras adicionales sobre FIX v2:
          · Filtro reliability: solo candidatas con reliability_score >= MIN_RELIABILITY
            y veredicto != DESCARTAR y profit_factor >= 0.5
          · Shadow period: toda estrategia nueva pasa SHADOW_WINDOWS ventanas de
            observacion antes de activarse, aunque supere el umbral rapido.
            Si deja de ser la mejor durante el shadow, se descarta.
          · _hot_score ahora usa 3 horizontes (10/20/40) con el minimo de los tres.
        """
        # ── Encontrar el mejor candidato EJECUTABLE con reliability suficiente ─
        best_agent = None
        best_score = -9999.0
        active_agent = None

        for agent in agents:
            if agent.is_halted():
                continue
            if not self._is_executable(agent):
                continue
            sc = self._hot_score(agent)
            if agent.strategy_name == self._current_name:
                active_agent = agent
            # Solo considerar candidatos que pasen el filtro de reliability
            if sc > best_score and (
                agent.strategy_name == self._current_name
                or self._passes_reliability(agent)
            ):
                best_score = sc
                best_agent = agent

        if best_agent is None:
            self._stall_count += 1
            if self._stall_count % 5 == 0:
                print(f"  ⚠️  AdaptiveSelector: {self._stall_count} ventanas sin candidato valido "
                      f"(reliability insuficiente o mercado dificil)")
            # Limpiar shadow si no hay candidato valido
            self._shadow_candidate = None
            self._shadow_count     = 0
            return None

        # ── Primera vez: entrar en shadow antes de adoptar ────────────────────
        if self._current_name is None:
            candidate_name = best_agent.strategy_name
            if self._shadow_candidate == candidate_name:
                self._shadow_count += 1
            else:
                self._shadow_candidate = candidate_name
                self._shadow_count     = 1
                print(f"  👁  Shadow period iniciado para primera estrategia '{candidate_name}' "
                      f"(0/{self.SHADOW_WINDOWS} ventanas)")
                return None
            if self._shadow_count < self.SHADOW_WINDOWS:
                print(f"  👁  Shadow '{candidate_name}': {self._shadow_count}/{self.SHADOW_WINDOWS} ventanas")
                return None
            # Shadow completado — adoptar
            self._shadow_candidate = None
            self._shadow_count     = 0
            self._stall_count      = 0
            return self._do_change(best_agent, best_score, session_count,
                                   reason=f"primera estrategia adoptada tras {self.SHADOW_WINDOWS} ventanas shadow")

        # ── Recalcular score REAL de la activa ───────────────────────────────
        if active_agent is not None:
            current_score_real = self._hot_score(active_agent)
        else:
            current_score_real = self._current_score

        if current_score_real > 0 and current_score_real > self._current_score_peak:
            self._current_score_peak = current_score_real

        # ── Umbral dinamico segun declive de la activa ───────────────────────
        in_decline = (
            self._current_score_peak > 0
            and current_score_real > 0
            and current_score_real < self._current_score_peak * self.DECLINE_THRESHOLD
        )
        effective_margin_fast = self.MARGIN_FAST_DECLINE if in_decline else self.MARGIN_FAST
        stall_factor          = max(0.0, 1.0 - self._stall_count * 0.05)
        effective_margin_fast = effective_margin_fast * stall_factor
        effective_margin_soft = self.MARGIN_SOFT * stall_factor

        if current_score_real <= 0:
            relative_advantage = 1.0
        else:
            relative_advantage = (best_score - current_score_real) / abs(current_score_real)

        candidate_name = best_agent.strategy_name

        if in_decline:
            print(f"  📉 Activa '{self._current_name}' en declive: "
                  f"score={current_score_real:.2f} (pico={self._current_score_peak:.2f}, "
                  f"{current_score_real/self._current_score_peak*100:.0f}%) "
                  f"→ umbral rapido reducido a {effective_margin_fast*100:.0f}%")

        # ── Si el candidato #1 ES el actual, actualizar y resetear shadow ─────
        if candidate_name == self._current_name:
            self._current_score     = best_score
            self._pending_candidate = None
            self._pending_count     = 0
            self._stall_count       = 0
            self._shadow_candidate  = None
            self._shadow_count      = 0
            return None

        # ── CAPA 0: ventaja insignificante → ignorar ──────────────────────────
        if relative_advantage < effective_margin_soft:
            self._stall_count      += 1
            self._pending_candidate = None
            self._pending_count     = 0
            self._shadow_candidate  = None
            self._shadow_count      = 0
            if self._stall_count >= 20:
                print(f"  🔁 AdaptiveSelector: {self._stall_count} ventanas estancado "
                      f"→ forzando cambio a '{candidate_name}'")
                self._stall_count = 0
                return self._do_change(
                    best_agent, best_score, session_count,
                    reason=f"forzado tras {self._stall_count+20} ventanas estancado sin candidato claro"
                )
            return None

        # ── SHADOW PERIOD — obligatorio para cualquier cambio ────────────────
        # Independientemente de si la ventaja es grande o moderada,
        # el candidato debe mantenerse como mejor durante SHADOW_WINDOWS ventanas.
        if candidate_name == self._shadow_candidate:
            self._shadow_count += 1
        else:
            # Nuevo candidato — reiniciar shadow
            self._shadow_candidate = candidate_name
            self._shadow_count     = 1
            self._pending_candidate = None
            self._pending_count     = 0
            rel_info = ""
            try:
                rel = best_agent.get_reliability_score()
                rel_info = (f" | reliability={rel['reliability_score']}/100 "
                            f"PF={rel.get('profit_factor', 0):.2f} {rel['verdict']}")
            except Exception:
                pass
            print(f"  👁  Shadow iniciado para '{candidate_name}' "
                  f"(ventaja={relative_advantage*100:.1f}%{rel_info})")
            return None

        remaining_shadow = self.SHADOW_WINDOWS - self._shadow_count
        if remaining_shadow > 0:
            print(f"  👁  Shadow '{candidate_name}': {self._shadow_count}/{self.SHADOW_WINDOWS} "
                  f"ventanas (ventaja={relative_advantage*100:.1f}%)")
            return None

        # Shadow completado — ahora aplicar la logica de capas para el cambio
        decline_note = " [activa en declive]" if in_decline else ""
        self._shadow_candidate  = None
        self._shadow_count      = 0
        self._stall_count       = 0
        self._pending_candidate = None
        self._pending_count     = 0

        return self._do_change(
            best_agent, best_score, session_count,
            reason=(f"supera a '{self._current_name}' por {relative_advantage*100:.1f}%"
                    f" durante {self.SHADOW_WINDOWS} ventanas shadow{decline_note}"
                    f" | reliability OK")
        )

    # ── Escritura atómica de active_strategy.json ─────────────────────────────

    def _do_change(self, agent: 'Agent', score: float,
                   session_count: int, reason: str) -> dict:
        self._change_count += 1
        ts = datetime.now().isoformat()

        payload = {
            'strategy_name':      agent.strategy_name,
            'agent_id':           agent.id,
            'score':              round(score, 6),
            'params':             self._extract_params(agent),
            'changed_at_session': session_count,
            'changed_at':         ts,
            'reason':             reason,
            'total_changes':      self._change_count,
        }

        tmp = ACTIVE_STRATEGY_FILE + ".tmp"
        try:
            with open(tmp, 'w', encoding='utf-8') as f:
                json.dump(payload, f, indent=2)
            if os.path.exists(ACTIVE_STRATEGY_FILE):
                os.remove(ACTIVE_STRATEGY_FILE)
            os.rename(tmp, ACTIVE_STRATEGY_FILE)
        except Exception as e:
            log_error(f"AdaptiveSelector: error escribiendo {ACTIVE_STRATEGY_FILE}: {e}", e)
            return payload

        prev = self._current_name or '—'
        self._current_name       = agent.strategy_name
        self._current_score      = score
        self._current_score_peak = score  # resetear pico al adoptar nueva estrategia

        msg = (f"  ✅ ESTRATEGIA ACTIVA → '{agent.strategy_name}' "
               f"(antes: '{prev}') | {reason}")
        print(msg)
        alog(msg)
        alog(f"     Score={score:.4f} | WR10={payload['params']['wr_window']*100:.1f}% "
             f"| PnL10={payload['params']['pnl_window']:+.2f} | sesión #{session_count}")

        return payload


# ══════════════════════════════════════════════════════════════════════════════
#  TRADER
# ══════════════════════════════════════════════════════════════════════════════

class PolymarketTrader:
    def __init__(self):
        self.client       = None
        self.account      = None
        self.token_ids    = {}
        self._error_counts = {}
        self._price_stream = PriceStream()   # WebSocket en background

    def initialize(self) -> bool:
        try:
            pk = PRIVATE_KEY if PRIVATE_KEY.startswith('0x') else '0x' + PRIVATE_KEY
            pw = PROXY_WALLET if PROXY_WALLET.startswith('0x') else '0x' + PROXY_WALLET
            self.account = Account.from_key(pk)
            self.client  = ClobClient(HOST, key=pk, chain_id=CHAIN_ID,
                                      signature_type=SIGNATURE_TYPE, funder=pw)
            creds = self.client.create_or_derive_api_creds()
            self.client.set_api_creds(creds)
            print(f"✅ Trader inicializado | Wallet: {self.account.address}")
            return True
        except Exception as e:
            log_error(f"Error init: {e}", e); return False

    def load_market_from_slug(self, slug: str) -> bool:
        self.token_ids = {}; self._error_counts = {}
        try:
            resp = requests.get("https://gamma-api.polymarket.com/events",
                                params={"slug": slug}, timeout=5)
            resp.raise_for_status()
            data = resp.json()
            if not data: return False
            market = data[0].get("markets", [{}])[0]
            print(f"  Mercado: {market.get('question','N/A')[:60]}...")
            for token in market.get("tokens", []):
                outcome  = token.get("outcome", "").upper()
                token_id = token.get("token_id") or token.get("tokenId")
                if outcome in ["YES","UP"]:    self.token_ids["UP"]   = token_id
                elif outcome in ["NO","DOWN"]: self.token_ids["DOWN"] = token_id
            if "UP" not in self.token_ids or "DOWN" not in self.token_ids:
                clob_ids = market.get("clobTokenIds", [])
                outcomes = market.get("outcomes", [])
                if isinstance(outcomes, str):
                    try: outcomes = json.loads(outcomes)
                    except: pass
                if isinstance(clob_ids, str):
                    try: clob_ids = json.loads(clob_ids)
                    except: pass
                for i, outcome in enumerate(outcomes):
                    if i < len(clob_ids):
                        o = str(outcome).upper()
                        if "UP" in o or "YES" in o:    self.token_ids["UP"]   = clob_ids[i]
                        elif "DOWN" in o or "NO" in o: self.token_ids["DOWN"] = clob_ids[i]
            if "UP" not in self.token_ids or "DOWN" not in self.token_ids:
                return False
            # ── Arrancar (o reiniciar) el WebSocket con los nuevos token_ids ──
            self._price_stream.stop()
            self._price_stream = PriceStream()
            self._price_stream.start(self.token_ids)
            print(f"  📡 PriceStream WS arrancado para {slug}")
            return True
        except Exception as e:
            log_error(f"Error cargando mercado {slug}: {e}", e); return False

    def get_price(self, side: str) -> Optional[float]:
        """Fallback HTTP — solo se usa si el WebSocket no tiene precio aún."""
        if side not in self.token_ids: return None
        token_id = self.token_ids[side]
        try:
            result = self.client.get_midpoint(token_id)
            if result and isinstance(result, dict) and 'mid' in result:
                price = float(result['mid'])
            else: return None
            price = min(max(price, 0.0), 1.0)
            self._error_counts[side] = 0
            return price
        except Exception as e:
            self._error_counts[side] = self._error_counts.get(side, 0) + 1
            if self._error_counts[side] == 1:
                log_error(f"Error precio {side}: {e}", e)
            return None

    def get_both_prices(self) -> Tuple[Optional[float], Optional[float]]:
        """
        Lee precios desde el WebSocket en memoria — instantáneo, 0 peticiones HTTP.
        Si el stream aún no tiene datos (arranque), hace fallback a HTTP una vez.
        """
        up, dn = self._price_stream.get_prices()
        if up is not None and dn is not None:
            return up, dn
        # Fallback HTTP solo en el arranque hasta que el WS tenga datos
        up = up if up is not None else self.get_price("UP")
        dn = dn if dn is not None else self.get_price("DOWN")
        return up, dn


# ══════════════════════════════════════════════════════════════════════════════
#  WINDOW LOGGER
# ══════════════════════════════════════════════════════════════════════════════

class WindowLogger:
    def __init__(self, slug: str, interval_min: int):
        self.slug          = slug; self.interval_min = interval_min
        self.session_start = datetime.now().isoformat()
        self.price_history = []; self.final_result = {}

    def log_tick(self, up: float, down: float, secs: float):
        self.price_history.append({"time": datetime.now().isoformat(),
                                    "seconds_remaining": round(secs, 2),
                                    "up": round(up, 4), "down": round(down, 4)})

    def log_final(self, up: float, down: float):
        self.final_result = {"winner": "UP" if up > down else "DOWN",
                              "final_up": round(up, 4), "final_down": round(down, 4)}

    def save(self, logs_dir: str) -> str:
        Path(logs_dir).mkdir(parents=True, exist_ok=True)
        ts   = datetime.now().strftime("%Y%m%d_%H%M%S")
        slug = re.sub(r'[^a-zA-Z0-9_-]', '_', self.slug)[:40]
        fn   = f"{logs_dir}/{ts}_{slug}_arena200.json"
        try:
            with open(fn, 'w', encoding='utf-8') as f:
                # Registrar el lado que apostó la estrategia top del arena en esta ventana
                _arena_side = None
                try:
                    from pathlib import Path as _Path
                    import json as _json
                    _asf = ACTIVE_STRATEGY_FILE
                    if os.path.exists(_asf):
                        with open(_asf, 'r') as _af:
                            _as = _json.load(_af)
                        _arena_side = _as.get('side') or _as.get('last_side')
                except Exception:
                    pass
                json.dump({'slug': self.slug, 'start_time': self.session_start,
                           'end_time': datetime.now().isoformat(),
                           'interval_min': self.interval_min,
                           'price_history': self.price_history,
                           'final_result': self.final_result,
                           'arena_side': _arena_side,
                           'actual_trade': {'executed': False}},
                          f, indent=2, ensure_ascii=False)
        except Exception as e:
            log_error(f"Error guardando log: {e}", e); return "error"
        return fn


# ══════════════════════════════════════════════════════════════════════════════
#  HELPERS DE SLUG
# ══════════════════════════════════════════════════════════════════════════════

def detectar_intervalo_slug(slug: str) -> Tuple[int, str]:
    m = re.search(r'-(\d+)m-(\d+)$', slug)
    if m:
        mins = int(m.group(1))
        return mins, f"-{mins}m-"
    return 5, "-5m-"

def construir_siguiente_slug(slug: str) -> Optional[str]:
    try:
        mins, sep = detectar_intervalo_slug(slug)
        parts = slug.split(sep)
        if len(parts) != 2: return None
        return f"{parts[0]}{sep}{int(parts[1]) + mins * 60}"
    except Exception as e:
        log_error(f"Error siguiente slug: {e}", e); return None

def tiempo_restante(intervalo: int) -> Tuple[int, int]:
    now   = datetime.now()
    start = now.replace(minute=(now.minute // intervalo) * intervalo, second=0, microsecond=0)
    delta = start + timedelta(minutes=intervalo) - now
    secs  = int(delta.total_seconds())
    return divmod(secs, 60)


# ══════════════════════════════════════════════════════════════════════════════
#  TRAILING STOP EN VIVO
# ══════════════════════════════════════════════════════════════════════════════

class LiveTrailingStop:
    def __init__(self, side: str, entry_price: float, trail_pct: float):
        self.side = side; self.peak = entry_price
        self.trail = trail_pct; self.triggered = False

    def update(self, cur: float) -> bool:
        if self.triggered: return True
        self.peak = max(self.peak, cur)
        if self.peak - cur >= self.peak * self.trail:
            self.triggered = True
        return self.triggered


# ══════════════════════════════════════════════════════════════════════════════
#  MAIN
# ══════════════════════════════════════════════════════════════════════════════

def main():
    parser = argparse.ArgumentParser(description='Polymarket Arena 200')
    parser.add_argument('--logs',  default=None)
    parser.add_argument('--stake', type=float, default=BASE_STAKE_USD)
    parser.add_argument('--asset', default='btc',
                        choices=['btc','eth','sol','xrp'],
                        help='Activo a seguir (btc/eth/sol/xrp)')
    parser.add_argument('--url', default=None,
                        help='URL o slug del mercado (opcional — si no se pasa, se genera automáticamente)')
    args = parser.parse_args()

    # Inicializar nombres de fichero según el activo ANTES de todo lo demás
    init_asset_files(args.asset)
    if args.logs:
        global LOGS_DIR
        LOGS_DIR = args.logs

    print("=" * 80)
    print(f"  🏟  POLYMARKET ARENA 2500 — {N_AGENTS} ESTRATEGIAS EN PAPEL — {args.asset.upper()}")
    print("=" * 80)
    print(f"  Activo  : {args.asset.upper()}")
    print(f"  Logs    : {LOGS_DIR}")
    print(f"  Capital : ${CAPITAL_INICIAL:.0f}/estrategia × {N_AGENTS} = ${CAPITAL_INICIAL*N_AGENTS:.0f} total simulado")
    print(f"  Stake   : ${args.stake:.0f} base | ${MIN_STAKE_USD:.0f}-${MAX_STAKE_USD:.0f} Kelly")
    print(f"  Fijas: 196 | Nuevas v500: 307 | Extra1: 490 | Extra2: 566 | Extra3: 451 | Extra4(v2500): 509 | Esp: 7 | Bots: 3")
    print(f"  ⭐ 2518 Bot2_MomSlpAdp | 2519 Bot3_TripleAdp | 2520 BotBrain_Orig")
    print(f"  🔥 Rankings calientes: {HOT10_FILE} | {HOT20_FILE} | {HOT30_FILE}")
    print(f"  🔬 Solidez/fiabilidad: {SOLIDEZ_FILE}  ← usa esto para decidir qué implementar en REAL")
    print(f"  Sin dinero real — 100%% simulado")
    print("=" * 80)

    trader = PolymarketTrader()
    if not trader.initialize():
        print("  ❌ Error inicializando trader.")
        return

    arena    = Arena(logs_dir=LOGS_DIR)
    selector = AdaptiveSelector()
    print(f"\n  Cargando logs y entrenando...")
    arena.learn_all(verbose=True)
    arena.print_ranking()

    # ── Construir slug: desde --url o automático ──────────────────────────────
    if args.url:
        market_input = args.url.strip()
        print(f"\n  URL: {market_input}")
    else:
        ts_now       = int(datetime.now().timestamp())
        ts_slot      = (ts_now // 300) * 300
        market_input = f"https://polymarket.com/event/{args.asset}-updown-5m-{ts_slot}"
        print(f"\n  Slug automático: {market_input}")

    if "polymarket.com" in market_input:
        if "/event/" in market_input:
            slug = market_input.split("/event/")[1].split("?")[0]
        else:
            parts = market_input.split("/")
            slug  = next((p for p in parts if re.search(r'-\d+m-', p)), None)
            if slug: slug = slug.split("?")[0]
            else:    print("  No se pudo extraer slug"); return
    else:
        slug = market_input.split("?")[0]

    if not slug: print("  URL inválida"); return
    print(f"  Slug: {slug}")
    if not trader.load_market_from_slug(slug):
        print("  Error cargando mercado"); return

    for _ in range(3):
        up_t, dn_t = trader.get_both_prices()
        if up_t and dn_t:
            print(f"  ✅ Precios OK: UP=${up_t:.4f} DOWN=${dn_t:.4f}")
            break
        time.sleep(0.3)

    print(f"\n  🏟  ARENA 500 ACTIVA — {len(arena.agents)} estrategias\n")
    alog_sep("ARENA 500 ARRANCA")
    alog(f"Slug: {slug} | Agentes: {len(arena.agents)}")

    try:
        while True:
            arena.session_count += 1
            for agent in arena.agents:
                agent.tick()

            intervalo, _ = detectar_intervalo_slug(slug)
            logger = WindowLogger(slug, intervalo)
            arena.reset_all_windows()

            trailing_stops: Dict[int, Optional[LiveTrailingStop]] = {a.id: None for a in arena.agents}

            now      = datetime.now()
            start_f  = now.replace(minute=(now.minute // intervalo) * intervalo,
                                   second=0, microsecond=0)
            deadline = start_f + timedelta(minutes=intervalo)

            m0, s0 = tiempo_restante(intervalo)
            n_halted = sum(1 for a in arena.agents if a.is_halted())
            n_active = len(arena.agents) - n_halted

            if arena.session_count % REOPTIMIZE_EVERY_N == 0:
                print(f"\n  🔄 Re-entrenando agentes...")
                arena.learn_all(verbose=False)

            print(f"\n{'═'*80}")
            print(f"  SESIÓN #{arena.session_count} | {slug[:50]}")
            print(f"  Activos: {n_active}/{N_AGENTS} | Cierre en {m0}:{s0:02d}")
            print(f"{'─'*80}")
            alog_sep(f"SESIÓN #{arena.session_count} | {slug}")

            up_price = down_price = None

            # ── Pre-filtros para evitar iterar 5040 agentes en cada tick ─────
            _all_simple_done   = False   # True cuando todos los simples ya entraron
            _feat_cache        = None    # cache de features del último tick
            _feat_cache_len    = 0       # longitud de ph cuando se calculó
            _tick_count        = 0       # contador de ticks para throttle de status
            _decide_thread     = None    # thread de decisiones en background
            # Throttle de historial: aunque el loop corre a 0.1s gracias al WS,
            # solo añadimos un tick al price_history cada 1 segundo para que las
            # estrategias reciban los mismos datos temporales con que fueron calibradas.
            _last_tick_time    = 0.0     # epoch del último tick añadido al historial

            import heapq

            while True:
                secs_rem = (deadline - datetime.now()).total_seconds()
                mins = int(secs_rem) // 60
                secs = int(secs_rem) % 60

                if secs_rem <= 0:
                    up_f, dn_f = trader.get_both_prices()
                    if up_f is None: up_f = up_price or 0.5
                    if dn_f is None: dn_f = down_price or 0.5

                    print(f"\n  Ventana cerrada. UP=${up_f:.4f} DOWN=${dn_f:.4f}")
                    logger.log_final(up_f, dn_f)
                    winner = "UP" if up_f > dn_f else "DOWN"

                    arena.record_window_result(up_f, dn_f)

                    # Actualizar kNN
                    for ag_id in [2512, 2514]:
                        ag = arena._agent_by_id(ag_id)
                        if ag and len(logger.price_history) >= KNN_PATTERN_LEN:
                            feat = get_features(logger.price_history)
                            ag.pattern_memory.add(feat.get('pattern'), winner)

                    n_traded = sum(1 for a in arena.agents
                                   if a.positions or a.current_position)
                    n_won    = sum(1 for a in arena.agents
                                   if a.current_position and a.current_position.get('won'))
                    print(f"  Ganador: {winner} | Operaron: {n_traded} | Ganaron: {n_won}")

                    for agent in sorted(arena.agents, key=lambda a: a.capital, reverse=True)[:5]:
                        pos = agent.current_position
                        if pos and 'pnl' in pos:
                            flag = "✅" if pos.get('won') else "❌"
                            rel  = agent.get_reliability_score()
                            sol_str = f"[{rel['reliability_score']}/100 {rel['verdict']} {rel['trend']}]" if rel['verdict'] != 'SIN_DATOS' else ""
                            alog(f"  [{flag}] #{agent.id} {agent.strategy_name:<22} "
                                 f"PnL ${pos.get('pnl',0):+.2f} | Capital ${agent.capital:.2f} {sol_str}")

                    time.sleep(2)
                    break

                # Leer precios — siempre frescos desde el WebSocket (0 HTTP)
                up_price, down_price = trader.get_both_prices()
                if up_price is None or down_price is None:
                    print(f"  Esperando precios... {mins}:{secs:02d}", end="\r")
                    time.sleep(POLL_INTERVAL)
                    continue

                # ── Throttle de historial: añadir tick solo cada ~1 segundo ──
                _now = time.time()
                if _now - _last_tick_time < 1.0:
                    time.sleep(POLL_INTERVAL)
                    continue
                _last_tick_time = _now

                logger.log_tick(up_price, down_price, secs_rem)
                ph = logger.price_history
                _tick_count += 1

                # ── Escribir status para el dashboard ─────────────────────────
                try:
                    # Estrategia candidata actual (mejor agente en este momento)
                    _cand_name = '—'
                    try:
                        _cand = max(
                            (a for a in arena.agents if not a.is_halted()),
                            key=lambda a: selector._hot_score(a),
                            default=None
                        )
                        if _cand:
                            _cand_name = _cand.strategy_name
                    except Exception:
                        pass
                    # Top 3 candidatas por hot_score
                    _top3 = []
                    try:
                        _scored = [
                            (a, selector._hot_score(a))
                            for a in arena.agents
                            if not a.is_halted() and selector._hot_score(a) > -9999
                        ]
                        _scored.sort(key=lambda x: x[1], reverse=True)
                        for _ag, _sc in _scored[:3]:
                            _r = list(_ag.results)[-selector.WINDOW_N:]
                            _p = list(_ag.pnls)[-selector.WINDOW_N:]
                            _wr = round(sum(_r) / len(_r) * 100, 1) if _r else 0
                            _top3.append({
                                "name":  _ag.strategy_name,
                                "score": round(_sc, 4),
                                "wr":    _wr,
                                "pnl":   round(sum(_p), 2),
                                "n":     len(_r),
                            })
                    except Exception:
                        pass
                    # Score de la estrategia activa
                    _active_score = 0
                    try:
                        _active_ag = next(
                            (a for a in arena.agents
                             if a.strategy_name == selector._current_name), None)
                        if _active_ag:
                            _active_score = round(selector._hot_score(_active_ag), 4)
                    except Exception:
                        pass
                    _st = {
                        "asset":            args.asset.upper(),
                        "up":               up_price,
                        "down":             down_price,
                        "ts":               time.time(),
                        "secs_rem":         int(secs_rem),
                        "slug":             slug,
                        "session_count":    arena.session_count,
                        "candidate":        _cand_name,
                        "active_strategy":  selector._current_name or '—',
                        "active_score":     _active_score,
                        "top3":             _top3,
                    }
                    with open(STATUS_FILE + ".tmp", 'w') as _sf:
                        json.dump(_st, _sf)
                    os.replace(STATUS_FILE + ".tmp", STATUS_FILE)
                except Exception:
                    pass

                # ── Trailing stops — solo agentes que tienen trailing activo ──
                active_trails = {aid: ts for aid, ts in trailing_stops.items() if ts is not None}
                for aid, ts_stop in active_trails.items():
                    agent = arena._agent_by_id(aid)
                    if agent and agent.current_position and secs_rem > 10:
                        cur = up_price if agent.current_position['side'] == 'UP' else down_price
                        if ts_stop.update(cur):
                            pos = agent.current_position
                            eff = min(pos['price'] + BUY_SLIPPAGE, 0.97)
                            toks = pos['stake'] / eff
                            pnl  = toks * SELL_TOKENS * cur * (1 - SELL_LOSS_PCT) - pos['stake']
                            pos['trailing_closed'] = True
                            pos['pnl'] = pnl; pos['won'] = pnl > 0
                            agent.entered_this_window = True
                            agent.current_position = None
                            trailing_stops[aid] = None

                # ── Decisiones en thread separado para no bloquear el loop ──
                if secs_rem > 20:
                    if len(ph) != _feat_cache_len:
                        _feat_cache     = get_features(ph)
                        _feat_cache_len = len(ph)

                    if _decide_thread is None or not _decide_thread.is_alive():
                        import threading
                        def _run_decisions(ph_snap, feat_snap, secs_snap, up_snap, dn_snap):
                            nonlocal _all_simple_done
                            if not _all_simple_done:
                                _all_simple_done = arena.decide_all_live_fast(
                                    ph_snap, feat_snap, secs_snap, up_snap, dn_snap)
                                for agent in arena.agents:
                                    pos = agent.current_position
                                    if pos and pos.get('trail') and trailing_stops.get(agent.id) is None:
                                        trailing_stops[agent.id] = LiveTrailingStop(
                                            pos['side'], pos['price'], pos['trail'])
                            else:
                                arena.decide_advanced_only(ph_snap, feat_snap, secs_snap, up_snap, dn_snap)

                        _decide_thread = threading.Thread(
                            target=_run_decisions,
                            args=(list(ph), dict(_feat_cache), secs_rem, up_price, down_price),
                            daemon=True)
                        _decide_thread.start()

                # ── Status — cada 2 ticks para no calcular sumas en cada tick ─
                if _tick_count % 2 == 0:
                    n_open  = sum(1 for a in arena.agents if a.positions or a.current_position)
                    n_multi = sum(1 for a in arena.agents if len(a.positions) > 1)
                    top3    = heapq.nlargest(3, arena.agents, key=lambda a: a.capital)
                    top3_str = " | ".join(f"#{a.id}{a.strategy_name[:6]}=${a.capital:.0f}" for a in top3)
                    _status_str = (f"  UP ${up_price:.4f} DN ${down_price:.4f} | {mins}:{secs:02d} | "
                                   f"open:{n_open} multi:{n_multi} | {top3_str}")
                print(_status_str if '_status_str' in dir() else
                      f"  UP ${up_price:.4f} DN ${down_price:.4f} | {mins}:{secs:02d}", end="\r")

                time.sleep(POLL_INTERVAL)

            print()
            log_file = logger.save(LOGS_DIR)
            print(f"  📄 Log guardado: {log_file}")

            arena._save_state()
            arena.print_ranking()
            arena.save_comparativa()

            # ── Selector adaptativo: actualizar active_strategy.json ──────────
            adopted = selector.evaluate(arena.agents, arena.session_count)
            if adopted:
                print(f"  📝 active_strategy.json actualizado → {adopted['strategy_name']}")
            else:
                cur = selector._current_name or '(aún sin adoptar)'
                print(f"  📊 Estrategia activa mantenida: {cur}")

            # Mostrar en consola las TOP 3 estrategias más calientes (últimas 10 ventanas)
            print(f"\n  🔥 TOP CALIENTE (últimas 10 ventanas):")
            hot_rows = []
            for agent in arena.agents:
                r = list(agent.results)[-10:]; p = list(agent.pnls)[-10:]
                if len(r) < 3: continue
                wr = sum(r)/len(r); tot = sum(p)
                hot_rows.append((agent, wr, tot, len(r)))
            hot_rows.sort(key=lambda x: x[2]*x[1], reverse=True)
            for ag, wr, tot, n in hot_rows[:3]:
                sign = "+" if tot >= 0 else ""
                print(f"     {ag.strategy_name:<24} WR={wr*100:.1f}% PnL={sign}${tot:.2f} ({n} trades)")

            siguiente = construir_siguiente_slug(slug)
            if siguiente is None:
                print("  No se pudo construir siguiente slug"); break

            print(f"\n  Siguiente: {siguiente}")
            for _ in range(2):
                if trader.load_market_from_slug(siguiente): break
                time.sleep(5)
            else:
                print("  Error cargando siguiente mercado"); break

            slug = siguiente
            print()

    except KeyboardInterrupt:
        print("\n\n  Arena 1500 detenida.")
        arena._save_state()
        arena.print_ranking()
        arena.save_comparativa()
        alog_sep("ARENA 2500 DETENIDA")
        for agent in sorted(arena.agents, key=lambda a: a.capital, reverse=True):
            pnl = agent.capital - CAPITAL_INICIAL
            alog(f"  #{agent.id:<3} {agent.strategy_name:<25} "
                 f"Capital=${agent.capital:.2f} PnL={pnl:+.2f} "
                 f"WR={agent.win_rate*100:.1f}% T={agent.n_trades}")
        print(f"\n  Estado: {ARENA_STATE_FILE} | Comp: {COMPARATIVA_FILE} | Log: {ARENA_LOG_FILE}")

    except Exception as e:
        log_error(f"Error crítico: {e}", e)
        print(f"\n  Error crítico: {e}")
        arena._save_state()


if __name__ == "__main__":
    main()
