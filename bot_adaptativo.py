"""
╔══════════════════════════════════════════════════════════════════════════════╗
║              BOT ADAPTATIVO — ESTRATEGIA DINÁMICA PARA $20                 ║
╠══════════════════════════════════════════════════════════════════════════════╣
║                                                                              ║
║  Ejecuta en REAL (o SIMULADO) la mejor estrategia del bot_arena_5040.       ║
║  Lee active_strategy.json al inicio de cada ventana y cambia de             ║
║  estrategia automáticamente si el arena detecta una mejor.                  ║
║                                                                              ║
║  MODO REAL vs SIMULADO:                                                      ║
║     USE_REAL_MONEY = True  → órdenes reales en Polymarket                   ║
║     USE_REAL_MONEY = False → operaciones 100% simuladas (default)           ║
║     Las stats, logs y dashboard son idénticos en ambos modos.               ║
║                                                                              ║
║  STAKES (alineados con el arena):                                            ║
║     BASE_STAKE_USD = $1.04 | MIN = $1.03 | MAX = $1.05                      ║
║     DCA_STAKE_INIT = $0.83 | DCA_STAKE_DCA = $0.62                          ║
║
║     2. Lanza este bot — esperará hasta que haya recomendación               ║
║     3. A partir de ahí opera en real con la estrategia del arena            ║
║     4. Si el arena encuentra una mejor → cambia automáticamente             ║
║                                                                              ║
║  LOGS GENERADOS:                                                             ║
║     strategy_changes.log  → historial de cambios de estrategia              ║
║     real_trades.log       → cada operación real con resultado y WR          ║
║     active_strategy.json  → estrategia activa (escrita por bot_arena)       ║
║                                                                              ║
║  LÓGICA DE CAMBIO (dos capas):                                               ║
║     · Ventaja >20% sobre actual  → cambio inmediato                         ║
║     · Ventaja 5-20%              → requiere 3 ventanas consecutivas         ║
║     · Ventaja <5%                → ignorar (ruido estadístico)              ║
║                                                                              ║
║  GESTIÓN DE RIESGO:                                                          ║
║     · Circuit breaker: pausa tras 4 pérdidas consecutivas                   ║
║     · Drawdown alert: aviso si pierde >25% del capital                      ║
║     · No opera si el precio ya está en extremo (>0.98)                      ║
║                                                                              ║
║  Credenciales: bot1 (PRIVATE_KEY / PROXY_WALLET)                            ║
╚══════════════════════════════════════════════════════════════════════════════╝

USO:
    python bot_adaptativo.py                  # modo normal
    python bot_adaptativo.py --logs ./logs    # directorio de logs personalizado
"""

import time
import json
import os
import re
import sys
import argparse
import numpy as np
from datetime import datetime, timedelta
from typing import Optional, Tuple, Dict, List, Any
from decimal import Decimal, ROUND_UP
from pathlib import Path
from collections import defaultdict, deque
from eth_account import Account
from py_clob_client.client import ClobClient
from py_clob_client.clob_types import OrderArgs, OrderType
from py_clob_client.order_builder.constants import BUY, SELL
import requests

# ── Fix encoding Windows: forzar UTF-8 en stdout/stderr ──────────────────────
if sys.stdout.encoding and sys.stdout.encoding.lower() != 'utf-8':
    sys.stdout = open(sys.stdout.fileno(), mode='w', encoding='utf-8', buffering=1)
if sys.stderr.encoding and sys.stderr.encoding.lower() != 'utf-8':
    sys.stderr = open(sys.stderr.fileno(), mode='w', encoding='utf-8', buffering=1)

# ══════════════════════════════════════════════════════════════════════════════
#  CONFIGURACIÓN
# ══════════════════════════════════════════════════════════════════════════════

# ── Credenciales (bot1) ──────────────────────────────────────────────────────
PRIVATE_KEY    = ""
PROXY_WALLET   = ""
SIGNATURE_TYPE = 2

# ── Stake (calibrado para ~$20 de capital — DCA_DN_B) ────────────────────────
# DCA_DN_B en simulación usa S=20: entrada=S*0.8=$16, dca1=S*0.6=$12, dca2=$18
# Para $20 reales dividimos por 10: entrada=$1.60, dca1=$1.20, dca2=$1.80
# Máximo por posición: $4.60 = 23% del capital
S               = 1.15   # base equivalente
BASE_STAKE_USD  = S      # $1.15 — referencia interna
MIN_STAKE_USD   = 1.10   # floor: mínimo absoluto (mínimo Polymarket)
MAX_STAKE_USD   = 1.20   # cap: máximo por trade individual
# ── Modo real vs simulado ────────────────────────────────────────────────────
# False → dinero simulado: las órdenes NO se ejecutan en Polymarket, pero
#         aparecen en logs, stats y dashboard exactamente igual que si fueran reales.
# True  → dinero real: comportamiento original, órdenes reales en Polymarket.
USE_REAL_MONEY  = True

# Stakes DCA_DN_B específicos:
DCA_STAKE_INIT  = 1.15   # entrada inicial (fijo, >= MIN_STAKE_USD)
DCA_STAKE_DCA   = 1.10   # base para recargas DCA (fijo, >= MIN_STAKE_USD)
DCA_DROP_PCT    = 0.020      # 2% de caída para activar DCA
DCA_MAX_BUYS    = 3          # máximo 3 compras por ventana
DCA_MOM_THR     = 0.007      # umbral de momentum
DCA_SLOPE_MIN   = 0.00015    # umbral de pendiente
KELLY_FRACTION  = 0.15       # mantenido por compatibilidad (no se usa en DCA)

# ── Optimización rolling ─────────────────────────────────────────────────────
LOGS_DIR             = "./logs"
ROLLING_WINDOW       = 300    # logs recientes para re-optimizar
VALIDATE_SPLIT       = 0.20   # 20% más recientes para validar (out-of-sample)
MIN_TRADES_TO_SCORE  = 15     # mínimo trades en validación para considerar estrategia
MIN_VAL_WIN_RATE     = 0.54   # WR mínimo en validación para usar la estrategia
MAX_VAL_WIN_RATE     = 0.90   # WR máximo — si es 100% con pocos trades es overfitting
MIN_VAL_PNL          = 0.0    # PnL mínimo en validación (debe ser positivo)

# ── Walk-forward histórico (validación inicial) ──────────────────────────────
WF_FOLDS             = 5      # número de folds del walk-forward
WF_MIN_POSITIVE_FOLDS = 4     # de 5 folds, al menos 4 deben ser positivos

# ── Circuit breaker / gestión de riesgo ─────────────────────────────────────
MAX_CONSECUTIVE_LOSSES = 3    # 3 pérdidas seguidas → pausa (más agresivo)
CIRCUIT_BREAK_SESSIONS = 3    # sesiones de pausa antes de reanudar
DRAWDOWN_THRESHOLD_PCT = 20   # si drawdown live > 20% del capital → pausa

# ── Calentamiento: sesiones simuladas antes de operar con dinero real ────────
# El bot espera a que el arena haya completado este número de ventanas antes
# de ejecutar cualquier operación real. Durante el calentamiento solo observa.
WARMUP_SESSIONS = 30         # ventanas de simulacion previas al trading real

# ── Pausa inteligente por WR/PnL bajo ────────────────────────────────────────
# El bot para de operar en real cuando va mal, y vuelve cuando el simulado
# del arena muestra señales positivas. Se revisa antes de cada trade.
SMART_PAUSE_MIN_TRADES    = 5      # mínimo trades para activar la evaluación
SMART_PAUSE_WR_THRESHOLD  = 0.45   # WR últimos trades < 45% → pausa
SMART_PAUSE_PNL_THRESHOLD = -3.0   # PnL acumulado < -$3 → pausa
SMART_PAUSE_STREAK_LOSS   = -3     # racha -3 o peor → pausa
SMART_RESUME_WR           = 0.55   # para reanudar: WR simulado ≥ 55% en últimas ventanas del arena
SMART_RESUME_WINDOWS      = 8      # nº de ventanas del arena a revisar para reanudar
SMART_RESUME_MIN_WINS     = 5      # de esas ventanas, al menos 5 deben ser ganadoras

# ── Reanudación por nueva estrategia (vía rápida) ────────────────────────────
# Si el arena adopta una estrategia DISTINTA a la que causó la pausa,
# el bot NO levanta la pausa inmediatamente — primero la observa N ventanas.
SMART_RESUME_NEW_STRAT_SCORE      = 0.30   # hot_score minimo de la nueva estrategia (era 0.10)
SMART_RESUME_NEW_STRAT_MIN_TRADES = 5      # trades minimos en ventana caliente
SMART_RESUME_NEW_STRAT_SHADOW     = 3      # ventanas de mini-shadow antes de levantar la pausa

# ── API ──────────────────────────────────────────────────────────────────────
CHAIN_ID                 = 137
HOST                     = "https://clob.polymarket.com"
POLL_INTERVAL            = 0.25   # lectura desde memoria — sin coste HTTP

# ── URL WebSocket de Polymarket ──────────────────────────────────────────────
WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
BUY_MAX_RETRIES          = 5
SELL_MAX_RETRIES         = 5
INITIAL_SLIPPAGE_PERCENT = 0.5
RETRY_SLIPPAGE_INCREMENT = 0.5

# ── Comunicación entre activos ───────────────────────────────────────────────
# Infraestructura de comunicación entre bots (BTC/ETH/SOL/XRP).
# Cada bot puede escribir su intención en window_signals.json y leer las
# intenciones de los demás antes de decidir si operar.
#
# ESTADO ACTUAL: DESACTIVADA (COMM_ENABLED = False)
# Los bots operan de forma completamente independiente.
# Las simulaciones (comm_sim.py) mostraron que la estrategia de comm actual
# no aportaba edge suficiente. Se mantiene la infraestructura completa para
# activar estrategias más sofisticadas en el futuro cuando estén validadas.
#
# PARA REACTIVAR: cambiar COMM_ENABLED = True y ajustar _comm_should_enter()
# con la estrategia deseada (ver comm_sim.py para las opciones simuladas).
#
# Estrategias candidatas validadas en comm_sim.py:
#   · HÍBRIDA CONSERVADORA    → +0.61 PnL,  31t, 58% WR  (más volumen)
#   · TIMING ETH+BTC 30-150s  → +7.45 PnL,  12t, 92% WR  (más selectiva)
#   · BUNKER ETH RACHA+       → +2.21 PnL,  15t, 67% WR  (equilibrada)
#
COMM_FILE            = "window_signals.json"   # señales compartidas entre bots
COMM_POISON_SECS     = 90     # segundos para detectar consenso rápido (si se reactiva)
COMM_POISON_MIN      = 2      # mínimo activos en mismo lado para envenenar (si se reactiva)
COMM_ENABLED         = False  # ← DESACTIVADA: cada bot opera de forma independiente

# ── Archivos de log: se configuran en init_asset_files(asset) ───────────────
ERROR_LOG_FILE       = "brain_errors.log"
SELL_LOG_FILE        = "brain_ventas.log"
BRAIN_STATE_FILE     = "brain_state.json"
ACTIVE_STRATEGY_FILE = "active_strategy.json"   # escrito por bot_arena — estrategia activa
STRATEGY_CHANGES_LOG = "strategy_changes.log"
REAL_TRADES_LOG      = "real_trades.log"
STATUS_FILE          = "status.json"            # leído por el dashboard

def init_asset_files(asset: str):
    """Configura los nombres de fichero según el activo (btc/eth/sol/xrp)."""
    global ERROR_LOG_FILE, SELL_LOG_FILE, BRAIN_STATE_FILE
    global ACTIVE_STRATEGY_FILE, STRATEGY_CHANGES_LOG, REAL_TRADES_LOG
    global STATUS_FILE, LOGS_DIR
    a = asset.lower()
    LOGS_DIR              = f"./logs_{a}"
    ERROR_LOG_FILE        = f"brain_errors_{a}.log"
    SELL_LOG_FILE         = f"brain_ventas_{a}.log"
    BRAIN_STATE_FILE      = f"brain_state_{a}.json"
    ACTIVE_STRATEGY_FILE  = f"active_strategy_{a}.json"
    STRATEGY_CHANGES_LOG  = f"strategy_changes_{a}.log"
    REAL_TRADES_LOG       = f"real_trades_{a}.log"
    STATUS_FILE           = f"status_{a}.json"


# ══════════════════════════════════════════════════════════════════════════════
#  COMUNICACION ENTRE ACTIVOS
# ══════════════════════════════════════════════════════════════════════════════

def _comm_read():
    if not os.path.exists(COMM_FILE):
        return {}
    try:
        with open(COMM_FILE, "r") as f:
            return json.load(f)
    except Exception:
        return {}


def _comm_write(asset, side, sec_in_window, window_ts):
    data = _comm_read()
    data = {k: v for k, v in data.items() if v.get("window_ts") == window_ts}
    data[asset] = {"side": side, "sec_in_window": sec_in_window, "window_ts": window_ts}
    try:
        tmp = COMM_FILE + ".tmp"
        with open(tmp, "w") as f:
            json.dump(data, f)
        os.replace(tmp, COMM_FILE)
    except Exception:
        pass


def _comm_should_enter(my_asset, my_side, sec_in_window, window_ts):
    """
    Decide si este bot debe entrar o esperar según las señales de los demás activos.

    ESTADO ACTUAL: COMM_ENABLED = False → siempre retorna True (independiente).

    Para reactivar comunicación en el futuro, cambiar COMM_ENABLED = True
    y descomentar/seleccionar una de las estrategias validadas abajo.
    Ver comm_sim.py para el análisis completo de cada estrategia.

    Retorna: (bool permitido, str motivo)
    """
    # ── Modo independiente (COMM_ENABLED = False) ─────────────────────────
    if not COMM_ENABLED:
        return True, "independiente"

    # ── Leer señales de otros bots en esta ventana ────────────────────────
    data    = _comm_read()
    signals = {k: v for k, v in data.items() if v.get("window_ts") == window_ts}

    # ══════════════════════════════════════════════════════════════════════
    #  ESTRATEGIAS DISPONIBLES — descomentar la deseada al reactivar comm
    # ══════════════════════════════════════════════════════════════════════

    # ── OPCIÓN A: HÍBRIDA CONSERVADORA (+0.61 PnL, 31t, 58% WR) ──────────
    # Racha -2 + WR<45% + veneno 90s + ETH/BTC libres + SOL/XRP siguen ETH.
    # Equilibrio entre volumen y calidad. Recomendada como primera opción.
    #
    # from collections import defaultdict
    # _streak_live = getattr(_comm_should_enter, '_streak', defaultdict(int))
    # if _streak_live.get(my_asset, 0) <= -2:
    #     return False, f'racha-{_streak_live[my_asset]}'
    # if my_asset in ('btc', 'eth'):
    #     return True, 'libre'
    # eth_sig = signals.get('eth')
    # if eth_sig:
    #     return (True, 'sigoETH') if my_side == eth_sig['side'] else (False, 'contraETH')
    # return True, 'ok'

    # ── OPCIÓN B: TIMING ETH+BTC 30-150s (+7.45 PnL, 12t, 92% WR) ────────
    # Solo ETH y BTC, solo entre los segundos 30 y 150 de la ventana.
    # Muy selectiva — pocos trades pero altísima calidad. Para mercados
    # con poca actividad o cuando se prioriza precisión sobre volumen.
    #
    # if my_asset in ('xrp', 'sol'):
    #     return False, 'XRP/SOL-bloq'
    # if sec_in_window < 30 or sec_in_window > 150:
    #     return False, f'timing({sec_in_window}s fuera de 30-150s)'
    # return True, 'timing-ok'

    # ── OPCIÓN C: BUNKER ETH RACHA+ (+2.21 PnL, 15t, 67% WR) ─────────────
    # Solo opera ETH y solo cuando lleva racha positiva.
    # Concentra todo el capital en el único activo que está funcionando.
    #
    # (requiere acceso al estado de racha — ver comm_sim.py c_bunker)

    # ── ESTRATEGIA ORIGINAL (producción anterior) — referencia ───────────
    # Envenenada + Divergencia selectiva + XRP pase libre.
    # Resultado en sim: -16.93 PnL, 100t, 46% WR. Peor que modo independiente.
    #
    if my_asset == "xrp":
        return True, "XRP pase libre"
    if not signals:
        return True, "primero en ventana"
    if sec_in_window <= COMM_POISON_SECS:
        lados_rapidos = [v["side"] for v in signals.values()
                         if v.get("sec_in_window", 999) <= COMM_POISON_SECS]
        n_up   = lados_rapidos.count("UP")
        n_down = lados_rapidos.count("DOWN")
        if n_up >= COMM_POISON_MIN and my_side == "UP":
            return False, "ventana envenenada UP (%d activos)" % n_up
        if n_down >= COMM_POISON_MIN and my_side == "DOWN":
            return False, "ventana envenenada DOWN (%d activos)" % n_down
    todos_lados = [v["side"] for v in signals.values()]
    n_up   = todos_lados.count("UP")
    n_down = todos_lados.count("DOWN")
    if not (n_up > 0 and n_down > 0):
        lado_unico = "UP" if n_up > 0 else "DOWN"
        return False, "sin divergencia, todos van " + lado_unico
    xrp_signal = signals.get("xrp")
    if xrp_signal:
        lado_xrp = xrp_signal["side"]
        if my_side == lado_xrp:
            return True, "divergencia + alineado con XRP (%s)" % lado_xrp
        else:
            return False, "divergencia pero contra XRP (%s)" % lado_xrp
    return True, "divergencia sin XRP, senal limpia"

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

    WS_URL         = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
    PING_INTERVAL  = 20
    RECONNECT_DELAY = 3

    def __init__(self):
        self.prices: Dict[str, Optional[float]] = {"UP": None, "DOWN": None}
        self.token_ids: Dict[str, str] = {}
        self._lock    = threading.Lock()
        self._thread  = None
        self._running = False
        self._ws      = None

    def start(self, token_ids: Dict[str, str]):
        self.token_ids = dict(token_ids)
        with self._lock:
            self.prices = {"UP": None, "DOWN": None}
        self._running = True
        self._thread  = threading.Thread(target=self._run_loop, daemon=True)
        self._thread.start()

    def stop(self):
        self._running = False
        if self._ws:
            try: self._ws.close()
            except: pass

    def get_prices(self) -> Tuple[Optional[float], Optional[float]]:
        with self._lock:
            return self.prices.get("UP"), self.prices.get("DOWN")

    def _token_to_side(self, asset_id: str) -> Optional[str]:
        for side, tid in self.token_ids.items():
            if tid == asset_id:
                return side
        return None

    def _mid_from_event(self, event: dict) -> Optional[float]:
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
        events = data if isinstance(data, list) else [data]
        for event in events:
            etype = event.get("event_type")
            if etype == "book":
                asset_id = event.get("asset_id", "")
                side     = self._token_to_side(asset_id)
                if not side: continue
                bids = event.get("bids", [])
                asks = event.get("asks", [])
                try:
                    best_bid = max((float(b["price"]) for b in bids), default=0.0)
                    best_ask = min((float(a["price"]) for a in asks), default=0.0)
                    if best_bid > 0 and best_ask > 0:
                        price = round((best_bid + best_ask) / 2.0, 6)
                    elif best_bid > 0: price = best_bid
                    elif best_ask > 0: price = best_ask
                    else: continue
                    with self._lock:
                        self.prices[side] = min(max(price, 0.0), 1.0)
                except (ValueError, KeyError):
                    pass
            elif etype == "price_change":
                for pc in event.get("price_changes", []):
                    asset_id = pc.get("asset_id", "")
                    side     = self._token_to_side(asset_id)
                    if not side: continue
                    price = self._mid_from_event(pc)
                    if price is not None:
                        with self._lock:
                            self.prices[side] = min(max(price, 0.0), 1.0)
            elif etype == "best_bid_ask":
                asset_id = event.get("asset_id", "")
                side     = self._token_to_side(asset_id)
                if not side: continue
                price = self._mid_from_event(event)
                if price is not None:
                    with self._lock:
                        self.prices[side] = min(max(price, 0.0), 1.0)
            elif etype == "last_trade_price":
                asset_id = event.get("asset_id", "")
                side     = self._token_to_side(asset_id)
                if not side: continue
                try:
                    price = float(event["price"])
                    with self._lock:
                        if self.prices[side] is None:
                            self.prices[side] = min(max(price, 0.0), 1.0)
                except (ValueError, KeyError):
                    pass

    def _run_loop(self):
        try:
            import websocket
        except ImportError:
            print("  ⚠️  websocket-client no instalado. Ejecuta: pip install websocket-client")
            self._running = False
            return
        while self._running:
            try:
                self._connect(websocket)
            except Exception as e:
                if self._running:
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
            "custom_feature_enabled": True,
        }
        ws.send(json.dumps(sub))


# ══════════════════════════════════════════════════════════════════════════════
#  SIMULACIÓN DE COSTES (idéntica al backtester v4)
# ══════════════════════════════════════════════════════════════════════════════

BUY_SLIPPAGE  = 0.01   # slippage de compra simulado
SELL_LOSS_PCT = 0.02   # pérdida en venta anticipada
SELL_TOKENS   = 0.97   # tokens que se recuperan en venta
LEFTOVER      = 0.03   # tokens no vendidos van al precio final


def strat_name(strategy, fallback: str = 'desconocida') -> str:
    """Devuelve el nombre de una estrategia de forma segura."""
    return getattr(strategy, 'name', None) or getattr(strategy, 'strategy_name', None) or fallback


def calc_pnl_sim(side, entry_price, winner, fu, fd, stake,
                 sold=False, sell_price=0.0):
    """PnL simulado — igual que el backtester v4."""
    eff    = min(entry_price + BUY_SLIPPAGE, 0.97)
    tokens = stake / eff
    if sold:
        main = tokens * SELL_TOKENS * sell_price * (1 - SELL_LOSS_PCT)
        lft  = tokens * LEFTOVER * (1.0 if winner == side
               else (fu if side == 'UP' else fd))
        return main + lft - stake
    else:
        if winner == side:
            return tokens * 1.0 - stake
        fp = fu if side == 'UP' else fd
        return tokens * fp - stake


# ══════════════════════════════════════════════════════════════════════════════
#  EXTRACCIÓN DE FEATURES
# ══════════════════════════════════════════════════════════════════════════════

KNN_PATTERN_LEN = 20   # longitud del patrón para kNN (sincronizado con bot_arena)

def get_features(ph: list, hour_utc: int = -1) -> dict:
    """
    Extrae todos los features de una ventana de price_history.
    SINCRONIZADO con bot_arena.py — incluye todos los features que
    usan las estrategias avanzadas del arena para evitar KeyError.
    """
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
    ups_arr   = np.array(ups[:min(15, n)])
    diffs_rsi = np.diff(ups_arr)
    gains     = diffs_rsi[diffs_rsi > 0]
    losses    = -diffs_rsi[diffs_rsi < 0]
    avg_gain  = float(np.mean(gains))  if len(gains)  > 0 else 0.0
    avg_loss  = float(np.mean(losses)) if len(losses) > 0 else 1e-9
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
        recent = ups[max(0, n-6):]
        feat['recent_drop']   = recent[0] - min(recent)
        feat['recent_bounce'] = ups[-1] - min(recent)
        feat['recent_mom']    = ups[-1] - recent[0]
    else:
        feat['recent_drop']   = 0.0
        feat['recent_bounce'] = 0.0
        feat['recent_mom']    = 0.0

    # Nivel de precio relativo
    feat['price_level']   = ups[-1]
    feat['price_dist_50'] = abs(ups[-1] - 0.50)

    # Patrón kNN normalizado
    if n >= KNN_PATTERN_LEN:
        raw = ups[:KNN_PATTERN_LEN]
        mn, mx = min(raw), max(raw)
        rng = mx - mn if mx - mn > 1e-9 else 1e-9
        feat['pattern'] = [(v - mn) / rng for v in raw]
    else:
        feat['pattern'] = None

    ups_arr2   = np.array(ups)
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
    """
    Carga los últimos `last_n` logs JSON del directorio.
    Devuelve lista de ventanas con feat, ph, winner, fu, fd.
    """
    p = Path(logs_dir)
    if not p.exists():
        return []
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
                'file':   str(fp),
            })
        except Exception:
            pass
    return windows


# ══════════════════════════════════════════════════════════════════════════════
#  ESTRATEGIAS (todas las familias del backtester v4)
# ══════════════════════════════════════════════════════════════════════════════

class Strategy:
    """Clase base para estrategias. Cada una implementa decide()."""

    def decide(self, feat: dict, ph: list) -> Optional[Tuple]:
        """Retorna (side, entry_idx, stake) o None si no hay señal."""
        raise NotImplementedError

    @property
    def name(self) -> str:
        raise NotImplementedError


class MomSlopeStrategy(Strategy):
    def __init__(self, mom_k, mom_thr, slope_min, stake, mode='flat',
                 cons_min=0.0, std_max=99.0, range_max=99.0):
        self.mom_k     = mom_k
        self.mom_thr   = mom_thr
        self.slope_min = slope_min
        self.stake     = stake
        self.mode      = mode
        self.cons_min  = cons_min
        self.std_max   = std_max
        self.range_max = range_max

    @property
    def name(self):
        return f"MomSlope k={self.mom_k} m={self.mom_thr} s={self.slope_min} {self.mode}"

    def decide(self, feat, ph):
        m = feat.get(f'mom_{self.mom_k}', 0)
        s = feat['slope_early']
        if abs(m) < self.mom_thr or abs(s) < self.slope_min:
            return None
        sm = 'UP' if m > 0 else 'DOWN'
        ss = 'UP' if s > 0 else 'DOWN'
        if sm != ss:
            return None
        if feat['up_std_early'] > self.std_max:
            return None
        if feat['up_range_early'] > self.range_max:
            return None
        cons = feat['pct_up_moves_early']
        if sm == 'UP'   and cons < self.cons_min:
            return None
        if sm == 'DOWN' and (1 - cons) < self.cons_min:
            return None
        # entry_idx nunca puede superar el tamaño real de ph
        entry_idx = min(self.mom_k, len(ph) - 1)
        if entry_idx < 5:
            return None
        if self.mode == 'adaptive':
            m_n = min(abs(m) / 0.05, 1.0)
            s_n = min(abs(s) / 0.003, 1.0)
            stk = self.stake * (0.5 + 1.5 * (m_n + s_n) / 2)
            stk = max(MIN_STAKE_USD, min(stk, MAX_STAKE_USD))  # FIX: clamp adaptive stake
        else:
            stk = self.stake
        return sm, entry_idx, stk


class TripleConfirmStrategy(Strategy):
    def __init__(self, mom_thr, slope_min, ema_p, ema_thr, stake, mode='flat'):
        self.mom_thr   = mom_thr
        self.slope_min = slope_min
        self.ema_p     = ema_p
        self.ema_thr   = ema_thr
        self.stake     = stake
        self.mode      = mode

    @property
    def name(self):
        return f"Triple m={self.mom_thr} s={self.slope_min} ema{self.ema_p}>{self.ema_thr} {self.mode}"

    def decide(self, feat, ph):
        m    = feat.get('mom_20', 0)
        s    = feat['slope_early']
        diff = feat.get(f'ema_{self.ema_p}_diff', 0)
        if abs(m) < self.mom_thr or abs(s) < self.slope_min or abs(diff) < self.ema_thr:
            return None
        sm = 'UP' if m > 0 else 'DOWN'
        ss = 'UP' if s > 0 else 'DOWN'
        se = 'UP' if diff > 0 else 'DOWN'
        if not (sm == ss == se):
            return None
        # entry_idx dinámico — nunca puede superar el tamaño real de ph
        entry_idx = min(20, len(ph) - 1)
        if entry_idx < 15:   # necesitamos al menos 15 ticks para señal fiable
            return None
        if self.mode == 'adaptive':
            m_n = min(abs(m) / 0.05, 1.0)
            s_n = min(abs(s) / 0.003, 1.0)
            e_n = min(abs(diff) / 0.04, 1.0)
            stk = self.stake * (0.5 + 1.5 * (m_n + s_n + e_n) / 3)
            stk = max(MIN_STAKE_USD, min(stk, MAX_STAKE_USD))  # FIX: clamp adaptive stake
        else:
            stk = self.stake
        return sm, entry_idx, stk


class MeanRevStrategy(Strategy):
    def __init__(self, z_min, z_max, slope_max, stake):
        self.z_min     = z_min
        self.z_max     = z_max
        self.slope_max = slope_max
        self.stake     = stake

    @property
    def name(self):
        return f"MeanRev z={self.z_min}-{self.z_max} sl={self.slope_max}"

    def decide(self, feat, ph):
        z     = feat['zscore']
        slope = feat['slope_early']
        if abs(z) < self.z_min or abs(z) > self.z_max:
            return None
        if z > 0:
            side = 'DOWN'
            if slope > self.slope_max:
                return None
        else:
            side = 'UP'
            if slope < -self.slope_max:
                return None
        entry_idx = min(13, len(ph) - 1)
        if entry_idx < 5:
            return None
        return side, entry_idx, self.stake


class TrailingStopStrategy(Strategy):
    """Mom+Slope con trailing stop — simula salida anticipada."""

    def __init__(self, mom_thr, slope_min, trail_pct, stake):
        self.mom_thr   = mom_thr
        self.slope_min = slope_min
        self.trail_pct = trail_pct
        self.stake     = stake

    @property
    def name(self):
        return f"MomSlope+Trail m={self.mom_thr} s={self.slope_min} t={self.trail_pct}"

    def decide(self, feat, ph):
        m = feat.get('mom_20', 0)
        s = feat['slope_early']
        if abs(m) < self.mom_thr or abs(s) < self.slope_min:
            return None
        sm = 'UP' if m > 0 else 'DOWN'
        ss = 'UP' if s > 0 else 'DOWN'
        if sm != ss:
            return None
        entry_idx = min(20, len(ph) - 1)
        if entry_idx < 15:
            return None
        return sm, entry_idx, self.stake, None  # sell_idx calculado en run_trailing

    def get_trail_pct(self):
        return self.trail_pct


# ══════════════════════════════════════════════════════════════════════════════
#  RUNNER (ejecuta estrategias sobre ventanas)
# ══════════════════════════════════════════════════════════════════════════════

def run_strategy(windows: list, strategy: Strategy, base_stake: float) -> list:
    """Ejecuta una estrategia sobre todas las ventanas. Retorna lista de PnLs."""
    pnls = []
    for w in windows:
        feat = w['feat']
        ph   = w['ph']
        dec  = strategy.decide(feat, ph)
        if dec is None:
            continue

        # Trailing stop — 4-tupla
        if isinstance(strategy, TrailingStopStrategy) and len(dec) == 4:
            side, ei, stake, _ = dec
            if ei >= len(ph) or ei >= len(feat['ups']) or stake <= 0:
                continue
            raw = ph[ei]['up'] if side == 'UP' else ph[ei]['down']
            if raw > 0.95 or raw < 0.02:
                continue
            # Simular trailing stop sobre el resto del price_history
            trail = strategy.get_trail_pct()
            ups   = feat['ups']
            n     = feat['n']
            sell_idx = None
            peak = ups[ei] if side == 'UP' else (1 - ups[ei])
            for i in range(ei + 1, n):
                cur = ups[i] if side == 'UP' else (1 - ups[i])
                peak = max(peak, cur)
                if cur < peak - trail:
                    sell_idx = i
                    break
            if sell_idx is not None and sell_idx < len(ph):
                sp  = ph[sell_idx]['up'] if side == 'UP' else ph[sell_idx]['down']
                pnl = calc_pnl_sim(side, raw, w['winner'], w['fu'], w['fd'],
                                   stake, sold=True, sell_price=sp)
            else:
                pnl = calc_pnl_sim(side, raw, w['winner'], w['fu'], w['fd'], stake)
            pnls.append(pnl)
            continue

        side, ei, stake = dec[0], dec[1], dec[2]
        if ei >= len(ph) or ei >= len(feat['ups']) or stake <= 0:
            continue
        raw = ph[ei]['up'] if side == 'UP' else ph[ei]['down']
        if raw > 0.95 or raw < 0.02:
            continue
        pnl = calc_pnl_sim(side, raw, w['winner'], w['fu'], w['fd'], stake)
        pnls.append(pnl)
    return pnls


# ══════════════════════════════════════════════════════════════════════════════
#  MÉTRICAS
# ══════════════════════════════════════════════════════════════════════════════

def compute_metrics(pnls: list, n_windows: int, base_stake: float) -> dict:
    if not pnls:
        return None
    total  = sum(pnls)
    wins   = sum(1 for p in pnls if p > 0)
    wr     = wins / len(pnls)
    avg    = total / len(pnls)
    std    = float(np.std(pnls)) if len(pnls) > 1 else 1e-9
    sharpe = avg / std

    equity   = np.cumsum([0.0] + pnls)
    roll_max = np.maximum.accumulate(equity)
    max_dd   = float(np.max(roll_max - equity))

    worst_streak = cur_streak = 0
    for p in pnls:
        if p <= 0:
            cur_streak  += 1
            worst_streak = max(worst_streak, cur_streak)
        else:
            cur_streak = 0

    dd_penalty = max_dd + 1
    score      = total * wr / (dd_penalty ** 0.5)
    calmar     = total / max_dd if max_dd > 0 else total

    return {
        'total_pnl':    total,
        'n_trades':     len(pnls),
        'win_rate':     wr,
        'avg_pnl':      avg,
        'sharpe':       sharpe,
        'max_dd':       max_dd,
        'worst_streak': worst_streak,
        'calmar':       calmar,
        'score':        score,
        'roi_pct':      total / (len(pnls) * base_stake) * 100,
    }


# ══════════════════════════════════════════════════════════════════════════════
#  ESTRATEGIA DCA_DN_B (fija — no se optimiza)
# ══════════════════════════════════════════════════════════════════════════════

class DCADNStrategy:
    """
    DCA_DN_B portada directamente del bot_arena_500.
    Parámetros exactos de la estrategia ganadora:
      side_bias  = DOWN
      mom_thr    = 0.007
      slope_min  = 0.00015
      drop_pct   = 0.020   (2% para activar DCA)
      max_buys   = 3
      stake_init = S*0.8 = $1.60
      stake_dca  = S*0.6 = $1.20 base (escala +50% por nivel)
    """

    def __init__(self):
        self.side_bias  = 'DOWN'
        self.mom_thr    = DCA_MOM_THR
        self.slope_min  = DCA_SLOPE_MIN
        self.drop_pct   = DCA_DROP_PCT
        self.max_buys   = DCA_MAX_BUYS
        self.stake_init = DCA_STAKE_INIT
        self.stake_dca  = DCA_STAKE_DCA
        self.name       = f"DCA_DN_B drop={DCA_DROP_PCT:.3f} x{DCA_MAX_BUYS}"

    def should_enter(self, feat: dict, secs_rem: float) -> bool:
        """Condiciones de entrada inicial."""
        if secs_rem < 60:
            return False
        m = feat.get('mom_20', 0)
        s = feat['slope_early']
        if abs(m) < self.mom_thr or abs(s) < self.slope_min:
            return False
        if ('UP' if m > 0 else 'DOWN') != self.side_bias:
            return False
        if ('UP' if s > 0 else 'DOWN') != self.side_bias:
            return False
        if feat.get('is_erratic', False):
            return False
        return True

    def stake_for_dca_level(self, n_buys: int) -> float:
        """Stake para el nivel n_buys de DCA (1-indexed, n_buys>=1)."""
        dca_stake = self.stake_dca * (1.0 + (n_buys - 1) * 0.5)
        return min(dca_stake, MAX_STAKE_USD)

    def should_dca(self, positions: list, cur_price: float, secs_rem: float,
                   n_buys: int) -> bool:
        """¿Hay que hacer DCA ahora?"""
        if n_buys >= self.max_buys:
            return False
        if secs_rem < 45:
            return False
        if not positions:
            return False
        total_cost = sum(p['stake'] for p in positions)
        avg_entry  = sum(p['entry_price'] * p['stake'] for p in positions) / total_cost
        drop = avg_entry - cur_price
        return drop >= avg_entry * self.drop_pct


# ══════════════════════════════════════════════════════════════════════════════
#  GRID DE CANDIDATOS (mantenido para compatibilidad — no se usa en este bot)
# ══════════════════════════════════════════════════════════════════════════════

def build_candidates(base_stake: float) -> List[Strategy]:
    candidates = []

    # Familia A: Mom+Slope
    for mk in [10, 13, 15, 20, 25]:
        for mt in [0.004, 0.005, 0.007, 0.008, 0.010, 0.012, 0.015, 0.018]:
            for sl in [0.00010, 0.00015, 0.00020, 0.00025, 0.00030, 0.00040]:
                for mode in ['flat', 'adaptive']:
                    candidates.append(MomSlopeStrategy(mk, mt, sl, base_stake, mode))

    # Familia A2: Mom+Slope + consistencia
    for mt in [0.007, 0.010, 0.012]:
        for sl in [0.00015, 0.00020, 0.00025]:
            for cons in [0.55, 0.60, 0.65]:
                for mode in ['flat', 'adaptive']:
                    candidates.append(MomSlopeStrategy(20, mt, sl, base_stake, mode,
                                                       cons_min=cons))

    # Familia B: Triple confirm
    for mt in [0.006, 0.008, 0.010, 0.015]:
        for sl in [0.00012, 0.00015, 0.00020, 0.00030]:
            for ep in [10, 15, 20]:
                for et in [0.008, 0.010, 0.015, 0.020]:
                    for mode in ['flat', 'adaptive']:
                        candidates.append(TripleConfirmStrategy(mt, sl, ep, et,
                                                                 base_stake, mode))

    # Familia C: Mean Reversion
    for z_min in [0.5, 0.6, 0.7, 0.8, 1.0, 1.2]:
        for z_max in [2.5, 3.0, 4.0, 5.0]:
            for sm in [0.0002, 0.0003, 0.0004, 0.0005, 0.0006]:
                candidates.append(MeanRevStrategy(z_min, z_max, sm, base_stake))

    # Familia D: Trailing stop
    for mt in [0.007, 0.010, 0.015]:
        for sl in [0.00015, 0.00020, 0.00030]:
            for trail in [0.04, 0.05, 0.06, 0.08, 0.10]:
                candidates.append(TrailingStopStrategy(mt, sl, trail, base_stake))

    return candidates


# ══════════════════════════════════════════════════════════════════════════════
#  WALK-FORWARD VALIDATION (validación histórica total)
# ══════════════════════════════════════════════════════════════════════════════

def walk_forward_validation(windows: list, base_stake: float,
                             n_folds: int = 5,
                             min_positive_folds: int = 4,
                             verbose: bool = True) -> dict:
    """
    Divide los logs en n_folds de forma temporal.
    En cada fold, entrena en los anteriores y evalúa en el actual.
    
    Retorna el mejor candidato que sea consistente en todos los folds,
    junto con métricas detalladas.
    """
    n = len(windows)
    if n < n_folds * 20:
        print(f"  ⚠️  Pocos logs ({n}) para {n_folds} folds. Se necesitan ≥{n_folds*20}")
        return {'valid': False}

    fold_size = n // n_folds
    if verbose:
        print(f"\n  📊 Walk-Forward Validation: {n} logs → {n_folds} folds de ~{fold_size} cada uno")
        print(f"  {'Fold':<6} {'Ventanas':<10} {'Estrategia top':<45} {'PnL':>8} {'WR':>7} {'MaxDD':>8}")
        print(f"  {'-'*84}")

    # Para cada fold, encontramos la mejor estrategia entrenando en los anteriores
    candidates = build_candidates(base_stake)
    n_cands    = len(candidates)
    fold_results = []

    for fold_i in range(1, n_folds):  # empezamos en fold 1 (necesitamos al menos 1 fold para entrenar)
        train_end = fold_i * fold_size
        val_start = train_end
        val_end   = min(train_end + fold_size, n)

        train_w = windows[:train_end]
        val_w   = windows[val_start:val_end]

        if len(val_w) < 10:
            continue

        # Buscar mejor estrategia en train
        best_score = -9999
        best_cand  = None
        best_pnls_val = []

        for ci, cand in enumerate(candidates):
            # Barra de progreso
            pct    = (ci + 1) / n_cands
            filled = int(30 * pct)
            bar    = '█' * filled + '░' * (30 - filled)
            print(f"\r  Fold {fold_i}/{n_folds-1} [{bar}] {ci+1}/{n_cands} estrategias...", end='', flush=True)
            pnls_train = run_strategy(train_w, cand, base_stake)
            if len(pnls_train) < 5:
                continue
            m_train = compute_metrics(pnls_train, len(train_w), base_stake)
            if m_train is None or m_train['total_pnl'] <= 0:
                continue

            pnls_val = run_strategy(val_w, cand, base_stake)
            if len(pnls_val) < MIN_TRADES_TO_SCORE:
                continue
            m_val = compute_metrics(pnls_val, len(val_w), base_stake)
            if m_val is None:
                continue

            # Score combinado penalizando diferencias train/val (robustez)
            combined = m_val['score']
            if combined > best_score and m_val['win_rate'] >= MIN_VAL_WIN_RATE:
                best_score    = combined
                best_cand     = cand
                best_pnls_val = pnls_val

        # Limpiar línea de progreso antes de imprimir resultado del fold
        print('\r' + ' ' * 75 + '\r', end='', flush=True)

        if best_cand is None:
            if verbose:
                print(f"  {fold_i:<6} {len(val_w):<10} {'— ninguna estrategia válida':<45}")
            fold_results.append({'fold': fold_i, 'positive': False, 'pnl': 0, 'wr': 0})
            continue

        m = compute_metrics(best_pnls_val, len(val_w), base_stake)
        positive = m['total_pnl'] > 0 and m['win_rate'] >= MIN_VAL_WIN_RATE
        fold_results.append({
            'fold':     fold_i,
            'positive': positive,
            'pnl':      m['total_pnl'],
            'wr':       m['win_rate'],
            'max_dd':   m['max_dd'],
            'strategy': strat_name(best_cand),
            'n_trades': m['n_trades'],
        })

        if verbose:
            flag = "✅" if positive else "❌"
            print(f"  {fold_i:<6} {len(val_w):<10} {strat_name(best_cand)[:45]:<45} "
                  f"{m['total_pnl']:>+8.2f} {m['win_rate']*100:>6.1f}% {m['max_dd']:>8.2f}  {flag}")

    n_pos = sum(1 for r in fold_results if r['positive'])
    n_total = len(fold_results)
    valid   = n_pos >= min_positive_folds and n_total >= min_positive_folds

    if verbose:
        print(f"\n  Resultado: {n_pos}/{n_total} folds positivos — "
              f"{'✅ VÁLIDO para operar' if valid else '❌ NO válido — el backtest no es suficientemente consistente'}")

    return {
        'valid':         valid,
        'n_pos_folds':   n_pos,
        'n_total_folds': n_total,
        'fold_results':  fold_results,
    }


# ══════════════════════════════════════════════════════════════════════════════
#  CEREBRO ADAPTATIVO
# ══════════════════════════════════════════════════════════════════════════════

# ══════════════════════════════════════════════════════════════════════════════
#  CEREBRO DCA — gestión de riesgo + estado persistente
# ══════════════════════════════════════════════════════════════════════════════

# ══════════════════════════════════════════════════════════════════════════════
#  LOGGING DE CAMBIOS Y OPERACIONES REALES
# ══════════════════════════════════════════════════════════════════════════════

def log_strategy_change(prev_name: str, new_name: str, reason: str,
                        wr10: float, pnl10: float, n_trades10: int,
                        session_arena: int, change_n: int):
    ts  = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    sep = "=" * 68
    lines = [
        f"\n{sep}",
        f"[{ts}]  CAMBIO #{change_n}  (sesion arena #{session_arena})",
        f"  DE  : {prev_name}",
        f"  A   : {new_name}",
        f"  POR : {reason}",
        f"  METRICAS (ultimas 10 ventanas del arena):",
        f"    WR10={wr10*100:.1f}%  PnL10={pnl10:+.2f}$  Trades={n_trades10}",
        sep,
    ]
    try:
        with open(STRATEGY_CHANGES_LOG, 'a', encoding='utf-8') as f:
            f.write("\n".join(lines) + "\n")
    except Exception as e:
        print(f"  Error escribiendo {STRATEGY_CHANGES_LOG}: {e}")


def log_real_trade(strategy_name: str, side: str, stake: float,
                   entry_price: float, entry_time: str,
                   won: bool, pnl: float,
                   wr_acum: float, n_trades_acum: int,
                   n_buys: int, total_invested: float):
    ts      = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    flag    = "WIN " if won else "LOSS"
    pnl_str = f"{pnl:+.2f}$"
    lines = [
        f"[{ts}] {'OK' if won else 'XX'} {flag} | {strategy_name}",
        f"  Lado   : {side}  | Entrada: ${entry_price:.4f} @ {entry_time}"
        f" | Stake base: ${stake:.2f} ({n_buys} compra{'s' if n_buys>1 else ''}, ${total_invested:.2f} inv.)",
        f"  PnL    : {pnl_str}  | WR acumulado: {wr_acum*100:.1f}% ({n_trades_acum} trades)",
        "-" * 67,
    ]
    try:
        with open(REAL_TRADES_LOG, 'a', encoding='utf-8') as f:
            f.write("\n".join(lines) + "\n")
    except Exception as e:
        print(f"  Error escribiendo {REAL_TRADES_LOG}: {e}")


# ══════════════════════════════════════════════════════════════════════════════
#  LECTURA DE ESTRATEGIA ACTIVA (escrita por bot_arena)
# ══════════════════════════════════════════════════════════════════════════════

def read_active_strategy() -> Optional[dict]:
    """
    Lee active_strategy.json generado por bot_arena.
    Retorna el dict completo o None si el fichero no existe o está corrupto.
    """
    if not os.path.exists(ACTIVE_STRATEGY_FILE):
        return None
    try:
        with open(ACTIVE_STRATEGY_FILE, 'r', encoding='utf-8') as f:
            data = json.load(f)
        if 'strategy_name' not in data:
            return None
        return data
    except Exception:
        return None


# ── Caché del mapa nombre→estrategia cargado desde el arena ─────────────────
_ARENA_STRATEGY_MAP: Optional[dict] = None

def _load_arena_strategy_map() -> dict:
    """
    Importa bot_arena_5040 y construye un dict {nombre: objeto_estrategia}
    con las 5040 estrategias reales. Se cachea en memoria tras la primera carga.
    Solo se importa una vez al arrancar el bot adaptativo.
    """
    global _ARENA_STRATEGY_MAP
    if _ARENA_STRATEGY_MAP is not None:
        return _ARENA_STRATEGY_MAP

    print("  🔗 Cargando mapa de estrategias desde bot_arena...", end="", flush=True)
    try:
        import bot_arena as arena_mod
        all_strategies = (
            list(arena_mod.FIXED_STRATEGIES)   +
            list(arena_mod.NEW_STRATEGIES)      +
            list(arena_mod.EXTRA_STRATEGIES)    +
            list(arena_mod.EXTRA2_STRATEGIES)   +
            list(arena_mod.EXTRA3_STRATEGIES)   +
            list(arena_mod.EXTRA4_STRATEGIES)   +
            list(arena_mod.EXTRA5_STRATEGIES)   +
            list(arena_mod.EXTRA6_STRATEGIES)   +
            list(arena_mod.EXTRA7_STRATEGIES)   +
            list(arena_mod.EXTRA8_STRATEGIES)
        )
        _ARENA_STRATEGY_MAP = {name: strat for name, strat in all_strategies}
        print(f" {len(_ARENA_STRATEGY_MAP)} estrategias cargadas ✅")
    except Exception as e:
        print(f" ERROR: {e}")
        _ARENA_STRATEGY_MAP = {}
    return _ARENA_STRATEGY_MAP


def resolve_strategy_from_name(strategy_name: str, base_stake: float):
    """
    Busca la estrategia ganadora por nombre exacto en el mapa del arena.
    Si la encuentra, retorna el objeto estrategia original (mismo código,
    mismos parámetros que usó el arena para seleccionarla).
    Si no la encuentra (especiales: kNN, Brain, Ensemble) retorna None → fallback DCA_DN_B.
    """
    strategy_map = _load_arena_strategy_map()

    # Búsqueda exacta primero
    if strategy_name in strategy_map:
        return strategy_map[strategy_name]

    # Estrategias especiales no ejecutables en real (kNN, Brain, Ensemble, etc.)
    specials = ['knn', 'brain', 'ensemble', 'hibrido', 'adaptkel',
                'metavoter', 'dynamicsel', 'bot2', 'bot3', 'botbrain']
    if any(s in strategy_name.lower() for s in specials):
        return None

    # Fallback: DCA_DN_B
    return None


class Brain:
    """
    Versión simplificada del Brain para DCA_DN_B fijo.
    No optimiza: la estrategia es siempre DCA_DN_B.
    Mantiene estado persistente (circuit breaker, WR live, drawdown).
    """

    def __init__(self, logs_dir, base_stake, min_stake, max_stake,
                 kelly_fraction, rolling_window, validate_split,
                 min_wr, min_pnl, max_losses, circuit_break_sessions):
        self.logs_dir              = logs_dir
        self.base_stake            = base_stake
        self.min_stake             = min_stake
        self.max_stake             = max_stake
        self.kelly_fraction        = kelly_fraction
        self.rolling_window        = rolling_window
        self.validate_split        = validate_split
        self.min_wr                = min_wr
        self.min_pnl               = min_pnl
        self.max_losses            = max_losses
        self.circuit_break_sessions = circuit_break_sessions

        # Estrategia fija (fallback)
        self._dca_strategy = DCADNStrategy()
        self.strategy      = self._dca_strategy   # estrategia en uso (puede cambiar)
        self.best_strategy = self.strategy         # alias para compatibilidad con main()
        self.best_metrics  = {'win_rate': 0.714}   # WR histórico de DCA_DN_B

        # Estado del selector adaptativo
        self._active_strategy_name = None   # último nombre leído de active_strategy.json
        self._active_strategy_ts   = None   # timestamp del último cambio detectado

        # Estado live
        self.live_results            = deque(maxlen=100)
        self.live_pnls               = deque(maxlen=100)
        self.consecutive_losses      = 0
        self.circuit_break_remaining = 0
        self.smart_paused            = False   # pausa inteligente por WR/PnL
        self.smart_pause_strategy    = None    # estrategia activa cuando se activó la pausa
        self.post_pause_cooldown     = 0       # ventanas de cooldown tras salir de pausa
        self.session_count           = 0
        self.peak_capital            = 0.0
        self.current_capital         = 0.0
        # Mini-shadow para reanudacion: nueva estrategia se observa antes de levantar pausa
        self._resume_shadow_name     = None    # nombre de la estrategia en mini-shadow
        self._resume_shadow_count    = 0       # ventanas que lleva en mini-shadow

        # Estado DCA de la sesión actual
        self.session_positions = []   # posiciones abiertas en esta ventana
        self.session_n_buys    = 0    # número de compras en esta ventana

        self._load_state()

    def reset_session(self):
        """Resetea el estado DCA para una nueva ventana."""
        self.session_positions = []
        self.session_n_buys    = 0

    def active_name(self, suffix: str = '') -> str:
        """
        Devuelve el nombre real de la estrategia activa.
        Prioriza el nombre del arena (active_strategy.json) sobre el nombre
        técnico del objeto estrategia, que suele ser genérico e ilegible.
        """
        name = self._active_strategy_name or strat_name(self.strategy)
        return name + suffix

    # ── Persistencia ──────────────────────────────────────────────────────────

    def _load_state(self):
        try:
            if os.path.exists(BRAIN_STATE_FILE):
                with open(BRAIN_STATE_FILE, 'r') as f:
                    state = json.load(f)
                self.live_results            = deque(state.get('live_results', []), maxlen=100)
                self.live_pnls               = deque(state.get('live_pnls', []), maxlen=100)
                self.consecutive_losses      = state.get('consecutive_losses', 0)
                self.circuit_break_remaining = state.get('circuit_break_remaining', 0)
                self.smart_paused            = state.get('smart_paused', False)
                self.smart_pause_strategy    = state.get('smart_pause_strategy', None)
                self.session_count           = state.get('session_count', 0)
                self.peak_capital            = state.get('peak_capital', 0.0)
                self.current_capital         = state.get('current_capital', 0.0)
                # FIX: restaurar cooldown y nombre de estrategia para no perderlos en reinicio
                self.post_pause_cooldown     = state.get('post_pause_cooldown', 0)
                self._active_strategy_name   = state.get('_active_strategy_name', None)
                self._active_strategy_ts     = state.get('_active_strategy_ts', None)
                wr20 = self._recent_wr(20)
                print(f"  🧠 Estado cargado: {len(self.live_results)} trades | "
                      f"WR20={wr20*100:.0f}% | Capital est. ${self.current_capital:+.2f}")
        except Exception as e:
            print(f"  ⚠️  No se pudo cargar estado: {e}")

    def _save_state(self):
        # Leer session_count del arena desde el status file
        _arena_sessions = 0
        try:
            if os.path.exists(STATUS_FILE):
                with open(STATUS_FILE, 'r') as _f:
                    _arena_sessions = json.load(_f).get('session_count', 0)
        except Exception:
            pass
        state = {
            'live_results':            list(self.live_results),
            'live_pnls':               list(self.live_pnls),
            'consecutive_losses':      self.consecutive_losses,
            'circuit_break_remaining': self.circuit_break_remaining,
            'smart_paused':            self.smart_paused,
            'smart_pause_strategy':    self.smart_pause_strategy,
            'session_count':           self.session_count,
            'peak_capital':            self.peak_capital,
            'current_capital':         self.current_capital,
            'strategy':                self.active_name(),
            'last_updated':            datetime.now().isoformat(),
            'arena_sessions':          _arena_sessions,
            'warmup_sessions':         WARMUP_SESSIONS,
            'in_warmup':               _arena_sessions < WARMUP_SESSIONS,
            # FIX: persistir cooldown y nombre de estrategia para evitar atasco
            # tras reinicio con CB activo (bug: cooldown expiraba con ts igual → atasco)
            'post_pause_cooldown':     self.post_pause_cooldown,
            '_active_strategy_name':   self._active_strategy_name,
            '_active_strategy_ts':     self._active_strategy_ts,
        }
        try:
            with open(BRAIN_STATE_FILE, 'w') as f:
                json.dump(state, f, indent=2)
        except Exception as e:
            log_error(f"Error guardando estado: {e}", e)

    # ── Sincronización con bot_arena ──────────────────────────────────────────

    def sync_active_strategy(self) -> bool:
        """
        Lee active_strategy.json (escrito por bot_arena) y actualiza self.strategy
        si ha cambiado desde la última lectura.
        Retorna True si se produjo un cambio de estrategia.
        """
        data = read_active_strategy()
        if data is None:
            # Sin fichero: seguir con DCA_DN_B (comportamiento original)
            if self._active_strategy_name is None:
                print(f"  ℹ️  active_strategy.json no encontrado → usando DCA_DN_B (fallback)")
            return False

        new_name = data.get('strategy_name')
        new_ts   = data.get('changed_at')

        # ── Cooldown post-pausa: ignorar cambios de estrategia durante N ventanas ──
        # Cuando el bot vuelve de un circuit breaker o pausa inteligente, el arena
        # puede haber cambiado de estrategia varias veces. Sin cooldown, el adaptativo
        # adopta esa nueva estrategia sin darle tiempo a demostrar nada, generando churn.
        POST_PAUSE_COOLDOWN_WINDOWS = 3  # ventanas a esperar antes de aceptar cambios
        if self.post_pause_cooldown > 0:
            self.post_pause_cooldown -= 1
            self._save_state()  # FIX: persistir decremento para no perderlo en reinicio
            print(f"  ⏳ Cooldown post-pausa: ignorando cambio a '{new_name}' "
                  f"({self.post_pause_cooldown} ventanas restantes)")
            return False

        # FIX: detectar atasco permanente — nombre en arena difiere del activo
        # aunque el timestamp no haya cambiado. Ocurre cuando el cooldown expiró
        # mientras el arena no actualizó el fichero (ts igual pero nombre diferente).
        # En ese caso forzar sincronización ignorando el ts.
        nombre_distinto = (new_name != self._active_strategy_name)
        ts_igual        = (new_ts == self._active_strategy_ts)
        if nombre_distinto and ts_igual:
            print(f"  🔄 FIX sync: arena='{new_name}' vs activa='{self._active_strategy_name}'"
                  f" — mismo ts pero nombre distinto → forzando sincronización")
            # No hacer return False — continuar con la lógica de cambio

        # Sin cambio real (nombre Y timestamp iguales)
        if new_name == self._active_strategy_name and new_ts == self._active_strategy_ts:
            return False

        # Hay cambio: intentar instanciar la estrategia
        new_strategy = resolve_strategy_from_name(new_name, self.base_stake)

        prev_name = self._active_strategy_name or 'DCA_DN_B (inicio)'
        self._active_strategy_name = new_name
        self._active_strategy_ts   = new_ts

        p          = data.get('params', {})
        wr10       = p.get('wr_window', 0)
        pnl10      = p.get('pnl_window', 0)
        n_trades10 = p.get('n_trades_window', 0)
        reason     = data.get('reason', '—')
        ses_arena  = data.get('changed_at_session', 0)
        change_n   = data.get('total_changes', 0)

        if new_strategy is None:
            # Estrategia no traducible (kNN, Brain, Ensemble…) → fallback DCA_DN_B
            actual_name = strat_name(self._dca_strategy)
            self.strategy      = self._dca_strategy
            self.best_strategy = self.strategy
            print(f"\n  ⚠️  Estrategia '{new_name}' no es trasladable a real → usando DCA_DN_B")
            print(f"     (Razón arena: {reason})")
            log_strategy_change(prev_name, actual_name + " [fallback]",
                                f"'{new_name}' no traducible → DCA_DN_B",
                                wr10, pnl10, n_trades10, ses_arena, change_n)
        else:
            self.strategy      = new_strategy
            self.best_strategy = self.strategy
            print(f"\n  🔀 CAMBIO DE ESTRATEGIA: '{prev_name}' → '{new_name}'")
            print(f"     Razón  : {reason}")
            print(f"     WR10   : {wr10*100:.1f}%  "
                  f"PnL10  : ${pnl10:+.2f}  "
                  f"Trades : {n_trades10}")
            print(f"     Sesión arena #{ses_arena} | Cambio #{change_n}")
            log_strategy_change(prev_name, new_name, reason,
                                wr10, pnl10, n_trades10, ses_arena, change_n)

        return True

    # ── Optimización (stub — siempre usa DCA_DN_B) ────────────────────────────

    def optimize(self, verbose: bool = True) -> bool:
        """DCA_DN_B es fija — siempre está activa."""
        wr20 = self._recent_wr(20)
        if verbose:
            n = len(self.live_results)
            print(f"\n  ✅ Estrategia: {self.active_name()}")
            print(f"  📈 WR histórico: {self._recent_wr(len(self.live_results))*100:.1f}% | "
                  f"WR live ({min(n,20)} sesiones): {wr20*100:.1f}%")
            if isinstance(self.strategy, DCADNStrategy):
                print(f"  💵 Stakes: entrada=${DCA_STAKE_INIT:.2f} | DCA1=${DCA_STAKE_DCA:.2f} | "
                      f"DCA2=${self.strategy.stake_for_dca_level(2):.2f}")
            else:
                print(f"  💵 Stakes: base=${BASE_STAKE_USD:.2f} | min=${MIN_STAKE_USD:.2f} | max=${MAX_STAKE_USD:.2f}")
        return True

    # ── Decisión de entrada ───────────────────────────────────────────────────

    def decide(self, price_history: list) -> Optional[dict]:
        """
        Lógica de entrada. Usa self.strategy (puede ser DCA_DN_B u otra del arena).
        Solo se llama cuando n_buys == 0 (primera entrada en la ventana).
        """
        if self.session_n_buys > 0:
            return None  # ya entramos — DCA se gestiona en decide_dca()
        if len(price_history) < 15:
            return None

        feat     = get_features(price_history)
        secs_rem = price_history[-1].get('seconds_remaining', 300) if price_history else 300

        # ── DCA_DN_B (estrategia nativa con lógica propia) ────────────────────
        if isinstance(self.strategy, DCADNStrategy):
            if not self.strategy.should_enter(feat, secs_rem):
                return None
            cur_price = price_history[-1]['down']
            return {
                'enter':     True,
                'side':      'DOWN',
                'stake':     DCA_STAKE_INIT,
                'price':     cur_price,
                'strategy':  self.active_name(),
                'entry_idx': len(price_history) - 1,
                'is_dca':    False,
            }

        # ── Estrategia avanzada del arena (DCA, EarlyExit, Scalp, etc.) ────────
        try:
            import bot_arena as arena_mod
            is_advanced = isinstance(self.strategy, arena_mod.AdvancedStrategy)
        except Exception:
            is_advanced = False

        if is_advanced:
            # Construir agent_state mínimo para decide_live
            agent_state = {
                'positions':  self.session_positions,
                'n_buys':     self.session_n_buys,
                'window_pnl': 0.0,
                'secs_rem':   secs_rem,
                'peak_up':    feat.get('up_cur', 0.5),
                'peak_dn':    feat.get('dn_cur', 0.5),
            }
            actions = self.strategy.decide_live(feat, price_history, agent_state)
            if not actions:
                return None
            # Tomar la primera acción BUY
            buy_action = next((a for a in actions if a.get('action') == 'BUY'), None)
            if buy_action is None:
                return None
            side  = buy_action['side']
            stake = min(max(buy_action.get('stake', BASE_STAKE_USD), MIN_STAKE_USD), MAX_STAKE_USD)
            price_key = 'up' if side == 'UP' else 'down'
            cur_price = price_history[-1].get(price_key, 0.5)
            if cur_price > 0.98 or cur_price < 0.02:
                return None
            return {
                'enter':    True,
                'side':     side,
                'stake':    stake,
                'price':    cur_price,
                'strategy': self.active_name(),
                'is_dca':   buy_action.get('reason', '').startswith('dca'),
            }

        # ── Estrategia simple del arena (MomSlope, Triple, MeanRev, Trail...) ─
        dec = self.strategy.decide(feat, price_history)
        if dec is None:
            return None

        side, entry_idx, stake = dec[0], dec[1], dec[2]
        if entry_idx >= len(price_history):
            return None

        price_key = 'up' if side == 'UP' else 'down'
        cur_price = price_history[-1].get(price_key, 0.5)
        if cur_price > 0.98 or cur_price < 0.02:
            return None

        return {
            'enter':     True,
            'side':      side,
            'stake':     min(max(stake, MIN_STAKE_USD), MAX_STAKE_USD),
            'price':     cur_price,
            'strategy':  self.active_name(),
            'entry_idx': entry_idx,
            'is_dca':    False,
        }

    def decide_dca(self, price_history: list) -> Optional[dict]:
        """
        Lógica de recarga DCA. Se llama cuando ya hay posición abierta.
        - Si la estrategia activa es DCADNStrategy: usa su lógica propia.
        - Si es una estrategia avanzada del arena: delega a decide_live
          (que puede generar DCA adicional por sí sola).
        - Si es una estrategia simple: no hay DCA.
        """
        if self.session_n_buys == 0 or not self.session_positions:
            return None
        if len(price_history) < 5:
            return None

        secs_rem = price_history[-1].get('seconds_remaining', 300) if price_history else 300

        # ── DCA_DN_B nativa ────────────────────────────────────────────────────
        if isinstance(self.strategy, DCADNStrategy):
            if self.session_n_buys >= DCA_MAX_BUYS:
                return None
            cur_price = price_history[-1]['down']
            if not self.strategy.should_dca(self.session_positions, cur_price,
                                            secs_rem, self.session_n_buys):
                return None
            dca_stake = self.strategy.stake_for_dca_level(self.session_n_buys)
            return {
                'enter':    True,
                'side':     'DOWN',
                'stake':    dca_stake,
                'price':    cur_price,
                'strategy': self.active_name(f'_dca{self.session_n_buys}'),
                'is_dca':   True,
            }

        # ── Estrategia avanzada del arena: decide_live gestiona su propio DCA ──
        try:
            import bot_arena as arena_mod
            is_advanced = isinstance(self.strategy, arena_mod.AdvancedStrategy)
        except Exception:
            is_advanced = False

        if is_advanced:
            feat = get_features(price_history)
            agent_state = {
                'positions':  self.session_positions,
                'n_buys':     self.session_n_buys,
                'window_pnl': 0.0,
                'secs_rem':   secs_rem,
                'peak_up':    feat.get('up_cur', 0.5),
                'peak_dn':    feat.get('dn_cur', 0.5),
            }
            actions = self.strategy.decide_live(feat, price_history, agent_state)
            if not actions:
                return None
            buy_action = next((a for a in actions if a.get('action') == 'BUY'), None)
            if buy_action is None:
                return None
            side  = buy_action['side']
            stake = min(max(buy_action.get('stake', BASE_STAKE_USD), MIN_STAKE_USD), MAX_STAKE_USD)
            price_key = 'up' if side == 'UP' else 'down'
            cur_price = price_history[-1].get(price_key, 0.5)
            return {
                'enter':    True,
                'side':     side,
                'stake':    stake,
                'price':    cur_price,
                'strategy': self.active_name(f'_dca{self.session_n_buys}'),
                'is_dca':   True,
            }

        # Estrategia simple: sin DCA
        return None

    def register_buy(self, entry_price: float, stake: float):
        """Registra una compra en el estado DCA de la sesión."""
        self.session_positions.append({'entry_price': entry_price, 'stake': stake})
        self.session_n_buys += 1

    # ── Circuit breaker ───────────────────────────────────────────────────────

    def is_halted(self) -> bool:
        return self.circuit_break_remaining > 0 or self.smart_paused

    def tick_halt(self):
        if self.circuit_break_remaining > 0:
            self.circuit_break_remaining -= 1
            print(f"  🔴 Circuit breaker: {self.circuit_break_remaining} sesiones más en pausa")
            if self.circuit_break_remaining == 0:
                # Al salir del circuit breaker, activar cooldown para evitar
                # adoptar inmediatamente la estrategia que el arena eligió durante la pausa.
                self.post_pause_cooldown = 5
                print(f"  ⏳ Circuit breaker terminado → cooldown de 5 ventanas antes de cambiar estrategia")
            self._save_state()  # persistir el decremento por si el bot se reinicia

    # ── Pausa inteligente (WR / PnL / racha) ──────────────────────────────────

    def _check_smart_pause(self):
        """
        Evalúa si las condiciones actuales de WR/PnL/racha son lo suficientemente
        malas como para activar la pausa inteligente.
        No toca circuit_break_remaining — es un flag separado.
        """
        n = len(self.live_results)
        if n < SMART_PAUSE_MIN_TRADES:
            return  # sin suficientes datos, no pausar todavía

        # Usar solo los últimos SMART_PAUSE_MIN_TRADES trades, no el total
        recent_n = min(n, 20)
        wr  = self._recent_wr(recent_n)
        pnl = sum(list(self.live_pnls)[-recent_n:])

        # Calcular racha actual
        racha = 0
        for r in reversed(list(self.live_results)):
            if racha == 0:
                racha = 1 if r else -1
            elif racha > 0 and r:
                racha += 1
            elif racha < 0 and not r:
                racha -= 1
            else:
                break

        motivos = []
        if wr < SMART_PAUSE_WR_THRESHOLD:
            motivos.append(f"WR={wr*100:.1f}% < {SMART_PAUSE_WR_THRESHOLD*100:.0f}%")
        if pnl < SMART_PAUSE_PNL_THRESHOLD:
            motivos.append(f"PnL=${pnl:.2f} < ${SMART_PAUSE_PNL_THRESHOLD:.2f}")
        if racha <= SMART_PAUSE_STREAK_LOSS:
            motivos.append(f"racha={racha}")

        if motivos and not self.smart_paused:
            self.smart_paused         = True
            self.smart_pause_strategy = self._active_strategy_name  # guardar culpable
            print(f"\n  🟡 PAUSA INTELIGENTE activada: {' | '.join(motivos)}")
            print(f"     Estrategia en pausa: {self.smart_pause_strategy or 'desconocida'}")
            print(f"     El bot NO operará en real hasta que el simulado del arena se recupere.")
            self._save_state()

    def _check_strategy_change_resume(self) -> bool:
        """
        Via para levantar la PAUSA-SMART cuando el arena adopta una nueva estrategia.

        v2 — Mini-shadow de SMART_RESUME_NEW_STRAT_SHADOW ventanas:
        En lugar de levantar la pausa inmediatamente al detectar una nueva estrategia,
        la observamos N ventanas en simulacion. Solo si sigue siendo buena al final
        del mini-shadow levantamos la pausa. Si deja de cumplir los criterios,
        reiniciamos el contador.

        Umbrales reforzados respecto a la version anterior:
          - score >= 0.30 (era 0.10)
          - WR >= SMART_RESUME_WR (igual)
          - PnL > 0 (igual)
          - trades >= SMART_RESUME_NEW_STRAT_MIN_TRADES (igual)
        """
        if not self.smart_paused:
            return True

        data = read_active_strategy()
        if data is None:
            return False

        new_name  = data.get('strategy_name')
        new_score = data.get('score', 0)
        params    = data.get('params', {})
        wr_win    = params.get('wr_window', 0)
        pnl_win   = params.get('pnl_window', 0)
        n_win     = params.get('n_trades_window', 0)

        if not new_name:
            return False

        paused_strat = self.smart_pause_strategy or ''
        if new_name == paused_strat:
            # La estrategia que causo la pausa sigue activa — resetear shadow
            self._resume_shadow_name  = None
            self._resume_shadow_count = 0
            return False

        # Verificar criterios de calidad
        score_ok  = new_score >= SMART_RESUME_NEW_STRAT_SCORE
        wr_ok     = wr_win    >= SMART_RESUME_WR
        pnl_ok    = pnl_win   > 0
        trades_ok = n_win     >= SMART_RESUME_NEW_STRAT_MIN_TRADES
        all_ok    = score_ok and wr_ok and pnl_ok and trades_ok

        if not all_ok:
            # No cumple criterios — resetear shadow
            motivos_no = []
            if not score_ok:  motivos_no.append(f"score={new_score:.4f}<{SMART_RESUME_NEW_STRAT_SCORE}")
            if not wr_ok:     motivos_no.append(f"WR={wr_win*100:.1f}%<{SMART_RESUME_WR*100:.0f}%")
            if not pnl_ok:    motivos_no.append(f"PnL=${pnl_win:.2f}<=0")
            if not trades_ok: motivos_no.append(f"trades={n_win}<{SMART_RESUME_NEW_STRAT_MIN_TRADES}")
            print(f"  🟡 Nueva estrategia '{new_name}' no cumple criterios: {' | '.join(motivos_no)}")
            self._resume_shadow_name  = None
            self._resume_shadow_count = 0
            return False

        # Criterios OK — acumular ventanas de mini-shadow
        if self._resume_shadow_name == new_name:
            self._resume_shadow_count += 1
        else:
            self._resume_shadow_name  = new_name
            self._resume_shadow_count = 1
            print(f"  👁  Mini-shadow iniciado para '{new_name}' "
                  f"(score={new_score:.4f} WR={wr_win*100:.1f}% PnL={pnl_win:+.2f}) "
                  f"— necesito {SMART_RESUME_NEW_STRAT_SHADOW} ventanas para levantar pausa")
            return False

        remaining = SMART_RESUME_NEW_STRAT_SHADOW - self._resume_shadow_count
        if remaining > 0:
            print(f"  👁  Mini-shadow '{new_name}': {self._resume_shadow_count}/"
                  f"{SMART_RESUME_NEW_STRAT_SHADOW} ventanas OK")
            return False

        # Mini-shadow completado — levantar la pausa
        self.smart_paused         = False
        self.post_pause_cooldown  = 5
        self._resume_shadow_name  = None
        self._resume_shadow_count = 0
        print(f"\n  🟢 PAUSA-SMART levantada tras mini-shadow de {SMART_RESUME_NEW_STRAT_SHADOW} ventanas")
        print(f"     Antes (pausada) : {paused_strat or '—'}")
        print(f"     Nueva adoptada  : {new_name}")
        print(f"     Score={new_score:.4f} | WR10={wr_win*100:.1f}% | "
              f"PnL10=${pnl_win:+.2f} | Trades={n_win}")
        self._save_state()
        return True

    def _check_smart_resume(self) -> bool:
        """
        Revisa los últimos logs del arena (simulado) para ver si es seguro reanudar.

        NOTA: Los logs del arena tienen siempre actual_trade.executed=False porque el
        arena es 100% simulado. Lo que hacemos es:
          1. Leer el lado que la estrategia activa habría jugado en cada ventana
             (campo 'arena_side' si existe, o inferirlo del winner + active_strategy).
          2. Si no hay ese campo, usar directamente el 'winner' del arena — si la
             mayoría de ventanas recientes el arena acertó con su estrategia top,
             es señal de que el mercado se ha calmado.
          3. Contar ventanas ganadas / total para calcular sim_wr.
        Retorna True si se puede reanudar, False si hay que seguir en pausa.
        """
        if not self.smart_paused:
            return True  # no estamos en pausa, nada que hacer

        # ── Leer últimas N ventanas del directorio de logs del arena ─────────
        p = Path(self.logs_dir)
        if not p.exists():
            return False

        # Excluir ficheros de estado (brain_state, active_strategy, status)
        files = sorted(
            fp for fp in p.glob('*_arena200.json')
        )[-SMART_RESUME_WINDOWS:]

        # Si no hay suficientes ventanas con el nuevo nombre, caer back a *.json
        if len(files) < SMART_RESUME_WINDOWS:
            files = sorted(
                fp for fp in p.glob('*.json')
                if not any(x in fp.name for x in
                           ('brain_state', 'active_strategy', 'status', 'arena_state'))
            )[-SMART_RESUME_WINDOWS:]

        if len(files) < SMART_RESUME_WINDOWS:
            print(f"  🟡 Pausa inteligente: esperando más ventanas simuladas "
                  f"({len(files)}/{SMART_RESUME_WINDOWS})")
            return False

        wins = 0
        valid = 0
        for fp in files:
            try:
                with open(fp, 'r', encoding='utf-8') as f:
                    d = json.load(f)
                fr     = d.get('final_result', {})
                winner = fr.get('winner')
                if not winner:
                    continue  # log incompleto
                valid += 1

                # Caso 1: el log del adaptativo registró el lado real
                trade = d.get('actual_trade', {})
                side  = trade.get('side') if trade.get('executed') else None

                # Caso 2: log del arena — buscar el lado que jugó la estrategia top
                if side is None:
                    side = d.get('arena_side')   # campo nuevo que añadimos en bot_arena

                # Caso 3: fallback — si la estrategia activa habría jugado DOWN
                # (lo más frecuente en mercados tipo polymarket), contar el winner
                # directamente como proxy de si "el mercado era predecible"
                if side is None:
                    # Sin info de lado: contamos "win" si el arena tuvo resultado
                    # claro (no 50/50), como indicador de mercado favorable
                    final_up   = fr.get('final_up', 0.5)
                    final_down = fr.get('final_down', 0.5)
                    margin     = abs(final_up - final_down)
                    if margin >= 0.10:   # diferencia ≥10% → mercado con tendencia clara
                        wins += 1
                    continue

                if side == winner:
                    wins += 1
            except Exception:
                pass

        if valid == 0:
            print(f"  🟡 Pausa inteligente: no hay ventanas válidas para evaluar")
            return False

        sim_wr = wins / valid
        print(f"  🟡 Pausa inteligente: WR simulado últimas {valid} ventanas = "
              f"{sim_wr*100:.1f}% | wins={wins} "
              f"(necesito ≥{SMART_RESUME_MIN_WINS}/{SMART_RESUME_WINDOWS})")

        if wins >= SMART_RESUME_MIN_WINS and sim_wr >= SMART_RESUME_WR:
            self.smart_paused = False
            self.post_pause_cooldown = 5  # cooldown tras salir de pausa inteligente
            print(f"  🟢 PAUSA INTELIGENTE levantada — el simulado se ha recuperado. Reanudando.")
            self._save_state()
            return True

        return False

    # ── Resultado ─────────────────────────────────────────────────────────────

    def record_result(self, won: bool, pnl_est: float):
        self.live_results.append(won)
        self.live_pnls.append(pnl_est)
        self.session_count   += 1
        self.current_capital += pnl_est
        self.peak_capital     = max(self.peak_capital, self.current_capital)

        if won:
            self.consecutive_losses = 0
        else:
            self.consecutive_losses += 1
            if self.consecutive_losses >= self.max_losses:
                self.circuit_break_remaining = self.circuit_break_sessions
                print(f"\n  🚨 CIRCUIT BREAKER: {self.consecutive_losses} pérdidas seguidas → "
                      f"pausa de {self.circuit_break_sessions} sesiones")
                self.consecutive_losses = 0

        if self.peak_capital > 0:
            dd_pct = (self.peak_capital - self.current_capital) / self.peak_capital * 100
            if dd_pct > DRAWDOWN_THRESHOLD_PCT:
                print(f"\n  ⚠️  DRAWDOWN ALERT: {dd_pct:.1f}% desde el máximo")

        self._save_state()

    def _recent_wr(self, n: int) -> float:
        if not self.live_results:
            return 0.714  # WR histórico de DCA_DN_B como prior
        recent = list(self.live_results)[-n:]
        return sum(1 for r in recent if r) / len(recent)

    def print_live_stats(self):
        n = len(self.live_results)
        if n == 0:
            return
        wr    = self._recent_wr(n)
        wr20  = self._recent_wr(20)
        total = sum(self.live_pnls)
        print(f"\n  📊 Estadísticas live — {n} sesiones:")
        print(f"     WR total: {wr*100:.1f}%  |  WR últimas 20: {wr20*100:.1f}%")
        print(f"     PnL acumulado estimado: ${total:+.2f}")
        print(f"     Pérdidas consecutivas: {self.consecutive_losses}")
        if self.peak_capital != 0:
            dd = self.peak_capital - self.current_capital
            print(f"     Drawdown live: ${dd:+.2f} ({dd/max(abs(self.peak_capital),0.01)*100:.1f}%)")


# ══════════════════════════════════════════════════════════════════════════════
#  TRADER
# ══════════════════════════════════════════════════════════════════════════════

def log_error(msg: str, exception=None):
    timestamp = datetime.now().isoformat()
    with open(ERROR_LOG_FILE, 'a', encoding='utf-8') as f:
        f.write(f"[{timestamp}] {msg}\n")
        if exception:
            import traceback
            f.write(traceback.format_exc() + "\n")


class PolymarketTrader:

    def __init__(self):
        self.client        = None
        self.account       = None
        self.token_ids     = {}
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
            log_error(f"Error init: {e}", e)
            return False

    def load_market_from_slug(self, slug: str) -> bool:
        self.token_ids     = {}
        self._error_counts = {}
        try:
            resp = requests.get("https://gamma-api.polymarket.com/events",
                                params={"slug": slug}, timeout=5)
            resp.raise_for_status()
            data = resp.json()
            if not data:
                return False
            market = data[0].get("markets", [{}])[0]
            print(f"  Mercado: {market.get('question','N/A')[:60]}...")
            for token in market.get("tokens", []):
                outcome  = token.get("outcome", "").upper()
                token_id = token.get("token_id") or token.get("tokenId")
                if outcome in ["YES", "UP"]:
                    self.token_ids["UP"]   = token_id
                elif outcome in ["NO", "DOWN"]:
                    self.token_ids["DOWN"] = token_id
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
                        if "UP" in o or "YES" in o:
                            self.token_ids["UP"]   = clob_ids[i]
                        elif "DOWN" in o or "NO" in o:
                            self.token_ids["DOWN"] = clob_ids[i]
            if "UP" not in self.token_ids or "DOWN" not in self.token_ids:
                return False
            # ── Arrancar (o reiniciar) el WebSocket con los nuevos token_ids ──
            self._price_stream.stop()
            self._price_stream = PriceStream()
            self._price_stream.start(self.token_ids)
            print(f"  📡 PriceStream WS arrancado para {slug}")
            return True
        except Exception as e:
            log_error(f"Error cargando mercado {slug}: {e}", e)
            return False

    def get_price(self, side: str, order_type: str = "BUY") -> Optional[float]:
        """Fallback HTTP — solo se usa para SELL o si el WebSocket no tiene dato aún."""
        if side not in self.token_ids:
            return None
        token_id = self.token_ids[side]
        try:
            if order_type == "SELL":
                result = self.client.get_price(token_id, side=order_type)
                if result and isinstance(result, dict) and 'price' in result:
                    price = float(result['price'])
                else:
                    return None
            else:
                result = self.client.get_midpoint(token_id)
                if result and isinstance(result, dict) and 'mid' in result:
                    price = float(result['mid'])
                else:
                    return None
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

    def cancel_all_open_orders(self):
        try:
            orders = self.client.get_orders()
            if not orders:
                return
            for order in orders:
                oid = order.get("id") or order.get("orderID")
                if oid:
                    try: self.client.cancel(oid)
                    except: pass
        except Exception:
            pass

    def buy(self, side: str, amount_usd: float) -> dict:
        if side not in self.token_ids:
            return {"success": False, "error": "Token no encontrado"}
        token_id = self.token_ids[side]

        # ── MODO SIMULADO ─────────────────────────────────────────────────────
        if not USE_REAL_MONEY:
            # Usar el precio en memoria (WebSocket) como precio de referencia
            up_p, dn_p = self._price_stream.get_prices()
            raw_price  = (up_p if side == "UP" else dn_p) or 0.50
            # Aplicar slippage simulado igual que en el arena
            price = min(raw_price + BUY_SLIPPAGE, 0.97)
            size  = round(amount_usd / price, 6)
            sim_order_id = f"SIM-{side}-{int(time.time()*1000)}"
            print(f"\n  💸 [SIMULADO] COMPRANDO {side} @ ${price:.4f} × {size:.6f} = ${price*size:.2f}")
            print(f"  ✅ [SIMULADO] Orden: {sim_order_id}")
            return {"success": True, "order_id": sim_order_id,
                    "price": price, "size": size, "simulated": True}

        # ── MODO REAL ─────────────────────────────────────────────────────────
        # UN SOLO INTENTO — sin reintentos para evitar órdenes GTC duplicadas.
        # Si la API lanza excepción al leer la respuesta, la orden puede haber
        # llegado al exchange igualmente. Reintentar causaría compras múltiples.
        try:
            result = self.client.get_price(token_id, side="SELL")
            if not result or 'price' not in result:
                return {"success": False, "error": "No se pudo obtener precio"}
            raw_price = float(result['price'])
            base_slip  = Decimal('1.0') + Decimal(str(INITIAL_SLIPPAGE_PERCENT)) / Decimal('100')
            price_dec  = (Decimal(str(raw_price)) * base_slip).quantize(Decimal('0.01'), rounding=ROUND_UP)
            price      = float(price_dec)
            if price > 1.0:
                price = 1.0; price_dec = Decimal('1.0')
            size_dec   = (Decimal(str(amount_usd)) / price_dec).quantize(Decimal('0.000001'), rounding=ROUND_UP)
            size       = float(size_dec)
            total      = price * size
            if total < 1.0:
                size_dec = (Decimal('1.0') / price_dec).quantize(Decimal('0.000001'), rounding=ROUND_UP)
                size     = float(size_dec)
            if price <= 0 or price > 1 or size <= 0:
                return {"success": False, "error": "Precio/size inválido"}
            print(f"\n  💰 COMPRANDO {side} @ ${price:.4f} × {size:.6f} = ${price*size:.2f}")
            order_args   = OrderArgs(price=price, size=size, side=BUY, token_id=token_id)
            signed_order = self.client.create_order(order_args)
            resp         = self.client.post_order(signed_order, OrderType.GTC)
            if resp and "orderID" in resp:
                print(f"  ✅ Orden: {resp['orderID']}")
                return {"success": True, "order_id": resp["orderID"],
                        "price": price, "size": size}
            else:
                return {"success": False, "error": "Rechazada"}
        except Exception as e:
            log_error(f"Error compra {side}: {e}", e)
            return {"success": False, "error": str(e)}


    def sell(self, side: str, shares: float, reason: str = "") -> dict:
        if side not in self.token_ids:
            return {"success": False, "error": "Token no encontrado"}

        # ── MODO SIMULADO ─────────────────────────────────────────────────────
        if not USE_REAL_MONEY:
            up_p, dn_p = self._price_stream.get_prices()
            raw_price  = (up_p if side == "UP" else dn_p) or 0.50
            sell_price = max(raw_price * (1 - SELL_LOSS_PCT), 0.01)
            actual_sh  = shares * SELL_TOKENS
            sim_order_id = f"SIM-SELL-{side}-{int(time.time()*1000)}"
            print(f"  💸 [SIMULADO] VENDIDO [{reason}] {side} @ ${sell_price:.4f} × {actual_sh:.6f}")
            print(f"  ✅ [SIMULADO] Orden: {sim_order_id}")
            return {"success": True, "price": sell_price, "order_id": sim_order_id, "simulated": True}

        # ── MODO REAL ─────────────────────────────────────────────────────────
        self.cancel_all_open_orders()
        token_id = self.token_ids[side]
        for attempt in range(1, SELL_MAX_RETRIES + 1):
            try:
                if attempt > 1:
                    time.sleep(1)
                result = self.client.get_price(token_id, side="SELL")
                if not result or 'price' not in result:
                    continue
                raw_price  = float(result['price'])
                slip_pct   = 3.0 + (attempt - 1)
                sell_price = max(raw_price * (1 - slip_pct / 100.0), 0.01)
                actual_sh  = shares * ((97 - (attempt - 1)) / 100.0)
                oa = OrderArgs(price=sell_price, size=actual_sh, side=SELL, token_id=token_id)
                so = self.client.create_order(oa)
                resp = self.client.post_order(so, OrderType.GTC)
                if resp and "orderID" in resp:
                    time.sleep(1)
                    try:
                        st = self.client.get_order(resp["orderID"])
                        filled = (float(st.get("size_matched", 0) or 0) > 0 or
                                  st.get("status") in ("MATCHED", "FILLED"))
                        if filled:
                            print(f"  ✅ VENDIDO [{reason}]: {resp['orderID']}")
                            return {"success": True, "price": sell_price,
                                    "order_id": resp["orderID"]}
                    except Exception:
                        pass
                    # Si no podemos verificar, asumimos éxito
                    return {"success": True, "price": sell_price,
                            "order_id": resp["orderID"]}
            except Exception as e:
                log_error(f"Error venta intento {attempt}: {e}", e)
        return {"success": False, "error": "Venta fallida"}


# ══════════════════════════════════════════════════════════════════════════════
#  WINDOW LOGGER (guarda logs compatibles con el backtester)
# ══════════════════════════════════════════════════════════════════════════════

class WindowLogger:

    def __init__(self, slug: str, interval_minutes: int):
        self.slug           = slug
        self.interval_min   = interval_minutes
        self.session_start  = datetime.now()
        self.price_history  = []
        self.actual_trade   = None
        self.final_result   = None

    def log_price_tick(self, up: float, down: float, secs: float):
        self.price_history.append({
            "time":              datetime.now().isoformat(),
            "seconds_remaining": round(secs, 2),
            "up":                round(up, 4),
            "down":              round(down, 4),
        })

    def log_trade(self, side, price, stake, order_id, strategy_name):
        self.actual_trade = {
            "executed":       True,
            "side":           side,
            "buy_time":       datetime.now().isoformat(),
            "buy_price":      price,
            "buy_amount_usd": stake,
            "order_id":       order_id,
            "strategy":       strategy_name,
        }

    def log_final_result(self, up: float, down: float):
        self.final_result = {
            "winner":     "UP" if up > down else "DOWN",
            "final_up":   round(up, 4),
            "final_down": round(down, 4),
        }

    def save_to_file(self) -> str:
        """
        Guarda el log en ./logs/ con formato compatible con el backtester.
        Este log se usará en la próxima re-optimización.
        """
        os.makedirs(LOGS_DIR, exist_ok=True)
        ts    = datetime.now().strftime("%Y%m%d_%H%M%S")
        fname = os.path.join(LOGS_DIR, f"brain_{self.slug}_{ts}.json")
        data  = {
            "slug":            self.slug,
            "start_time":      self.session_start.isoformat(),
            "end_time":        datetime.now().isoformat(),
            "interval_minutes": self.interval_min,
            "price_history":   self.price_history,
            "final_result":    self.final_result or {},
            "actual_trade":    self.actual_trade or {"executed": False},
        }
        try:
            with open(fname, 'w', encoding='utf-8') as f:
                json.dump(data, f, indent=2, ensure_ascii=False)
        except Exception as e:
            log_error(f"Error guardando log: {e}", e)
        return fname


# ══════════════════════════════════════════════════════════════════════════════
#  HELPERS DE SLUG
# ══════════════════════════════════════════════════════════════════════════════

def detectar_intervalo_slug(slug: str) -> Tuple[int, str]:
    match = re.search(r'-(\d+)m-(\d+)$', slug)
    if match:
        m = int(match.group(1))
        return m, f"-{m}m-"
    return 5, "-5m-"


def construir_siguiente_slug(slug: str) -> Optional[str]:
    try:
        minutos, sep = detectar_intervalo_slug(slug)
        parts = slug.split(sep)
        if len(parts) != 2:
            return None
        return f"{parts[0]}{sep}{int(parts[1]) + minutos * 60}"
    except Exception as e:
        log_error(f"Error siguiente slug: {e}", e)
        return None


def avanzar_slug_al_presente(slug: str) -> str:
    """
    Si el bot estuvo esperando mientras pasaban ventanas, avanza el slug
    hasta el timestamp actual para no intentar operar en ventanas ya cerradas.
    Retorna el slug actualizado.
    """
    minutos, sep = detectar_intervalo_slug(slug)
    parts = slug.split(sep)
    if len(parts) != 2:
        return slug
    try:
        prefix   = parts[0]
        ts_slug  = int(parts[1])           # timestamp del slug actual (epoch)
        ts_now   = int(datetime.now().timestamp())
        # Cuántas ventanas han pasado desde el slug original
        ventanas_pasadas = max(0, (ts_now - ts_slug) // (minutos * 60))
        if ventanas_pasadas == 0:
            return slug
        nuevo_ts  = ts_slug + ventanas_pasadas * minutos * 60
        nuevo_slug = f"{prefix}{sep}{nuevo_ts}"
        print(f"  ⏩ Slug avanzado {ventanas_pasadas} ventana(s): {nuevo_slug}")
        return nuevo_slug
    except Exception as e:
        log_error(f"Error avanzando slug: {e}", e)
        return slug


def tiempo_restante(intervalo_minutos: int) -> Tuple[int, int]:
    now   = datetime.now()
    start = now.replace(minute=(now.minute // intervalo_minutos) * intervalo_minutos,
                        second=0, microsecond=0)
    delta = start + timedelta(minutes=intervalo_minutos) - now
    secs  = int(delta.total_seconds())
    return divmod(secs, 60)


# ══════════════════════════════════════════════════════════════════════════════
#  TRAILING STOP EN VIVO
# ══════════════════════════════════════════════════════════════════════════════

class LiveTrailingStop:
    """Gestiona el trailing stop en tiempo real."""

    def __init__(self, side: str, entry_price: float, trail_pct: float):
        self.side        = side
        self.entry_price = entry_price
        self.trail_pct   = trail_pct
        self.peak        = entry_price
        self.triggered   = False

    def update(self, current_price: float) -> bool:
        """Retorna True si el trailing stop se activa."""
        if self.triggered:
            return True
        if current_price > self.peak:
            self.peak = current_price
        if self.peak - current_price >= self.peak * self.trail_pct:
            self.triggered = True
            print(f"\n  🔻 TRAILING STOP: pico=${self.peak:.4f} "
                  f"actual=${current_price:.4f} caída={((self.peak-current_price)/self.peak)*100:.1f}%")
        return self.triggered


# ══════════════════════════════════════════════════════════════════════════════
#  MAIN
# ══════════════════════════════════════════════════════════════════════════════

def main():
    parser = argparse.ArgumentParser(description='Bot DCA_DN_B — estrategia fija para $20')
    parser.add_argument('--logs', default=None, help='Directorio de logs')
    parser.add_argument('--rolling', type=int, default=ROLLING_WINDOW,
                        help='Ventana de logs (no se usa en DCA fijo, solo para stats)')
    parser.add_argument('--asset', default='btc',
                        choices=['btc','eth','sol','xrp'],
                        help='Activo a operar (btc/eth/sol/xrp)')
    parser.add_argument('--url', default=None,
                        help='URL o slug del mercado (opcional — si no se pasa, se genera automáticamente)')
    args = parser.parse_args()

    # Inicializar nombres de fichero según el activo ANTES de todo lo demás
    init_asset_files(args.asset)
    if args.logs:
        global LOGS_DIR
        LOGS_DIR = args.logs

    print("=" * 70)
    print(f"  📉  BOT ADAPTATIVO — {args.asset.upper()} — $20 DE CAPITAL")
    print("=" * 70)
    print(f"  Activo      : {args.asset.upper()}")
    print(f"  Estrategia  : DCA_DN_B (DOWN, drop=2%, max 3 compras/ventana)")
    print(f"  Stakes      : entrada=${DCA_STAKE_INIT:.2f} | DCA1=${DCA_STAKE_DCA:.2f} | "
          f"DCA2=${DCA_STAKE_DCA*1.5:.2f} | max/pos=${DCA_STAKE_INIT+DCA_STAKE_DCA+DCA_STAKE_DCA*1.5:.2f}")
    print(f"  Capital rec.: ~$20  |  Riesgo máx/ventana: ~23% del capital")
    print(f"  Circuit bkr : {MAX_CONSECUTIVE_LOSSES} pérdidas → {CIRCUIT_BREAK_SESSIONS} sesiones pausa")
    print("=" * 70)

    # ── Inicializar trader y cerebro ─────────────────────────────────────────
    trader = PolymarketTrader()
    if not trader.initialize():
        print("  Error inicializando trader. Revisa credenciales."); return

    brain = Brain(
        logs_dir=LOGS_DIR,
        base_stake=BASE_STAKE_USD,
        min_stake=MIN_STAKE_USD,
        max_stake=MAX_STAKE_USD,
        kelly_fraction=KELLY_FRACTION,
        rolling_window=args.rolling,
        validate_split=VALIDATE_SPLIT,
        min_wr=MIN_VAL_WIN_RATE,
        min_pnl=MIN_VAL_PNL,
        max_losses=MAX_CONSECUTIVE_LOSSES,
        circuit_break_sessions=CIRCUIT_BREAK_SESSIONS,
    )

    # ── Input del mercado ─────────────────────────────────────────────────────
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
            if slug:
                slug = slug.split("?")[0]
            else:
                print("  No se pudo extraer slug"); return
    else:
        slug = market_input.split("?")[0]

    if not slug:
        print("  URL inválida"); return

    print(f"  Slug: {slug}")
    if not trader.load_market_from_slug(slug):
        print("  Error cargando mercado"); return

    for _ in range(2):
        up_t, dn_t = trader.get_both_prices()
        if up_t and dn_t:
            print(f"  Precios OK: UP=${up_t:.4f} DOWN=${dn_t:.4f}")
            break
        time.sleep(0.3)

    # ── Precargar mapa de estrategias del arena (evita lag en primera ventana) ─
    _load_arena_strategy_map()

    print(f"\n  🟢 BOT ADAPTATIVO ACTIVO — loop de ventanas\n")

    # ── Loop principal: una iteración = una ventana ───────────────────────────
    try:
        while True:
            # ── Al inicio de cada ventana: leer JSON del arena ────────────────
            intervalo_minutos, _ = detectar_intervalo_slug(slug)

            changed = brain.sync_active_strategy()
            tiene_estrategia = brain._active_strategy_name is not None

            print(f"\n{'='*70}")
            print(f"  VENTANA #{brain.session_count+1} — {slug}")
            if tiene_estrategia:
                cur = brain._active_strategy_name
                estado = "🔄 CAMBIO" if changed else "📊 ACTIVA"
                print(f"  {estado}: {cur}")
            else:
                print(f"  👁️  SIN ESTRATEGIA AÚN — observando sin operar")
            print(f"{'='*70}")

            # Circuit breaker y pausa inteligente (solo si hay estrategia activa)
            if tiene_estrategia:
                brain.tick_halt()
                # Evaluar si hay que activar pausa inteligente por WR/PnL
                brain._check_smart_pause()
                # Si estamos en pausa inteligente, intentar reanudar:
                if brain.smart_paused:
                    # Vía rápida: el arena adoptó una estrategia nueva y mejor
                    if not brain._check_strategy_change_resume():
                        # Vía lenta: el mercado en general se recuperó
                        brain._check_smart_resume()
                if brain.is_halted():
                    motivo = "Circuit Breaker" if brain.circuit_break_remaining > 0 else "Pausa Inteligente"
                    remaining_cb = brain.circuit_break_remaining
                    paused_strat = brain.smart_pause_strategy or '—'
                    print(f"  🔴 {motivo} activo"
                          + (f" — {remaining_cb} ventanas más" if remaining_cb > 0 else "")
                          + (f" | estrategia pausada: {paused_strat}" if brain.smart_paused else "")
                          + " — No se operará esta ventana")

            brain.optimize(verbose=tiene_estrategia)
            brain.reset_session()

            # ── Configurar deadline de la ventana ─────────────────────────────
            now          = datetime.now()
            start_fixed  = now.replace(
                minute=(now.minute // intervalo_minutos) * intervalo_minutos,
                second=0, microsecond=0)
            window_deadline = start_fixed + timedelta(minutes=intervalo_minutos)

            m_i, s_i = tiempo_restante(intervalo_minutos)
            print(f"\n  ⏱  {now.strftime('%H:%M:%S')} — cierra en {m_i}m {s_i:02d}s")

            logger            = WindowLogger(slug, intervalo_minutos)
            trade_done        = False
            positions         = []
            first_entry_price = None
            first_entry_time  = None
            up_price, down_price = 0.5, 0.5
            # Throttle de historial: aunque el loop corre a 0.1s gracias al WS,
            # solo añadimos un tick al price_history cada 1 segundo para que las
            # estrategias reciban los mismos datos temporales con que fueron calibradas.
            _last_tick_time   = 0.0

            # ── Loop de ticks dentro de la ventana ────────────────────────────
            while True:
                seconds_remaining = (window_deadline - datetime.now()).total_seconds()
                mins = int(seconds_remaining) // 60
                secs = int(seconds_remaining) % 60

                # ── Fin de ventana ─────────────────────────────────────────────
                if seconds_remaining <= 0:
                    up_f, down_f = trader.get_both_prices()
                    if up_f is None:   up_f   = up_price
                    if down_f is None: down_f = down_price

                    print(f"\n  Ventana cerrada.")
                    logger.log_final_result(up_f, down_f)

                    if positions:
                        winner    = 'UP' if up_f > down_f else 'DOWN'
                        pnl_total = 0.0
                        for pos in positions:
                            side_pos = pos.get('side', 'DOWN')
                            eff      = min(pos['buy_price'] + BUY_SLIPPAGE, 0.97)
                            tokens   = pos['stake'] / eff
                            if winner == side_pos:
                                pnl_total += tokens * 1.0 - pos['stake']
                            else:
                                fp = down_f if side_pos == 'DOWN' else up_f
                                pnl_total += tokens * fp - pos['stake']
                        won       = pnl_total > 0
                        brain.record_result(won, pnl_total)
                        flag      = "✅ GANADO" if won else "❌ PERDIDO"
                        n_pos     = len(positions)
                        sides_str = '/'.join(set(p.get('side','?') for p in positions))
                        total_inv = sum(p['stake'] for p in positions)
                        print(f"  {flag}: {sides_str} | {n_pos} compras | "
                              f"Invertido=${total_inv:.2f} → PnL est. ${pnl_total:+.3f}")
                        wr_acum  = brain._recent_wr(len(brain.live_results))
                        n_acum   = len(brain.live_results)
                        strat_nm = brain.active_name()
                        log_real_trade(
                            strategy_name  = strat_nm,
                            side           = sides_str,
                            stake          = positions[0]['stake'] if positions else 0,
                            entry_price    = first_entry_price or 0.0,
                            entry_time     = first_entry_time  or '—',
                            won            = won,
                            pnl            = pnl_total,
                            wr_acum        = wr_acum,
                            n_trades_acum  = n_acum,
                            n_buys         = n_pos,
                            total_invested = total_inv,
                        )
                    else:
                        print(f"  💤 Sin operación esta ventana")

                    time.sleep(2)
                    break   # salir del loop de ticks → pasar a siguiente ventana

                # ── Leer precios — siempre frescos desde el WebSocket (0 HTTP) ─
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

                logger.log_price_tick(up_price, down_price, seconds_remaining)
                if logger.price_history:
                    logger.price_history[-1]['seconds_remaining'] = seconds_remaining
                ph = logger.price_history

                # ── Si no hay estrategia: solo mostrar precios y esperar ───────
                if not tiene_estrategia or brain.is_halted():
                    label = "SIN SEÑAL" if not tiene_estrategia else "PAUSA CB"
                    print(f"  ⏳ {label} | UP ${up_price:.4f} DN ${down_price:.4f} | "
                          f"{mins}:{secs:02d}", end="\r")
                    time.sleep(POLL_INTERVAL)
                    continue

                # ── Calentamiento: bloquear operaciones reales ────────────────
                _arena_sessions = 0
                try:
                    _sf = STATUS_FILE
                    if os.path.exists(_sf):
                        with open(_sf, 'r') as _f:
                            _arena_sessions = json.load(_f).get('session_count', 0)
                except Exception:
                    pass
                en_warmup = _arena_sessions < WARMUP_SESSIONS
                if en_warmup:
                    _faltan = WARMUP_SESSIONS - _arena_sessions
                    print(f"  🔥 CALENTAMIENTO {_arena_sessions}/{WARMUP_SESSIONS} "
                          f"({_faltan} sesiones para operar en real) | "
                          f"UP ${up_price:.4f} DN ${down_price:.4f} | {mins}:{secs:02d}", end="\r")
                    time.sleep(POLL_INTERVAL)
                    continue

                # ── Señal de ENTRADA INICIAL ──────────────────────────────────
                if not trade_done and seconds_remaining > 30:
                    try:
                        decision = brain.decide(ph)
                    except KeyError as ke:
                        # La estrategia del arena requiere un feature no disponible.
                        # Fallback a DCA_DN_B sin matar el bot.
                        strat_bad = brain.active_name()
                        log_error(f"KeyError en decide() con '{strat_bad}': {ke}")
                        print(f"\n  ⚠️  Feature {ke} no disponible para '{strat_bad}' "
                              f"→ saltando ventana, volviendo a DCA_DN_B")
                        brain.strategy      = brain._dca_strategy
                        brain.best_strategy = brain._dca_strategy
                        brain._active_strategy_name = "DCA_DN_B [fallback]"
                        decision  = None
                        trade_done = True
                    if decision:
                        cur_side        = decision['side']
                        cur_price_entry = down_price if cur_side == 'DOWN' else up_price
                        if cur_price_entry > 0.98:
                            print(f"\n  ⚠️  Precio {cur_side} {cur_price_entry:.4f} demasiado alto, saltando")
                            trade_done = True
                        else:
                            # ── Filtro de comunicacion entre activos ─────
                            _window_ts  = start_fixed.strftime("%Y-%m-%dT%H:%M")
                            _sec_in_win = int(300 - seconds_remaining)
                            _debe_entrar, _motivo = _comm_should_enter(
                                args.asset, cur_side, _sec_in_win, _window_ts)
                            if not _debe_entrar:
                                print(f"\n  🚫 FILTRO COMM [{args.asset.upper()}] "
                                      f"{cur_side} bloqueado — {_motivo}")
                                trade_done = True
                            else:
                                # Registrar senal para que los demas la vean
                                _comm_write(args.asset, cur_side, _sec_in_win, _window_ts)
                                if COMM_ENABLED:
                                    print(f"\n  📡 COMM [{args.asset.upper()}] {cur_side} "
                                          f"registrado — {_motivo}")
                                stake       = decision['stake']
                                strat_label = brain.active_name()
                                print(f"\n  ⚡ ENTRADA [{strat_label}] {cur_side} @ ${cur_price_entry:.4f} "
                                      f"Stake=${stake:.2f} | {mins}:{secs:02d}")
                                result = trader.buy(cur_side, stake)
                                if result["success"]:
                                    pos = {
                                        'side':        cur_side,
                                        'buy_price':   result["price"],
                                        'size':        result["size"],
                                        'stake':       stake,
                                        'order_id':    result["order_id"],
                                        'entry_price': result["price"],
                                    }
                                    positions.append(pos)
                                    if first_entry_price is None:
                                        first_entry_price = result["price"]
                                        first_entry_time  = datetime.now().strftime("%H:%M:%S")
                                    brain.register_buy(result["price"], stake)
                                    logger.log_trade(cur_side, result["price"], stake,
                                                     result["order_id"], decision['strategy'])
                                    trade_done = True
                                    print(f"  ✅ Compra #{brain.session_n_buys} ejecutada")
                                else:
                                    print(f"  ❌ Compra fallida: {result.get('error')}")
                                    trade_done = True
                                    trader.cancel_all_open_orders()
                # ── DCA: compras adicionales si el precio cae ──────────────────
                if positions and brain.session_n_buys < DCA_MAX_BUYS and seconds_remaining > 30:
                    try:
                        dca_dec = brain.decide_dca(ph)
                    except KeyError as ke:
                        strat_bad = brain.active_name()
                        log_error(f"KeyError en decide_dca() con '{strat_bad}': {ke}")
                        print(f"\n  ⚠️  Feature {ke} no disponible en DCA para '{strat_bad}' → saltando DCA")
                        brain.strategy      = brain._dca_strategy
                        brain.best_strategy = brain._dca_strategy
                        brain._active_strategy_name = "DCA_DN_B [fallback]"
                        dca_dec = None
                    if dca_dec:
                        dca_stake = dca_dec['stake']
                        dca_side  = dca_dec.get('side', positions[0].get('side', 'DOWN'))
                        print(f"\n  📉 DCA nivel {brain.session_n_buys} | "
                              f"{dca_side} @ ${down_price:.4f} Stake=${dca_stake:.2f} | {mins}:{secs:02d}")
                        result = trader.buy(dca_side, dca_stake)
                        if result["success"]:
                            positions.append({
                                'side':        dca_side,
                                'buy_price':   result["price"],
                                'size':        result["size"],
                                'stake':       dca_stake,
                                'order_id':    result["order_id"],
                                'entry_price': result["price"],
                            })
                            brain.register_buy(result["price"], dca_stake)
                            total_inv = sum(p['stake'] for p in positions)
                            print(f"  ✅ DCA #{brain.session_n_buys} | Total=${total_inv:.2f}")
                        else:
                            print(f"  ⚠️  DCA fallido: {result.get('error')}")

                # ── Status line ───────────────────────────────────────────────
                n_pos     = len(positions)
                total_inv = sum(p['stake'] for p in positions) if positions else 0.0
                avg_entry = (sum(p['entry_price'] * p['stake'] for p in positions) / total_inv
                             if positions else 0.0)
                cur_pct   = ((down_price - avg_entry) / avg_entry * 100) if positions else 0.0
                pos_str   = (f" | DOWN x{n_pos} avg={avg_entry:.4f} "
                             f"cur={down_price:.4f} {cur_pct:+.1f}% inv=${total_inv:.2f}") if positions else ""
                print(f"  UP ${up_price:.4f} DN ${down_price:.4f} | {mins}:{secs:02d}{pos_str}", end="\r")

                time.sleep(POLL_INTERVAL)

            # ── Fin de sesión: log + avanzar slug ─────────────────────────────
            print()
            log_file = logger.save_to_file()
            print(f"  📄 Log guardado: {log_file}")
            if tiene_estrategia:
                brain.print_live_stats()

            siguiente = construir_siguiente_slug(slug)
            if siguiente is None:
                print("  No se pudo construir siguiente slug"); break

            print(f"  ➡️  Siguiente ventana: {siguiente}")
            for attempt in range(2):
                if trader.load_market_from_slug(siguiente):
                    break
                if attempt == 0:
                    time.sleep(5)
            else:
                print("  Error cargando siguiente mercado"); break

            slug = siguiente
            up_t, dn_t = trader.get_both_prices()
            if up_t and dn_t:
                print(f"  Precios: UP=${up_t:.4f} DOWN=${dn_t:.4f}")

    except KeyboardInterrupt:
        print("\n\n  Bot detenido por el usuario.")
        brain.print_live_stats()
        brain._save_state()
        print(f"  Estado guardado en {BRAIN_STATE_FILE}")
    except Exception as e:
        log_error(f"Error crítico: {e}", e)
        print(f"\n  Error crítico: {e}")
        brain._save_state()

    print("=" * 70)
    print("  🧠  POLYMARKET BRAIN BOT v1 — SISTEMA AUTO-EVOLUTIVO")
    print("=" * 70)
    print(f"  Logs dir     : {LOGS_DIR}")
    print(f"  Rolling win  : {args.rolling} logs")
    print(f"  Capital      : ~$20 | Stake: ${BASE_STAKE_USD} base / ${MIN_STAKE_USD} min / ${MAX_STAKE_USD} max")
    print(f"  Circuit breaker: {MAX_CONSECUTIVE_LOSSES} pérdidas → {CIRCUIT_BREAK_SESSIONS} sesiones pausa")
    print("=" * 70)

    # ── PASO 1: Validación histórica total sobre todos los logs ──────────────
    print(f"\n{'='*70}")
    print("  PASO 1: VALIDACIÓN HISTÓRICA COMPLETA (walk-forward sobre todos los logs)")
    print(f"{'='*70}")

    all_windows = load_windows(LOGS_DIR)
    print(f"\n  📂 {len(all_windows)} logs cargados desde {LOGS_DIR}")

    if len(all_windows) < 50:
        print(f"\n  ⚠️  Pocos logs ({len(all_windows)}). Necesito ≥50 para validación.")
        print(f"  Los logs deben estar en {LOGS_DIR}/ como archivos .json")
if __name__ == "__main__":
    main()