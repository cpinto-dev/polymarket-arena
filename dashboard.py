"""
╔══════════════════════════════════════════════════════════════════════════╗
║         POLYMARKET DASHBOARD — MONITOR EN TIEMPO REAL                   ║
╠══════════════════════════════════════════════════════════════════════════╣
║  Lee los ficheros status_xxx.json y real_trades_xxx.log de cada activo  ║
║  y pinta una tabla actualizada cada segundo.                             ║
║                                                                          ║
║  USO:                                                                    ║
║    python dashboard.py                                                   ║
║    python dashboard.py --assets btc eth                  # solo esos 2  ║
║    python dashboard.py --interval 2                      # refresco 2s  ║
╚══════════════════════════════════════════════════════════════════════════╝
"""

import json
import os
import re
import sys
import time
import argparse
from datetime import datetime
from pathlib import Path

ASSETS = ['btc', 'eth', 'sol', 'xrp']
STALE_SECONDS = 15   # si el precio tiene más de esto, el bot probablemente está colgado

# ── Colores ANSI ─────────────────────────────────────────────────────────────
RED    = "\033[91m"
GREEN  = "\033[92m"
YELLOW = "\033[93m"
CYAN   = "\033[96m"
BOLD   = "\033[1m"
RESET  = "\033[0m"
CLEAR  = "\033[2J\033[H"   # limpiar pantalla y mover cursor al inicio


def read_status(asset: str) -> dict:
    """Lee status_xxx.json escrito por el arena en cada tick."""
    candidates = [
        f"status_{asset}.json",
        f"logs_{asset}/status_{asset}.json",
    ]
    for path in candidates:
        if os.path.exists(path):
            try:
                with open(path, 'r') as f:
                    return json.load(f)
            except Exception:
                pass
    return {}


def read_brain_state(asset: str) -> dict:
    """
    Lee brain_state_xxx.json (escrito por el adaptativo tras cada ventana).
    Tiene WR, PnL acumulado, racha, etc.
    """
    candidates = [
        f"logs_{asset}/brain_state_{asset}.json",
        f"brain_state_{asset}.json",
    ]
    for path in candidates:
        if os.path.exists(path):
            try:
                with open(path, 'r', encoding='utf-8') as f:
                    d = json.load(f)
                results  = d.get('live_results', [])
                pnls     = d.get('live_pnls', [])
                n        = len(results)
                if n == 0:
                    return {}
                n_wins   = sum(1 for r in results if r)
                wr       = n_wins / n
                pnl_tot  = sum(pnls)
                # PnL hoy — usamos todos ya que no tenemos timestamp por trade
                pnl_hoy  = pnl_tot  # aproximación: todo lo del estado actual
                # Racha
                racha = 0
                for r in reversed(results):
                    if racha == 0:
                        racha = 1 if r else -1
                    elif racha > 0 and r:
                        racha += 1
                    elif racha < 0 and not r:
                        racha -= 1
                    else:
                        break
                return {
                    'n_trades':  n,
                    'n_wins':    n_wins,
                    'wr':        wr,
                    'pnl_total': pnl_tot,
                    'pnl_hoy':   pnl_hoy,
                    'racha':     racha,
                    'cons_loss': d.get('consecutive_losses', 0),
                    'halted':    d.get('circuit_break_remaining', 0) > 0 or d.get('smart_paused', False),
                    'smart_paused': d.get('smart_paused', False),
                    'smart_pause_strategy': d.get('smart_pause_strategy'),
                    'arena_sessions':  d.get('arena_sessions', 0),
                    'warmup_sessions': d.get('warmup_sessions', 10),
                    'in_warmup':       d.get('in_warmup', False),
                }
            except Exception:
                pass
    return {}


def read_active_strategy(asset: str) -> str:
    """Lee active_strategy_xxx.json para mostrar la estrategia activa del arena."""
    candidates = [
        f"active_strategy_{asset}.json",
        f"logs_{asset}/active_strategy_{asset}.json",
    ]
    path = None
    for c in candidates:
        if os.path.exists(c):
            path = c
            break
    if path is None:
        return '—'
    try:
        with open(path, 'r') as f:
            d = json.load(f)
        return d.get('strategy_name', '—')[:22]
    except Exception:
        return '—'


def fmt_racha(racha: int) -> str:
    if racha > 0:
        return f"{GREEN}+{racha}✅{RESET}"
    elif racha < 0:
        return f"{RED}{racha}❌{RESET}"
    return "—"


def fmt_pnl(pnl: float) -> str:
    if pnl > 0:
        return f"{GREEN}+${pnl:.2f}{RESET}"
    elif pnl < 0:
        return f"{RED}-${abs(pnl):.2f}{RESET}"
    return f"$0.00"


def fmt_hace(ts: float) -> str:
    seg = int(time.time() - ts)
    if seg > STALE_SECONDS:
        return f"{RED}{seg}s ⚠️{RESET}"
    return f"{GREEN}{seg}s{RESET}"


def read_recent_trades(asset: str, max_trades: int = 5) -> list:
    """
    Lee el real_trades_xxx.log y extrae las últimas entradas.
    Cada trade ocupa 4 líneas:
      [ts] OK WIN | estrategia
        Lado   : SIDE | Entrada: $price @ HH:MM:SS | Stake ...
        PnL    : +X.XX$ | WR ...
      ---...
    Devuelve lista de dicts con keys: ts, result, strategy, side, price, time, stake, pnl, wr
    """
    candidates = [
        f"real_trades_{asset}.log",
        f"logs_{asset}/real_trades_{asset}.log",
        f"real_trades.log",
    ]
    path = None
    for c in candidates:
        if os.path.exists(c):
            path = c
            break
    if path is None:
        return []

    try:
        with open(path, 'r', encoding='utf-8', errors='replace') as f:
            content = f.read()
    except Exception:
        return []

    # Dividir en bloques por el separador "---..."
    blocks = [b.strip() for b in content.split('-' * 67) if b.strip()]
    trades = []
    for block in reversed(blocks):  # más recientes primero
        lines = [l for l in block.strip().splitlines() if l.strip()]
        if len(lines) < 3:
            continue
        try:
            # Línea 1: [2025-01-01 12:00:00] OK WIN | estrategia
            m1 = re.match(r'\[(.+?)\]\s+(OK|XX)\s+(WIN|LOSS)\s*\|\s*(.+)', lines[0])
            if not m1:
                continue
            ts_str, ok, result, strategy = m1.groups()

            # Línea 2: Lado : SIDE | Entrada: $price @ HH:MM:SS | Stake...
            m2 = re.search(r'Lado\s*:\s*(\w+).*?Entrada:\s*\$([0-9.]+)\s*@\s*([0-9:]+).*?Stake base:\s*\$([0-9.]+)', lines[1])
            if not m2:
                # fallback sin stake
                m2b = re.search(r'Lado\s*:\s*(\w+).*?Entrada:\s*\$([0-9.]+)\s*@\s*([0-9:]+)', lines[1])
                if not m2b:
                    continue
                side, price, entry_time = m2b.groups()
                stake = '?'
            else:
                side, price, entry_time, stake = m2.groups()

            # Línea 3: PnL : +X.XX$ | WR: XX.X%
            m3 = re.search(r'PnL\s*:\s*([+-]?[0-9.]+)\$.*?WR[^:]*:\s*([0-9.]+)%\s*\((\d+)', lines[2])
            pnl = m3.group(1) if m3 else '?'
            wr  = m3.group(2) if m3 else '?'
            n   = m3.group(3) if m3 else '?'

            trades.append({
                'ts':       ts_str,
                'result':   result,
                'strategy': strategy.strip()[:20],
                'side':     side,
                'price':    float(price),
                'time':     entry_time,
                'stake':    stake,
                'pnl':      float(pnl) if pnl != '?' else 0.0,
                'wr':       wr,
                'n':        n,
            })
            if len(trades) >= max_trades:
                break
        except Exception:
            continue

    return trades


def read_warmup_status(asset: str) -> dict:
    """
    Lee el estado de calentamiento desde status_xxx.json (escrito por el arena)
    o desde brain_state_xxx.json (escrito por el adaptativo).
    Devuelve dict con arena_sessions, warmup_sessions, in_warmup, candidate.
    """
    # Primero intentamos el status del arena (más fresco)
    st = read_status(asset)
    arena_sessions  = st.get('session_count', 0)
    candidate       = st.get('candidate', st.get('active_strategy', '—'))

    # brain_state puede tener warmup_sessions configurado
    warmup_sessions = 30
    in_warmup       = arena_sessions < warmup_sessions
    candidates2 = [
        f"logs_{asset}/brain_state_{asset}.json",
        f"brain_state_{asset}.json",
    ]
    for path in candidates2:
        if os.path.exists(path):
            try:
                with open(path, 'r', encoding='utf-8') as f:
                    d = json.load(f)
                warmup_sessions = d.get('warmup_sessions', warmup_sessions)
                # Preferir arena_sessions del status (más actualizado)
                if arena_sessions == 0:
                    arena_sessions = d.get('arena_sessions', 0)
                in_warmup = d.get('in_warmup', arena_sessions < warmup_sessions)
                # Si el adaptativo ya tiene trades reales, el calentamiento
                # está superado independientemente del contador del arena.
                if d.get('live_results') and len(d.get('live_results', [])) > 0:
                    in_warmup = False
                break
            except Exception:
                pass

    return {
        'arena_sessions':  arena_sessions,
        'warmup_sessions': warmup_sessions,
        'in_warmup':       in_warmup,
        'candidate':       candidate,
    }


def fmt_verdict(trades: dict, status: dict) -> str:
    """Recomendación rápida basada en WR y PnL."""
    if not trades:
        return f"{YELLOW}SIN DATOS{RESET}"
    wr  = trades.get('wr', 0)
    pnl = trades.get('pnl_total', 0)
    rac = trades.get('racha', 0)
    if wr >= 0.60 and pnl > 0:
        return f"{GREEN}SUBIR STAKE ↑{RESET}"
    elif wr < 0.45 or pnl < -2.0 or rac <= -3:
        return f"{RED}PAUSAR 🛑{RESET}"
    else:
        return f"{YELLOW}MANTENER ➡️{RESET}"


def render(assets: list):
    """Genera la pantalla completa del dashboard."""
    now_str = datetime.now().strftime("%H:%M:%S")
    lines = []
    lines.append(f"{BOLD}{'═'*78}{RESET}")
    lines.append(f"{BOLD}  📊 POLYMARKET DASHBOARD — {now_str}{'':>40}{RESET}")
    lines.append(f"{BOLD}{'═'*78}{RESET}")
    lines.append("")

    # ── Sección de calentamiento ─────────────────────────────────────────────
    warmup_data = {a: read_warmup_status(a) for a in assets}
    any_warmup  = any(w['in_warmup'] for w in warmup_data.values())

    if any_warmup:
        lines.append(f"  {BOLD}🔥 CALENTAMIENTO — SIMULANDO ANTES DE OPERAR CON DINERO REAL{RESET}")
        lines.append(f"  {'─'*70}")
        for asset in assets:
            w = warmup_data[asset]
            done    = w['arena_sessions']
            total   = w['warmup_sessions']
            faltan  = max(total - done, 0)
            cand    = w['candidate'][:24]
            # Barra de progreso visual
            pct     = min(done / total, 1.0)
            filled  = int(pct * 20)
            bar     = f"{GREEN}{'█' * filled}{RESET}{'░' * (20 - filled)}"
            if w['in_warmup']:
                estado = f"{YELLOW}⏳ OBSERVANDO{RESET}"
                faltan_str = f"{YELLOW}faltan {faltan}{RESET}"
            else:
                estado = f"{GREEN}✅ LISTO{RESET}"
                faltan_str = f"{GREEN}activo{RESET}"
            lines.append(
                f"  {CYAN}{asset.upper():<4}{RESET}  [{bar}] "
                f"{done:>2}/{total}  {faltan_str:<18}  "
                f"Candidata: {cand:<24}  {estado}"
            )
        lines.append("")
    else:
        # Todos en producción — mostrar indicador pequeño
        lines.append(f"  {GREEN}✅ Calentamiento completado — todos los bots operando en real{RESET}")
        lines.append("")

    # Cabecera tabla de precios
    lines.append(f"  {BOLD}{'ACTIVO':<6}  {'UP':>7}  {'DOWN':>7}  {'HACE':>7}  {'SECS':>5}  {'ARENA STRAT':<24}  {'SCORE':>7}{RESET}")
    lines.append(f"  {'─'*76}")

    for asset in assets:
        st = read_status(asset)
        if not st:
            lines.append(f"  {CYAN}{asset.upper():<6}{RESET}  {'—':>7}  {'—':>7}  {'—':>7}  {'—':>5}  {'sin status_'+asset+'.json'}")
            continue

        hace_str   = fmt_hace(st.get('ts', 0))
        secs_rem   = st.get('secs_rem', 0)
        arena_st   = read_active_strategy(asset)
        up_str     = f"{st.get('up', 0):.4f}"
        down_str   = f"{st.get('down', 0):.4f}"
        act_score  = st.get('active_score', 0)
        score_str  = f"{act_score:.4f}" if act_score and act_score > 0 else "—"

        lines.append(
            f"  {CYAN}{asset.upper():<6}{RESET}  "
            f"{up_str:>7}  {down_str:>7}  "
            f"{hace_str:>7}  {secs_rem:>5}s  "
            f"{arena_st:<24}  {YELLOW}{score_str:>7}{RESET}"
        )

    # ── Sección TOP 3 candidatas del arena ───────────────────────────────────
    lines.append("")
    lines.append(f"  {BOLD}🏆 TOP 3 CANDIDATAS DEL ARENA (ventana caliente){RESET}")
    lines.append(f"  {'─'*76}")
    lines.append(
        f"  {'ACTIVO':<6}  {'#':>2}  {'ESTRATEGIA':<26}  {'SCORE':>8}  {'WR':>6}  {'PnL':>7}  {'N':>4}"
    )
    lines.append(f"  {'─'*76}")
    for asset in assets:
        st = read_status(asset)
        top3 = st.get('top3', []) if st else []
        if not top3:
            lines.append(f"  {CYAN}{asset.upper():<6}{RESET}  — sin datos (arena arrancando...)")
            continue
        for i, cand in enumerate(top3):
            asset_col = f"{CYAN}{asset.upper():<6}{RESET}" if i == 0 else f"  {'':6}"
            rank_col  = f"{GREEN}#{i+1}{RESET}" if i == 0 else f" #{i+1}"
            wr_str    = f"{cand.get('wr', 0):.1f}%"
            pnl_val   = cand.get('pnl', 0)
            pnl_col   = (f"{GREEN}+${pnl_val:.2f}{RESET}" if pnl_val >= 0
                         else f"{RED}-${abs(pnl_val):.2f}{RESET}")
            score_v   = cand.get('score', 0)
            sc_col    = f"{YELLOW}{score_v:.4f}{RESET}" if score_v > 0 else "—"
            lines.append(
                f"  {asset_col}  {rank_col}  {cand.get('name','?'):<26}  "
                f"{sc_col:>8}  {wr_str:>6}  {pnl_col:>7}  {cand.get('n',0):>4}"
            )
        lines.append("")

    lines.append("")
    lines.append(f"  {BOLD}{'═'*70}{RESET}")
    lines.append(f"  {BOLD}{'ACTIVO':<6}  {'TRADES':>6}  {'WR':>6}  {'PnL HOY':>9}  {'PnL TOTAL':>10}  {'RACHA':>7}  RECOMENDACIÓN{RESET}")
    lines.append(f"  {'─'*70}")

    total_pnl_hoy  = 0.0
    total_pnl_tot  = 0.0
    total_trades   = 0
    any_brain_data = False

    for asset in assets:
        st = read_status(asset)
        tr = read_brain_state(asset)
        if not tr:
            lines.append(f"  {CYAN}{asset.upper():<6}{RESET}  {'—':>6}  {'—':>6}  {'—':>9}  {'—':>10}  {'—':>7}  {YELLOW}Sin trades aún{RESET}")
            continue

        any_brain_data = True
        total_pnl_hoy += tr.get('pnl_hoy', 0.0)
        total_pnl_tot += tr.get('pnl_total', 0.0)
        total_trades  += tr.get('n_trades', 0)

        wr_str    = f"{tr['wr']*100:.1f}%"
        verdict   = fmt_verdict(tr, st)
        racha_str = fmt_racha(tr['racha'])
        pnl_hoy   = fmt_pnl(tr['pnl_hoy'])
        pnl_tot   = fmt_pnl(tr['pnl_total'])
        if tr.get('smart_paused'):
            paused_strat = tr.get('smart_pause_strategy')
            paused_label = f" ({paused_strat[:16]})" if paused_strat else ""
            halted = f" {YELLOW}🟡PAUSA-SMART{paused_label}{RESET}"
        elif tr.get('halted'):
            halted = f" {RED}🔴PAUSA-CB{RESET}"
        else:
            halted = ""

        lines.append(
            f"  {CYAN}{asset.upper():<6}{RESET}  "
            f"{tr['n_trades']:>6}  "
            f"{wr_str:>6}  "
            f"{pnl_hoy:>9}  "
            f"{pnl_tot:>10}  "
            f"{racha_str:>7}  "
            f"{verdict}{halted}"
        )

    # ── Fila TOTAL ────────────────────────────────────────────────────────────
    if any_brain_data:
        lines.append(f"  {'─'*70}")
        tot_hoy_str = fmt_pnl(total_pnl_hoy)
        tot_tot_str = fmt_pnl(total_pnl_tot)
        lines.append(
            f"  {BOLD}{'TOTAL':<6}{RESET}  "
            f"{total_trades:>6}  "
            f"{'':>6}  "
            f"{tot_hoy_str:>9}  "
            f"{tot_tot_str:>10}"
        )

    # ── Sección: Últimas entradas reales por activo ───────────────────────────
    lines.append("")
    lines.append(f"  {BOLD}{'═'*70}{RESET}")
    lines.append(f"  {BOLD}📋 ÚLTIMAS ENTRADAS REALES{RESET}")
    lines.append(f"  {'─'*70}")

    any_trade_shown = False
    for asset in assets:
        recent = read_recent_trades(asset, max_trades=4)
        if not recent:
            continue
        any_trade_shown = True
        lines.append(f"  {CYAN}{BOLD}{asset.upper()}{RESET}")
        # Cabecera columnas
        lines.append(
            f"    {'HORA':<8}  {'R':>4}  {'LADO':<5}  {'PRECIO':>7}  "
            f"{'STAKE':>6}  {'PnL':>7}  {'WR':>6}  ESTRATEGIA"
        )
        lines.append(f"    {'─'*66}")
        for t in recent:
            res_icon = f"{GREEN}WIN ✅{RESET}" if t['result'] == 'WIN' else f"{RED}LOSS❌{RESET}"
            side_col = (f"{GREEN}{t['side']:<5}{RESET}" if t['side'] == 'UP'
                        else f"{RED}{t['side']:<5}{RESET}")
            pnl_col  = (f"{GREEN}+${t['pnl']:.2f}{RESET}" if t['pnl'] >= 0
                        else f"{RED}-${abs(t['pnl']):.2f}{RESET}")
            stake_str = f"${t['stake']}" if isinstance(t['stake'], str) else f"${float(t['stake']):.2f}"
            lines.append(
                f"    {t['time']:<8}  {res_icon}  {side_col}  "
                f"${t['price']:.4f}  {stake_str:>6}  {pnl_col:>7}  "
                f"{t['wr']:>5}%  {t['strategy']}"
            )
        lines.append("")

    if not any_trade_shown:
        lines.append(f"  {YELLOW}  Aún no hay entradas registradas en real_trades_xxx.log{RESET}")
        lines.append("")

    lines.append(f"  {BOLD}{'═'*70}{RESET}")
    lines.append(f"  Ctrl+C para salir  |  Refresco: cada 1s  |  ⚠️ = precio >15s de antigüedad")
    lines.append("")
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description='Dashboard multi-activo Polymarket')
    parser.add_argument('--assets', nargs='+', default=ASSETS,
                        choices=['btc','eth','sol','xrp'],
                        help='Activos a mostrar (por defecto: todos)')
    parser.add_argument('--interval', type=float, default=1.0,
                        help='Segundos entre refresco (por defecto: 1)')
    args = parser.parse_args()

    print(f"  🚀 Dashboard iniciado — monitorizando: {', '.join(a.upper() for a in args.assets)}")
    print(f"  Buscando ficheros status_xxx.json y real_trades_xxx.log en el directorio actual...")
    time.sleep(1)

    try:
        while True:
            output = CLEAR + render(args.assets)
            sys.stdout.write(output)
            sys.stdout.flush()
            time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\n\n  Dashboard detenido.")


if __name__ == "__main__":
    main()
