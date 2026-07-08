"""
╔══════════════════════════════════════════════════════════════════════════╗
║         POLYMARKET LAUNCHER — ARRANQUE AUTOMÁTICO COMPLETO              ║
╠══════════════════════════════════════════════════════════════════════════╣
║  Lanza los 4 arenas + 4 adaptativos en background y abre el dashboard.  ║
║                                                                          ║
║  USO:                                                                    ║
║    python arrancar.py                    # lanza todos (btc/eth/sol/xrp)║
║    python arrancar.py --assets btc eth   # solo esos dos                ║
║    python arrancar.py --solo-arena       # solo los arenas, sin bots    ║
║    python arrancar.py --parar            # mata todos los procesos       ║
╚══════════════════════════════════════════════════════════════════════════╝
"""

import subprocess
import sys
import os
import time
import argparse
import signal
import json
from datetime import datetime
from pathlib import Path

ASSETS   = ['btc', 'eth', 'sol', 'xrp']
PID_FILE = "polymarket_pids.json"

# Colores
GREEN  = "\033[92m"
RED    = "\033[91m"
YELLOW = "\033[93m"
CYAN   = "\033[96m"
BOLD   = "\033[1m"
RESET  = "\033[0m"


def log(msg: str):
    ts = datetime.now().strftime("%H:%M:%S")
    print(f"  [{ts}] {msg}")


def guardar_pids(pids: dict):
    with open(PID_FILE, 'w') as f:
        json.dump(pids, f, indent=2)


def cargar_pids() -> dict:
    if not os.path.exists(PID_FILE):
        return {}
    try:
        with open(PID_FILE, 'r') as f:
            return json.load(f)
    except Exception:
        return {}


def proceso_vivo(pid: int) -> bool:
    """Compatible con Windows y Linux."""
    try:
        # En Windows usamos tasklist para verificar
        if sys.platform == 'win32':
            result = subprocess.run(
                ['tasklist', '/FI', f'PID eq {pid}', '/NH'],
                capture_output=True, text=True
            )
            return str(pid) in result.stdout
        else:
            os.kill(pid, 0)
            return True
    except Exception:
        return False


def parar_proceso(pid: int):
    """Mata un proceso de forma compatible con Windows y Linux."""
    if sys.platform == 'win32':
        subprocess.run(['taskkill', '/PID', str(pid), '/F'],
                       capture_output=True)
    else:
        os.kill(pid, signal.SIGTERM)


def parar_todo():
    pids = cargar_pids()
    if not pids:
        print(f"  {YELLOW}No hay procesos registrados en {PID_FILE}{RESET}")
        return

    print(f"\n  {BOLD}Parando todos los procesos...{RESET}\n")
    for nombre, pid in pids.items():
        if proceso_vivo(pid):
            try:
                parar_proceso(pid)
                log(f"{RED}✋ {nombre} (PID {pid}) — detenido{RESET}")
            except Exception as e:
                log(f"{YELLOW}⚠️  {nombre} (PID {pid}) — error al parar: {e}{RESET}")
        else:
            log(f"  {nombre} (PID {pid}) — ya no estaba en marcha")

    os.remove(PID_FILE)
    print(f"\n  {GREEN}Todos los procesos detenidos.{RESET}\n")


def lanzar_proceso(nombre: str, cmd: list, log_file: str) -> subprocess.Popen:
    """Lanza un proceso en background redirigiendo stdout/stderr a log_file."""
    Path(log_file).parent.mkdir(parents=True, exist_ok=True)
    out = open(log_file, 'a', encoding='utf-8')
    # Escribir cabecera en el log
    out.write(f"\n{'='*60}\n  ARRANQUE: {datetime.now().isoformat()}\n  CMD: {' '.join(cmd)}\n{'='*60}\n")
    out.flush()
    proc = subprocess.Popen(
        cmd,
        stdout=out,
        stderr=out,
        stdin=subprocess.DEVNULL,
        env={**os.environ, 'PYTHONIOENCODING': 'utf-8'},
    )
    return proc


def main():
    parser = argparse.ArgumentParser(description='Launcher Polymarket multi-activo')
    parser.add_argument('--assets', nargs='+', default=ASSETS,
                        choices=['btc','eth','sol','xrp'],
                        help='Activos a lanzar (por defecto: todos)')
    parser.add_argument('--solo-arena', action='store_true',
                        help='Lanzar solo los arenas, sin los bots adaptativos')
    parser.add_argument('--parar', action='store_true',
                        help='Parar todos los procesos lanzados anteriormente')
    parser.add_argument('--sin-dashboard', action='store_true',
                        help='No abrir el dashboard al final')
    args = parser.parse_args()

    if args.parar:
        parar_todo()
        return

    # ── Comprobar que los scripts existen ────────────────────────────────────
    for script in ['bot_arena.py', 'bot_adaptativo.py', 'dashboard.py']:
        if not os.path.exists(script):
            print(f"\n  {RED}❌ No encuentro {script} en el directorio actual.{RESET}")
            print(f"  Asegúrate de ejecutar arrancar.py desde la misma carpeta que los bots.\n")
            sys.exit(1)

    python = sys.executable   # mismo intérprete Python con el que se ejecuta este script

    print(f"\n{BOLD}{'='*60}{RESET}")
    print(f"{BOLD}  🚀 POLYMARKET LAUNCHER{RESET}")
    print(f"{BOLD}{'='*60}{RESET}")
    print(f"  Activos  : {', '.join(a.upper() for a in args.assets)}")
    print(f"  Modo     : {'solo arena' if args.solo_arena else 'arena + adaptativo'}")
    print(f"  Python   : {python}")
    print(f"{BOLD}{'='*60}{RESET}\n")

    pids = {}

    # ── Lanzar arenas ────────────────────────────────────────────────────────
    print(f"  {CYAN}Lanzando arenas...{RESET}\n")
    for asset in args.assets:
        nombre   = f"arena_{asset}"
        log_file = f"logs_{asset}/arena_{asset}.out"
        cmd      = [python, 'bot_arena.py', '--asset', asset]
        proc     = lanzar_proceso(nombre, cmd, log_file)
        pids[nombre] = proc.pid
        log(f"{GREEN}✅ arena_{asset.upper()} lanzado (PID {proc.pid}) → {log_file}{RESET}")
        time.sleep(0.5)   # pequeña pausa para no saturar la API en el arranque

    # ── Esperar un momento antes de lanzar los adaptativos ───────────────────
    if not args.solo_arena:
        print(f"\n  {YELLOW}Esperando 5 segundos antes de lanzar los adaptativos...{RESET}")
        time.sleep(5)

        print(f"\n  {CYAN}Lanzando bots adaptativos...{RESET}\n")
        for asset in args.assets:
            nombre   = f"adaptativo_{asset}"
            log_file = f"logs_{asset}/adaptativo_{asset}.out"
            cmd      = [python, 'bot_adaptativo.py', '--asset', asset]
            proc     = lanzar_proceso(nombre, cmd, log_file)
            pids[nombre] = proc.pid
            log(f"{GREEN}✅ adaptativo_{asset.upper()} lanzado (PID {proc.pid}) → {log_file}{RESET}")
            time.sleep(0.5)

    # ── Guardar PIDs para poder parar después ────────────────────────────────
    guardar_pids(pids)
    print(f"\n  {GREEN}PIDs guardados en {PID_FILE}{RESET}")

    # ── Resumen ──────────────────────────────────────────────────────────────
    total = len(pids)
    print(f"\n{BOLD}{'='*60}{RESET}")
    print(f"  {GREEN}✅ {total} procesos en marcha{RESET}")
    print(f"  Los logs de cada bot están en:")
    for asset in args.assets:
        print(f"    logs_{asset}/arena_{asset}.out")
        if not args.solo_arena:
            print(f"    logs_{asset}/adaptativo_{asset}.out")
    print(f"\n  Para parar todo:")
    print(f"    {BOLD}python arrancar.py --parar{RESET}")
    print(f"{BOLD}{'='*60}{RESET}\n")

    # ── Abrir dashboard en primer plano ──────────────────────────────────────
    if not args.sin_dashboard:
        print(f"  {CYAN}Abriendo dashboard...{RESET}\n")
        time.sleep(2)
        try:
            subprocess.run([python, 'dashboard.py', '--assets'] + args.assets)
        except KeyboardInterrupt:
            pass

    print(f"\n  {YELLOW}Dashboard cerrado. Los bots siguen corriendo en background.{RESET}")
    print(f"  Para volver al dashboard: {BOLD}python dashboard.py{RESET}")
    print(f"  Para parar todo:          {BOLD}python arrancar.py --parar{RESET}\n")


if __name__ == "__main__":
    main()
