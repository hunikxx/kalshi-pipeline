"""
Keeps the bot running in the background on a Mac: macOS (launchd) starts it at login, and again if it stops.

python cli.py service on | off | restart | status | log
"""
from __future__ import annotations

import fcntl
import json
import os
import plistlib
import signal
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from rich.console import Console

import logger

LABEL = "com.kalshi-pipeline.bot"
PLIST = Path.home() / "Library/LaunchAgents" / f"{LABEL}.plist"
LOG = Path.home() / "Library/Logs/kalshi-pipeline.log"
ROOT = Path(__file__).parent
IN_BACKGROUND = os.getenv("KALSHI_BACKGROUND") == "1"  # set by launchd, see definition()
STOP_SECONDS = 30  # to finish an order that's being sent

console = Console()
_lock = None  # held open for as long as the bot runs


# --- The running bot ---

def claim() -> bool:
    """Make this process the one running bot. False if there already is one: two would trade everything twice."""
    global _lock
    import config  # only here and in turn_on(): off, status and log must work even if a setting in .env is broken

    f = open(logger.DB_PATH.with_suffix(".lock"), "a+")
    for _ in range(20):
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
            break
        except BlockingIOError:  # running() also holds it, for an instant
            time.sleep(0.05)
    else:
        f.close()
        return False
    f.truncate(0)
    f.write(json.dumps({"pid": os.getpid(), "since": time.time(), "background": IN_BACKGROUND, "dry_run": config.DRY_RUN}))
    f.flush()
    _lock = f
    # Restarting, logging out and shutting down all send SIGTERM. Stop like on Ctrl+C, so an order on its way is recorded
    signal.signal(signal.SIGINT, signal.default_int_handler)
    signal.signal(signal.SIGTERM, lambda *_: signal.raise_signal(signal.SIGINT))
    if IN_BACKGROUND:  # no sleeping while plugged in; ends with this process
        subprocess.Popen(["/usr/bin/caffeinate", "-s", "-w", str(os.getpid())])
    return True


def running() -> dict | None:
    """The running bot's pid, since, background and dry_run, or None."""
    try:
        with open(logger.DB_PATH.with_suffix(".lock")) as f:
            try:
                fcntl.flock(f, fcntl.LOCK_SH | fcntl.LOCK_NB)
                return None
            except BlockingIOError:
                return json.loads(f.read())
    except (FileNotFoundError, ValueError):
        return None


def describe(bot: dict) -> str:
    since = datetime.fromtimestamp(bot["since"], ZoneInfo("America/Los_Angeles"))
    return f"in {'the background' if bot['background'] else 'a terminal'}, since {since:%b %-d %H:%M} PT"


def mode(bot: dict) -> str:
    return " (dry run)" if bot["dry_run"] else " (LIVE)"


def trim_log(limit: int = 20_000_000, keep: int = 5_000_000):
    """launchd only ever adds to the log, so cut it back to its newest lines now and then."""
    if not IN_BACKGROUND or not LOG.exists() or LOG.stat().st_size < limit:
        return
    with LOG.open("r+b") as f:
        f.seek(-keep, os.SEEK_END)
        f.readline()
        newest = f.read()
        f.seek(0)
        f.write(newest)
        f.truncate()


# --- launchd ---

def definition() -> dict:
    python = ROOT / ".venv/bin/python"
    return {
        "Label": LABEL,
        "ProgramArguments": [str(python if python.exists() else sys.executable), "-u", "cli.py", "watch"],
        "WorkingDirectory": str(ROOT),
        "EnvironmentVariables": {"KALSHI_BACKGROUND": "1", "COLUMNS": "160"},
        "StandardOutPath": str(LOG),
        "StandardErrorPath": str(LOG),
        "RunAtLoad": True,
        "KeepAlive": True,
        "ThrottleInterval": 30,  # seconds between two starts
        "ExitTimeOut": STOP_SECONDS,
        "ProcessType": "Interactive",  # otherwise macOS slows it down as background work
    }


def _launchctl(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run(["launchctl", *args], capture_output=True, text=True)


def _domain() -> str:
    return f"gui/{os.getuid()}"


def is_on() -> bool:
    return _launchctl("print", f"{_domain()}/{LABEL}").returncode == 0


def _stop():
    if not is_on():
        return
    console.print("Stopping the bot (up to 30s)...")
    _launchctl("bootout", f"{_domain()}/{LABEL}")
    deadline = time.time() + STOP_SECONDS + 5
    while time.time() < deadline and (is_on() or (running() or {}).get("background")):
        time.sleep(0.2)


def _start():
    result = _launchctl("bootstrap", _domain(), str(PLIST))
    if result.returncode:
        PLIST.unlink(missing_ok=True)
        console.print(f"[red]macOS didn't start it: {result.stderr.strip()}[/red]")
        sys.exit(1)
    deadline = time.time() + 20
    while time.time() < deadline and not running():
        time.sleep(0.2)
    status()


def turn_on():
    import config  # noqa: F401 — a broken setting should fail here, before the running bot is stopped

    bot = running()
    if bot and not bot["background"]:
        console.print("[yellow]The bot is running in a terminal. Stop it there first (Ctrl+C), then try again.[/yellow]")
        sys.exit(1)
    _stop()
    PLIST.parent.mkdir(parents=True, exist_ok=True)
    PLIST.write_bytes(plistlib.dumps(definition()))
    _start()


def turn_off():
    PLIST.unlink(missing_ok=True)  # first, so that Ctrl+C while it's stopping doesn't leave it on for the next login
    _stop()
    status()


def restart():
    """Start it afresh, for example to use new code or settings."""
    if not is_on():
        console.print("[yellow]It isn't on. Turn it on with: python cli.py service on[/yellow]")
        sys.exit(1)
    turn_on()


def status():
    bot = running()
    if bot:
        color = "yellow" if bot["dry_run"] else "red bold"
        console.print(f"[bright_green]●[/bright_green] The bot is running {describe(bot)}[{color}]{mode(bot)}[/{color}]")
    else:
        console.print("[red]○[/red] The bot is not running")
    if is_on():
        console.print("  It starts by itself at login, and again within 30s if it stops")
        console.print("  See what it's doing: python cli.py service log")
    else:
        console.print("  It won't start by itself. Turn that on with: python cli.py service on")


def follow_log():
    os.execvp("tail", ["tail", "-n", "60", "-F", str(LOG)])
