"""Run the checks: python tests/run.py [--live] [name ...]

Without --live: everything that works from made-up or recorded data (about a minute).
With --live: the checks against the real Kalshi and Polymarket feeds instead. They only read, and
live_smoke and the Kalshi feed ones need the keys in .env.
"""
import subprocess, sys, time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

HERE = Path(__file__).parent
LIVE = "--live" in sys.argv
SLOW = {"live_soak"}  # only when named: it runs for minutes


def run(path: Path) -> bool:
    started = time.time()
    try:
        result = subprocess.run([sys.executable, str(path)], cwd=HERE.parent, stdin=subprocess.DEVNULL,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=900)
        out, code = result.stdout, result.returncode
    except subprocess.TimeoutExpired as e:
        out, code = (e.stdout or b"").decode(errors="replace"), "timeout"
    lines = out.splitlines()
    ok, bad = (sum(line.startswith(tag) for line in lines) for tag in ("OK ", "BAD "))
    passed = ok > 0 and not bad and code == 0
    print(f"{'pass' if passed else 'FAIL'}  {path.stem}: {ok} ok, {bad} bad ({time.time() - started:.0f}s)", flush=True)
    if not passed:
        print("\n".join([line for line in lines if line.startswith("BAD ")] or lines[-15:]), flush=True)
    return passed


names = [a for a in sys.argv[1:] if not a.startswith("-")]
paths = [HERE / f"{Path(n).stem}.py" for n in names] or sorted(
    p for p in HERE.glob("live_*.py" if LIVE else "check_*.py") if p.stem not in SLOW)
with ThreadPoolExecutor(1 if LIVE else 6) as pool:  # Kalshi limits how fast one computer can ask
    results = list(pool.map(run, paths))
print(f"{sum(results)} of {len(results)} passed")
sys.exit(not all(results))
