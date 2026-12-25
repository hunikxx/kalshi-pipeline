"""Running in the background: one bot at a time, a clean stop, a log that doesn't grow forever, and what launchd is told."""
from common import *
import io, json, plistlib, re, signal, subprocess, tempfile, time
from pathlib import Path
from rich.console import Console
import logger, pipeline, cli
logger.init_db(); PROJ = Path(pipeline.__file__).parent; HERE = Path(__file__).parent
def eq(got, want): return True if got == want else f"got {got}, want {want}"
def t(name):
    def run(fn):
        try: r = fn(); check(name, r is True, "" if r is True else str(r)[:400])
        except (Exception, SystemExit) as e: check(name, False, f"{type(e).__name__}: {str(e)[:300]}")
    return run
def bot(body, **env):
    """A separate process with the test stubs, sharing this test's database (and so its lock)."""
    return subprocess.Popen([sys.executable, "-u", "-c", f"import sys; sys.argv = ['check_service_child']; sys.path.insert(0, {str(HERE)!r})\nfrom common import *\nimport logger; from pathlib import Path; logger.DB_PATH = Path({str(logger.DB_PATH)!r})\nimport service, time, asyncio\n{body}"],
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, env={**os.environ, **env})
def line(p, want, s=10):
    out = ""
    while want not in out:
        x = p.stdout.readline()
        if not x: raise RuntimeError("ended early: " + out[-300:])
        out += x
    return out
@t("S1 a second bot can't start next to a running one; a killed one leaves nothing behind")
def _():
    import service
    a = [service.running(), None]; p = bot("print('GOT', service.claim(), flush=True); time.sleep(30)")
    line(p, "GOT True"); r = service.running(); q = bot("print('GOT', service.claim(), flush=True)"); second = line(q, "GOT"); p.kill(); p.wait(); time.sleep(.1)
    return eq((a[0], r["pid"] == p.pid, r["background"], r["dry_run"], abs(r["since"] - time.time()) < 20, "GOT False" in second, service.running()), (None, True, False, True, True, True, None))
@t("S2 checking whether it runs (the dashboard does so constantly) never stops it from starting")
def _():
    import service, threading
    stop = []; th = threading.Thread(target=lambda: [service.running() for _ in iter(lambda: not stop, False)]); th.start(); r = []
    try:
        for _ in range(6): p = bot("print('GOT', service.claim(), flush=True)"); r.append("GOT True" in line(p, "GOT")); p.wait()
    finally: stop.append(1); th.join()
    return eq(r, [True] * 6)
CHILD = """
import pipeline
async def idle(*a, **k): await asyncio.sleep(99)
async def now_(): pass
p = pipeline.PipelineV4
for n in ("_process_flow_signals", "_process_poly_signals", "_refresh_index", "_execute_signals", "_watch_whales", "_status_printer"): setattr(p, n, idle)
p._show_holdings = lambda self: now_(); import market_watcher, polymarket_tracker; market_watcher.MarketWatcher.run = polymarket_tracker.PolymarketTracker.run = polymarket_tracker.PolymarketTracker.watch_chain = idle; pipeline.edgar_shadow.run = idle
def order(): print('ORDER SENT', flush=True); time.sleep(1.5); print('ORDER RECORDED', flush=True)
async def work(self): await asyncio.get_running_loop().run_in_executor(None, order); await asyncio.sleep(99)
p._manage_positions = work
pipeline.run_pipeline_v4()
"""
@t("S3 told to stop (restart, logging out, shutting down), it finishes and records the order it's on")
def _():
    r = []
    for sig in (signal.SIGTERM, signal.SIGINT):
        p = bot(CHILD); line(p, "ORDER SENT"); t0 = time.time(); p.send_signal(sig); out, _ = p.communicate(timeout=10); r.append((p.returncode, "ORDER RECORDED" in out, "Pipeline stopped" in out, "Traceback" in out, time.time() - t0 < 4))
    return eq(r, [(0, True, True, False, True)] * 2)
@t("S4 a second `watch` says the bot is already running, and how to stop it")
def _():
    p = bot("print('GOT', service.claim(), flush=True); time.sleep(30)", KALSHI_BACKGROUND="1"); line(p, "GOT True"); q = bot(CHILD); out, _ = q.communicate(timeout=20); p.kill(); p.wait()
    return eq((q.returncode, "already running" in out, "service off" in out, "ORDER SENT" in out), (1, True, True, False))
@t("S5 the log is cut back to its newest whole lines, and goes on from there")
def _():
    import service
    f = Path(tempfile.mkdtemp()) / "x.log"; fd = os.open(f, os.O_WRONLY | os.O_CREAT | os.O_APPEND); keep = service.LOG, service.IN_BACKGROUND; service.LOG = f; r = []
    try:
        [os.write(fd, b"line %05d\n" % i) for i in range(5000)]; service.IN_BACKGROUND = False; service.trim_log(20_000, 5_000); r.append(f.stat().st_size); service.IN_BACKGROUND = True; service.trim_log(100_000, 5_000); r.append(f.stat().st_size)
        service.trim_log(20_000, 5_000); os.write(fd, b"next\n"); s = f.read_text().split("\n"); r += [4_900 < f.stat().st_size <= 5_005, s[0] == f"line {5000 - (len(s) - 2):05d}", s[-3:], "\0" in f.read_text()]
    finally: service.LOG, service.IN_BACKGROUND = keep; os.close(fd)
    return eq(r, [55_000, 55_000, True, True, ["line 04999", "next", ""], False])
@t("S6 launchd is told to start it at login and again if it stops, in this folder, without --live or any keys")
def _():
    import service
    d = service.definition(); raw = plistlib.dumps(d); f = Path(tempfile.mkdtemp()) / "x.plist"; f.write_bytes(raw); lint = subprocess.run(["plutil", "-lint", str(f)], capture_output=True).returncode
    env = [v for k, v in (l.split("=", 1) for l in ((PROJ / ".env").read_text().splitlines() if (PROJ / ".env").exists() else []) if "=" in l and not l.startswith("#")) if re.search("KEY|TOKEN", k) and len(v) > 8]
    return eq((lint, d["RunAtLoad"], d["KeepAlive"], d["WorkingDirectory"], Path(d["ProgramArguments"][0]).exists(), d["ProgramArguments"][1:], d["EnvironmentVariables"]["KALSHI_BACKGROUND"], any(v.strip("\"'").encode() in raw for v in env)), (0, True, True, str(PROJ), True, ["-u", "cli.py", "watch"], "1", False))
def cmds(fn, loaded, run=None, rc=0):
    """The launchctl calls fn makes, with launchd and the running bot faked."""
    import service
    log = []; st = dict(loaded=loaded); keep = service.subprocess, service.running, service.PLIST, service.console; service.PLIST = Path(tempfile.mkdtemp()) / "a/x.plist"; buf = io.StringIO(); service.console = Console(file=buf, width=300)
    if loaded: service.PLIST.parent.mkdir(); service.PLIST.write_text("old")
    def fake(a, **k):
        v = a[1]; log.append(v) if v != "print" else None
        if v == "bootstrap" and not rc: st["loaded"] = True
        if v == "bootout": st["loaded"] = False
        return subprocess.CompletedProcess(a, (0 if st["loaded"] else 113) if v == "print" else rc if v == "bootstrap" else 0, "", "Bootstrap failed: 5" if rc else "")
    service.subprocess = type("S", (), {"run": staticmethod(fake)}); service.running = lambda: run if not st["loaded"] or run and not run["background"] else dict(pid=7, since=time.time(), background=True, dry_run=True)
    try: fn(); e = 0
    except SystemExit as x: e = x.code
    finally: ex = service.PLIST.exists(); service.subprocess, service.running, service.PLIST, service.console = keep
    return log, ex, bool(e), buf.getvalue()
@t("S7 on, off and restart")
def _():
    import service
    a = cmds(service.turn_on, False); b = cmds(service.turn_on, True); c = cmds(service.turn_off, True); d = cmds(service.turn_off, False); e = cmds(service.restart, True); f = cmds(service.restart, False); g = cmds(service.turn_on, False, rc=5)
    return eq([x[:3] for x in (a, b, c, d, e, f, g)], [(["bootstrap"], True, False), (["bootout", "bootstrap"], True, False), (["bootout"], False, False), ([], False, False), (["bootout", "bootstrap"], True, False), ([], False, True), (["bootstrap"], False, True)])
@t("S8 it isn't put in the background while one runs in a terminal")
def _():
    import service
    log, ex, err, out = cmds(service.turn_on, False, run=dict(pid=9, since=time.time(), background=False, dry_run=True)); return eq((log, ex, err, "Ctrl+C" in out), ([], False, True, True))
@t("S9 the dashboard shows whether the bot is running, and how")
def _():
    import dashboard, service
    def row(): c = Console(file=io.StringIO(), width=70); c.print(dashboard.render_status()); return next(re.sub(r"\s+", " ", l.strip("│ ")) for l in c.file.getvalue().split("\n") if l.strip("│ ").startswith("Bot"))
    a = row(); r = [a]
    for bg in ("1", "0"): p = bot("print('GOT', service.claim(), flush=True); time.sleep(30)", KALSHI_BACKGROUND=bg); line(p, "GOT True"); r.append(re.sub(r"since .*", "since", row())); p.kill(); p.wait(); time.sleep(.1)
    return eq(r, ["Bot not running", "Bot in the background, since", "Bot in a terminal, since"])
@t("S10 `watch` says which mode it's really in")
def _():
    keep = cli.console, pipeline.run_pipeline_v4, config.DRY_RUN; r = []; pipeline.run_pipeline_v4 = lambda: None
    try:
        for dry, live in ((True, False), (False, False), (True, True)):
            cli.console = Console(file=io.StringIO(), width=200); config.DRY_RUN = dry; cli.cmd_watch(type("A", (), dict(live=live, threshold=None))); o = cli.console.file.getvalue(); r.append(("LIVE" in o, "Dry-run" in o, config.DRY_RUN))
    finally: cli.console, pipeline.run_pipeline_v4, config.DRY_RUN = keep
    return eq(r, [(False, True, True), (True, False, False), (True, False, False)])
@t("S11 the market index is loaded a page at a time, so it doesn't fill the memory")
def _():
    import gc, weakref, kalshi_index as k
    class Ev(dict): pass
    live = weakref.WeakSet(); most = [0]; calls = []; Ev.__hash__ = object.__hash__
    class Client:
        def __init__(self, **kw): pass
        def __enter__(self): return self
        def __exit__(self, *a): pass
        def get(self, url, params):
            gc.collect(); n = int(params.get("cursor") or 0); calls.append((params["status"], n)); most[0] = max(most[0], len(live)); st = params["status"]
            evs = [Ev(category="Politics", event_ticker=f"E{st}{n}-{i}", series_ticker="KXA", markets=[dict(ticker=f"KX{st}{n}-{i}", title=f"Will thing {st} {n} {i} happen?", status="active", rules_primary="", close_time="2027-03-01T00:00:00Z")]) for i in range(50)]
            [live.add(e) for e in evs]; body = {"events": evs, "cursor": str(n + 1) if n < 9 else ""}
            return type("R", (), dict(status_code=200, raise_for_status=lambda self: None, json=lambda self: body))()
    keep = k.httpx.Client; k.httpx.Client = Client
    try: i = k.KalshiIndex(); i.refresh()
    finally: k.httpx.Client = keep
    return eq((len(calls), len(i), most[0] <= 100), (20, 1000, True)) if most[0] <= 100 else f"{most[0]} of 1000 events held at once"
@t("S12 after a quick restart, a market the bot just bought isn't bought again")
def _():
    import asyncio, market_watcher as mw, polymarket_tracker as pt
    con = logger._conn(); con.execute("delete from trades"); con.commit()
    def log(k, src, cls, ago): i = logger.log_trade(k, k, .5, .5, .1, "YES", 20, status="dry_run", news_source=src, classification=cls); con.execute("update trades set created_at = datetime('now', ?) where id = ?", (f"-{ago} seconds", i)); con.commit()
    log("K-NEW", "flow", "flow_yes", 4); log("K-OLD", "flow", "flow_yes", 400); log("K-SOLD", "flow", "exit", 4); log("P-NEW", "polymarket", "poly_yes", 4)
    try: w = mw.MarketWatcher(); k = pt.PolymarketTracker(); return eq((sorted(w._last_signal), 2 < time.time() - w._last_signal.get("K-NEW", 0) < 8, sorted(k._recent_signals)), (["K-NEW"], True, [("P-NEW", False), ("P-NEW", True)]))
    finally: con.execute("delete from trades"); con.commit(); con.close()
@t("S13 stopping while the market index loads doesn't wait for all of it")
def _():
    p = bot(CHILD.replace('"_refresh_index", ', "").replace("pipeline.run_pipeline_v4()", """
import kalshi_index
def slow(extra):
    print('LOADING', flush=True)
    for i in range(60): time.sleep(.25); yield {}
kalshi_index.KalshiIndex._fetch = staticmethod(slow); kalshi_index.KalshiIndex.add_event = lambda *a: None
pipeline.run_pipeline_v4()""")); line(p, "LOADING"); t0 = time.time(); p.send_signal(signal.SIGTERM)
    try: out, _ = p.communicate(timeout=30)
    finally: p.kill()
    return eq((p.returncode, "Pipeline stopped" in out, time.time() - t0 < 4), (0, True, True))
@t("S14 a stopped load doesn't replace the index with half of it")
def _():
    import kalshi_index as k
    i = k.KalshiIndex(); i._keys = {"A": ("x",)}; keep = k.KalshiIndex._fetch
    def part(extra): yield dict(category="Politics", markets=[]); i.stopped = True; yield dict(category="Politics", markets=[])
    k.KalshiIndex._fetch = staticmethod(part)
    try: i.refresh(); return eq((len(i), i._since, i._full_at), (1, 0, 0.0))
    finally: k.KalshiIndex._fetch = keep
@t("S15 turning it off sticks even if you press Ctrl+C while it's stopping")
def _():
    import service
    keep = service._stop
    def cut(): raise KeyboardInterrupt
    def off():
        service._stop = cut
        try: service.turn_off()
        except KeyboardInterrupt: pass
        finally: service._stop = keep
    return eq(cmds(off, True)[1], False) and eq("30s" in cmds(service.turn_off, True)[3], True)
@t("S16 with a bad number in .env, status/off/log still work, and restart fails before stopping the bot")
def _():
    r = []
    for code in ("print('OK', service.running())", "service._stop = lambda: print('STOPPED'); service.running = lambda: None; service.turn_on()"):
        q = subprocess.run([sys.executable, "-c", f"import sys, os; sys.path.insert(0, {str(PROJ)!r}); import logger; from pathlib import Path; logger.DB_PATH = Path({str(logger.DB_PATH)!r}); import service; service.PLIST = Path({tempfile.mkdtemp()!r}) / 'x.plist'; service.subprocess = None\n{code}"], capture_output=True, text=True, timeout=20, env={**os.environ, "MAX_BET_USD": "$25", "TRADES_DB": str(logger.DB_PATH)}); r.append(("OK None" in q.stdout, "STOPPED" in q.stdout, "ValueError" in q.stderr))
    return eq(r, [(True, False, False), (False, False, True)])
@t("S17 the dashboard takes the mode from the running bot, not from old trades")
def _():
    import dashboard, service
    keep = service.running, logger.get_recent_trades, config.DRY_RUN; r = []
    try:
        for bot_dry, last, env_dry in ((True, "filled", True), (False, "dry_run", True), (None, "dry_run", False), (None, "filled", True)):
            service.running = lambda: None if bot_dry is None else dict(pid=1, since=time.time(), background=True, dry_run=bot_dry); logger.get_recent_trades = lambda limit=50: [dict(status=last)] * 5; config.DRY_RUN = env_dry; r.append(dashboard._is_live_mode())
    finally: service.running, logger.get_recent_trades, config.DRY_RUN = keep
    return eq(r, [False, True, False, True])
@t("S18 `watch --live` next to a dry-run bot says that one is a dry run, and that this one didn't start")
def _():
    p = bot("print('GOT', service.claim(), flush=True); time.sleep(30)", KALSHI_BACKGROUND="1"); line(p, "GOT True"); q = bot("import cli, sys; sys.argv = ['cli.py', 'watch', '--live']; cli.main()"); out, _ = q.communicate(timeout=20); p.kill(); p.wait(); o = " ".join(out.split())
    return eq((q.returncode, "(dry run)" in o, "didn't start" in o), (1, True, True))
@t("S19 `run` says which mode it's really in")
def _():
    keep = cli.console, pipeline.run_pipeline, config.DRY_RUN; r = []; pipeline.run_pipeline = lambda **k: None
    try:
        for dry, live in ((True, False), (False, False), (True, True)):
            cli.console = Console(file=io.StringIO(), width=200); config.DRY_RUN = dry; cli.cmd_run(type("A", (), dict(live=live, threshold=None, max=5, hours=1))); o = cli.console.file.getvalue(); r.append(("LIVE" in o, "Dry-run" in o))
    finally: cli.console, pipeline.run_pipeline, config.DRY_RUN = keep
    return eq(r, [(False, True), (True, False), (True, False)])
print(f"{len(bad)} failing"); sys.exit(bool(bad))
