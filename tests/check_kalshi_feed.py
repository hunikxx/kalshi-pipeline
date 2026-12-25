"""Kalshi's live feed and its backup: a local WebSocket server and a fake REST trades list."""
from common import *
import asyncio, contextlib, inspect, json, time, datetime as dt, httpx, websockets, markets, market_watcher as mw, sports, logger, config, io
from markets import Market
logger.init_db(); sports._series_category.update({"P": "Politics"}); sports._series_frequency.update({"P": "custom"}); mw.auth_headers = markets.auth_headers = lambda *a: {}
mw.fetch_market_by_ticker = lambda k: Market(condition_id=k, question=k, category="", yes_price=.4, no_price=.6, volume=0, end_date="", active=True, tokens=[], open_interest=1e6)
def eq(got, want): return True if got == want else f"got {got}, want {want}"
def t(name):
    def run(fn):
        try: r = asyncio.run(fn()) if inspect.iscoroutinefunction(fn) else fn(); check(name, r is True, "" if r is True else str(r)[:300])
        except Exception as e: check(name, False, f"{type(e).__name__}: {str(e)[:220]}")
    return run
n = [0]
def ws_trade(k="P-1", count=20000, price=.40, at=None, id=None):
    n[0] += 1; ms = int((at or time.time()) * 1000)
    return {"type": "trade", "msg": {"trade_id": id or f"t{n[0]}", "market_ticker": k, "yes_price_dollars": f"{price:.4f}", "no_price_dollars": f"{1 - price:.4f}", "count_fp": f"{count:.2f}", "taker_side": "yes", "taker_outcome_side": "yes", "ts": ms // 1000, "ts_ms": ms}}
def iso(at): return dt.datetime.fromtimestamp(at, dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f").rstrip("0") + "Z"
def rest(k="P-1", count=20000, price=.40, at=None, id=None, side="yes"):
    n[0] += 1; return {"trade_id": id or f"t{n[0]}", "ticker": k, "count_fp": f"{count:.2f}", "yes_price_dollars": f"{price:.4f}", "no_price_dollars": f"{1 - price:.4f}", "taker_side": side, "taker_outcome_side": side, "created_time": iso(at or time.time()), "is_block_trade": False, "_at": at or time.time()}
class Rest:
    """/markets/trades as Kalshi serves it: newest first, from min_ts, in pages."""
    def __init__(s, page=1000): s.rows, s.calls, s.page, s.fail = [], [], page, 0
    def get(s, url, params=None, **k):
        s.calls.append((time.time(), dict(params)))
        if s.fail: s.fail -= 1; raise httpx.ConnectTimeout("down")
        rows = sorted((r for r in s.rows if r["_at"] >= params.get("min_ts", 0)), key=lambda r: -r["_at"]); i = int(params.get("cursor") or 0); size = min(s.page, params["limit"])
        return httpx.Response(200, json={"trades": rows[i:i + size], "cursor": str(i + size) if i + size < len(rows) else ""}, request=httpx.Request("GET", url))
@contextlib.asynccontextmanager
async def world(handler, silence=15.0, poll=.2, r=None, back=None):
    """The real watcher against a local server; yields (watcher, rest, list of (ticker, count) signals)."""
    r = r or Rest(); w = mw.MarketWatcher(); w.signal_queue = asyncio.Queue(); w._http_poll_interval = poll; SENT.clear()
    http = getattr(markets, "kalshi_http", httpx); keep = http.get, httpx.get, config.KALSHI_WS_HOST, getattr(mw, "SILENCE_SECONDS", None), mw.asyncio.sleep; http.get = httpx.get = r.get; mw.SILENCE_SECONDS = silence
    async with websockets.serve(handler, "127.0.0.1", 0) as srv:
        config.KALSHI_WS_HOST = f"ws://127.0.0.1:{srv.sockets[0].getsockname()[1]}"; ts = [asyncio.create_task(w._connect_trade_websocket()), asyncio.create_task(w._http_trade_polling())]
        try: yield w, r
        finally:
            for x in ts: x.cancel()
            await asyncio.gather(*ts, return_exceptions=True); http.get, httpx.get, config.KALSHI_WS_HOST, mw.SILENCE_SECONDS = keep[0], keep[1], keep[2], keep[3]
def out(w): r = []; [r.append((s["market"].condition_id, s["count"], round(s["price"], 4))) for s in iter(lambda: w.signal_queue.get_nowait() if not w.signal_queue.empty() else None, None)]; return r
async def until(f, s=6):
    e = time.time() + s
    while time.time() < e:
        if f(): return True
        await asyncio.sleep(.02)
    return False
async def sub(ws): m = json.loads(await ws.recv()); await ws.send(json.dumps({"type": "subscribed", "id": m["id"], "msg": {"channel": "trade", "sid": 1}}))
async def hold(ws): await ws.wait_closed()
@t("F1 a REST trade is read like a live one, to the same millisecond")
def _():
    w = mw.MarketWatcher(); a = w._parse_trade(ws_trade(at=1798178030.661, id="x")["msg"]); r = [w._parse_trade({**rest(id="x"), "created_time": c}) for c in ("2026-12-25T05:53:50.661954Z", "2026-12-25T05:53:50.66195Z", "2026-12-25T05:53:50.661Z")]; z = [w._parse_trade({**rest(), "created_time": c}).created_time for c in ("2026-12-25T05:53:50.05Z", "2026-12-25T05:53:50Z")]
    return eq((r, z), ([a] * 3, [1798178030050, 1798178030000]))
@t("F2 with the live feed down, whales still come in, whole, once, both sides")
async def _():
    async def refuse(ws): await ws.close(1011)
    async with world(refuse) as (w, r):
        now = int(time.time() * 1000) / 1000; r.rows += [rest(count=8000, at=now + .0001), rest(count=9000, at=now + .0002), rest("P-2", 20000, .7, side="no"), rest(count=10, at=now + .01)]; await until(lambda: w.signal_queue.qsize() >= 2, 4); await asyncio.sleep(.5); return eq((sorted(out(w)), w._ws_connected, w.stats["http_trades"], len(SENT)), ([("P-1", 17000, .4), ("P-2", 20000, .3)], False, 4, 2))
@t("F3 while the live feed works, the backup makes no requests")
async def _():
    async def ok(ws):
        await sub(ws)
        for i in range(60): await ws.send(json.dumps(ws_trade(count=1))); await asyncio.sleep(.03)
        await hold(ws)
    async with world(ok) as (w, r): await until(lambda: w._ws_connected and r.calls, 1.2); k = len(r.calls); await asyncio.sleep(.8); return eq((w._ws_connected, len(r.calls) - k, k <= 1), (True, 0, True))
@t("F4 the feed counts as live only once Kalshi confirms the subscription")
async def _():
    async def mute(ws): await ws.recv(); await hold(ws)
    async with world(mute) as (w, r): r.rows.append(rest()); g = await until(lambda: w.signal_queue.qsize(), 3); return eq((g, w._ws_connected, w.stats["http_trades"]), (True, False, 1))
@t("F5 an error message from Kalshi means reconnecting, not waiting forever")
async def _():
    c = []
    async def err(ws):
        c.append(1); await ws.recv()
        if len(c) == 1: await ws.send(json.dumps({"id": 1, "type": "error", "msg": {"code": 9, "msg": "Authentication required"}})); await hold(ws)
        else: await ws.send(json.dumps({"type": "subscribed", "id": 1, "msg": {}})); await hold(ws)
    async with world(err) as (w, r): return eq((await until(lambda: w._ws_connected, 5), len(c)), (True, 2))
@t("F6 a connection that goes silent is replaced, and what it missed is picked up")
async def _():
    c = []
    async def silent(ws):
        c.append(time.time()); await sub(ws); await ws.send(json.dumps(ws_trade(count=1))); await hold(ws)
    async with world(silent, silence=1.0) as (w, r): await until(lambda: w._ws_connected, 2); await asyncio.sleep(.5); r.rows.append(rest("P-7", id="missed")); g = await until(lambda: w.signal_queue.qsize(), 5); await until(lambda: len(c) > 1, 5); return eq((g, out(w), len(c) > 1 and c[1] - c[0] < 5), (True, [("P-7", 20000, .4)], True))
@t("F7 a drop shorter than one check still gets filled in; trades already seen don't count twice")
async def _():
    c = []
    async def blink(ws):
        c.append(1); await sub(ws); await ws.send(json.dumps(ws_trade("P-3", id="seen", at=T0)))
        if len(c) == 1: await asyncio.sleep(1); await ws.close(1000)
        else:
            for i in range(90): await ws.send(json.dumps(ws_trade(count=1))); await asyncio.sleep(.05)
    T0 = time.time()
    async with world(blink, poll=3.2) as (w, r): await until(lambda: len(c) == 1 and w._ws_connected, 2); r.rows += [rest("P-3", id="seen", at=T0), rest("P-8", at=time.time() + 1.5)]; await until(lambda: w.signal_queue.qsize() >= 2, 8); await asyncio.sleep(.2); return eq((sorted(out(w)), len(c), w._ws_connected), ([("P-3", 20000, .4), ("P-8", 20000, .4)], 2, True))
@t("F8 it never goes further back than a minute, nor before the start")
async def _():
    async def refuse(ws): await ws.close(1011)
    r = Rest(); s = time.time(); r.rows += [rest("P-9", at=s - 30), rest("P-9", at=s - 4000)]
    async with world(refuse, r=r) as (w, _): await until(lambda: len(r.calls) >= 3, 4); lo = min(p["min_ts"] for _, p in r.calls); a = out(w), lo >= int(s) - 6
    w = mw.MarketWatcher(); w.signal_queue = asyncio.Queue(); w._http_poll_interval = .05; seen = []; http = getattr(markets, "kalshi_http", httpx); keep = http.get; clock = time.time; off = [0]; mw.time.time = lambda: clock() + off[0]; http.get = lambda u, params=None, **k: (seen.append(params["min_ts"] - int(mw.time.time())), Rest().get(u, params))[1]
    try: k = asyncio.create_task(w._http_trade_polling()); await asyncio.sleep(.12); off[0] = 7200; await asyncio.sleep(.2); k.cancel()
    finally: mw.time.time = clock; http.get = keep
    return eq((a, min(seen) >= -61), (([], True), True))
@t("F9 every page is read, and an order split across pages stays whole")
async def _():
    async def refuse(ws): await ws.close(1011)
    r = Rest(page=3)
    async with world(refuse, r=r) as (w, _): now = time.time(); base = int(now * 1000) / 1000; r.rows += [rest(count=5000, at=base + i / 1e6) for i in range(1, 8)] + [rest("P-2", count=1, at=now - 1)] * 1; await until(lambda: w.signal_queue.qsize(), 4); await asyncio.sleep(.3); return eq((out(w), any(p.get("cursor") for _, p in r.calls)), ([("P-1", 35000, .4)], True))
@t("F10 a failed request is tried again and loses nothing")
async def _():
    async def refuse(ws): await ws.close(1011)
    r = Rest(); r.fail = 3
    async with world(refuse, r=r) as (w, _): r.rows.append(rest()); return eq((await until(lambda: w.signal_queue.qsize(), 5), out(w)), (True, [("P-1", 20000, .4)]))
@t("F11 repeated failures wait longer each time; trades coming in reset the wait")
async def _():
    c = []; waits = []; real = asyncio.sleep
    async def flaky(ws):
        c.append(1)
        if len(c) in (1, 2, 3): await ws.close(1011); return
        await sub(ws); await ws.send(json.dumps(ws_trade(count=1))); await real(.1); await ws.close(1011)
    async def sl(s, *a): waits.append(s) if s in (2, 4, 8, 16) else None; await real(min(s, .05) if s in (2, 4, 8, 16) else s, *a)
    mw.asyncio.sleep = sl
    try:
        async with world(flaky, poll=30) as (w, r): await until(lambda: len(c) >= 6, 6)
    finally: mw.asyncio.sleep = real
    return eq(waits[:5], [2, 4, 8, 2, 2])
@t("F12 after the computer slept, trades that were waiting to be read don't hide the ones missed")
async def _():
    go, clock, real = asyncio.Event(), [0.0], mw.time
    class Clock:  # the wall clock jumps, as it does over a sleep
        time = staticmethod(lambda: real.time() + clock[0])
        def __getattr__(s, a): return getattr(real, a)
    c = []
    async def h(ws):
        c.append(1); await sub(ws)
        if len(c) > 1: await hold(ws); return
        for _ in range(8): await ws.send(json.dumps(ws_trade(count=1))); await asyncio.sleep(.05)
        t0 = real.time(); await go.wait(); clock[0] = 40.0
        for i in range(4): await ws.send(json.dumps(ws_trade(count=1, at=t0 + .01 * i)))
        await asyncio.sleep(.8); await ws.close(1011)
    async with world(h) as (w, r):
        mw.time = Clock()
        try:
            await until(lambda: w._ws_connected and w.stats["ws_trades"] >= 8, 4); await asyncio.sleep(.5); t0 = real.time(); r.rows += [rest("P-1", at=t0 + 12), rest("P-2", at=t0 + 34)]; go.set()
            await until(lambda: w.signal_queue.qsize() >= 2, 5); await asyncio.sleep(.3); return eq(sorted(out(w)), [("P-1", 20000, .4), ("P-2", 20000, .4)])
        finally: mw.time = real
@t("F13 a minute of busy-hour trades read again by the backup is recognized, not handled twice")
async def _():
    w = mw.MarketWatcher(); w.signal_queue = asyncio.Queue(); now = time.time(); ts = [w._parse_trade(rest(count=1, at=now - 60 + i / 500)) for i in range(30_000)]  # 500 a second; 425 have been seen
    for x in ts: await w._process_trade(x, source="ws")
    for x in ts: await w._process_trade(x, source="http")
    return eq((w.stats["ws_trades"], w.stats["http_trades"]), (30_000, 0))
sys.exit(bool(bad))
