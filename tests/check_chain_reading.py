"""Whales read from the chain, next to the poll, and the time from a whale's trade to our order."""
from common import *
import asyncio, contextlib, inspect, io, json, logging, time, httpx, websockets, chain_watch, followed, polymarket_tracker as pt, pipeline, logger, sports, config, executor, positions
from markets import Market
logger.init_db()
def eq(got, want): return True if got == want else f"got {got}, want {want}"
def t(name):
    def run(fn):
        try: r = asyncio.run(fn()) if inspect.iscoroutinefunction(fn) else fn(); check(name, r is True, "" if r is True else str(r)[:300])
        except Exception as e: check(name, False, f"{type(e).__name__}: {str(e)[:220]}")
    return run
A, B_, FOL = "0x" + "aa" * 20, "0x" + "bb" * 20, "0x" + "f0" * 20
def polled(tx="0xa", wallet=A, **k): return {"transaction_hash": tx, "proxy_wallet": wallet, "price": .4, "size": 20000, "timestamp": int(time.time()), "title": "Q?", "condition_id": "0xc", "outcome": "No", "side": "BUY", "token_id": "61", "event_slug": "ev", "slug": "mk", "name": "", "pseudonym": "Orange-Cope", **k}
def order(tx="0xa", wallet=A, usd=8000.0, price=.4, side="BUY", taker=True, i=1, token=61, at=None):
    """An OrderFilled log: a taker's own order names the exchange as the other side."""
    sh = round(usd / price * 1e6); d = (0, token, round(usd * 1e6), sh) if side == "BUY" else (1, token, sh, round(usd * 1e6)); ex = chain_watch.EXCHANGES[0]; pad = lambda a: "0x" + a.lower()[2:].rjust(64, "0")
    return {"address": ex, "transactionHash": tx, "logIndex": hex(i), "topics": [chain_watch.ORDER_FILLED, "0x" + "0" * 64, pad(wallet), pad(ex if taker else "0x" + "cc" * 20)], "data": "0x" + "".join(f"{v:064x}" for v in (*d, 0, 0, 0)), "blockTimestamp": hex(int(at or time.time()))}
class Node:
    """A Polygon node that applies each subscription's topics, like the real ones."""
    def __init__(s, logs=(), missed=(), mute=(), drop=()): s.logs, s.missed, s.mute, s.drop, s.conns, s.asked = list(logs), list(missed), mute, drop, 0, []
    def fits(s, e, f): return e["address"] in f["address"] and all(w is None or (e["topics"][n] in w if isinstance(w, list) else e["topics"][n] == w) for n, w in enumerate(f["topics"]))
    async def __call__(s, ws):
        s.conns += 1; me = s.conns
        async for raw in ws:
            r = json.loads(raw); s.asked.append((me, r["method"], r["params"]))
            if r["method"] == "eth_blockNumber": await ws.send(json.dumps({"id": r["id"], "result": hex(1000)}))
            elif r["method"] == "eth_getLogs": await ws.send(json.dumps({"id": r["id"], "result": [e for e in s.missed if s.fits(e, r["params"][0])]}))
            else:
                await ws.send(json.dumps({"id": r["id"], "result": hex(r["id"])}))
                if me in s.drop: await ws.close(1011); return
                for e in ([] if me in s.mute else s.logs):
                    if s.fits(e, r["params"][1]): await ws.send(json.dumps({"method": "eth_subscription", "params": {"subscription": hex(r["id"]), "result": e}}))
rows = []; profile = {"name": "", "pseudonym": "Orange-Cope"}; asks = []; down = set()
class C:
    def __init__(s, *a, **k): pass
    async def __aenter__(s): return s
    async def __aexit__(s, *a): pass
    async def get(s, u, params=None, **k):
        asks.append(u.split("/")[-1]); q = httpx.Request("GET", u)
        if u.split("/")[-1] in down: raise httpx.ConnectTimeout("down")
        if "public-profile" in u: return httpx.Response(200 if profile else 404, json=profile or {"error": "none"}, request=q)
        if u.endswith("/markets"): return httpx.Response(200, json=[] if params["clob_token_ids"] == "99" else [{"question": "Q?", "conditionId": "0xc", "slug": "mk", "outcomes": '["Yes", "No"]', "clobTokenIds": '["60", "61"]', "events": [{"slug": "ev"}], "endDate": "2030-01-01T00:00:00Z"}], request=q)
        return httpx.Response(200, json={"data": list(rows)}, request=q)
pt.httpx = type("H", (), {**{k: getattr(httpx, k) for k in dir(httpx) if not k.startswith("__")}, "AsyncClient": C}); followed._load(); followed._addresses = {FOL}; followed._name_of = {FOL: "fan"}; followed._names = {"denizz"}
def tracker(handle=None):
    k = pt.PolymarketTracker(min_trade_usd=5000); k._primed = True; got = []; asks.clear()
    async def h(tr): got.append(tr)
    k._handle_trade = handle or h; return k, got
@contextlib.asynccontextmanager
async def live(k, node, silence=60):
    keep = chain_watch.RPC_URLS, getattr(chain_watch, "SILENCE_SECONDS", None)
    async with websockets.serve(node, "127.0.0.1", 0) as srv:
        chain_watch.RPC_URLS = [f"ws://127.0.0.1:{srv.sockets[0].getsockname()[1]}"]; chain_watch.SILENCE_SECONDS = silence; x = asyncio.create_task(k.watch_chain())
        try: yield x
        finally: x.cancel(); await asyncio.gather(x, return_exceptions=True); chain_watch.RPC_URLS, chain_watch.SILENCE_SECONDS = keep
async def until(f, s=4):
    e = time.time() + s
    while time.time() < e and not f(): await asyncio.sleep(.02)
    return bool(f())
class Logs:
    def __enter__(s): s.h = logging.StreamHandler(io.StringIO()); [l.addHandler(s.h) for l in (pt.log, chain_watch.log)]; return s
    def __exit__(s, *a): [l.removeHandler(s.h) for l in (pt.log, chain_watch.log)]
    text = property(lambda s: s.h.stream.getvalue())
@t("L1 a whale's order on the chain is read like a polled one, name included")
async def _():
    k, got = tracker(); ts = int(time.time())
    async with live(k, Node([order(at=ts)])): await until(lambda: got)
    k2, _ = tracker(); rows[:] = [polled(timestamp=ts)]; want = (await k2._fetch_trades())[0]; end = got[0].end_date; got[0].end_date = None; d = {f: (getattr(got[0], f), getattr(want, f)) for f in vars(want) if getattr(got[0], f) != getattr(want, f)}; return eq((len(got), d, str(end)), (1, {}, "2029-12-31"))
@t("L2 small orders, prices with no upside and other people's resting orders are left out")
async def _():
    k, got = tracker(); n = Node([order("0x1", usd=4999), order("0x2", price=.96), order("0x3", price=.04), order("0x4", taker=False), order("0x5", usd=5000), order("0x6", usd=4999, side="SELL"), order("0x7", side="SELL")])
    async with live(k, n): await until(lambda: len(got) > 1); await asyncio.sleep(.1); return eq(sorted((g.tx_hash, g.side) for g in got), [("0x5", "BUY"), ("0x7", "SELL")])
@t("L3 a trade from the chain isn't handled again when polled, nor the other way round")
async def _():
    k, got = tracker()
    async with live(k, Node([order("0x1")])): await until(lambda: got)
    rows[:] = [polled("0x1"), polled("0x2")]; a = [x.tx_hash for x in await k._fetch_trades()]
    async with live(k, Node([order("0x2"), order("0x1"), order("0x3")])): await until(lambda: len(got) > 1); await asyncio.sleep(.1)
    return eq((a, [x.tx_hash for x in got]), (["0x2"], ["0x1", "0x3"]))
@t("L4 a followed wallet on the other side of a whale's trade isn't lost, whichever comes first or is polled")
async def _():
    r = []; w = order("0x1", i=2); f = order("0x1", FOL, 300, side="SELL", taker=False)
    for first in ([w, f], [f, w]):
        k, got = tracker()
        async with live(k, Node(first)): await until(lambda: len(got) > 1); r.append(sorted((x.wallet, x.name) for x in got))
    k, got = tracker(); rows[:] = [polled("0x1")]; await k._fetch_trades()
    async with live(k, Node([w, f])): await until(lambda: got); await asyncio.sleep(.1); r.append([x.name for x in got])
    k, got = tracker()
    async with live(k, Node([order("0x1", FOL)])): await until(lambda: got); await asyncio.sleep(.1); r.append([x.name for x in got])  # fits both subscriptions
    return eq(r, [[(A, "Orange-Cope"), (FOL, "fan")]] * 2 + [["fan"], ["fan"]])
@t("L5 one slow or failing trade doesn't hold up the next, and the failure is logged")
async def _():
    got = []
    async def handle(tr):
        if tr.tx_hash == "0x1": await asyncio.sleep(1)
        if tr.tx_hash == "0x2": raise RuntimeError("disk full")
        got.append(tr.tx_hash)
    k, _ = tracker(handle); t0 = time.time()
    with Logs() as l:
        async with live(k, Node([order("0x1"), order("0x2"), order("0x3")])) as x: await until(lambda: "0x3" in got); fast = time.time() - t0 < .8; await until(lambda: "0x1" in got); alive = not x.done()
        return eq((fast, got, alive, "disk full" in l.text), (True, ["0x3", "0x1"], True, True))
@t("L6 a node that goes silent is reconnected; only followed wallets' missed trades are fetched, whales' come with the poll")
async def _():
    k, got = tracker(); n = Node([order("0x9")], missed=[order("0x7"), order("0x8", FOL, 300, taker=False)], mute=(1,))
    async with live(k, n, silence=.4): await until(lambda: len(got) > 1, 6)
    return eq((sorted(g.tx_hash for g in got), n.conns >= 2), (["0x8", "0x9"], True))
@t("L6a stopping the bot stops the watcher, even if a trade arrives at that very moment")
async def _():
    """The trades come from a fake connection, so that the stop always lands right after one was received."""
    left = []
    class Ws:
        def __init__(s): s.q = asyncio.Queue()
        async def __aenter__(s): conns.append(s); return s
        async def __aexit__(s, *a): pass
        async def send(s, m): pass
        async def close(s, *a): s.q.put_nowait(None)
        async def recv(s):
            m = await s.q.get()
            if m is None: raise websockets.ConnectionClosedOK(None, None)
            return m
        def __aiter__(s): return s
        async def __anext__(s):
            try: return await s.recv()
            except websockets.ConnectionClosedOK: raise StopAsyncIteration
    keep = chain_watch.websockets, chain_watch.RPC_URLS; chain_watch.RPC_URLS = ["ws://x"]
    chain_watch.websockets = type("W", (), {"connect": staticmethod(lambda *a, **k: Ws())})
    try:
        for steps in range(6):  # how far the trade has travelled when the stop comes
            conns = []; k, _g = tracker(); x = asyncio.create_task(k.watch_chain()); await until(lambda: conns); await asyncio.sleep(.02)
            conns[0].q.put_nowait(json.dumps({"method": "eth_subscription", "params": {"result": order("0x1")}}))
            for _ in range(steps): await asyncio.sleep(0)
            x.cancel(); await asyncio.wait([x], timeout=.5)
            if not x.done(): left.append(steps); x.cancel(); await asyncio.wait([x], timeout=.5)
    finally: chain_watch.websockets, chain_watch.RPC_URLS = keep
    return eq(left, [])
@t("L6b a whale followed by name only is recognized; the name is asked for once")
async def _():
    global profile; profile = {"name": "denizz", "pseudonym": "x"}; k, got = tracker()
    try:
        async with live(k, Node([order("0x1"), order("0x2")])): await until(lambda: len(got) > 1)
        async with live(k, Node([order("0x3")])): await until(lambda: len(got) > 2)
        a = [followed.is_followed(g.wallet, g.name) for g in got], asks.count("public-profile") <= 2; profile = {}; k, got = tracker()
        async with live(k, Node([order("0x4")])): await until(lambda: got)
    finally: profile = {"name": "", "pseudonym": "Orange-Cope"}
    return eq((a, got[0].name), (([True] * 3, True), A[:10]))
@t("L6c a whale whose name or market can't be looked up is left to the poll, without an error; a followed wallet's failure is logged")
async def _():
    r = []
    for what, logs in (({"public-profile"}, [order("0x1")]), ({"markets"}, [order("0x1")]), (set(), [order("0x1", token=99)])):
        k, got = tracker(); down.clear(); down.update(what)
        with Logs() as l:
            async with live(k, Node(logs)): await until(lambda: asks); await asyncio.sleep(.1)
            down.clear(); rows[:] = [polled("0x1")]; r.append((len(got), len(await k._fetch_trades()), "Traceback" in l.text))
    k, got = tracker(); down.add("markets")
    with Logs() as l:
        async with live(k, Node([order("0x1", FOL)])): await until(lambda: "Traceback" in l.text)
        down.clear(); return eq((r, "Traceback" in l.text), ([(0, 1, False)] * 3, True))
@t("L7 the wallet's record and the matching Kalshi market are looked up at the same time")
async def _():
    k = pt.PolymarketTracker(min_trade_usd=5000); k.signal_queue = asyncio.Queue(); k._score_alert = lambda *a: 60; mk = Market(condition_id="KXX-1", question="Q?", category="", yes_price=.4, no_price=.6, volume=0, end_date="2030-01-01T00:00:00Z", active=True, tokens=[]); sports._series_category["KXX"] = "Politics"; sports._series_frequency["KXX"] = "custom"
    async def no(*a): return False
    async def st(w, n=""): await asyncio.sleep(.3); return pt.WalletStats(wallet=w, name=n)
    async def em(tr): await asyncio.sleep(.3); return mk
    async def q(*a): return None
    async def sb(*a): return 1e6
    keep = sports.polymarket_is_sports, pt.get_wallet_stats; sports.polymarket_is_sports, pt.get_wallet_stats = no, st; k._exact_match, k._quote_problem, k._shares_behind = em, q, sb; ts = int(time.time()) - 2; t0 = time.time()
    try: await k._handle_trade(pt.WhaleTrade(wallet="0xw", wallet_hash="h", name="x", market_title="Q?", condition_id="c", outcome="Yes", side="BUY", size=9000, price=.4, timestamp=ts, token_id="7", event_slug="e"))
    finally: sports.polymarket_is_sports, pt.get_wallet_stats = keep
    s = k.signal_queue.get_nowait(); return eq((time.time() - t0 < .5, s["traded_at"]), (True, ts))
def judged(k, slow=()):
    """A tracker whose lookups are stubbed; the wallets in slow take longer. Returns what to undo."""
    mk = Market(condition_id="KXX-1", question="Q?", category="", yes_price=.4, no_price=.6, volume=0, end_date="2030-01-01T00:00:00Z", active=True, tokens=[]); sports._series_category["KXX"] = "Politics"; sports._series_frequency["KXX"] = "custom"
    async def no(*a): return False
    async def st(w, n=""): await asyncio.sleep(.1); return pt.WalletStats(wallet=w, name=n)
    async def em(tr): await asyncio.sleep(.4 if tr.wallet in slow else 0); return mk
    async def q(*a): return None
    async def sb(*a): return 1e6
    keep = sports.polymarket_is_sports, pt.get_wallet_stats; sports.polymarket_is_sports, pt.get_wallet_stats = no, st; k._exact_match, k._quote_problem, k._shares_behind = em, q, sb; k.signal_queue = asyncio.Queue()
    def undo(): sports.polymarket_is_sports, pt.get_wallet_stats = keep
    return undo
def signals(k): r = []; [r.append((s["type"], s.get("side") or s.get("ticker"), s.get("followed"))) for s in iter(lambda: k.signal_queue.get_nowait() if not k.signal_queue.empty() else None, None)]; return r
@t("L8 a whale trading straight against a followed wallet is not copied, whoever is looked up first")
async def _():
    r = []
    for slow in ((FOL,), (A,)):
        for side, other in (("SELL", "BUY"), ("BUY", "SELL")):  # what the whale does; the followed wallet's resting order is the other side
            k = pt.PolymarketTracker(min_trade_usd=5000); k._primed = True; undo = judged(k, slow); k._score_alert = lambda *a: 60
            try:
                async with live(k, Node([order("0x1", A, side=side, i=2), order("0x1", FOL, side=other, taker=False)])): await asyncio.sleep(.9)
            finally: undo()
            r.append(signals(k))
    return eq(r, [[("poly_whale", "NO", True)], []] * 2)
@t("L8b but if we copied that whale earlier, it still closes that position")
async def _():
    k = pt.PolymarketTracker(min_trade_usd=5000); k._primed = True; undo = judged(k); k._score_alert = lambda *a: 60
    positions.record_buy("KXX-1", "Q?", "NO", 5, .5, dict(wallet=A, condition="0xc", outcome="No", peak=20000, faded=False, followed=False, since=int(time.time()) - 900))
    try:
        async with live(k, Node([order("0x1", A, side="SELL", i=2), order("0x1", FOL, 300, side="BUY", taker=False)])): await asyncio.sleep(.7)
    finally: undo(); reason = positions.get("KXX-1").exit_reason; positions.remove("KXX-1")
    return eq((signals(k)[0][:2], bool(reason), [x for x in signals(k) if x[2] is False]), (("poly_exit", "KXX-1"), True, []))
@t("L9 a wallet's orders in several markets at once are scored as if they came one after another")
async def _():
    async def scores(together):
        k = pt.PolymarketTracker(min_trade_usd=5000); undo = judged(k); got = []; real = k._score_alert
        def sc(tr, prof, pat, st=None): x = real(tr, prof, pat, st); got.append((tr.condition_id, pat, x)); return x
        k._score_alert = sc; ts = [pt.WhaleTrade(wallet=A, wallet_hash="h", name="x", market_title="Q?", condition_id=f"0x{i}", outcome="No", side="BUY", size=9000, price=.4, timestamp=int(time.time()), token_id="7", event_slug="e") for i in range(3)]
        try:
            if together: await asyncio.gather(*(k._handle_trade(x) for x in ts))
            else: [await k._handle_trade(x) for x in ts]
        finally: undo()
        return sorted(got), len(signals(k))
    return eq(await scores(True), await scores(False))
def mkt(k): return Market(condition_id=k, question=k, category="", yes_price=.4, no_price=.6, volume=0, end_date="", active=True, tokens=[], open_interest=1e6)
@t("T1 the time from the whale's trade to our order is saved with the trade")
async def _():
    p = pipeline.PipelineV4(); p.market_watcher.signal_queue = p.market_watcher.signal_queue or asyncio.Queue(); p.poly_tracker.signal_queue = p.poly_tracker.signal_queue or asyncio.Queue(); keep = pipeline.execute_trade_async
    async def ex(s): return executor.execute_trade(s)
    pipeline.execute_trade_async = ex; sports._series_category["P"] = "Politics"; now = time.time()
    p.market_watcher.signal_queue.put_nowait({"type": "flow_signal", "market": mkt("P-1"), "side": "YES", "size": 9000, "price": .4, "multiple": 1, "count": 22500, "cluster_count": 1, "traded_at": now - 1.5})
    p.poly_tracker.signal_queue.put_nowait({"type": "poly_whale", "market": mkt("P-2"), "side": "YES", "size": 9000, "score": 60, "pattern": None, "wallet_name": "x", "poly_price": .4, "limit_price": .4, "wallet_multiplier": 1.0, "traded_at": now - 3})
    ts = [asyncio.create_task(f()) for f in (p._process_flow_signals, p._process_poly_signals, p._execute_signals)]
    try: await until(lambda: p.stats["trades_executed"] >= 2)
    finally: [x.cancel() for x in ts]; pipeline.execute_trade_async = keep
    c = logger._conn(); r = dict(c.execute("select market_id, total_latency_ms from trades").fetchall()); c.close(); st_ = logger.get_latency_stats()
    return eq((1400 < r["P-1"] < 2200, 2900 < r["P-2"] < 3700, st_["count"], r["P-1"] <= st_["avg_total_ms"] <= r["P-2"]), (True, True, 2, True))
@t("T2 trades without a time don't count towards the average")
def _():
    a = logger.get_latency_stats(); c = logger._conn(); c.execute("insert into trades (market_id, market_question, claude_score, market_price, edge, side, amount_usd, status, created_at, total_latency_ms) values ('P-3','q',0,0,0,'YES',1,'dry_run','2026-01-01',0)"); c.commit(); c.close(); b = logger.get_latency_stats(); return eq(b, a)
@t("T4 a signal that never became an order isn't reported as one, or counted in the delay")
async def _():
    p = pipeline.PipelineV4(); p.market_watcher.signal_queue = p.market_watcher.signal_queue or asyncio.Queue(); keep = pipeline.execute_trade_async, config.DAILY_LOSS_LIMIT_USD, pipeline.console; config.DAILY_LOSS_LIMIT_USD = 0; buf = io.StringIO(); a = logger.get_latency_stats()
    async def ex(s): return executor.execute_trade(s)
    from rich.console import Console
    pipeline.execute_trade_async, pipeline.console = ex, Console(file=buf, width=200); sports._series_category["P"] = "Politics"
    p.market_watcher.signal_queue.put_nowait({"type": "flow_signal", "market": mkt("P-9"), "side": "YES", "size": 9000, "price": .4, "multiple": 1, "count": 22500, "cluster_count": 1, "traded_at": time.time() - 2})
    ts = [asyncio.create_task(f()) for f in (p._process_flow_signals, p._execute_signals)]
    def saved(): c = logger._conn(); r = c.execute("select status from trades where market_id='P-9'").fetchall(); c.close(); return [x[0] for x in r]
    try: await until(saved); await asyncio.sleep(.1)
    finally: [x.cancel() for x in ts]; pipeline.execute_trade_async, config.DAILY_LOSS_LIMIT_USD, pipeline.console = keep
    return eq((saved(), "after the whale" in buf.getvalue(), logger.get_latency_stats()), (["rejected_daily_limit"], False, a))
@t("T4b an order Kalshi rejects does count, as it was sent")
async def _():
    p = pipeline.PipelineV4(); p.market_watcher.signal_queue = p.market_watcher.signal_queue or asyncio.Queue(); keep = pipeline.execute_trade_async, pipeline.console, config.DRY_RUN, executor._place; buf = io.StringIO(); a = logger.get_latency_stats()["count"]; sent = []
    def reject(*x, **k): sent.append(1); q = httpx.Request("POST", "https://x.test"); raise httpx.HTTPStatusError("400", request=q, response=httpx.Response(400, json={"error": {"code": "insufficient_balance"}}, request=q))
    async def ex(s): return executor.execute_trade(s)
    from rich.console import Console
    pipeline.execute_trade_async, pipeline.console, config.DRY_RUN, executor._place = ex, Console(file=buf, width=200), False, reject; sports._series_category["P"] = "Politics"
    p.market_watcher.signal_queue.put_nowait({"type": "flow_signal", "market": mkt("P-10"), "side": "YES", "size": 9000, "price": .4, "multiple": 1, "count": 22500, "cluster_count": 1, "traded_at": time.time() - 2})
    ts = [asyncio.create_task(f()) for f in (p._process_flow_signals, p._execute_signals)]
    try: await until(lambda: "after the whale" in buf.getvalue(), 2)
    finally: [x.cancel() for x in ts]; pipeline.execute_trade_async, pipeline.console, config.DRY_RUN, executor._place = keep
    c = logger._conn(); st_ = [x[0] for x in c.execute("select status from trades where market_id='P-10'").fetchall()]; c.close()
    return eq((len(sent), st_, "after the whale" in buf.getvalue(), logger.get_latency_stats()["count"] - a), (1, ["error_http_400"], True, 1))
@t("T5 reads share a connection; an order opens its own, so it can't go out on one that died while the computer slept")
def _():
    import kalshi_http; used = []; keep = httpx.Client.send
    def send(self, request, **k): used.append((request.method, self is kalshi_http._client)); return httpx.Response(200, json={}, request=request)
    httpx.Client.send = send
    try: kalshi_http.get("https://x.test/a"); kalshi_http.post("https://x.test/b", json={})
    finally: httpx.Client.send = keep
    return eq(used, [("GET", True), ("POST", False)])
@t("T3 the chain watcher is started with the bot")
async def _():
    p = pipeline.PipelineV4(); started = []
    async def r(): started.append(1); await asyncio.sleep(9)
    async def idle(*a, **k): await asyncio.sleep(9)
    async def now_(): pass
    for n in ("_process_flow_signals", "_process_poly_signals", "_refresh_index", "_execute_signals", "_manage_positions", "_watch_whales", "_status_printer"): setattr(p, n, idle)
    p._show_holdings = now_; p.market_watcher.run = p.poly_tracker.run = idle; pipeline.edgar_shadow.run = idle; p.poly_tracker.watch_chain = r; k = asyncio.create_task(p.run()); await asyncio.sleep(.2); k.cancel(); return eq(started, [1])
print(f"{len(bad)} failing"); sys.exit(bool(bad))
