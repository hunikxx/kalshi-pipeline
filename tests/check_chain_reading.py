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
    def __init__(s, logs=(), missed=(), mute=(), drop=(), stuck=False, heads=1): s.logs, s.missed, s.mute, s.drop, s.conns, s.asked, s.stuck, s.heads = list(logs), list(missed), mute, drop, 0, [], set() if stuck else None, heads
    def fits(s, e, f): return e["address"] in f["address"] and all(w is None or (e["topics"][n] in w if isinstance(w, list) else e["topics"][n] == w) for n, w in enumerate(f["topics"]))
    async def __call__(s, ws):
        s.conns += 1; me = s.conns
        async for raw in ws:
            r = json.loads(raw); s.asked.append((me, r["method"], r["params"]))
            if r["method"] == "eth_blockNumber": await ws.send(json.dumps({"id": r["id"], "result": hex(1000)}))
            elif r["method"] == "eth_getLogs": await ws.send(json.dumps({"id": r["id"], "result": [e for e in s.missed if s.fits(e, r["params"][0])]}))
            elif r["params"][0] == "newHeads":
                await ws.send(json.dumps({"id": r["id"], "result": hex(r["id"])}))
                async def heads():
                    for _ in range(s.heads): await ws.send(json.dumps({"method": "eth_subscription", "params": {"subscription": hex(r["id"]), "result": {"number": hex(1000), "timestamp": hex(int(time.time()))}}})); await asyncio.sleep(.1)
                s.task = asyncio.create_task(heads()); await asyncio.sleep(.01)
            else:
                await ws.send(json.dumps({"id": r["id"], "result": hex(r["id"])}))
                if me in s.drop: await ws.close(1011); return
                feed = json.dumps(r["params"][1], sort_keys=True)  # stuck: identical requests share a feed, and the first connection's have died
                if s.stuck is not None and me == 1: s.stuck.add(feed)
                for e in ([] if me in s.mute or feed in (s.stuck or ()) else s.logs):
                    if s.fits(e, r["params"][1]): await ws.send(json.dumps({"method": "eth_subscription", "params": {"subscription": hex(r["id"]), "result": e}}))
rows = []; profile = {"name": "", "pseudonym": "Orange-Cope"}; asks = []; down = set(); theirs = []
class C:
    def __init__(s, *a, **k): pass
    async def __aenter__(s): return s
    async def __aexit__(s, *a): pass
    async def get(s, u, params=None, **k):
        asks.append(u.split("/")[-1]); q = httpx.Request("GET", u)
        if u.split("/")[-1] in down: raise httpx.ConnectTimeout("down")
        if "public-profile" in u: return httpx.Response(200 if profile else 404, json=profile or {"error": "none"}, request=q)
        if u.endswith("/markets") and params["clob_token_ids"] in down: raise httpx.ConnectTimeout("down")
        if u.endswith("/markets"): return httpx.Response(200, json=[] if params["clob_token_ids"] == "99" else [{"question": "Q?", "conditionId": "0xc", "slug": "mk", "outcomes": '["Yes", "No"]', "clobTokenIds": '["60", "61"]', "events": [{"slug": "ev"}], "endDate": "2030-01-01T00:00:00Z"}], request=q)
        if "user" in params:
            if params["user"] in down: return httpx.Response(503, request=q)
            return httpx.Response(200, json={"data": [r for r in theirs if r["proxy_wallet"] == params["user"] and r["timestamp"] >= int(params["start"]) and r["price"] * r["size"] >= float(params["filter_amount"]) and params["filter_type"] == "CASH" and (params["taker_only"] == "false" or r.get("taker", True))]}, request=q)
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
def pipe(): import followed; p = pipeline.PipelineV4(); p.poly_tracker._followed_seen = dict.fromkeys(followed.followed_addresses(), time.time()); return p
@t("T1 the time from the whale's trade to our order is saved with the trade")
async def _():
    p = pipe(); p.market_watcher.signal_queue = p.market_watcher.signal_queue or asyncio.Queue(); p.poly_tracker.signal_queue = p.poly_tracker.signal_queue or asyncio.Queue(); keep = pipeline.execute_trade_async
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
    p = pipe(); p.market_watcher.signal_queue = p.market_watcher.signal_queue or asyncio.Queue(); keep = pipeline.execute_trade_async, config.DAILY_LOSS_LIMIT_USD, pipeline.console; config.DAILY_LOSS_LIMIT_USD = 0; buf = io.StringIO(); a = logger.get_latency_stats()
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
    p = pipe(); p.market_watcher.signal_queue = p.market_watcher.signal_queue or asyncio.Queue(); keep = pipeline.execute_trade_async, pipeline.console, config.DRY_RUN, executor._place; buf = io.StringIO(); a = logger.get_latency_stats()["count"]; sent = []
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
@t("C1 a node whose feed for our request has died is asked differently next time")
async def _():
    k, got = tracker()
    async with live(k, Node([order("0x1"), order("0x2", FOL, 300, taker=False)], stuck=True), silence=.4): await until(lambda: len(got) > 1, 4)
    return eq(sorted(g.tx_hash for g in got), ["0x1", "0x2"])
@t("C2 a missed trade from a node that leaves out block times gets its time from its block")
async def _():
    k, got = tracker(); a, b = order("0x1", FOL, 300, taker=False), order("0x2", FOL, 300, taker=False, at=time.time() - 7); told = int(b["blockTimestamp"], 16); del a["blockTimestamp"]; a["blockNumber"] = b["blockNumber"] = hex(1000 - 10)
    async with live(k, Node(missed=[a, b], mute=(1,)), silence=.4): await until(lambda: len(got) > 1, 4)
    at = {g.tx_hash: g.timestamp for g in got}; return eq((abs(time.time() - at["0x1"] - 10 * chain_watch.BLOCK_SECONDS) < 1.5, at["0x2"]), (True, told))
def untimed(tx, block, **k): e = order(tx, **k); del e["blockTimestamp"]; e["blockNumber"] = hex(block); return e
@t("C3 a live trade from a node that leaves out times gets its block's, so an old one doesn't pass for new")
async def _():
    k, got = tracker()
    async with live(k, Node([untimed("0x1", 1000 - 60), untimed("0x2", 1000), untimed("0x3", 1001)])): await until(lambda: len(got) > 2)
    ages = [time.time() - g.timestamp for g in sorted(got, key=lambda g: g.tx_hash)]; return all(abs(x - y) < 3 for x, y in zip(ages, [90, 0, -1.5])) and len(ages) == 3 or f"got {ages}"
@t("C4 without a time or a newest block to count from, a trade is left to the other node and the poll")
async def _():
    k, got = tracker()
    async with live(k, Node([untimed("0x1", 1000), order("0x2")], heads=0)): await until(lambda: got); await asyncio.sleep(.1)
    rows[:] = [polled("0x1")]; return eq(([g.tx_hash for g in got], len(await k._fetch_trades())), (["0x2"], 1))
@t("C5 new blocks alone don't keep a node that stopped sending trades")
async def _():
    k, got = tracker()
    async with live(k, Node([order("0x1")], mute=(1,), heads=99), silence=.4): await until(lambda: got, 4)
    return eq([g.tx_hash for g in got], ["0x1"])
@contextlib.asynccontextmanager
async def backup(k, *found, started=-600):
    """The followed wallets' own lists being read, with these trades in them."""
    keep = getattr(pt, "FOLLOWED_POLL_INTERVAL", None); pt.FOLLOWED_POLL_INTERVAL = .05; k._started = time.time() + started; theirs[:] = found; x = asyncio.create_task(k.watch_followed())
    try: yield x
    finally: x.cancel(); await asyncio.gather(x, return_exceptions=True); pt.FOLLOWED_POLL_INTERVAL = keep; theirs.clear(); down.clear()
@t("W1 a followed wallet's trade that the chain missed comes from its own list: once, at any price, resting orders too")
async def _():
    k, got = tracker()
    async with backup(k, polled("0x1", FOL, size=750), polled("0x2", FOL, size=400) | {"price": .98}, polled("0x3", FOL, taker=False) | {"side": "SELL"}): await until(lambda: len(got) > 2); await asyncio.sleep(.2)
    async with live(k, Node([order("0x1", FOL, 300), order("0x9", FOL, 300)])): await until(lambda: len(got) > 3); await asyncio.sleep(.1)
    rows[:] = [polled("0x1", FOL), polled("0x3", FOL)]; return eq((sorted((g.tx_hash, g.side, round(g.size), g.outcome) for g in got), await k._fetch_trades()), ([("0x1", "BUY", 300, "No"), ("0x2", "BUY", 392, "No"), ("0x3", "SELL", 8000, "No"), ("0x9", "BUY", 300, "No")], []))
@t("W2 not again if the chain had it, nor from before the bot started, nor under $100, nor anyone else's")
async def _():
    k, got = tracker()
    async with live(k, Node([order("0x1", FOL, 300)])): await until(lambda: got)
    async with backup(k, polled("0x1", FOL), polled("0x2", FOL) | {"timestamp": int(time.time()) - 40}, polled("0x3", FOL) | {"size": 200}, polled("0x4", A), polled("0x5", FOL) | {"timestamp": int(time.time()) + 1}, started=-20): await until(lambda: len(got) > 1); await asyncio.sleep(.2)
    return eq([g.tx_hash for g in got], ["0x1", "0x5"])
@t("W3 one wallet's list failing to load doesn't hold up the others, is logged, and is tried again")
async def _():
    k, got = tracker(); followed._addresses = {FOL, B_}; down.add(FOL)
    try:
        with Logs() as l:
            async with backup(k, polled("0x1", FOL), polled("0x2", B_)) as x: await until(lambda: got); await asyncio.sleep(.1); first = [g.tx_hash for g in got]; down.clear(); await until(lambda: len(got) > 1); alive = not x.done()
            return eq((first, [g.tx_hash for g in got], alive, "1 of 2" in l.text, "Traceback" in l.text), (["0x2"], ["0x2", "0x1"], True, True, False))
    finally: followed._addresses = {FOL}
@t("W4 a followed wallet's trade whose market couldn't be looked up from the chain isn't lost")
async def _():
    k, got = tracker(); down.add("markets")
    with Logs() as l:
        async with live(k, Node([order("0x1", FOL, 300)])): await until(lambda: "Traceback" in l.text)
    async with backup(k, polled("0x1", FOL)): await until(lambda: got); await asyncio.sleep(.1)
    return eq([g.tx_hash for g in got], ["0x1"])
@t("W5 a trade that can't be handled is logged and doesn't stop the next, nor the watching")
async def _():
    got = []
    async def handle(tr):
        got.append(tr.tx_hash)
        if tr.tx_hash == "0x1": raise RuntimeError("disk full")
    k, _ = tracker(handle)
    with Logs() as l:
        async with backup(k, polled("0x2", FOL), polled("0x1", FOL)) as x: await until(lambda: len(got) > 1); theirs.append(polled("0x3", FOL)); await until(lambda: len(got) > 2); alive = not x.done()
        return eq((got, alive, "disk full" in l.text), (["0x1", "0x2", "0x3"], True, True))  # the list is newest first
@t("W7 two trades of a followed wallet in one transaction both count")
async def _():
    k, got = tracker()
    async with backup(k, polled("0x1", FOL), polled("0x1", FOL) | {"condition_id": "0xd", "token_id": "71"}): await until(lambda: len(got) > 1); await asyncio.sleep(.1)
    return eq(sorted(g.condition_id for g in got), ["0xc", "0xd"])
def met(*wallets):
    """Who the chain says took part in a trade; nothing at all: it can't be reached."""
    async def f(tx): return {w.lower() for w in wallets} if wallets else None
    chain_watch.wallets_in = f
@t("W8 a whale trading straight against a followed wallet isn't copied when the followed wallet's side couldn't be looked up")
async def _():
    k = pt.PolymarketTracker(min_trade_usd=5000); k._primed = True; undo = judged(k); k._score_alert = lambda *a: 60; down.add("61")
    try:
        async with live(k, Node([order("0x1", FOL, token=61, taker=False), order("0x1", A, token=60, i=2)])): await asyncio.sleep(.7)
    finally: undo(); down.clear()
    return eq(signals(k), [])
@t("W9 nor when only the whale's side has been seen: the transaction itself is looked at, and if it can't be, no copy")
async def _():
    r = []; keep = chain_watch.wallets_in
    for who in ((A, FOL), (A, B_), ()):
        k = pt.PolymarketTracker(min_trade_usd=5000); k._primed = True; undo = judged(k); k._score_alert = lambda *a: 60; met(*who); rows[:] = [polled("0x1", A)]
        try: [await k._handle_trade(x) for x in await k._fetch_trades()]
        finally: undo(); chain_watch.wallets_in = keep
        r.append(signals(k))
    return eq(r, [[], [("poly_whale", "NO", False)], []])
@t("W10 a followed wallet's own trade doesn't wait for that")
async def _():
    k = pt.PolymarketTracker(min_trade_usd=5000); k._primed = True; undo = judged(k); keep = chain_watch.wallets_in; met(); rows[:] = [polled("0x1", FOL)]
    try: [await k._handle_trade(x) for x in await k._fetch_trades()]
    finally: undo(); chain_watch.wallets_in = keep
    return eq(signals(k), [("poly_whale", "NO", True)])
@t("W11 everyone in a transaction: from whichever node has it, asked again if none does yet")
async def _():
    other = order("0x1", B_, i=3); other["address"] = "0x" + "99" * 20; full = {"logs": [order("0x1", A, i=2), order("0x1", FOL, taker=False), {"address": chain_watch.EXCHANGES[0], "topics": [], "data": "0x"}, other]}; r = []; keep = chain_watch.httpx, chain_watch.RPC_URLS; chain_watch.RPC_URLS = ["wss://a/x", "wss://b"]
    for a, b in (([None], [full]), (["down"], [full]), ([None, full], [None, None]), (["down"] * 9, [None] * 9), (["error"] * 9, ["down"] * 9)):
        left = {"https://a/x": list(a), "https://b": list(b)}
        class P(C):
            async def post(s, u, json=None, **k):
                v = left[u].pop(0); q = httpx.Request("POST", u)
                if v == "down": raise httpx.ConnectTimeout("down")
                return httpx.Response(200, json={"error": {"code": -32005}} if v == "error" else {"result": v}, request=q)
        chain_watch.httpx = type("H", (), {"AsyncClient": P})
        try: r.append(await real_wallets_in("0x1"))
        finally: chain_watch.httpx = keep[0]
    chain_watch.RPC_URLS = keep[1]; return eq(r, [{A, FOL}] * 3 + [None] * 2)
@t("T3 the chain watcher and its backup for followed wallets are started with the bot")
async def _():
    p = pipeline.PipelineV4(); started = []
    async def r(): started.append(1); await asyncio.sleep(9)
    async def idle(*a, **k): await asyncio.sleep(9)
    async def now_(): pass
    for n in ("_process_flow_signals", "_process_poly_signals", "_refresh_index", "_execute_signals", "_manage_positions", "_watch_whales", "_status_printer"): setattr(p, n, idle)
    p._show_holdings = now_; p.market_watcher.run = p.poly_tracker.run = idle; pipeline.edgar_shadow.run = idle; p.poly_tracker.watch_chain = p.poly_tracker.watch_followed = r; k = asyncio.create_task(p.run()); await asyncio.sleep(.2); k.cancel(); return eq(started, [1, 1])
print(f"{len(bad)} failing"); sys.exit(bool(bad))
