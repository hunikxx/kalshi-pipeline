"""Real orders with fake money, on Kalshi's demo site: python tests/run.py demo_orders

Needs a demo account's key in kalshi-demo-key.pem, its ID as KALSHI_DEMO_KEY_ID in .env, and about $40 of demo cash.
Buys a little in a few busy markets and sells it all again. No order can go anywhere but the demo site.
"""
import os, pathlib, sys
from dotenv import dotenv_values
ROOT = pathlib.Path(__file__).resolve().parent.parent; DEMO = "demo-api.kalshi.co"
os.environ.update(KALSHI_DEMO="true", KALSHI_API_KEY_ID=os.getenv("KALSHI_DEMO_KEY_ID") or dotenv_values(ROOT / ".env").get("KALSHI_DEMO_KEY_ID") or "", KALSHI_PRIVATE_KEY_PATH=str(ROOT / "kalshi-demo-key.pem"))
from common import *
import asyncio, io, json, time, uuid, logger, pipeline, positions, sports, websockets, kalshi_auth
from edge import Signal; from markets import Market
from urllib.parse import urlparse
def _demo_only(self, request, **k):
    if request.url.host != DEMO: raise AssertionError(f"{request.method} {request.url} attempted by the demo test")
    if request.method != "GET": sent.append(json.loads(request.content))
    return common_send(self, request, **k)
import common; common_send = common._send; httpx.Client.send = _demo_only; sent = []
assert urlparse(config.KALSHI_HOST).hostname == urlparse(config.KALSHI_WS_HOST).hostname == DEMO and config.KALSHI_API_KEY_ID, "not set up for the demo site"
config.DRY_RUN = False; config.DAILY_LOSS_LIMIT_USD = 1e6; config.MAX_BET_USD = 5
S0 = executor.shard_balances(); f = lambda x: float(x or 0); check("signed in", S0.get(0, 0) >= 20, f"cash by shard {S0}")
def get(ep, **p):
    for _ in range(6):
        r = kalshi_http.get(config.KALSHI_HOST + ep, params=p, timeout=20)
        if r.status_code == 200: return r.json()
        time.sleep(1)
    r.raise_for_status()
cat = {s["ticker"]: s.get("category") for s in get("/series")["series"]}; seen, cur = {}, None
for _ in range(6):  # busy markets, from the latest trades
    d = get("/markets/trades", limit=1000, **({"cursor": cur} if cur else {})); cur = d.get("cursor"); seen.update({t["ticker"]: 1 for t in d["trades"]})
ts, M, held0 = list(seen), [], executor.held_positions()
for i in range(0, len(ts), 100): M += get("/markets", tickers=",".join(ts[i:i + 100]), limit=200)["markets"]
def busy(m, lo=.15, hi=.8, size=60):
    b, a = f(m["yes_bid_dollars"]), f(m["yes_ask_dollars"]); return m["status"] == "active" and lo <= b < a <= hi and a - b <= .05 and min(f(m["yes_bid_size_fp"]), f(m["yes_ask_size_fp"])) >= size and m["ticker"] not in held0 and abs(100 * b - round(100 * b)) < 1e-6 and abs(100 * a - round(100 * a)) < 1e-6
pick = {}
for m in M:
    if busy(m) and m.get("exchange_index") == 0 and cat.get(m["ticker"].split("-")[0]) != "Sports": pick.setdefault(m["event_ticker"], m)
pick = list(pick.values())[:5]; other = next((m for m in M if m.get("exchange_index") not in (0, None) and S0.get(m["exchange_index"], 0) < 1 and busy(m, .05, .95, 1)), None)
if len(pick) < 5: check("enough busy markets to test on", False, f"{len(pick)}"); sys.exit(1)
A, B, C, D, E = pick; print("markets:", [m["ticker"] for m in pick], "| unfunded shard:", other and other["ticker"])
def book(m): b, a = executor._best_prices(m["ticker"], True); return b / 1e4, a / 1e4  # best YES bid and ask now
def sig(m, side, bet=5, limit=0.0, exit=False, **k): return Signal(market=Market(m["ticker"], m["title"], "", .5, .5, 0, "", True, []), claude_score=0, market_price=.5, edge=.1, side=side, bet_amount=bet, reasoning="demo", headlines="", limit_price=limit, is_exit=exit, **k)
def do(s): return executor.execute_trade(s)
def patient(fn):
    """Kalshi limits how often some lists may be asked for, the balance most of all."""
    for i in range(12):
        try: return fn()
        except httpx.HTTPStatusError as e:
            if e.response.status_code != 429: raise
            time.sleep(1.5)
    return fn()
def settled(fn, want, tol=.011, wait=10):
    """Kalshi's lists run a moment behind its orders."""
    end = time.time() + wait
    while abs((got := patient(fn)) - want) > tol and time.time() < end: time.sleep(1)
    return got, abs(got - want) <= tol
cash = lambda: patient(executor.shard_balances).get(0, 0)
def row(t): c = logger._conn(); r = c.execute("select status, amount_usd, detail from trades where market_id=? order by id desc limit 1", (t,)).fetchone(); c.close(); return tuple(r)
def buy(m, side, bet=5):
    b, a = book(m); lim = a if side == "YES" else 1 - b; c0 = cash(); r = do(sig(m, side, bet, round(lim, 2))); p = positions.get(m["ticker"]); st, amt, det = row(m["ticker"])
    n, ok1 = settled(lambda: executor._position(m["ticker"]), (p.count if side == "YES" else -p.count) if p else 0); c1, ok2 = settled(cash, c0 - amt)
    check(f"buys {side}: Kalshi's position and cash agree with ours", r["status"] == "filled" and p and p.side == side and ok1 and ok2, f"{det}; Kalshi holds {n:g}, cash ${c0:.2f} -> ${c1:.2f}, we logged ${amt}")
def flat(m, what, r, c0):
    st, amt, det = row(m["ticker"]); n, ok1 = settled(lambda: executor._position(m["ticker"]), 0); c1, ok2 = settled(cash, c0 + (amt or 0)); check(what, r["status"] == "filled" and positions.get(m["ticker"]) is None and ok1 and ok2, f"{st}: {det}; Kalshi holds {n:g}, cash ${c0:.2f} -> ${c1:.2f}, we logged ${amt}")
def entry(t, price): c = logger._conn(); c.execute("update positions set entry_price=? where ticker=?", (price, t)); c.commit(); c.close()
try:
    buy(A, "YES"); buy(B, "NO")
    entry(A["ticker"], min(positions.get(A["ticker"]).entry_price, .58)); p = positions.get(A["ticker"]); r = do(sig(A, "YES", exit=True, limit=p.target)); now, _ = settled(lambda: executor._position(A["ticker"]), p.count); check("take-profit order above the market sells nothing and keeps the position", r["status"] == "cancelled" and positions.get(A["ticker"]).count == p.count == now, f"{row(A['ticker'])[2]} (target {p.target}, bid {book(A)[0]})")
    c0 = cash(); flat(A, "sells YES when the whale leaves", do(sig(A, "YES", exit=True)), c0)
    entry(B["ticker"], round((1 - book(B)[1]) / 1.8, 2)); p = positions.get(B["ticker"]); c0 = cash(); flat(B, "sells NO at the take-profit target", do(sig(B, "NO", exit=True, limit=p.target)), c0)
    b, _ = book(C); spent = logger.get_daily_pnl(); r = do(sig(C, "YES", 5, max(.02, round(b - .1, 2)))); check("a buy nobody will sell to is cancelled, and costs nothing", r["status"] == "cancelled" and not positions.get(C["ticker"]) and logger.get_daily_pnl() == spent and executor._position(C["ticker"]) == 0, row(C["ticker"])[2])
    real_post = executor.kalshi_http.post
    def lost(*a, **k): real_post(*a, **k); raise httpx.ReadTimeout("made up: the answer got lost")
    executor.kalshi_http.post = lost; n = len(sent)
    try: buy(C, "YES")
    finally: executor.kalshi_http.post = real_post
    check("...even when the answer is lost, with one order sent", len(sent) == n + 1 and "recovered" in row(C["ticker"])[2], row(C["ticker"])[2])
    find, executor._find_order, executor.kalshi_http.post = executor._find_order, lambda *a, **k: None, lost; b, a = book(D); c0 = cash(); spent = logger.get_daily_pnl()
    try: r = do(sig(D, "NO", 5, round(1 - b, 2)))
    finally: executor._find_order, executor.kalshi_http.post = find, real_post
    waiting = len(positions.pending()); again = do(sig(D, "NO", 5, round(1 - b, 2)))["status"]; executor.UNKNOWN_CHECK_SECONDS = 0; end = time.time() + 15; found = []
    while not found and time.time() < end: time.sleep(1); found = executor.settle_unknown()
    p = positions.get(D["ticker"]); n, ok = settled(lambda: executor._position(D["ticker"]), -p.count if p else 0); c1, ok2 = settled(cash, c0 + logger.get_daily_pnl() - spent)
    check("an order whose outcome is unknown blocks another, and is found out later", (r["status"], waiting, again) == ("unknown", 1, "order_pending") and found and p and ok and ok2 and not positions.pending(), f"{found}, Kalshi holds {n:g}, cash ${c0:.2f} -> ${c1:.2f}")
    p = positions.get(D["ticker"]); positions.record_buy(D["ticker"], "q", "NO", 50, .5); real = p.count; do(sig(D, "NO", exit=True)); n, ok = settled(lambda: executor._position(D["ticker"]), 0); extra = positions.get(D["ticker"]).count
    c = logger._conn(); c.execute("update positions set filled_at=0 where ticker=?", (D["ticker"],)); c.commit(); c.close(); positions.reconcile(executor.held_positions())
    check("never sells more than Kalshi says it holds, and corrects its own count", ok and sent[-1]["count"] == f"{real:.2f}" and extra == 50 and not positions.get(D["ticker"]), f"sold {sent[-1]['count']} of {real + 50:g} on our books; Kalshi holds {n:g}")
    i = str(uuid.uuid4()); body = {"ticker": C["ticker"], "client_order_id": i, "side": "bid", "count": "1", "price": "0.01"}; executor._place(body)
    try: executor._place(body); twice = "accepted"
    except httpx.HTTPStatusError as e: twice = e.response.status_code
    check("Kalshi refuses the same order twice", twice == 409, twice)
    spent = logger.get_daily_pnl(); big = int(cash() * 1.5) + 5; r = do(sig(E, "YES", big, round(book(E)[1], 2))); check("a buy for more than the cash there is does no harm", r["status"].startswith("error_http_4") and not positions.get(E["ticker"]) and logger.get_daily_pnl() == spent and not positions.pending(), f"${big}: {r['status']} {row(E['ticker'])[2][:140]}")
    if other: b, a = book(other); r = do(sig(other, "YES", 5, round(min(a, .95), 2))); check("a buy on a shard without cash does no harm", r["status"].startswith("error_http_4") and not positions.get(other["ticker"]) and logger.get_daily_pnl() == spent, f"shard {other['exchange_index']}: {r['status']} {row(other['ticker'])[2][:140]}")
    n = len(sent); config.DAILY_LOSS_LIMIT_USD = abs(spent) + 2; r = do(sig(E, "YES", 5, .5)); config.DAILY_LOSS_LIMIT_USD = 1e6; check("the daily limit stops a buy before it's sent", r["status"] == "rejected_daily_limit" and len(sent) == n, f"${abs(spent):.2f} spent")

    async def whole():
        """A whale's trade goes in at one end; the bot buys, then sells once the price reaches the target."""
        from rich.console import Console
        buf = io.StringIO(); pipeline.console = Console(file=buf, width=200); pipeline.EXIT_CHECK_SECONDS = 2
        async def ex(s): return await asyncio.to_thread(executor.execute_trade, s)
        pipeline.execute_trade_async = ex; p = pipeline.PipelineV4(); p.poly_tracker.followed_known = lambda: True; q = p.market_watcher.signal_queue = p.market_watcher.signal_queue or asyncio.Queue(); sports._series_category[E["ticker"].split("-")[0]] = "Politics"
        mk = Market(E["ticker"], E["title"], "", .5, .5, 0, "", True, []); mk.open_interest = 1000; a = book(E)[1]
        q.put_nowait({"type": "flow_signal", "market": mk, "side": "YES", "size": 9000, "price": round(a, 2), "multiple": 1, "count": 5000, "cluster_count": 1, "traded_at": time.time() - .5})
        ts = [asyncio.create_task(x()) for x in (p._process_flow_signals, p._execute_signals, p._manage_positions)]
        async def until(fn, s): 
            end = time.time() + s
            while not fn() and time.time() < end: await asyncio.sleep(.2)
            return fn()
        try:
            got = await until(lambda: positions.get(E["ticker"]), 15); check("a whale's trade becomes an order", bool(got), f"{row(E['ticker'])[2] if got else buf.getvalue()[-400:]} | {[l.strip() for l in buf.getvalue().splitlines() if 'after the whale' in l]}")
            if got: await asyncio.sleep(5); still = positions.get(E["ticker"]); entry(E["ticker"], max(.01, round((await asyncio.to_thread(book, E))[0] / 1.8, 2))); gone = await until(lambda: not positions.get(E["ticker"]), 25); check("it's kept until the target, then sold by itself", bool(still) and gone, f"{row(E['ticker'])} {'' if gone else buf.getvalue()[-500:]}")
        finally: [t.cancel() for t in ts]; await asyncio.gather(*ts, return_exceptions=True)
        async with websockets.connect(config.KALSHI_WS_HOST, additional_headers=kalshi_auth.auth_headers("GET", urlparse(config.KALSHI_WS_HOST).path)) as ws:
            await ws.send(json.dumps({"id": 1, "cmd": "subscribe", "params": {"channels": ["trade"]}})); m = json.loads(await asyncio.wait_for(ws.recv(), 15)); check("the live feed accepts the key", m.get("type") == "subscribed", m.get("type"))
    asyncio.run(whole())
    time.sleep(5); d = logger.get_portfolio_pnl(); time.sleep(3); check("the dashboard's account figures load", d["balance"] > 0 and abs(d["balance"] - sum(patient(executor.shard_balances).values())) < .02, {k: round(v, 2) for k, v in d.items() if k in ("balance", "open_positions", "realized_pnl", "total_fees")})
finally:
    for m in pick:  # leave the account as it was
        n = executor._position(m["ticker"])
        if n: positions.remove(m["ticker"]); positions.record_buy(m["ticker"], "q", "YES" if n > 0 else "NO", abs(n), .5); do(sig(m, "YES" if n > 0 else "NO", exit=True))
    left = {m["ticker"]: x for m in pick if (x := settled(lambda: executor._position(m["ticker"]), 0)[0])}; check("everything is sold again", not left, f"{left or ''} {len(sent)} orders sent, all to {DEMO}; cash ${S0[0]:.2f} -> ${cash():.2f}")
print(len(bad), "failing"); sys.exit(bool(bad))
