"""The last look before a buy, for what was still fine, or not known, when the whale's trade came in."""
from common import *
import asyncio, datetime as dt, inspect, io, time, executor, followed, logger, pipeline, positions, sports, polymarket_tracker as pt
from markets import Market; from rich.console import Console
logger.init_db(); FOL, OTHER = "0x" + "f" * 40, "0x" + "a" * 40; followed._load(); followed._addresses = {FOL}; followed._names = set(); sports._series_category.update(K="Politics", KXX="Politics"); sports.__dict__.setdefault("_series_frequency", {}).update(K="custom", KXX="custom")
def eq(got, want): return True if got == want else f"got {got}, want {want}"
def t(name):
    def run(fn):
        c = logger._conn(); [c.execute(f"delete from {x}") for x in ("trades", "positions", "pending_orders")]; [c.execute("delete from followed_bets") for _ in c.execute("select 1 from sqlite_master where name='followed_bets'")]; c.commit(); c.close(); config.DRY_RUN = True; orders.clear(); shares.clear(); buf.truncate(0); outcome[0] = None; held.clear()
        try: r = asyncio.run(fn()) if inspect.iscoroutinefunction(fn) else fn(); check(name, r is True, "" if r is True else str(r)[:400])
        except Exception as e: check(name, False, f"{type(e).__name__}: {str(e)[:300]}")
    return run
orders, shares, held, outcome, buf = [], {}, {}, [None], io.StringIO(); pipeline.console = Console(file=buf, width=250)
async def ex(s):
    """Dry-run fills, or an outcome Kalshi could give."""
    r = executor._log_and_return(s, status=outcome[0], order_id=None) if outcome[0] else executor.execute_trade(s) if config.DRY_RUN else executor._result(s, 1, "filled", None, None, "")
    orders.append((s.side, "exit" if s.is_exit else "followed" if (s.whale or {}).get("followed") else s.news_source, r["status"])); return r
pipeline.execute_trade_async = ex; pipeline.held_positions = lambda: dict(held); pipeline.fetch_quotes = lambda ts: {}
def mkt(k="K-1"): m = Market(k, "q", "", .5, .5, 0, "", True, []); m.open_interest = 1000; return m
def flow(side="YES", ago=1, k="K-1"): return {"type": "flow_signal", "market": mkt(k), "side": side, "size": 9000, "price": .4, "multiple": 1, "count": 5000, "cluster_count": 1, "traded_at": time.time() - ago}
def poly(side="YES", who=OTHER, ago=1, k="K-1"): f = who == FOL; return {"type": "poly_whale", "market": mkt(k), "side": side, "size": 9000, "score": 100, "wallet_name": "w", "poly_price": .4, "limit_price": .4, "traded_at": time.time() - ago, "followed": f, "whale": {"wallet": who, "condition": "c", "outcome": "Yes" if side == "YES" else "No", "faded": False, "followed": f, "since": time.time() - ago, "peak": 100}}
def pipe():
    p = pipeline.PipelineV4(); p.market_watcher.signal_queue, p.poly_tracker.signal_queue = asyncio.Queue(), asyncio.Queue()
    async def sh(w): return shares.get(w["wallet"], 0)
    p.poly_tracker._whale_shares = sh; p.poly_tracker._followed_seen = {FOL: time.time()}; return p
async def feed(*sigs, p=None):
    p = p or pipe(); n = len(orders); ts = [asyncio.create_task(f()) for f in (p._process_flow_signals, p._process_poly_signals, p._execute_signals)]
    for s in sigs: (p.market_watcher if s["type"] == "flow_signal" else p.poly_tracker).signal_queue.put_nowait(s); await asyncio.sleep(.06)
    [x.cancel() for x in ts]; await asyncio.gather(*ts, return_exceptions=True); return [o[:2] for o in orders[n:]]
def later(s): c = logger._conn(); c.execute("update trades set created_at=datetime(created_at, ?)", (f"-{s} seconds",)); c.commit(); c.close()
def note(side="YES", ago=600, wallet=FOL, k="K-1"): positions.note_followed(k, side, {"wallet": wallet, "condition": "c", "outcome": "Yes" if side == "YES" else "No", "since": time.time() - ago, "peak": 100})
F, P, L = "flow", "polymarket", "followed"

@t("B1 a trade that's over a minute old by the time it would be bought isn't")
async def _(): return eq([await feed(flow(ago=61)), await feed(poly(ago=300)), await feed(poly(who=FOL, ago=61)), await feed(flow(ago=50))], [[], [], [], [("YES", F)]])
@t("B2 one copy per market per 5 minutes, wherever the whales trade")
async def _():
    r = []
    for a, b in ((flow, poly), (poly, flow), (lambda: poly(who=FOL), flow), (lambda: poly(who=FOL), poly)): later(400); r.append(len(await feed(a(), b())))
    return eq(r, [1, 1, 1, 1])
@t("B3 ...also across a restart, but not after 5 minutes or in another market")
async def _(): a = await feed(flow()); b = await feed(poly()); c = await feed(poly(k="K-2")); later(301); return eq([len(x) for x in (a, b, c, await feed(poly()))], [1, 0, 1, 1])
@t("B4 followed wallets still only wait for each other")
async def _(): return eq(await feed(flow(), poly(), poly(who=FOL)), [("YES", F), ("YES", L)])
@t("B5 an order that bought nothing doesn't hold up the next whale")
async def _(): outcome[0] = "cancelled"; await feed(flow()); outcome[0] = None; return eq(await feed(poly()), [("YES", P)])
@t("B6 nobody is copied against a followed wallet that's still in, whatever became of our copy")
async def _():
    r = []; shares[FOL] = 100
    for became in ("cancelled", "error_http_400", "rejected_daily_limit"): outcome[0] = became; note(); await feed(poly(who=FOL)); outcome[0] = None; later(400); r += [await feed(flow("NO")), await feed(poly("NO"))]
    return eq(r, [[]] * 6)
@t("B7 ...nor after a dry run, whose copies the real account doesn't have")
async def _(): await feed(poly(who=FOL)); later(400); c = logger._conn(); c.execute("update positions set whales=replace(whales, '\"since\": ', '\"since\": -')"); c.commit(); c.close(); shares[FOL] = 100; config.DRY_RUN = False; return eq((positions.get("K-1"), await feed(flow("NO")), await feed(flow("YES"))), (None, [], [("YES", F)]))
@t("B8 once it's out, others can be copied; while that can't be seen, or its bet is brand new, they aren't")
async def _():
    r = []; note()
    for n in (None, 100, 1, .4, 0): shares[FOL] = n; later(400); r.append(len(await feed(flow("NO"))))
    positions.remove("K-1"); note(ago=20); shares[FOL] = 0; later(400); r.append(len(await feed(flow("NO")))); return eq(r, [0, 0, 0, 1, 1, 0])
@t("B9 the followed wallets themselves, its own side and wallets no longer followed aren't held back")
async def _():
    shares[FOL] = shares[OTHER] = 100; note(); note("NO", wallet=OTHER, k="K-2"); return eq([await feed(flow("YES")), await feed(poly("NO", who=FOL)), await feed(flow("YES", k="K-2"))], [[("YES", F)], [("NO", L)], [("YES", F)]])
@t("B10 a buy never closes contracts bought by hand")
async def _():
    config.DRY_RUN = False; held.update({"K-1": 14.0, "K-2": -5.0}); p = pipe(); await p._show_holdings()
    return eq([await feed(flow("NO"), p=p), await feed(poly("NO", who=FOL), p=p), await feed(flow("YES", k="K-2"), p=p), await feed(flow("YES"), p=p), await feed(flow("NO", k="K-2"), p=p)], [[], [], [], [("YES", F)], [("NO", F)]])
@t("B11 ...including ones bought since the start, or on top of the bot's")
async def _():
    config.DRY_RUN = False; p = pipe(); await p._show_holdings(); held.update({"K-1": 14.0, "K-3": 30.0, "K-4": 20.0}); [positions.record_buy(k, "q", "YES", 20, .4) for k in ("K-3", "K-4")]; positions.remove("K-9"); p._reconciled_at = 0; await p._check_positions(); a = [await feed(flow("NO", k=k), p=p) for k in ("K-1", "K-3", "K-4")]
    [positions.remove(k) for k in ("K-3", "K-4")]; held.clear(); held["K-5"] = 3.0; p._reconciled_at = 0; await p._check_positions(); return eq((a, await feed(flow("NO", k="K-5"), p=p)), ([[], [], [("NO", F)]], []))
@t("B12 sales aren't held up by any of this")
async def _():
    positions.record_buy("K-1", "q", "YES", 20, .4); note("NO"); shares[FOL] = 100; p = pipe(); p._queue_exit(positions.get("K-1"), "x", .7, .65); return eq(await feed(p=p, *[flow("NO", k="K-7", ago=99)]), [("YES", "exit")])

from kalshi_index import KalshiIndex
PEN = "Will Marine Le Pen win the 2027 French presidential election?"
def whale(side="BUY", outcome="Yes", wallet=FOL, ago=0): return pt.WhaleTrade(wallet=wallet, wallet_hash="h", name="x", market_title=PEN, condition_id="c", outcome=outcome, side=side, size=9000, price=.4, timestamp=int(time.time() - ago), tx_hash=str(time.time_ns()), token_id="7", end_date=dt.date(2027, 4, 19))
@t("B13 a followed wallet's bet is remembered even if it's too late, or too dear, to copy; nothing else is")
async def _():
    async def ns(*a): return False
    async def no(*a): return "too dear"
    async def lots(*a): return 1e9
    async def st(w, n=""): return pt.WalletStats(wallet=w, name=n)
    sports.polymarket_is_sports = ns; pt.get_wallet_stats = st; r = []
    for x in (whale(), whale(outcome="No"), whale(ago=200), whale(side="SELL"), whale(wallet=OTHER), whale(outcome="Up")):
        c = logger._conn(); c.execute("delete from followed_bets"); c.commit(); c.close(); k = pt.PolymarketTracker(); k.signal_queue = asyncio.Queue(); k._quote_problem, k._shares_behind = no, lots
        k.index.add_event({"event_ticker": "KXX-E", "series_ticker": "KXX", "category": "Politics", "markets": [{"ticker": "KXX-PEN", "title": PEN, "status": "active", "rules_primary": "", "last_price_dollars": "0.5", "open_time": "2026-01-01T00:00:00Z", "close_time": "2027-01-01T04:59:00Z"}]})
        await k._handle_trade(x); r.append([[w["outcome"] for w in positions.followed_against("KXX-PEN", s)] for s in ("NO", "YES")] + [k.signal_queue.qsize()])
    return eq(r, [[["Yes"], [], 0], [[], ["No"], 0], [["Yes"], [], 0]] + [[[], [], 0]] * 3)
@t("B14 a wallet that bet on both sides is remembered on both")
def _(): note("YES"); note("NO"); note("NO"); return eq([len(positions.followed_against("K-1", s)) for s in ("YES", "NO")], [1, 1])
def event(): return {"event_ticker": "KXX-E", "series_ticker": "KXX", "category": "Politics", "markets": [{"ticker": "KXX-PEN", "title": PEN, "status": "active", "rules_primary": "", "last_price_dollars": "0.5", "open_time": "2026-01-01T00:00:00Z", "close_time": "2027-01-01T04:59:00Z"}]}
def holds(outcome="Yes", price=.5, title=PEN, size=900, ago=9000, cost=300): return {"total_cost_usdc": cost, "proxy_wallet": FOL, "token_id": "7", "condition_id": "c", "current_size": size, "current_price": price, "current_value": size * price, "title": title, "outcome": outcome, "end_date": "2027-04-19", "last_event_at": int(time.time() - ago), "name": "f", "negative_risk": False}
class Web:
    """Polymarket's answers about the followed wallet: its latest trades and its positions, a page at a time."""
    def __init__(s, *pages): s.pages, s.asked, s.down = pages or ([],), [], False
    async def get(s, url, params=None, **k):
        what = "positions" if "positions" in url else "trades"; s.asked.append(what); n = int((params or {}).get("cursor") or 0); down = s.down in (True, what)
        class R:
            def raise_for_status(_):
                if down: raise RuntimeError("503")
            def json(_): return {"data": s.pages[n], "pagination": {"next_cursor": str(n + 1) if n + 1 < len(s.pages) else None}} if what == "positions" else {"data": []}
        return R()
def fresh(indexed=True):
    p = pipe(); p.poly_tracker._followed_seen = {}; shares[FOL] = 900
    if indexed: p.poly_tracker.index.add_event(event())
    return p, p.poly_tracker
def noted(): return [[w["outcome"] for w in positions.followed_against("KXX-PEN", s)] for s in ("NO", "YES")]
no, yes = (lambda: flow("NO", k="KXX-PEN")), (lambda: flow("YES", k="KXX-PEN"))
@t("B15 a followed wallet's bet from while the bot was off counts, and nobody is copied before that's been looked up")
async def _():
    p, k = fresh(); a = await feed(no(), poly("NO", k="KXX-PEN"), p=p); await k._check_followed(Web([holds()]), FOL); return eq((a, noted(), await feed(no(), p=p), await feed(yes(), p=p)), ([], [["Yes"], []], [], [("YES", F)]))
@t("B16 ...nor before Kalshi's markets are loaded, but followed wallets are copied and sales go out")
async def _():
    p, k = fresh(False); w = Web([holds("No")]); await k._check_followed(w, FOL); positions.record_buy("K-5", "q", "YES", 20, .4); p._queue_exit(positions.get("K-5"), "x", .7, .65)
    a = await feed(yes(), poly(who=FOL, k="K-6"), p=p); k.index.add_event(event()); await k._check_followed(w, FOL); return eq((sorted(a), noted(), await feed(yes(), p=p), await feed(no(), p=p)), ([("YES", "exit"), ("YES", L)], [[], ["No"]], [], [("NO", F)]))
@t("B17 it's looked up again after a gap and every hour, not at every look")
async def _():
    p, k = fresh(); w = Web([holds()]); r = []
    for gap in (0, 0, 200, 301, 0): k._followed_seen = {a: b - gap for a, b in k._followed_seen.items()}; w.asked.clear(); known = k.followed_known(); await k._check_followed(w, FOL); r.append((known, w.asked.count("positions"), k.followed_known()))
    k._holdings_at = {FOL: time.time() - 3700}; w.asked.clear(); await k._check_followed(w, FOL); return eq((r, w.asked.count("positions")), ([(False, 1, True), (True, 0, True), (False, 0, True), (False, 1, True), (True, 0, True)], 1))
@t("B18 if either can't be read, it isn't known")
async def _():
    r = []
    for down in ("trades", "positions", False):
        p, k = fresh(); w = Web([holds()]); w.down = down
        try: await k._check_followed(w, FOL)
        except RuntimeError: pass
        r.append(k.followed_known())
    return eq(r, [False, False, True])
@t("B19 every page is read; decided markets, other questions, odd outcomes and leftovers aren't noted")
async def _():
    r = []
    for pages in (([holds(price=1)],), ([holds(price=0)],), ([holds(title="Will it rain?")],), ([holds("Up")],), ([holds(size=150, cost=60)],), ([holds(size=5000, price=.01)],), ([holds(title="x")], [holds()]), ([holds(), holds("No")],)):
        c = logger._conn(); c.execute("delete from followed_bets"); c.commit(); c.close(); p, k = fresh(); await k._check_followed(Web(*pages), FOL); r.append(noted())
    return eq(r, [[[], []]] * 5 + [[["Yes"], []]] * 2 + [[["Yes"], ["No"]]])
async def slow(p, wait, ago, extra=()):
    """What goes out, and when, if Polymarket takes a while to say that a wallet is out."""
    n, t0, at = len(orders), time.time(), []; note()
    async def sh(w): await asyncio.sleep(wait); return 0
    p.poly_tracker._whale_shares = sh; keep = pipeline.execute_trade_async
    async def timed(s): at.append((s.side, s.is_exit, s.market.condition_id)); at.append(round(time.time() - t0, 1)); return await keep(s)
    pipeline.execute_trade_async = timed; ts = [asyncio.create_task(f()) for f in (p._process_flow_signals, p._execute_signals)]
    try:
        p.market_watcher.signal_queue.put_nowait(flow("NO", ago=ago)); await asyncio.sleep(.1); positions.record_buy("K-5", "q", "YES", 20, .4); p._queue_exit(positions.get("K-5"), "x", .7, .65); p.market_watcher.signal_queue.put_nowait(flow("YES", k="K-7")); [f() for f in extra]; await asyncio.sleep(wait * 2 + .5)
    finally: [x.cancel() for x in ts]; await asyncio.gather(*ts, return_exceptions=True); pipeline.execute_trade_async = keep
    return at[::2], at[1::2]
@t("B20 a slow Polymarket holds up neither sales nor other buys")
async def _(): what, when = await slow(pipe(), 1, 1); return True if what[2:] == [("NO", False, "K-1")] and sorted(what[:2]) == [("YES", False, "K-7"), ("YES", True, "K-5")] and max(when[:2]) < .5 <= when[2] else (what, when)
@t("B21 a buy that got too old while waiting isn't sent")
async def _(): what, _ = await slow(pipe(), 1, 59.3); return eq(sorted(what), [("YES", False, "K-7"), ("YES", True, "K-5")])
@t("B22 a bet that came in while waiting is asked about too")
async def _():
    p = pipe(); asked = []; what, when = await slow(p, .6, 1, [lambda: note(ago=590)]); return True if ("NO", False, "K-1") in what and when[-1] >= 1.2 else (what, when)
@t("B23 a bet that couldn't be looked up when it was made is found right after, or once it shows in the wallet's holdings")
async def _():
    p, k = fresh(); w = Web([]); await k._check_followed(w, FOL); r = []; keep = sports.polymarket_is_sports
    def later_(n):
        for d in (k._holdings_at, getattr(k, "_followed_traded", {})): d.update({a: b - n for a, b in d.items()})
    async def failed(*a): return True  # what it says when Polymarket doesn't answer
    async def look(): w.asked.clear(); await k._check_followed(w, FOL); r.append((w.asked.count("positions"), len(noted()[0])))
    sports.polymarket_is_sports = failed
    try:
        later_(40); await k._handle_trade(whale(wallet=OTHER)); await look(); await k._handle_trade(whale(wallet="0x" + "F" * 40)); await look(); await look(); w.pages = ([holds()],); later_(31); await look(); await look(); later_(31); await look()
    finally: sports.polymarket_is_sports = keep
    return eq(r, [(0, 0), (1, 0), (0, 0), (1, 1), (0, 1), (0, 1)])
print(len(bad), "failing"); sys.exit(bool(bad))
