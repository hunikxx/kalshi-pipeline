from common import *
import asyncio, time, httpx, inspect, polymarket_tracker as pt, logger
logger.init_db()
def eq(got, want): return True if got == want else f"got {got}, want {want}"
def t(name):
    def run(fn):
        try: r = asyncio.run(fn()) if inspect.iscoroutinefunction(fn) else fn(); check(name, r is True, "" if r is True else str(r)[:260])
        except Exception as e: check(name, False, f"{type(e).__name__}: {str(e)[:200]}")
    return run
feed = []
class C:
    def __init__(s, *a, **k): pass
    async def __aenter__(s): return s
    async def __aexit__(s, *a): pass
    async def get(s, *a, **k):
        class R:
            def raise_for_status(s): pass
            def json(s): return {"data": list(feed)}
        return R()
def row(i): return {"transaction_hash": f"x{i}", "proxy_wallet": "0xw", "price": .5, "size": 20000, "timestamp": int(time.time()), "title": "q", "condition_id": "c", "outcome": "Yes", "side": "BUY", "token_id": "1"}
@t("P1 the newest Polymarket trades are remembered, the oldest forgotten")
async def _():
    keep = pt.httpx.AsyncClient; pt.httpx.AsyncClient = C
    try:
        k = pt.PolymarketTracker(); k._primed = True; feed[:] = [row(i) for i in range(10050)]; a = len(await k._fetch_trades()); feed[:] = [row(i) for i in range(6000, 10050)]; b = len(await k._fetch_trades()); feed[:] = [row(0)]; c = len(await k._fetch_trades())
    finally: pt.httpx.AsyncClient = keep
    return eq((a, b, c), (10050, 0, 1))

import datetime as dt, sports, pipeline, json; from kalshi_index import KalshiIndex; from markets import Market
sports._series_category.update({"KXX": "Politics"})
sports.__dict__.setdefault("_series_frequency", {}).update(dict.fromkeys(("P", "Q", "S", "N", "KXX", "KXTIME", "KXNBAGAME"), "custom"))
async def ns(*a): return False
sports.polymarket_is_sports = ns
def ev(tk, title, rules=""): return {"event_ticker": tk + "-E", "series_ticker": "KXX", "category": "Politics", "markets": [{"ticker": tk, "title": title, "status": "active", "rules_primary": rules, "last_price_dollars": "0.5", "open_time": "2026-01-01T00:00:00Z", "close_time": "2027-01-01T04:59:00Z"}]}
XI = "Will Li Xi become the next leader of the Chinese Communist Party (CCP) before Jan 1, 2027?"; PEN = "Will Marine Le Pen win the 2027 French presidential election?"
def whale(title=PEN, side="BUY", outcome="Yes", price=.40, wallet="0xw"): return pt.WhaleTrade(wallet=wallet, wallet_hash="h", name="x", market_title=title, condition_id="c", outcome=outcome, side=side, size=9000, price=price, timestamp=int(time.time()), tx_hash=str(time.time_ns()), token_id="7", end_date=dt.date(2027, 4, 19))
def loose(q): return Market(condition_id=q[0], question=q[1], category="", yes_price=.5, no_price=.5, volume=0, end_date="", active=True, tokens=[])
async def run(tr_, bids=None, before=None, tier=None, date=True, k=None):
    """bids: best (yes, no) bids on Kalshi; before: the traded token's price before the whale."""
    k = k or pt.PolymarketTracker(min_trade_usd=5000); k.signal_queue = asyncio.Queue(); k._detect_sector = lambda q: "politics"; k._score_alert = lambda *a: 60; k.kalshi_markets = [loose(("KXX-LI", XI)), loose(("KXX-PEN", PEN))]
    k.index.add_event(ev("KXX-LI", XI)); k.index.add_event(ev("KXX-PEN", PEN))
    async def st(w, n=""): return pt.WalletStats(wallet=w, name=n, wins=2, losses=20, method=2) if tier == "fade" else pt.WalletStats(wallet=w, name=n)
    async def sb(*a): return 1e9
    pt.get_wallet_stats, k._shares_behind = st, sb; keep = pt.httpx.AsyncClient
    class C2(C):
        async def get(s, u, **kw):
            class R:
                status_code = 200
                def raise_for_status(s): pass
                def json(s): return {"orderbook_fp": {"yes_dollars": [[f"{bids[0]}", "9"]], "no_dollars": [[f"{bids[1]}", "9"]]}} if "orderbook" in u else {"data": [{"price": before}] if before else []}
            if bids is None: raise httpx.ConnectError("x")
            return R()
    if not date:
        tr_.end_date = None
        async def boom(tok): raise RuntimeError("gamma down")
        k._token_market = boom
    pt.httpx.AsyncClient = C2
    try: await k._handle_trade(tr_)
    finally: pt.httpx.AsyncClient = keep
    return [(s["market"].condition_id, s["side"], round(s["limit_price"], 3)) for s in [k.signal_queue.get_nowait() for _ in range(k.signal_queue.qsize())]]
near = (.39, .59)   # asks: YES .41, NO .61
@t("P2 a whale's market that only sounds like a Kalshi one isn't copied")
async def _(): return eq(await run(whale("Will Xi Jinping become the next leader of the Chinese Communist Party before Jan 1, 2027?"), near), [])
@t("P3 any whale's exact counterpart is copied, on the whale's side at its price")
async def _(): return eq((await run(whale(), near), await run(whale(outcome="No", price=.60), near), await run(whale(side="SELL"), near)), ([("KXX-PEN", "YES", .4)], [("KXX-PEN", "NO", .6)], [("KXX-PEN", "NO", .6)]))
@t("P4 not copied when the two sites already disagreed before the whale; copied when Kalshi is just slow")
async def _(): return eq((await run(whale(), (.10, .85), .40), await run(whale(), (.10, .85), .15)), ([], [("KXX-PEN", "YES", .4)]))
@t("P5 same for a whale selling Yes, on NO's prices")
async def _(): return eq((await run(whale(side="SELL"), (.75, .10), .40), await run(whale(side="SELL"), (.75, .10), .78)), ([], [("KXX-PEN", "NO", .6)]))
@t("P6 betting against a losing whale checks the side the bot buys")
async def _(): return eq((await run(whale(), near, tier="fade"), await run(whale(), (.75, .10), .40, tier="fade"), await run(whale(), (.10, .85), .40, tier="fade")), ([("KXX-PEN", "NO", .6)], [], [("KXX-PEN", "NO", .6)]))
@t("P6b outcomes named 0 and 1 are Yes and No")
async def _(): return eq((await run(whale(outcome="0"), (.10, .85), .15), await run(whale(outcome="1", price=.60), (.85, .10), .15), await run(whale(outcome="1", price=.60), (.75, .10), .60)), ([("KXX-PEN", "YES", .4)], [("KXX-PEN", "NO", .6)], []))
@t("P7 no quote or no end date, no copy")
async def _(): return eq((await run(whale(), None), await run(whale(), near, date=False)), ([], []))
FOL = "0x458af96ee6b79565c40516940a9f4f9d6f9643f1"; import positions, executor, logger; from edge import Signal
@t("P9 one copy per market every 5 minutes")
async def _(): k = pt.PolymarketTracker(min_trade_usd=5000); return eq([len(await run(whale(wallet=w), near, k=k)) for w in ("0xa", "0xb")], [1, 0])
@t("P10 a followed wallet isn't held up by someone else's trade, only by another followed one's")
async def _():
    r = []
    for seq in (("0xa", FOL), (FOL, "0xa"), (FOL, FOL), ("0xa", FOL, "0xb", FOL)): k = pt.PolymarketTracker(min_trade_usd=5000); r.append([len(await run(whale(wallet=w), near, k=k)) for w in seq])
    return eq(r, [[1, 1], [1, 0], [1, 0], [1, 1, 0, 0]])
@t("P11 a match whose Kalshi series is sports isn't copied")
async def _():
    sports._series_category["KXX"] = "Sports"
    try: return eq(await run(whale(), near), [])
    finally: sports._series_category["KXX"] = "Politics"
def W_(wallet, side="Yes", **k): return {"wallet": wallet, "condition": "c", "outcome": side, "faded": False, "since": 1, "peak": 100, "followed": wallet == FOL, **k}
def buy(side, whale=None): return executor.execute_trade(Signal(market=loose(("G", "q")), claude_score=.1, market_price=.5, edge=.1, side=side, bet_amount=10, reasoning="", headlines="", limit_price=.5, whale=whale))["status"]
def held(): p = positions.get("G"); return p and (p.side, p.count, len(p.whales))
@t("P12 only a followed wallet can be behind a buy that undoes its copy or another's")
def _():
    r = []
    for first, then, side in ((FOL, None, "NO"), (FOL, "0xa", "NO"), (FOL, FOL, "NO"), (FOL, "0xa", "YES"), (FOL, None, "YES"), ("0xa", None, "NO"), (None, "0xa", "NO")):
        positions.remove("G"); buy("YES", first and W_(first)); r.append((buy(side, then and W_(then)), held()))
    return eq(r, [("skipped_followed", ("YES", 18, 1)), ("skipped_followed", ("YES", 18, 1)), ("dry_run", None), ("dry_run", ("YES", 36, 2)), ("dry_run", ("YES", 36, 1)), ("dry_run", None), ("dry_run", None)])
@t("P13 skipped buys don't count toward the daily limit, or restart a waiting sale")
def _():
    a = logger.get_daily_pnl(); positions.remove("G"); buy("YES", W_(FOL)); b = logger.get_daily_pnl(); logger.log_trade(**{**{k: "" for k in ("market_question", "headlines", "reasoning")}, "market_id": "G", "claude_score": 0, "market_price": 0, "edge": 0, "side": "SELL_YES", "amount_usd": 0, "status": "low_bid"}); buy("NO"); return eq((logger.get_daily_pnl() == b, logger.last_sale_status("G")), (True, "low_bid"))
@t("P14 with a followed wallet behind a position, only followed wallets' trades close it")
def _():
    r = []; k = pt.PolymarketTracker()
    def out(w): x = whale(side="SELL", wallet=w); return len(k._check_exit_reversal(x))
    for whales in ((FOL, "0xa"), ("0xa", FOL), ("0xa", "0xb")):
        positions.remove("G"); [buy("YES", W_(w)) for w in whales]; r.append([out(w) for w in (FOL, "0xa", "0xb")])
    return eq(r, [[1, 0, 0], [1, 0, 0], [0, 1, 1]])
@t("P15 the same goes for wallets that left unseen")
async def _():
    r = []
    for whales, gone in ((("0xa", FOL), "0xa"), (("0xa", FOL), FOL), (("0xa", "0xb"), "0xa")):
        for how in ("left", "turned"):
            positions.remove("G"); [buy("YES", W_(w)) for w in whales]
            with positions._db() as c: c.execute("UPDATE positions SET filled_at = 0")
            k = pt.PolymarketTracker(); k._last_bets = {(gone, "c"): whale(side="SELL", wallet=gone)} if how == "turned" else {}
            async def left(pos, w): return how == "left" and w["wallet"] == gone
            k._whale_left = left; await k.check_whales_left(); r.append(positions.get("G").exit_reason)
    return eq(r, ["", "", "whale left", "reversal", "whale left", "reversal"])
@t("P16 the signal says whether the wallet is followed")
async def _():
    r = []
    for w in (FOL, "0xa"): k = pt.PolymarketTracker(min_trade_usd=5000); keep = k.signal_queue; await run(whale(wallet=w), near, k=k); r.append(k)
    out = []
    for w in (FOL, "0xa"):
        k = pt.PolymarketTracker(min_trade_usd=5000); put = []
        class Q(asyncio.Queue):
            def put_nowait(s, x): put.append(x["whale"]["followed"]); super().put_nowait(x)
        keepQ = asyncio.Queue; asyncio.Queue = Q
        try: await run(whale(wallet=w), near, k=k)
        finally: asyncio.Queue = keepQ
        out += put
    return eq(out, [True, False])
@t("P17 a followed copy bought while a stranger's holdings are being checked isn't sold when the stranger turns out to be gone")
async def _():
    r = []
    for first in ("0xa", FOL):
        positions.remove("G"); buy("YES", W_(first))
        with positions._db() as c: c.execute("UPDATE positions SET filled_at = 0")
        k = pt.PolymarketTracker()
        async def shares(w): await asyncio.sleep(.05); return 0
        k._whale_shares = shares; job = asyncio.create_task(k.check_whales_left()); await asyncio.sleep(.02); buy("YES", W_(FOL)) if first != FOL else None; await job; r.append(positions.get("G").exit_reason)
    return eq(r, ["", "whale left"])
@t("P18 a followed wallet joining calls off an exit only strangers asked for")
def _():
    r = []
    for first, then in (("0xa", FOL), ("0xa", "0xb"), (FOL, FOL)):
        positions.remove("G"); buy("YES", W_(first)); positions.request_exit("G", "reversal"); positions.record_buy("G", "q", "YES", 5, .5, W_(then)); r.append(positions.get("G").exit_reason)
    return eq(r, ["", "reversal", "reversal"])
@t("P19 an exit already queued isn't carried out once it's called off; take-profits and wanted exits are")
async def _():
    r = []; keep = pipeline.execute_trade_async
    async def ex(sig_): r.append(sig_.limit_price or "exit"); return {"status": "dry_run", "side": "SELL_YES", "amount": 1, "market": "q", "edge": 0}
    pipeline.execute_trade_async = ex
    try:
        for reason, joins, floor in (("reversal", True, 0), ("reversal", False, 0), ("", False, .8)):
            positions.remove("G"); buy("YES", W_("0xa")); positions.request_exit("G", reason) if reason else None; q = pipeline.PipelineV4(); q.signal_queue = asyncio.Queue(); q._queue_exit(positions.get("G"), reason or "target", floor=floor)
            if joins: positions.record_buy("G", "q", "YES", 5, .5, W_(FOL))
            k = asyncio.create_task(q._execute_signals()); await asyncio.sleep(.05); k.cancel(); r.append(len(q._exiting))
    finally: pipeline.execute_trade_async = keep
    return eq(r, [0, "exit", 0, .8, 0])
@t("P20 a followed wallet that flips sides in two quick buys: the new copy isn't sold")
async def _():
    k = pt.PolymarketTracker(min_trade_usd=5000); positions.remove("G"); buy("YES", W_(FOL)); n_ = []
    async def behind(*a): n_.append(1); positions.remove("G"); buy("NO", W_(FOL, "No")) ; return 1e9
    k.signal_queue = asyncio.Queue(); k._detect_sector = lambda q: "politics"; k._shares_behind = behind
    async def none(*a): return None
    k._exact_match = none; await k._handle_trade(whale(wallet=FOL, outcome="No", price=.6)); a = positions.get("G").exit_reason
    positions.remove("G"); buy("YES", W_(FOL))
    async def behind2(*a): return 1e9
    k._shares_behind = behind2; await k._handle_trade(whale(wallet=FOL, outcome="No", price=.6)); return eq((a, positions.get("G").exit_reason, n_), ("", "reversal", [1]))
@t("P21 a whale's market is taken whatever its title says, sports excepted")
async def _():
    det = pt.PolymarketTracker._detect_sector; r = []
    for q in ("Will Nicolas Maduro be the leader of Venezuela end of 2026?", PEN):
        k = pt.PolymarketTracker(min_trade_usd=5000); k._score_alert = lambda *a: 60; seen = []
        async def em(t_): seen.append(t_.market_title)
        async def st(w, n=""): return pt.WalletStats(wallet=w, name=n)
        pt.get_wallet_stats = st; k._exact_match = em; SENT.clear(); await k._handle_trade(whale(q)); await asyncio.sleep(0); a = len(SENT)
        async def yes(*a): return True
        sports.polymarket_is_sports = yes
        try: await k._handle_trade(whale(q))
        finally: sports.polymarket_is_sports = ns
        await asyncio.sleep(0); r.append((len(seen), a, len(SENT)))
    return eq((det("Will Nicolas Maduro be the leader of Venezuela end of 2026?"), r), (None, [(1, 1, 1)] * 2))
@t("P22 a whale's trade matching a short Kalshi market isn't copied; a followed wallet's is")
async def _():
    keep = getattr(sports, "kalshi_is_short", None); sports.kalshi_is_short = lambda *a: True
    try: return eq((await run(whale(), near), len(await run(whale(wallet=FOL), near))), ([], 1))
    finally: sports.kalshi_is_short = keep
@t("P8 Polymarket tracking doesn't wait for Kalshi's market list")
async def _():
    p = pipeline.PipelineV4(); started = []
    async def r(): started.append(1); await asyncio.sleep(9)
    async def idle(*a, **k): await asyncio.sleep(9)
    p.poly_tracker.run = r
    for n in ("_process_flow_signals", "_process_poly_signals", "_refresh_index", "_execute_signals", "_manage_positions", "_watch_whales", "_status_printer", "_show_holdings"): setattr(p, n, idle)
    async def now_(): pass
    p._show_holdings = now_; p.market_watcher.run = idle; p.poly_tracker.watch_chain = idle; pipeline.edgar_shadow.run = idle; k = asyncio.create_task(p.run()); await asyncio.sleep(.2); k.cancel(); return eq(started, [1])
print(f"{len(bad)} failing"); sys.exit(bool(bad))
