from common import *
import importlib; importlib.reload(executor)          # common stubs orders; this suite stubs the network instead
import asyncio, time, json, inspect, datetime as dt, httpx, logger, sports, pipeline, polymarket_tracker as pt, market_watcher as mw
import sports; sports.__dict__.setdefault("_series_frequency", {}).update(dict.fromkeys(("P", "Q", "S", "N", "KXX", "KXTIME", "KXNBAGAME"), "custom"))
from edge import Signal; from markets import Market
try: import positions
except ImportError: positions = None
def t(name):
    def run(fn):
        try:
            if positions: 
                c = logger._conn(); [c.execute(f"DELETE FROM {x[0]}") for x in c.execute("SELECT name FROM sqlite_master WHERE name IN ('positions', 'pending_orders', 'trades')").fetchall()]; c.commit(); c.close()
            config.DRY_RUN = False; net.clear(); net.update(pos={}, bids={}, frac=1); posts.clear()
            r = fn(); r = asyncio.run(r) if inspect.isawaitable(r) else r
            check(name, r is True or r is None, "" if r in (True, None) else str(r)[:230])
        except Exception as e: check(name, False, f"{type(e).__name__}: {str(e)[:160]}")
    return run
def eq(got, want): return True if got == want else f"got {got}, want {want}"
class R:
    def __init__(s, c, d): s.status_code, s.d, s.text = c, d, json.dumps(d)
    def json(s): return s.d
    def raise_for_status(s):
        if s.status_code >= 400: raise httpx.HTTPStatusError("e", request=httpx.Request("POST", "https://x"), response=s)
net, posts = {}, []
def post(u, headers=None, json=None, timeout=None):
    posts.append(json)
    if net.get("err"): return R(net["err"], {"message": "no"})
    n = float(json["count"]) * net["frac"]; return R(201, {"order_id": "o", "fill_count": str(n), "average_fill_price": json["price"], "average_fee_paid": "0.01"})
def get(u, headers=None, params=None, timeout=None):
    p = params or {}
    if "positions" in u: return R(200, {"market_positions": [{"ticker": k, "position_fp": str(v)} for k, v in net["pos"].items() if p.get("ticker") in (None, k)], "cursor": ""})
    if "orderbook" in u: return R(200, {"orderbook_fp": net["bids"].get(u.split("/markets/")[1].split("/")[0], {})})
    if u.endswith("/orders"):
        if net.get("orders_down"): raise httpx.ReadTimeout("x")
        return R(200, {"orders": net.get("orders", [])})
    raise AssertionError(u)
executor.kalshi_http = type("H", (), {"post": staticmethod(post), "get": staticmethod(get)})
executor.sign_request = lambda *a: {}; executor.time = type("T", (), {"time": staticmethod(time.time), "sleep": staticmethod(lambda s: None)})
M = lambda k="T": Market(k, "q", "", .4, .6, 0, "", True, [])
W = {"wallet": "0xw", "condition": "c", "outcome": "Yes", "peak": 100, "faded": False, "since": 0}
def sig(side="YES", price=.40, exit=False, bet=50, k="T", whale=None): return Signal(market=M(k), claude_score=0, market_price=.4, edge=.1, side=side, bet_amount=bet, reasoning="EXIT: x" if exit else "r", headlines="", limit_price=price, is_exit=exit, classification="exit" if exit else "", **({"whale": whale} if whale else {}))
buy = lambda **k: executor.execute_trade(sig(**k)); sell = lambda **k: executor.execute_trade(sig(exit=True, **k))
row = lambda k="T": (lambda p: p and (p.side, p.count, round(p.entry_price, 4)))(positions.get(k))
def age(sec=120, k="T"): c = logger._conn(); c.execute("UPDATE positions SET filled_at = filled_at - ? WHERE ticker = ?", (sec, k)); c.commit(); c.close()

begin = lambda i, k, n, exit=False: positions.begin_order(i, k, "q", "YES", n, exit, None, executor._trade_row(sig(k=k, exit=exit)))
finish = lambda i, n, price: positions.finish_order(i, n, price, "filled", n * price, "o", "")
# --- recorded on fill, with the real size ---
@t("fill records the contracts and price actually bought")
def _(): net["frac"] = .5; buy(whale=W); return eq(row(), ("YES", 58.0, .43))
@t("NO fill records the NO side's price, not YES's")
def _(): buy(side="NO", price=.60); return eq(row(), ("NO", 79.0, .63))
@t("an order that doesn't fill leaves no position")
def _(): net["frac"] = 0; buy(); return eq(row(), None)
@t("a rejected order leaves no position")
def _(): net["err"] = 400; buy(); return eq(row(), None)
@t("second buy adds up at the average cost")
def _(): buy(price=.40, bet=43); buy(price=.60, bet=63); return eq(row(), ("YES", 200.0, .53))
@t("buying the other side nets off, as on Kalshi")
def _(): buy(price=.40, bet=43); buy(side="NO", price=.60, bet=38); return eq(row(), ("YES", 40.0, .43))
# --- exits ---
@t("filled exit removes the position and sells only what the bot bought")
def _():
    buy(); net["pos"] = {"T": 500}; net["bids"] = {"T": {"yes_dollars": [["0.7000", "900"]]}}; posts.clear(); r = sell()
    return eq((r["status"], posts[0]["side"], float(posts[0]["count"]), row()), ("filled", "ask", 116.0, None))
@t("exit that fails keeps the position")
def _(): buy(); net["pos"] = {"T": 116}; r = sell(); return eq((r["status"], row()), ("no_bids", ("YES", 116.0, .43)))
@t("partial exit keeps the rest")
def _(): buy(); net.update(pos={"T": 116}, bids={"T": {"yes_dollars": [["0.7", "9"]]}}, frac=.25); sell(); return eq(row(), ("YES", 87.0, .43))
@t("exit never sells below its floor")
def _(): buy(); net.update(pos={"T": 116}, bids={"T": {"yes_dollars": [["0.70", "9"]]}}); posts.clear(); sell(price=.727); return eq(posts[0]["price"], "0.73")
@t("a position Kalshi doesn't show yet isn't forgotten; an old one is")
def _(): buy(); a = sell()["status"]; b = row(); age(); sell(); return eq((a, b, row()), ("no_position", ("YES", 116.0, .43), None))
@t("exit on a market the bot has no position in sells nothing (yours by hand)")
def _(): net.update(pos={"T": 50}, bids={"T": {"yes_dollars": [["0.7", "9"]]}}); r = sell(); return eq((r["status"], posts), ("no_position", []))
# --- daily limit ---
@t("exits go through after the daily limit is used up; buys don't")
def _():
    config.DAILY_LOSS_LIMIT_USD = 60; buy(); net["pos"] = {"T": 116}; net["bids"] = {"T": {"yes_dollars": [["0.7", "9"]]}}
    r = (buy(k="U")["status"], sell()["status"]); config.DAILY_LOSS_LIMIT_USD = 1e6; return eq(r, ("rejected_daily_limit", "filled"))
@t("money from sales doesn't use up the daily limit")
def _(): buy(); s = abs(logger.get_daily_pnl()); net["pos"] = {"T": 116}; net["bids"] = {"T": {"yes_dollars": [["0.7", "9"]]}}; sell(); return eq(abs(logger.get_daily_pnl()), s)
# --- restart / reconcile / dry run ---
@t("positions survive a restart, with the whale behind them")
def _(): buy(whale=W); importlib.reload(positions); p = positions.all_open(); return eq((len(p), p[0].whales), (1, [W]))
@t("reconcile follows sales made by hand but never takes on contracts bought by hand")
def _(): buy(); buy(k="U"); age(); age(k="U"); positions.reconcile({"T": 30, "U": 900, "Z": 5}); return eq((row(), row("U"), row("Z")), (("YES", 30.0, .43), ("YES", 116.0, .43), None))
@t("dry-run positions are tracked apart from real ones")
def _():
    config.DRY_RUN = True; buy(); a = row(); config.DRY_RUN = False; b = row(); config.DRY_RUN = True; net["bids"] = {"T": {"yes_dollars": [["0.7", "9"]]}}; sell()
    return eq((a, b, row(), posts), (("YES", 116.0, .43), None, None, []))
# --- take-profit ---
def pipe(quotes):
    p = pipeline.PipelineV4(); p.signal_queue = asyncio.Queue(); p.poly_tracker.signal_queue = asyncio.Queue(); net["quotes"] = quotes
    pipeline.fetch_quotes = lambda ts: {k: v for k, v in quotes.items() if k in ts}; pipeline.held_positions = lambda: net["pos"]; return p
Q = lambda y=0, n=0, res="": {"yes_bid_dollars": f"{y:.4f}", "no_bid_dollars": f"{n:.4f}", "result": res}
drain = lambda p: [p.signal_queue.get_nowait() for _ in range(p.signal_queue.qsize())]
@t("take-profit at +69% of what was paid, on the bid, for YES")
async def _():
    buy(price=.40); net["pos"] = {"T": 116}; r = []
    for bid in (.72, .73): p = pipe({"T": Q(y=bid)}); await p._check_positions(); r.append(len(drain(p)))
    return eq(r, [0, 1])
@t("take-profit for NO uses NO's cost and NO's bid")
async def _():
    buy(side="NO", price=.30); net["pos"] = {"T": -999}; r = []
    for q in (Q(y=.9, n=.55), Q(y=.4, n=.56)): p = pipe({"T": q}); await p._check_positions(); r.append(len(drain(p)))
    return eq(r, [0, 1])
@t("one exit order at a time per market; a failed one is retried later, not at once")
async def _():
    buy(); net["pos"] = {"T": 116}; p = pipe({"T": Q(y=.9)}); await p._check_positions(); await p._check_positions(); s = drain(p)
    p.signal_queue.put_nowait(s[0]); task = asyncio.create_task(p._execute_signals()); await asyncio.sleep(.3); task.cancel()   # no bids -> fails
    await p._check_positions(); soon = len(drain(p)); p._exit_retry = {k: (0, 30) for k in p._exit_retry}; await p._check_positions()
    return eq((len(s), soon, len(drain(p))), (1, 0, 1))
@t("a requested exit is retried after a restart even if the price is low")
async def _(): buy(); net["pos"] = {"T": 116}; positions.request_exit("T", "reversal"); p = pipe({"T": Q(y=.1)}); await p._check_positions(); s = drain(p); return eq([(x.is_exit, "reversal" in x.reasoning) for x in s], [(True, True)])
@t("a pending exit still goes out when quotes can't be read")
async def _():
    buy(); net["pos"] = {"T": 116}; positions.request_exit("T", "reversal"); p = pipe({})
    def boom(ts): raise httpx.ConnectError("x")
    pipeline.fetch_quotes = boom; await p._check_positions(); return eq(len(drain(p)), 1)
@t("settled market: position dropped, nothing sold")
async def _(): buy(); net["pos"] = {"T": 116}; p = pipe({"T": Q(res="yes")}); await p._check_positions(); return eq((row(), len(drain(p))), (None, 0))
# --- whale reversal ---
async def ns(*a): return False
sports.polymarket_is_sports = ns
FOL = "0x458af96ee6b79565c40516940a9f4f9d6f9643f1"
def trade(side="BUY", outcome="Yes", usd=6000, wallet="0xw", cond="c"): return pt.WhaleTrade(wallet=wallet, wallet_hash="h", name="x", market_title="q", condition_id=cond, outcome=outcome, side=side, size=usd, price=.4, timestamp=int(time.time()), tx_hash=str(time.time_ns()), token_id="1", end_date=dt.date(2026, 12, 31))
async def react(tr_, sold=False, match=False, behind=1e9):
    k = pt.PolymarketTracker(min_trade_usd=5000); k.signal_queue = asyncio.Queue(); k._detect_sector = lambda q: "politics"; k._score_alert = lambda *a: 60; pt.POSITION_LAG_SECONDS = 0
    async def st(w, n=""): return pt.WalletStats(wallet=w, name=n)
    async def ms(*a, **k): return sold
    async def em(*a): return M("N") if match else None
    async def nq(*a): return None
    async def sb(*a): return behind
    k._shares_behind = sb
    pt.get_wallet_stats, k._whale_left, k._exact_match, k._quote_problem = st, ms, em, nq; pass
    sports._series_category["N"] = "Politics"; await k._handle_trade(tr_); await asyncio.sleep(.05); return [(s["type"], s.get("side")) for s in [k.signal_queue.get_nowait() for _ in range(k.signal_queue.qsize())]]
@t("copied whale turning around exits")
async def _(): buy(whale=W); return eq((await react(trade("SELL")), positions.get("T").exit_reason), ([("poly_exit", None)], "reversal"))
@t("copied whale buying more doesn't exit")
async def _(): buy(whale=W); return eq(await react(trade("BUY")), [])
F = {**W, "faded": True}
@t("faded whale doubling down doesn't exit")
async def _(): buy(side="NO", price=.6, whale=F); return eq(await react(trade("BUY")), [])
@t("faded whale turning around exits")
async def _(): buy(side="NO", price=.6, whale=F); return eq(await react(trade("SELL")), [("poly_exit", None)])
@t("someone else's trade, or another market, doesn't exit")
async def _(): buy(whale=W); return eq((await react(trade("SELL", wallet="0xz")), await react(trade("SELL", cond="d"))), ([], []))
FW = {**W, "wallet": FOL}
@t("followed wallet's $5K+ sale never opens the opposite bet")
async def _(): return eq(await react(trade("SELL", wallet=FOL, usd=9000), match=True), [])
@t("followed wallet's $5K+ trim keeps our copy; selling most of it closes it")
async def _(): buy(whale=FW); a = await react(trade("SELL", wallet=FOL, usd=9000)); b = await react(trade("SELL", wallet=FOL, usd=9000), sold=True); return eq((a, b), ([], [("poly_exit", None)]))
@t("other whales' $5K+ sales still signal the opposite side")
async def _(): return eq(await react(trade("SELL"), match=True), [("poly_whale", "NO")])
@t("signalling alone records no position; the whale travels with the signal")
async def _():
    r = await react(trade("BUY"), match=True); a = positions.all_open(); p = pipe({}); k = p.poly_tracker
    k.signal_queue.put_nowait({"type": "poly_whale", "market": M("N"), "side": "YES", "size": 1, "score": 60, "limit_price": .4, "whale": W, "traded_at": time.time()}); task = asyncio.create_task(p._process_poly_signals()); s = await asyncio.wait_for(p.signal_queue.get(), 2); task.cancel()
    return eq((r, a, s.whale), ([("poly_whale", "YES")], [], W))
@t("whale that left while the bot was off triggers the exit at startup")
async def _():
    buy(whale=W); buy(k="U", whale={**W, "wallet": "0xstay"}); age(); age(k="U"); p = pipe({}); 
    async def ms(pos, w): return w["wallet"] == "0xw"
    p.poly_tracker._whale_left = ms; await p.poly_tracker.check_whales_left(); return eq([positions.get(k).exit_reason for k in "TU"], ["whale left", ""])
# --- live market list, dashboard numbers ---
@t("tracker sees refreshed markets, not the startup list")
async def _():
    w = mw.MarketWatcher(); sports.refresh_kalshi_series = lambda: None; mw.fetch_active_markets = lambda limit: [M("A")]; await w.refresh_markets(); view = w.all_markets
    mw.fetch_active_markets = lambda limit: [M("B")]; await w.refresh_markets(); return eq([m.condition_id for m in view], ["B"])
@t("dashboard P/L reads Kalshi's current field names")
def _():
    import kalshi_auth; real = httpx.get; kalshi_auth.sign_request = lambda *a: {}
    httpx.get = lambda u, **k: R(200, {"balance": 1000, "portfolio_value_dollars": "7.0000"} if "balance" in u else {"market_positions": [{"ticker": "T", "position_fp": "10.00", "market_exposure_dollars": "4.0000", "fees_paid_dollars": "0.10", "realized_pnl_dollars": "1.50", "total_traded_dollars": "9.0000"}, {"ticker": "U", "position_fp": "0.00", "market_exposure_dollars": "0.0000", "fees_paid_dollars": "0.20", "realized_pnl_dollars": "-0.50", "total_traded_dollars": "3.0000"}], "cursor": ""})
    logger._pnl_cache.update(data=None, ts=0); d = logger.get_portfolio_pnl(); httpx.get = real
    return eq([round(d[k], 2) for k in ("balance", "open_positions", "total_invested", "total_market_value", "unrealized_pnl", "realized_pnl", "total_balance")], [10, 1, 4, 7, 3, .7, 17])

# ================= findings from the review =================
def poly(rows):
    """Polymarket positions: rows = {status or None: [row]}, or an exception."""
    def h(req):
        if isinstance(rows, Exception): raise rows
        if callable(rows): return httpx.Response(200, json={"data": rows().get(req.url.params.get("status"), [])})
        if "activity" in req.url.path: return httpx.Response(200, json={"data": rows.get("conv", []) if req.url.params["type"] == "CONVERSION" and req.url.params["event_id"] == "e" else []})
        return httpx.Response(200, json={"data": rows.get(req.url.params.get("status"), [])})
    real = httpx.AsyncClient; pt.httpx = type("H", (), {**{k: getattr(httpx, k) for k in dir(httpx) if not k.startswith("__")}, "AsyncClient": staticmethod(lambda **k: real(transport=httpx.MockTransport(h), **k))})
held_ = lambda n, total=53000, price=.4, st=None: {st: [{"outcome": "Yes", "current_size": n, "total_size": total, "current_price": price, "status": st or "OPEN", "negative_risk": False, "event_id": "e", "last_event_at": 0}]}
async def left(*readings, peak=285):
    buy(whale={**W, "peak": peak}); age(); k = pt.PolymarketTracker(); out = []
    for x in readings:
        poly(x); await k.check_whales_left(); out.append(positions.get("T").exit_reason)
    return out
@t("R1 past trading in and out isn't leaving; selling half of what it held since our copy is")
async def _(): return eq(await left(held_(1300), held_(700), held_(600)), ["", "", "whale left"])
@t("R1 the copied trade itself counts, even if all is sold before the first look")
async def _(): return eq(await left(held_(0, st="CLOSED")), ["whale left"])
@t("market resolved and shares redeemed isn't leaving")
async def _(): return eq((await left(held_(0, price=1.0, st="CLOSED"))), [""])
@t("market lost and closed isn't leaving either; nor is no answer")
async def _(): return eq(await left(held_(0, price=0.0, st="CLOSED"), {}, httpx.ConnectError("x")), ["", "", ""])
@t("a just-copied whale isn't judged on data that may be old")
async def _(): buy(whale=W); poly(held_(1)); k = pt.PolymarketTracker(); await k.check_whales_left(); return eq(positions.get("T").exit_reason, "")
@t("whale buying again raises the bar, without a duplicate entry")
def _(): buy(whale=W); buy(whale={**W, "peak": 900}); buy(whale={**W, "peak": 50}); return eq(positions.get("T").whales, [{**W, "peak": 900}])
@t("R2 whales are re-checked while running, and an error doesn't stop it")
async def _():
    p = pipe({}); n = []
    async def c(): n.append(1); raise RuntimeError if len(n) == 1 else asyncio.CancelledError if len(n) > 3 else None or ValueError
    pipeline.WHALE_CHECK_SECONDS = 0; p.poly_tracker.check_whales_left = c
    try: await asyncio.wait_for(p._watch_whales(), 2)
    except asyncio.CancelledError: pass
    return eq(len(n), 4)
@t("R3 exit queued for YES sells nothing once the position is NO")
def _(): buy(side="NO", price=.6); net.update(pos={"T": -79}, bids={"T": {"no_dollars": [["0.7", "99"]]}}); posts.clear(); r = sell(side="YES"); return eq((r["status"], posts), ("no_position", []))
@t("R3 a finished buy doesn't clear the mark of an exit on its way")
async def _():
    p = pipe({}); p._exiting.add("T"); p.signal_queue.put_nowait(sig()); task = asyncio.create_task(p._execute_signals()); await asyncio.sleep(.3); task.cancel(); return eq(p._exiting, {"T"})
@t("R3 take-profit uses the target at the moment of sale")
def _(): buy(price=.27, bet=3); buy(price=.49, bet=46.8); net.update(pos={"T": 100}, bids={"T": {"yes_dollars": [["0.51", "99"]]}}); posts.clear(); sell(price=.507); return eq(posts[0]["price"], "0.85")
@t("R4 reconcile leaves a market alone while an order there is unsettled")
def _():
    buy(price=.27, bet=3); age(); begin("c1", "T", 10, exit=True); positions.reconcile({"T": 4}); finish("c1", 6, .7); return eq(row(), ("YES", 4.0, .3))
@t("R5 target is a whole cent, as orders are")
async def _():
    positions.record_buy("T", "q", "YES", 10, .052); net["pos"] = {"T": 10}; r = []
    for b in (.088, .09): p = pipe({"T": Q(y=b)}); await p._check_positions(); r.append(len(drain(p)))
    return eq(r, [0, 1])
@t("R5 failed take-profits don't hold back a reversal exit")
async def _():
    buy(); net["pos"] = {"T": 116}; p = pipe({"T": Q(y=.9)}); await p._check_positions(); task = asyncio.create_task(p._execute_signals()); await asyncio.sleep(.3); task.cancel()
    drain(p); positions.request_exit("T", "reversal"); await p._check_positions(); return eq(len(drain(p)), 1)
@t("R6 no buying more of a position that's being sold")
def _(): buy(); positions.request_exit("T", "reversal"); posts.clear(); r = buy(); return eq((r["status"], posts, row()), ("skipped_exiting", [], ("YES", 116.0, .43)))
old = lambda sec=70: [c := logger._conn(), c.execute("UPDATE pending_orders SET sent_at = sent_at - ?", (sec,)), c.commit(), c.close()]
def lost(**k): net["err"] = 502; r = buy(**k); net.pop("err"); return r
order = lambda n, cost, fees=.1: {"client_order_id": posts[-1]["client_order_id"], "order_id": "k1", "fill_count_fp": str(n), "taker_fill_cost_dollars": str(cost), "taker_fees_dollars": str(fees)}
status = lambda: [tuple(r) for r in (lambda c: c.execute("SELECT status, amount_usd FROM trades ORDER BY id").fetchall())(logger._conn())]
@t("R7 lost buy that filled: recorded later at the real price")
def _():
    r = lost(); a = row(); b = buy()["status"]; net["orders"] = [order(100, 41)]; old(); executor.settle_unknown(); return eq((r["status"], a, b, row(), positions.pending(), status()[0]), ("unknown", None, "order_pending", ("YES", 100.0, .41), [], ("partial", 41.1)))
@t("R7 lost buy that never arrived: nothing tracked, daily limit given back")
def _(): lost(); s1 = abs(logger.get_daily_pnl()); old(); executor.settle_unknown(); a = len(positions.pending()); old(150); executor.settle_unknown(); return eq((s1, a, positions.pending(), row(), logger.get_daily_pnl(), status()[0][0]), (50.0, 1, [], None, 0, "cancelled"))
@t("R7 lost top-up that never arrived leaves count and cost alone")
def _(): buy(price=.27, bet=3); lost(price=.49); old(300); executor.settle_unknown(); return eq(row(), ("YES", 10.0, .3))
@t("R7 lost exit that filled doesn't go on to sell contracts bought by hand")
def _():
    buy(price=.27, bet=3); net.update(pos={"T": 20}, bids={"T": {"yes_dollars": [["0.7", "99"]]}}, err=502); sell(); net.pop("err"); net["pos"] = {"T": 10}; posts2 = len(posts); b = sell()["status"]
    n = len(posts); net["orders"] = [order(10, 7)]; old(); executor.settle_unknown(); c = sell()["status"]; return eq((b, n - posts2, c, len(posts) - n, row()), ("order_pending", 0, "no_position", 0, None))
@t("R7 order stays unsettled while Kalshi can't be asked")
def _(): lost(); net["orders_down"] = True; old(9999); executor.settle_unknown(); return eq(len(positions.pending()), 1)
@t("R8 fill that can't be saved is recovered, not lost")
def _():
    import sqlite3; f = positions.finish_order
    def boom(*a, **k): raise sqlite3.OperationalError("database is locked")
    positions.finish_order = boom; r = buy(); positions.finish_order = f; net["orders"] = [order(116, 49.88)]; old(); executor.settle_unknown(); return eq((r["status"], row(), len(status())), ("unknown", ("YES", 116.0, .43), 1))
@t("R8 killed right after sending: the fill is recovered on restart, with its whale")
def _():
    global post; real = executor.kalshi_http.post
    def die(*a, **k): real(*a, **k); raise KeyboardInterrupt
    executor.kalshi_http.post = staticmethod(die)
    try: buy(whale=W)
    except KeyboardInterrupt: pass
    executor.kalshi_http.post = staticmethod(post); net["orders"] = [order(116, 49.88)]; old(); executor.settle_unknown(); return eq((row(), positions.get("T").whales, status()), (("YES", 116.0, .43), [W], [("filled", 49.98)]))
@t("R8 unreadable success reply is looked up")
def _():
    real = executor.kalshi_http.post; g = executor.kalshi_http.get
    def odd(*a, **k):
        real(*a, **k); net["orders"] = [order(116, 49.88)]; x = R(201, {}); x.json = lambda: json.loads("<html>"); return x
    executor.kalshi_http.post = staticmethod(odd); r = buy(); executor.kalshi_http.post = staticmethod(post); return eq((r["status"], row()), ("filled", ("YES", 116.0, .43)))
@t("orders that finish or are rejected leave nothing unsettled; a settled one is counted once")
def _(): buy(); net["err"] = 400; buy(k="U"); begin("c", "V", 5); a = finish("c", 5, .4), finish("c", 5, .4); return eq((a, positions.pending(), row("V")), ((True, False), [], ("YES", 5.0, .4)))
@t("R9 failed or cut-short market refresh keeps the last good list")
async def _():
    w = mw.MarketWatcher(); sports.refresh_kalshi_series = lambda: None; r = []
    for n in (10, 0, 3, 9): mw.fetch_active_markets = lambda limit, n=n: [M(str(i)) for i in range(n)]; await w.refresh_markets(); r.append((len(w.all_markets), len(w._market_lookup)))
    return eq(r, [(10, 10), (10, 10), (10, 10), (9, 9)])

@t("a followed wallet's sale doesn't hold up other trades, and a burst is checked once")
async def _():
    buy(whale=FW); k = pt.PolymarketTracker(min_trade_usd=5000); k.signal_queue = asyncio.Queue(); k._detect_sector = lambda q: "politics"; n = []
    async def wl(pos, w): n.append(1); return True
    k._whale_left = wl; pt.POSITION_LAG_SECONDS = .5; t0 = time.time()
    for _ in range(5): await k._handle_trade(trade("SELL", wallet=FOL, usd=9000))
    took = time.time() - t0; await asyncio.sleep(.8); pt.POSITION_LAG_SECONDS = 0
    return eq((took < .4, len(n), positions.get("T").exit_reason, k.signal_queue.qsize()), (True, 1, "reversal", 1))

# ================= findings from the second review =================
def answered(code, n=116, cost=49.88, **k):
    """Send an order that Kalshi fills but answers with an error."""
    def h(*a, **kk): post(*a, **kk); net["orders"] = [order(n, cost)]; return R(code, {"message": "context_canceled"})
    executor.kalshi_http.post = staticmethod(h)
    try: return executor.execute_trade(sig(**k))
    finally: executor.kalshi_http.post = staticmethod(post)
@t("S1 408 may have filled: looked up, not forgotten")
def _(): r = answered(408); return eq((r["status"], row(), abs(logger.get_daily_pnl())), ("filled", ("YES", 116.0, .43), 49.98))
@t("S1 408 on an exit doesn't lead to selling contracts bought by hand")
def _():
    buy(price=.27, bet=3); net.update(pos={"T": 20}, bids={"T": {"yes_dollars": [["0.7", "99"]]}}); a = answered(408, 10, 7, exit=True)["status"]; net["pos"] = {"T": 10}; n = len(posts); b = sell()["status"]; return eq((a, b, len(posts) - n, row()), ("filled", "no_position", 0, None))
def racing(found):
    """settle_unknown() finishes an order while the worker is still looking it up."""
    f = executor._find_order
    def slow(*a, **k): net["orders"] = [order(116, 49.88)]; old(); executor.settle_unknown(); return {"order_id": "k1", "fill_count": "116", "average_fill_price": "0.43", "average_fee_paid": "0"} if found else None
    executor._find_order = slow
    try: lost()
    finally: executor._find_order = f
    old(); executor.settle_unknown(); return row(), status(), positions.pending()
@t("S2 order settled while the worker is still looking: one trade, counted once")
def _(): return eq(racing(True), (("YES", 116.0, .43), [("filled", 49.98)], []))
@t("S2 same, when the worker gives up")
def _(): return eq(racing(False), (("YES", 116.0, .43), [("filled", 49.98)], []))
@t("S3 'resting' isn't final for an immediate order: keep asking")
def _():
    lost(); net["orders"] = [{**order(0, 0), "status": "resting"}]; old(300); executor.settle_unknown(); a = len(positions.pending()); net["orders"] = [{**order(116, 49.88), "status": "executed"}]; executor.settle_unknown(); return eq((a, row(), status()), (1, ("YES", 116.0, .43), [("filled", 49.98)]))
@t("S4 money already sent counts toward the daily limit before the answer is in")
def _():
    seen = []; executor.kalshi_http.post = staticmethod(lambda *a, **k: (seen.append(logger.get_daily_pnl()), post(*a, **k))[1])
    try: buy()
    finally: executor.kalshi_http.post = staticmethod(post)
    return eq((seen, status()), ([-50.0], [("filled", 51.04)]))
@t("S4 rejected and unfilled orders: one row each, nothing counted")
def _(): net["err"] = 400; buy(); net.pop("err"); net["frac"] = 0; buy(k="U"); return eq((status(), logger.get_daily_pnl()), ([("error_http_400", 50.0), ("cancelled", 50.0)], 0))
@t("S5 'run --live' settles lost orders too")
def _():
    lost(); net["orders"] = [order(116, 49.88)]; old(); pipeline.scrape_all = lambda h: []; pipeline.run_pipeline(); return eq((row(), positions.pending()), (("YES", 116.0, .43), []))
async def midcheck(change, now, rows=held_(0, st="CLOSED"), whale=W):
    """The position changes while the bot is waiting to hear what the wallet holds."""
    buy(whale=whale); age(); k = pt.PolymarketTracker(); hit = []
    def rows_():
        if not hit: hit.append(1); positions.remove("T"); change()
        return rows
    poly(rows_); await k.check_whales_left(); p = positions.get("T"); return eq((p.exit_reason, [w["peak"] for w in p.whales]), now)
@t("S6 a check begun on YES doesn't sell the NO bought meanwhile")
async def _(): return await midcheck(lambda: positions.record_buy("T", "q", "NO", 10, .6, {**W, "peak": 0}), ("", [0]))
@t("S6 nor a new YES copied from someone else")
async def _(): return await midcheck(lambda: positions.record_buy("T", "q", "YES", 10, .6, {**W, "wallet": "0xother"}), ("", [100]))
@t("S6 nor does it put the old holding on the new position")
async def _(): return await midcheck(lambda: positions.record_buy("T", "q", "NO", 10, .6, {**W, "outcome": "No", "peak": 5}), ("", [5]), held_(20000))
@t("S6 an exit message for a position that no longer wants one is ignored")
async def _():
    buy(); p = pipe({}); p.poly_tracker.signal_queue.put_nowait({"type": "poly_exit", "ticker": "T"}); task = asyncio.create_task(p._process_poly_signals()); await asyncio.sleep(.05); task.cancel(); return eq(len(drain(p)), 0)
@t("S7 take-profit still goes out while a stuck whale exit waits")
async def _():
    buy(); net["pos"] = {"T": 116}; positions.request_exit("T", "reversal"); p = pipe({"T": Q(y=.9)}); p._exit_retry[("T", False)] = (time.time() + 999, 60); await p._check_positions(); return eq([x.limit_price for x in drain(p)], [.73])
@t("S7 a stuck exit is tried at least every 5 minutes")
def _(): return eq(pipeline.EXIT_RETRY_MAX_SECONDS <= 300, True)
@t("S8 failures days apart don't add up; back-to-back ones do")
async def _():
    buy(); net.update(pos={"T": 116}, bids={"T": {"yes_dollars": [["0.9", "9"]]}}, err=400); r = []
    for ago in (86400, 5):
        p = pipe({"T": Q(y=.9)}); p._exit_retry[("T", True)] = (time.time() - ago, 240); p.signal_queue.put_nowait(sig(exit=True, price=.73)); task = asyncio.create_task(p._execute_signals()); await asyncio.sleep(.3); task.cancel()
        r.append(round(p._exit_retry[("T", True)][0] - time.time()))
    return eq(r, [30, 240])
@t("S9 the $1.00 'bid' of a market nobody has traded isn't a price")
async def _(): buy(); net["pos"] = {"T": 116}; p = pipe({"T": Q(y=1.0)}); await p._check_positions(); return eq(len(drain(p)), 0)
def tr2_(side, ago, **k): x = trade(side, **k); x.timestamp -= ago; return x
SOLD = lambda ago: {**W, "peak": 0, "since": int(time.time()) - ago}
@t("S10 whale turned around while our buy was unsettled: exits once it's recorded")
async def _():
    k = pt.PolymarketTracker(min_trade_usd=5000); k.signal_queue = asyncio.Queue(); k._detect_sector = lambda q: "politics"
    async def st(w, n=""): return pt.WalletStats(wallet=w, name=n)
    pt.get_wallet_stats = st; await k._handle_trade(tr2_("BUY", 20)); buy(side="NO", price=.6, whale=SOLD(60)); await k.check_whales_left(); return eq(positions.get("T").exit_reason, "reversal")
def feed(side, ago): return [{"transaction_hash": "0x1", "proxy_wallet": "0xw", "price": .4, "size": 20000, "side": side, "outcome": "Yes", "condition_id": "c", "title": "q", "timestamp": int(time.time()) - ago}]
@t("S11 whale turned around while the bot was off: exits after the restart, without copying")
async def _():
    buy(side="NO", price=.6, whale=SOLD(600)); poly({None: feed("BUY", 300)}); k = pt.PolymarketTracker(); k.signal_queue = asyncio.Queue(); a = await k._fetch_trades(); await k.check_whales_left(); return eq((a, positions.get("T").exit_reason), ([], "reversal"))
@t("S11 a trade from before our copy isn't a turnaround")
async def _():
    buy(side="NO", price=.6, whale=SOLD(300)); poly({None: feed("BUY", 600)}); k = pt.PolymarketTracker(); await k._fetch_trades(); await k.check_whales_left(); return eq(positions.get("T").exit_reason, "")
@t("S12 older trade handled after a newer one was copied isn't a turnaround")
async def _(): buy(side="NO", price=.6, whale=SOLD(5)); return eq((await react(tr2_("BUY", 45)), await react(tr2_("BUY", 0))), ([], [("poly_exit", None)]))
two = lambda y, n, price=.4, at=0: {None: [{"outcome": o, "current_size": v, "current_price": price, "negative_risk": False, "event_id": "e", "last_event_at": at} for o, v in (("Yes", y), ("No", n)) if v is not None]}
async def followed_buys(rows, usd=163, hold=True, outcome="No"):
    if hold: buy(whale={**FW, "peak": 1000}); age()
    k = pt.PolymarketTracker(min_trade_usd=5000); k.signal_queue = asyncio.Queue(); pt.POSITION_LAG_SECONDS = 0; poly(rows)
    async def em(*a): return M("N")
    async def nq(*a): return None
    k._exact_match, k._quote_problem = em, nq; sports._series_category["N"] = "Politics"; await k._handle_trade(trade("BUY", outcome=outcome, wallet=FOL, usd=usd)); await asyncio.sleep(.1)
    return [(x["type"], x.get("side")) for x in [k.signal_queue.get_nowait() for _ in range(k.signal_queue.qsize())]]
@t("S13 followed wallet trims by buying the other side: keep the copy, don't bet against it")
async def _(): return eq((await followed_buys(two(1e6, None)), positions.get("T").exit_reason), ([], ""))
@t("S13 same trim when we hold no copy")
async def _(): return eq(await followed_buys(two(1e6, None), hold=False), [])
@t("S13 it really turns around: exit and copy the new side")
async def _(): return eq(await followed_buys(two(0, 50000)), [("poly_exit", None), ("poly_whale", "NO")])
@t("S13 it gets out by buying the other side: exit only")
async def _(): return eq(await followed_buys(two(100, 90, at=9e9)), [("poly_exit", None)])
@t("S13 holdings can't be read: neither copy nor exit")
async def _(): return eq((await followed_buys(httpx.ConnectError("x")), positions.get("T").exit_reason), ([], ""))
@t("S13 a plain new buy is still copied, seen by the API yet or not")
async def _(): return eq((await followed_buys({}, hold=False), await followed_buys(two(None, 408, at=9e9), hold=False)), ([("poly_whale", "NO")],) * 2)
@t("S14 what a buy leaves behind: net of the other side, counted once")
async def _():
    k = pt.PolymarketTracker(); x = trade("BUY", usd=200); r = []   # 500 shares of Yes
    for rows in (two(777, 561, at=x.timestamp), two(277, 200, at=x.timestamp - 9), {}, two(None, 5000, at=x.timestamp)): poly(rows); r.append(round(await k._shares_behind(x)))
    return eq(r + [await k._shares_behind(trade("SELL"))], [216, 577, 500, -5000, 0])
@t("S14 merging Yes+No pairs isn't selling; the net going down is")
async def _(): return eq(await left(two(777, 561), two(216, 0), two(216, 150), peak=216), ["", "", "whale left"])
@t("S14 a hedged whale's copy isn't watched, and its peak is what the trade really added")
async def _():
    out = []
    for behind in (-5000, 216, 1e9, None):
        k = pt.PolymarketTracker(min_trade_usd=5000); k.signal_queue = asyncio.Queue(); k._detect_sector = lambda q: "politics"; k._score_alert = lambda *a: 60; 
        async def em(*a): return M("N")
        async def nq(*a): return None
        k._exact_match, k._quote_problem = em, nq
        async def sb(*a, b=behind): return b
        k._shares_behind = sb; x = trade("BUY", usd=6000); await k._handle_trade(x); w = k.signal_queue.get_nowait()["whale"]; out.append((round(w["peak"]), w["since"] == x.timestamp))
    return eq(out, [(0, True), (216, True), (15000, True), (15000, True)])
def neg(conv): return {None: [], "CLOSED": [{"outcome": "No", "current_size": .006, "current_price": .8, "negative_risk": True, "event_id": "e", "last_event_at": 0}], "conv": [{"type": "CONVERSION", "size": c} for c in conv]}
@t("S15 converting No into Yes on the others isn't leaving; a small conversion doesn't hide a sale")
async def _():
    r = []
    for conv in ([20000], [], [300]):
        positions.remove("T"); buy(side="NO", price=.6, whale={**W, "outcome": "No", "peak": 20000}); age(); poly(neg(conv)); await pt.PolymarketTracker().check_whales_left(); r.append(positions.get("T").exit_reason)
    return eq(r, ["", "whale left", "whale left"])
@t("S16 dashboard P/L counts settled and archived markets, after fees, over several pages")
def _():
    import kalshi_auth; real = httpx.get; kalshi_auth.sign_request = lambda *a: {}
    P = lambda k, n, cost, pnl: {"ticker": k, "position_fp": str(n), "market_exposure_dollars": str(cost), "fees_paid_dollars": "1", "realized_pnl_dollars": str(pnl)}
    def g(u, params=None, **k):
        q = params or {}
        if "balance" in u: d = {"balance": 1000, "portfolio_value_dollars": "7"}
        elif "historical" in u: d = {"market_positions": [P("H", 0, 0, -30), P("S", 0, 0, -70)]}
        elif q.get("settlement_status") == "settled": d = {"market_positions": [P("S", 0, 0, -70)]}
        else: d = {"market_positions": [P("B", 5, 2, 0)]} if q.get("cursor") else {"market_positions": [P("A", 10, 4, 20)], "cursor": "n"}
        return R(200, {"cursor": "", **d})
    httpx.get = g; logger._pnl_cache.update(data=None, ts=0); d = logger.get_portfolio_pnl(); httpx.get = real; logger._pnl_cache.update(data=None, ts=0)
    return eq([round(d[k], 2) for k in ("open_positions", "total_invested", "realized_pnl", "total_fees")], [2, 6, -84, 4])
@t("S17 an order lost weeks ago is looked up in Kalshi's archive")
def _():
    lost(); g = executor.kalshi_http.get; o = order(116, 49.88); down = [1]
    def h(u, **k):
        if "historical/orders" in u:
            if down: raise httpx.ReadTimeout("x")
            return R(200, {"orders": [o]})
        return g(u, **k)
    executor.kalshi_http.get = staticmethod(h); old(20 * 86400); executor.settle_unknown(); a = len(positions.pending()); down.clear(); executor.settle_unknown(); executor.kalshi_http.get = staticmethod(get); return eq((a, row(), positions.pending()), (1, ("YES", 116.0, .43), []))
@t("S18 an accepted order with a malformed reply isn't taken for a rejection")
def _():
    def odd(*a, **k): post(*a, **k); net["orders"] = [order(116, 49.88)]; return R(201, {"order_id": "k1", "fill_count": "n/a"})
    executor.kalshi_http.post = staticmethod(odd)
    try: buy()
    finally: executor.kalshi_http.post = staticmethod(post)
    a = len(positions.pending()); old(); executor.settle_unknown(); return eq((a, row(), abs(logger.get_daily_pnl())), (1, ("YES", 116.0, .43), 49.98))
async def reads(*seq, ago=0, lag=10):
    """What _shares_behind makes of a 500-share Yes buy when the API answers with each of these in turn."""
    x = trade("BUY", usd=200); x.timestamp -= ago; it = list(seq); n = []
    def rows(): n.append(1); y, no, seen = it.pop(0) if len(it) > 1 else it[0]; return two(y, no, at=x.timestamp if seen else x.timestamp - 99)
    poly(rows); pt.POSITION_LAG_SECONDS = lag
    try: return round(await pt.PolymarketTracker()._shares_behind(x)), len(n)
    finally: pt.POSITION_LAG_SECONDS = 0
@t("S19 a buy already in the size but not in the clock isn't counted twice")
async def _(): return eq(await reads((777, 561, False), (777, 561, True)), (216, 2))
@t("S19 nor when the first look comes before the size changes")
async def _(): return eq(await reads((277, 561, False), (777, 561, False), (777, 561, True)), (216, 3))
@t("S19 no waiting when the other side is too small to matter")
async def _(): return eq(await reads((0, 100, False)), (400, 1))
@t("S19 if the API never catches up, assume the smaller holding")
async def _(): return eq(await reads((0, 561, False), ago=11), (-561, 1))
@t("S20 an accepted order with an empty reply is recovered, with one trade row")
def _():
    def odd(*a, **k): post(*a, **k); net["orders"] = [order(116, 49.88)]; return R(201, None)
    executor.kalshi_http.post = staticmethod(odd)
    try: buy()
    finally: executor.kalshi_http.post = staticmethod(post)
    old(); executor.settle_unknown(); return eq((row(), status()), (("YES", 116.0, .43), [("filled", 49.98)]))
@t("S21 a fill settled by another process at the same moment isn't counted twice")
def _():
    begin("c", "V", 5); stale = positions.pending(); finish("c", 5, .4); f = positions._pending; positions._pending = lambda conn: stale
    try: a = finish("c", 5, .4)
    finally: positions._pending = f
    return eq((a, row("V")), (False, ("YES", 5.0, .4)))

# ================= price floor on whale exits =================
def book(bid, ask, side="YES"):
    """Best bid and ask for the side held; None for an empty side."""
    a, b = ("yes_dollars", "no_dollars") if side == "YES" else ("no_dollars", "yes_dollars")
    net["bids"] = {"T": {**({a: [[f"{bid:.4f}", "999"]]} if bid else {}), **({b: [[f"{1 - ask:.4f}", "999"]]} if ask else {})}}
def leave(bid, ask, side="YES"):
    """Try to sell because the whale left. Returns status and the lowest price accepted, in the side's own terms."""
    positions.remove("T"); net.pop("bids", None); buy(side=side, price=.40); book(bid, ask, side); net["pos"] = {"T": 116 if side == "YES" else -116}; posts.clear()
    r_ = executor.execute_trade(sig(side=side, price=0, exit=True)); x = float(posts[0]["price"]) if posts else None
    return r_["status"], x if x is None or side == "YES" else round(1 - x, 2)
@t("F1 1c offered in a 1c/90c market: wait, keep the position")
def _(): return eq((leave(.01, .90), row()), (("low_bid", None), ("YES", 116.0, .43)))
@t("F2 a market that really collapsed is sold")
def _(): return eq([leave(.02, .04), leave(.01, .03), leave(.05, .08)], [("filled", .02), ("filled", .01), ("filled", .04)])
@t("F3 exactly half is enough, and the order doesn't reach below half")
def _(): return eq([leave(.20, .60), leave(.19, .60), leave(.50, .55)], [("filled", .20), ("low_bid", None), ("filled", .47)])
@t("F4 same for NO, on NO's prices")
def _(): return eq([leave(.05, .80, "NO"), leave(.05, .08, "NO"), leave(.50, .55, "NO")], [("low_bid", None), ("filled", .04), ("filled", .47)])
@t("F5 nobody selling counts as $1.00")
def _(): return eq([leave(.30, None), leave(.70, None)], [("low_bid", None), ("filled", .67)])
@t("F6 take-profit keeps its own floor only")
def _(): buy(price=.10); book(.22, None); net["pos"] = {"T": 384}; posts.clear(); r_ = sell(price=.22); return eq((r_["status"], posts[0]["price"]), ("filled", "0.22"))
@t("F7 a long wait is logged once, also across an empty book; the sale is logged")
def _():
    buy(); net["pos"] = {"T": 116}; n = []
    for b in ((.01, .9), (.01, .9), (None, .9), (.02, .9), (.60, .70)): book(*b); n.append(bool(sell(price=0).get("repeated")))
    return eq((n, [x[0] for x in status()]), ([False, True, True, True, False], ["filled", "low_bid", "filled"]))
@t("F8 waiting for a buyer is retried every 30s, then sells")
async def _():
    buy(); net["pos"] = {"T": 116}; positions.request_exit("T", "reversal"); p = pipe({"T": Q(y=.01)}); w = []; book(.01, .9); task = asyncio.create_task(p._execute_signals())
    for i in range(5):
        if i == 4: book(.60, .70)
        await p._check_positions(); await asyncio.sleep(.15); k = p._exit_retry.get(("T", False)); w.append(k and round(k[0] - time.time())); p._exit_retry = {q: (time.time() - 1, v[1]) for q, v in p._exit_retry.items()}
    task.cancel(); return eq((w, row()), ([30, 30, 30, 30, None], None))
@t("F9 dry run waits too, and sells once there's a fair bid, without sending anything")
def _():
    config.DRY_RUN = True; buy(); r = []
    for b in ((.01, .9), (None, None), (.60, .70)): book(*b); r.append((sell(price=0)["status"], row() is None))
    return eq((r, posts), ([("low_bid", False), ("low_bid", False), ("dry_run", True)], []))

@t("F10 dashboard: a waiting exit doesn't make a dry run look live, or a live bot look dry")
def _():
    import dashboard; from rich.console import Console; import io
    def text(x): c = Console(file=io.StringIO(), width=120); c.print(x); return c.file.getvalue()
    config.DRY_RUN = True; buy(); book(.01, .9); sell(price=0); a = dashboard._is_live_mode()
    positions.remove("T"); c = logger._conn(); c.execute("DELETE FROM trades"); c.commit(); c.close(); config.DRY_RUN = False; buy(); net["pos"] = {"T": 116}; book(.01, .9); sell(price=0); config.DRY_RUN = True; b = dashboard._is_live_mode(); st = text(dashboard.render_status())
    return eq((a, b, "Exit Floor" in st and "50%" in st), (False, True, True))
@t("F11 one waiting exit doesn't fill the counters or the screen")
async def _():
    buy(); net["pos"] = {"T": 116}; positions.request_exit("T", "reversal"); p = pipe({"T": Q(y=.01)}); book(.01, .9); n = p.stats["trades_executed"]; lines = []; keep = pipeline.console.print; pipeline.console.print = lambda *a, **k: lines.append(str(a[0]) if a else "")
    task = asyncio.create_task(p._execute_signals())
    try:
        for _ in range(4): await p._check_positions(); await asyncio.sleep(.1); p._exit_retry = {q: (0, v[1]) for q, v in p._exit_retry.items()}
    finally: task.cancel(); pipeline.console.print = keep
    return eq((p.stats["trades_executed"] - n, sum("WAITING" in l for l in lines), p.stats["exits_triggered"]), (1, 1, 1))

@t("F12 fractions of a cent: never below half, never further than 3c under the best bid")
def _():
    r = []
    for side in ("YES", "NO"):
        for b, a in ((.016, .04), (.078, .204), (.919, .95), (.005, .012), (.20, .60)):
            leave(b, a, side); x = float(posts[0]["price"]) if posts else None; r.append(x if x is None or side == "YES" else round(1 - x, 4))
    return eq(r, [.016, .078, .89, .005, .20] * 2)
@t("F13 a dry run stays DRY RUN on the dashboard through failed lookups, and the wait is logged once")
def _():
    import dashboard; config.DRY_RUN = True; buy(); keep = executor._orderbook; r = []
    def down(ticker): raise httpx.ReadTimeout("x")
    for f in (keep, down, keep, down, keep): executor._orderbook = f; book(.01, .9); r.append((sell(price=0)["status"], dashboard._is_live_mode()))
    executor._orderbook = keep; n = [x[0] for x in status()].count("low_bid")
    return eq((r[0], r[1], r[4], n), (("low_bid", False), ("dry_run_error_ReadTimeout", False), ("low_bid", False), 1))
@t("F14 a live bot whose orders are all rejected still shows LIVE, also with .env on dry run")
def _():
    import dashboard; config.DRY_RUN = True
    for _ in range(8): buy()
    config.DRY_RUN = False; net["err"] = 400
    for _ in range(6): buy()
    config.DRY_RUN = True; return eq(dashboard._is_live_mode(), True)
@t("F15 dry-run errors still show and count as errors")
def _():
    import dashboard, io; from rich.console import Console
    config.DRY_RUN = True; keep = executor._orderbook; buy()
    def down(ticker): raise httpx.ReadTimeout("x")
    executor._orderbook = down; sell(price=0); executor._orderbook = keep; keep2 = logger.get_portfolio_pnl; logger.get_portfolio_pnl = lambda: dict(unrealized_pnl=0, balance=0, open_positions=0)
    try: c = Console(file=io.StringIO(), width=150); [c.print(f()) for n, f in vars(dashboard).items() if n in ("render_stats", "render_trades", "render_performance", "render_trade_log", "render_recent_trades")]
    finally: logger.get_portfolio_pnl = keep2
    o = c.file.getvalue(); return eq(("Errors" in o, "ERROR" in o), (True, True))
print(f"{len(bad)} failing"); sys.exit(bool(bad))
