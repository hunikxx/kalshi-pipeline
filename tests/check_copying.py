from common import *
import asyncio, time, datetime as dt, sports, polymarket_tracker as pt, followed, pipeline
import sports; sports.__dict__.setdefault("_series_frequency", {}).update(dict.fromkeys(("P", "Q", "S", "N", "KXX", "KXTIME", "KXNBAGAME"), "custom"))
from kalshi_index import KalshiIndex
A = "0x458af96ee6b79565c40516940a9f4f9d6f9643f1"
sports._series_category.update({"KXTIME": "Entertainment", "KXX": "Politics", "KXNBAGAME": "Sports"})
async def notsport(*a): return False
sports.polymarket_is_sports = notsport
async def st_(w, n=""): return pt.WalletStats(wallet=w, name=n, wins=2, losses=20, method=2)
pt.get_wallet_stats = st_
def ev(t, title, rules="", sub="", series="KXX"): return {"event_ticker": t + "-E", "series_ticker": series, "category": "Politics", "markets": [{"ticker": t, "title": title, "yes_sub_title": sub, "status": "active", "rules_primary": rules, "last_price_dollars": "0.5", "open_time": "2026-01-01T00:00:00Z", "close_time": "2027-01-01T04:59:00Z"}]}
async def noq(*a): return None
async def lots(*a): return 1e9
pt.PolymarketTracker._shares_behind = lots
async def one(trade, loose=None):
    tr = pt.PolymarketTracker(min_trade_usd=2000); tr.signal_queue = asyncio.Queue(); tr._quote_problem = noq
    for e in (ev("KXTIME-26-DAR", "Will Dario Amodei be Time Person of the Year in 2026?"), ev("KXX-A", "Will Howard Lutnick be out as Secretary of Commerce before 2027?", "If Howard Lutnick leaves as Secretary"), ev("KXX-B", "Will Marco Rubio be out as Secretary of State before Apr 1, 2027?", "If Marco Rubio leaves (or announces he will leave)")): tr.index.add_event(e)
    await tr._handle_trade(trade); return tr, (tr.signal_queue.get_nowait() if not tr.signal_queue.empty() else None)
def T_(title="Will Dario Amodei be TIME Person of the Year 2026?", side="BUY", outcome="Yes", price=.386, wallet=A, name="x", age=1):
    return pt.WhaleTrade(wallet=wallet, wallet_hash="h", name=name, market_title=title, condition_id="0xc", outcome=outcome, side=side, size=2947, price=price, timestamp=int(time.time()) - age, tx_hash="0xt", token_id="1", end_date=dt.date(2026, 12, 31))
r = lambda t, **k: asyncio.run(one(t, **k))
_, s = r(T_()); check("followed BUY Yes @0.386 -> YES, limit = whale price", s and s["side"] == "YES" and abs(s["limit_price"] - .386) < 1e-9 and s["market"].condition_id == "KXTIME-26-DAR", str(s and (s["side"], s["limit_price"])))
_, s = r(T_(side="SELL", outcome="No", price=.61)); check("followed wallet selling No opens nothing", s is None)
_, s = r(T_(outcome="No", price=.9)); check("BUY No @0.90 -> NO at 0.90", s and s["side"] == "NO" and abs(s["limit_price"] - .9) < 1e-9)
_, s = r(T_("Will Dario Amodei be TIME Person of the Year 2027?")); check("wrong year -> no copy", s is None)
_, s = r(T_("Howard Lutnick out as Secretary of Commerce by December 31, 2026?")); check("resignation, Kalshi needs actual departure -> no copy", s is None)
_, s = r(T_("Marco Rubio out as Secretary of State by March 31, 2027?")); check("resignation, Kalshi counts announcements -> copied", s and s["market"].condition_id == "KXX-B")
_, s = r(T_(price=.999)); check("whale at 0.999 -> no copy", s is None)
_, s = r(T_(age=120)); check("2-minute-old trade -> no copy", s is None)
check("someone else named 192.168.0.1 isn't followed", not followed.is_followed("0x" + "1" * 40, "192.168.0.1") and followed.is_followed(A.upper().replace("0X", "0x"), None))
from markets import Market
lm = [Market(condition_id="KXX-Z", question="Will Dario Amodei be Time Person of the Year in 2026?", category="", yes_price=.5, no_price=.5, volume=0, end_date="", active=True, tokens=[])]
tr = pt.PolymarketTracker(); tr._detect_sector = lambda t: "politics"; tr._score_alert = lambda *a: 60; tr.signal_queue = asyncio.Queue(); tr._quote_problem = noq; tr.index.add_event(ev("KXX-Z", "Will Dario Amodei be Time Person of the Year in 2026?"))
asyncio.run(tr._handle_trade(T_(wallet="0x" + "2" * 40, price=.4))); s = tr.signal_queue.get_nowait()
check("losing non-followed wallet faded: NO at 1 - 0.40", s["side"] == "NO" and abs(s["limit_price"] - .6) < 1e-9, str((s["side"], s["limit_price"])))
async def chain():
    tr = pt.PolymarketTracker(); seen = []
    async def h(t): seen.append(t)
    async def m(tok): return dict(market_title="q", condition_id="c", outcome="Yes", event_slug="e", market_slug="m")
    tr._handle_trade, tr._token_market = h, m
    f = dict(tx_hash="0x1", wallet=A, side="BUY", token_id="1", usd=500., price=.5, timestamp=1)
    await tr._on_chain_fill(f); await tr._on_chain_fill(dict(f, token_id="2")); await tr._on_chain_fill(dict(f, tx_hash="0x2", usd=1.))
    tr._seen_tx["0x3", f["wallet"].lower()] = None; await tr._on_chain_fill(dict(f, tx_hash="0x3")); check("chain fills: both legs of one tx, dust and already-polled skipped", len(seen) == 2 and seen[0].name == "192.168.0.1" and ("0x1", f["wallet"].lower()) in tr._seen_tx)
    async def boom(tok): raise RuntimeError
    tr._token_market = boom
    try: await tr._on_chain_fill(dict(f, tx_hash="0x4"))
    except RuntimeError: pass
    check("failed market lookup leaves the trade to the polled feed", not any(x[0] == "0x4" for x in tr._seen_tx))
asyncio.run(chain())
async def pipe():
    p = pipeline.PipelineV4(); p.poly_tracker.signal_queue = asyncio.Queue(); _, s = await one(T_()); p.poly_tracker.signal_queue.put_nowait(s)
    t = asyncio.create_task(p._process_poly_signals()); sig = await asyncio.wait_for(p.signal_queue.get(), 2); t.cancel(); return sig
sig = asyncio.run(pipe()); check("limit reaches the order signal, bet capped", abs(sig.limit_price - .386) < 1e-9 and sig.bet_amount <= config.MAX_BET_USD, f"({sig.limit_price}, ${sig.bet_amount})")
