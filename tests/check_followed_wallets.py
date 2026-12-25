from common import *
import asyncio, time, datetime as dt, json, httpx, sports, sqlite3, logging, copy, polymarket_tracker as pt, kalshi_index as K, edgar_shadow as es, logger
import sports; sports.__dict__.setdefault("_series_frequency", {}).update(dict.fromkeys(("P", "Q", "S", "N", "KXX", "KXTIME", "KXNBAGAME"), "custom"))
from kalshi_index import KalshiIndex, match_key as mk
import positions
D = dt.date; Y = D(2026, 12, 31); logging.disable(50)
def mkt(t, title, rule="", fine="", sub="", ends="2027-01-01T04:59:00Z", opens="2026-01-01T00:00:00Z", status="active"): return {"ticker": t, "title": title, "yes_sub_title": sub, "status": status, "rules_primary": rule, "rules_secondary": fine, "open_time": opens, "close_time": ends}
def ix(*ms):
    i = KalshiIndex()
    for n, m in enumerate(ms): i.add_event({"event_ticker": f"E{n}", "series_ticker": "KXX", "category": "Politics", "markets": [m]})
    return i
f = lambda i, t, e: (lambda m: m and m.condition_id)(i.find(t, e))
y = D.today().year  # once a year has started, "in" it and "by the end of" it are the same bet, so "next year" has to be next year
g = ix(mkt("G27", f"Government shutdown in {y + 1}?", ends=f"{y + 2}-01-01T04:59:00Z"), mkt("G26", f"Government shutdown before {y + 1}?", ends=f"{y + 1}-01-01T04:59:00Z"))
check("#1 'by December 31?' uses the market's own end date, even in January", f(g, "Government shutdown by December 31?", D(y, 12, 31)) == "G26" and f(g, "Government shutdown by December 31?", D(y + 1, 12, 31)) is None)
check("#1 no end date, no year -> no match", f(g, "Government shutdown by December 31?", None) is None)
p = ix(mkt("PZ", "Will Putin and Zelenskyy meet next in Turkey?", "If they meet in Turkey before Dec 31, 2028, then Yes."))
check("#2 undated titles a year apart don't match; same deadline does", f(p, "Will Putin and Zelenskyy meet next in Turkey?", D(2027, 12, 31)) is None and f(p, "Will Putin and Zelenskyy meet next in Turkey?", D(2028, 12, 31)) == "PZ")
check("#2 title contradicting its own rule is dropped", len(ix(mkt("C", "Will congestion pricing in NYC end before 2028?", "If it ends before Jan 1, 2027"))) == 0)
nike = "If the CEO of NIKE has announced that they have left their position before Feb 1, 2027"
q = "Will Elliott Hill be out as Nike CEO before Feb 1, 2027?"
check("#3 CEO market where announcing alone doesn't count is refused", len(ix(mkt("N", q, nike, "The CEO must actually leave their position; announcing a future departure alone does not qualify."))) == 0)
check("#3 announcement accepted from either rule", len(ix(mkt("R", q, "If he leaves (or announces he will leave)"), mkt("S", q, "If he leaves", "This market resolves based on when the departure is publicly announced"))) == 2)
check("#4 'in 2027' isn't 'by Dec 31, 2027' before 2027 starts, and is once it has", f(g, f"Government shutdown by December 31, {y + 1}?", D(y + 1, 12, 31)) is None and f(g, f"Government shutdown in {y + 1}?", D(y + 1, 12, 31)) == "G27"
      and f(ix(mkt("NOW", f"Government shutdown in {y}?", ends=f"{y + 1}-01-01T04:59:00Z")), f"Government shutdown by December 31, {y}?", D(y, 12, 31)) == "NOW")
check("#6 'before the end of 2027' = by its last day", mk("X before the end of 2027?", None)[3] == "<2028-01-01" == mk("X by December 31, 2027?", None)[3] and mk("X before the end of January 2027?", None)[3] == "<2027-02-01")
check("order and sign of numbers", mk("BTC hit $65 before $50?", None) != mk("BTC hit $50 before $65?", None) and mk("GDP -3% in Q1?", None) != mk("GDP 3% in Q1?", None) and mk("between 25-40 years", None)[2] == ("25", "40"))
soon = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 2)); o = ix(mkt("O", "Will X happen before 2027?", opens=soon, status="initialized"))
a = f(o, "Will X happen by December 31?", Y); time.sleep(3); check("#8/#9 market listed early becomes matchable the moment it opens", a is None and f(o, "Will X happen by December 31?", Y) == "O")
sports._series_category.update({"G26": "Politics", "G27": "Politics"})
async def nosp(*a): return False
sports.polymarket_is_sports = nosp
async def sells():
    W = "0x458af96ee6b79565c40516940a9f4f9d6f9643f1"; tr = pt.PolymarketTracker(min_trade_usd=5000); tr.signal_queue = asyncio.Queue(); tr.index = g
    async def nq(*a): return None
    tr._quote_problem = nq; pt.POSITION_LAG_SECONDS = 0; left = {"v": 900}
    def h(req): return httpx.Response(200, json={"data": [{"outcome": "Yes", "current_size": left["v"], "total_size": 1000, "current_price": 0.4, "negative_risk": False, "last_event_at": 0}] if left["v"] else []})
    real = httpx.AsyncClient; pt.httpx.AsyncClient = lambda **k: real(transport=httpx.MockTransport(h), **k)
    def tr_(side, usd, tx): return pt.WhaleTrade(wallet=W, wallet_hash="h", name="x", market_title="Government shutdown by December 31?", condition_id="c", outcome="Yes", side=side, size=usd, price=.4, timestamp=int(time.time()), tx_hash=tx, token_id="1", end_date=D(y, 12, 31))
    def drain(): r = []; [r.append(tr.signal_queue.get_nowait()["type"]) for _ in range(tr.signal_queue.qsize())]; return r
    await tr._handle_trade(tr_("BUY", 900, "1")); await asyncio.sleep(.05); b = drain()
    await tr._handle_trade(tr_("SELL", 380, "2")); await asyncio.sleep(.05); trim = drain()
    positions.record_buy("G26", "q", "YES", 100, .4, dict(wallet=W, condition="c", outcome="Yes", peak=1000, faded=False, since=0)); await tr._handle_trade(tr_("SELL", 380, "2b")); await asyncio.sleep(.05); trim += drain(); left["v"] = 300; await tr._handle_trade(tr_("SELL", 380, "3")); await asyncio.sleep(.05); most = drain()
    check("#7 trim: neither exits nor bets against the wallet; selling most of it exits only", (b, trim, most) == (["poly_whale"], [], ["poly_exit"]), str((b, trim, most)))
    tr2 = pt.PolymarketTracker(min_trade_usd=5000); tr2.signal_queue = asyncio.Queue(); tr2.index = g; tr2._quote_problem = nq
    positions.remove("G26"); await tr2._handle_trade(tr_("SELL", 6000, "4")); await asyncio.sleep(.05); s = None if tr2.signal_queue.empty() else tr2.signal_queue.get_nowait(); check("followed wallet's $5K+ sell opens nothing", s is None)
_real = httpx.AsyncClient
asyncio.run(sells()); httpx.AsyncClient = _real
async def quotes():
    tr = pt.PolymarketTracker(); from markets import Market; real = httpx.AsyncClient
    async def q_(ask, past, whale, side="BUY", outcome="Yes", book=True, hist=200):
        def h(req):
            if "orderbook" in str(req.url): return httpx.Response(200 if book else 500, json={"orderbook_fp": {("no_dollars" if (outcome == "Yes") == (side == "BUY") else "yes_dollars"): [[f"{1-ask:.4f}", "9"]] if ask else []}})
            return httpx.Response(hist, json={"data": [{"timestamp": 1, "price": past}] if past is not None else []})
        pt.httpx.AsyncClient = lambda **k: real(transport=httpx.MockTransport(h), **k)
        t = pt.WhaleTrade(wallet="w", wallet_hash="h", name="x", market_title="q", condition_id="c", outcome=outcome, side=side, size=1, price=whale if side == "BUY" else 1 - whale, timestamp=int(time.time()), token_id="1")
        return await tr._quote_problem(t, Market("T", "q", "", .5, .5, 0, "", True, []), "YES" if t.direction == "bullish" else "NO", whale)
    check("#5 slow Kalshi after news is copied (Brunson: 0.54 vs 0.91, both ~0.5 before)", await q_(.54, .52, .91) is None)
    check("#5 lasting gap is skipped (Rodriguez 0.017 vs 0.107; shutdown 0.45 vs 0.98)", all([await q_(.017, .105, .107), await q_(.45, .98, .98), await q_(.05, .11, .11)]))
    check("#5 close or higher quotes pass; empty/unreadable book or no history with a gap don't", await q_(.94, .8, .97) is None and await q_(.99, .5, .4) is None and all([await q_(None, .5, .5), await q_(.5, .5, .5, book=False), await q_(.4, None, .9)]))
    check("#5 a sale of No is judged on the Yes side", await q_(.54, .48, .91, side="SELL", outcome="No") is None and await q_(.54, .09, .91, side="SELL", outcome="No"))
asyncio.run(quotes()); httpx.AsyncClient = _real
subs = json.load(open(DATA / "nvidia_sec_filings.json")); fs = es.new_filings(subs, set())
seq = [x["period"] for x in sorted(fs, key=lambda x: x["report_date"])]
check("#10 24 NVIDIA filings give consecutive fiscal quarters", len(seq) > 20 and all((int(b[0]) - int(a[0])) % 4 == 1 and int(b[1:]) - int(a[1:]) == (a[0] == "4") for a, b in zip(seq, seq[1:])) and seq[-1] == "32027", f"({len(seq)}: {seq[-5:]})")
check("#10 Super Micro: June 30 = Q4, Sep 30 = Q1, Dec 31 = Q2", [es.fiscal_period(d, "0630") for d in ("2026-06-30", "2026-09-30", "2026-12-31")] == ["42026", "12027", "22027"])
es.send_text = telegram_notifier.send_text; es.SNAPSHOT_OFFSETS = (0,)
from markets import Market
async def rec(code, period="32027", age=5):
    SENT.clear(); con = logger._conn(); con.execute("DROP TABLE IF EXISTS edgar_shadow"); con.commit(); con.close()
    fil = dict(accession="a", form="10-Q", filing_date="2026-12-09", report_date="2026-10-25", period="32027", accepted_at=dt.datetime.fromtimestamp(time.time() - age, dt.timezone.utc).isoformat())
    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(code, json={"orderbook_fp": {"no_dollars": [["0.3000", "99"]]}}))) as c: await es._record(c, "NVDA", fil, [(Market("KXNVDA10Q-Q32027-10DEC26", "q", "", .5, .5, 0, "", True, []), {"10-Q"}, "2026-12-10", period)], time.time())
    return SENT[0] if SENT else None
check("#10/#11 wrong quarter and hour-old filings are ignored", asyncio.run(rec(200, period="22027")) is None and asyncio.run(rec(200, age=9e4)) is None)
check("#12 unreadable order book is reported as unknown", "result is unknown" in (asyncio.run(rec(429)) or "") and "Could have bought" in asyncio.run(rec(200)))
