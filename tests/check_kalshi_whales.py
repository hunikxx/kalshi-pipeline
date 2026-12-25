from common import *
import asyncio, json, time, httpx, io, logging, inspect, markets, market_watcher as mw, sports, logger
from markets import Market
logger.init_db(); sports._series_category.update({"P": "Politics", "Q": "Politics", "S": "Sports"}); sports.__dict__.setdefault("_series_frequency", {}).update(dict.fromkeys(("P", "Q", "S", "N", "KXX", "KXTIME", "KXNBAGAME"), "custom")); now = [time.time()]; real = time.time
def M(k): return Market(condition_id=k, question=k, category="", yes_price=.4, no_price=.6, volume=0, end_date="", active=True, tokens=[])
def W(keep=False):
    if not keep: mw.fetch_market_by_ticker = M
    w = mw.MarketWatcher(); w.signal_queue = asyncio.Queue(); w._market_lookup = {k: M(k) for k in ("P-1", "Q-1", "S-1")}; SENT.clear(); return w
n = [0]
def fill(count, price=.40, side="yes", k="P-1", ms=1, id=None):
    n[0] += 1; y = price if side == "yes" else round(1 - price, 4)
    return {"type": "trade", "msg": {"trade_id": id or f"t{n[0]}", "market_ticker": k, "yes_price_dollars": f"{y:.4f}", "no_price_dollars": f"{1 - y:.4f}", "count_fp": f"{count:.2f}", "taker_side": side, "taker_outcome_side": side, "ts": 1797997464 + ms // 1000, "ts_ms": 1797997464000 + ms}}
async def feed(w, *fills, wait=.15):
    for f in fills: await w._handle_trade_message(f)
    await asyncio.sleep(wait); out = []
    while not w.signal_queue.empty(): s = w.signal_queue.get_nowait(); out.append((s["market"].condition_id, s["side"], round(s["size"]), s["count"], round(s["price"], 4), s["cluster_count"]))
    return out
def eq(got, want): return True if got == want else f"got {got}, want {want}"
def t(name):
    def run(fn):
        try: r = asyncio.run(fn()) if inspect.iscoroutinefunction(fn) else fn(); check(name, r is True, "" if r is True else str(r)[:260])
        except Exception as e: check(name, False, f"{type(e).__name__}: {str(e)[:200]}")
        finally: mw.time.time = real
    return run
@t("K1 an order that fills in pieces is one whale, at its average price")
async def _():
    w = W()
    for f in (fill(500, .20), fill(10000, .42)): await w._handle_trade_message(f); await asyncio.sleep(.004)
    s = await feed(w, fill(10000, .42)); return eq((s, len(SENT), round(SENT[0]["value"]), SENT[0]["count"]), ([("P-1", "YES", 8500, 20500, .4146, 1)], 1, 8500, 20500))
@t("K2 pieces that are each over $5K are still one buy and one alert")
async def _(): w = W(); s = await feed(w, *[fill(20000, .40) for _ in range(5)]); return eq((s, len(SENT), w.stats["whales_detected"], w.stats["ws_trades"]), ([("P-1", "YES", 40000, 100000, .40, 1)], 1, 1, 5))
@t("K3 NO orders merge on NO's price")
async def _(): return eq(await feed(W(), fill(10000, .30, "no"), fill(10000, .32, "no")), [("P-1", "NO", 6200, 20000, .31, 1)])
@t("K4 pieces under $5K in total do nothing")
async def _(): w = W(); return eq((await feed(w, fill(4000), fill(4000)), SENT), ([], []))
@t("K5 another moment, side or market is another order")
async def _(): w = W(); return eq((await feed(w, fill(8000, ms=1), fill(8000, ms=2), fill(8000, .4, "no", ms=1), fill(8000, k="Q-1", ms=1)), SENT), ([], []))
@t("K6 a second big order in the market within 5 minutes alerts but doesn't buy, on either side")
async def _():
    w = W(); r = []; base = real()
    for at, side, ms in ((0, "yes", 1), (5, "yes", 2), (200, "no", 3), (299, "yes", 4), (301, "no", 5), (302, "yes", 6)):
        mw.time.time = lambda at=at: base + at; r.append([x[:2] for x in await feed(w, fill(20000, .40, side, ms=ms))])
    return eq((r, len(SENT)), ([[("P-1", "YES")], [], [], [], [("P-1", "NO")], []], 6))
@t("K7 the wait is per market")
async def _(): w = W(); a = await feed(w, fill(20000, ms=1)); b = await feed(w, fill(20000, k="Q-1", ms=2)); return eq((len(a), len(b)), (1, 1))
@t("K8 only whales on the same side make a cluster")
async def _():
    w = W(); base = real(); r = []
    for at, side, ms in ((0, "yes", 1), (100, "no", 2), (310, "yes", 3)): mw.time.time = lambda at=at: base + at; r += await feed(w, fill(20000, .40, side, ms=ms))
    return eq([x[5] for x in r], [1, 2])
@t("K9 a piece delivered twice counts once")
async def _(): return eq(await feed(W(), fill(8000, id="a"), fill(8000, id="a"), fill(8000, id="b")), [("P-1", "YES", 6400, 16000, .40, 1)])
@t("K10 the newest trades are remembered, the oldest forgotten")
async def _():
    w = W(); m = [fill(1, ms=i, id=f"x{i}") for i in range(200_050)]
    for x in m: await w._handle_trade_message(x)
    k = w.stats["ws_trades"]
    for x in m[-90_000:]: await w._handle_trade_message(x)
    a = w.stats["ws_trades"] - k; await w._handle_trade_message(m[0]); await asyncio.sleep(.2); return eq((k, a, w.stats["ws_trades"] - k, len(w._seen_trade_ids) <= 200_000), (200_050, 0, 1, True))
@t("K11 a slow market lookup doesn't hold up the feed or other whales")
async def _():
    w = W(); mw.fetch_market_by_ticker = lambda k: (time.sleep(.6 if k == "P-9" else 0), M(k))[1]; t0 = real(); await w._handle_trade_message(fill(20000, k="P-9", ms=1)); await asyncio.sleep(.1); await w._handle_trade_message(fill(20000, ms=2)); a = await feed(w, fill(1, ms=3), wait=.15); el = real() - t0; await asyncio.sleep(.7); b = w.signal_queue.qsize()
    return eq((a, el < .5, b), ([("P-1", "YES", 8000, 20000, .4, 1)], True, 1))
@t("K12 an error on one order is reported and the next one still works")
async def _():
    w = W(); keep = mw.logger.log_flow_alert; h = logging.StreamHandler(io.StringIO()); mw.log.addHandler(h)
    def boom(**k): raise RuntimeError("disk")
    mw.logger.log_flow_alert = boom; a = await feed(w, fill(20000, ms=1)); mw.logger.log_flow_alert = keep; b = await feed(w, fill(20000, ms=2)); mw.log.removeHandler(h)
    return eq((a, len(b), w.stats["ws_errors"], "disk" in h.stream.getvalue()), ([], 1, 1, True))
@t("K13 the merge adds under 0.1s")
async def _(): w = W(); t0 = real(); await w._handle_trade_message(fill(20000)); await asyncio.wait_for(w.signal_queue.get(), 1); el = real() - t0; return True if el < .1 else f"{el:.3f}s"
@t("K14 sports still never trade, and don't use up the wait")
async def _(): w = W(); a = await feed(w, fill(20000, k="S-1")); return eq((a, len(SENT), SENT[0]["sports"]), ([], 1, True))
@t("K15 price limits apply to the order's average price")
async def _(): w = W(); return eq((await feed(w, fill(20000, .84), fill(20000, .90)), await feed(w, fill(20000, .80, ms=2), fill(20000, .88, ms=2))), ([], [("P-1", "YES", 33600, 40000, .84, 1)]))
class R:
    status_code = 200
    def __init__(s, d): s.d = d
    def json(s): return s.d
    def raise_for_status(s): pass
@t("K16 open interest is read from Kalshi's current field")
def _():
    m = {"ticker": "P-1", "title": "q", "status": "active", "last_price_dollars": "0.4", "open_interest_fp": "1234.00"}; markets.auth_headers = lambda *a: {}; keep = markets.kalshi_http.get
    try:
        markets.kalshi_http.get = lambda u, **k: R({"events": [{"category": "Politics", "series_ticker": "P", "markets": [m]}]}) if u.endswith("/events") else R({"market": m, "series": {}})
        return eq((markets.fetch_active_markets(5)[0].open_interest, markets.fetch_market_by_ticker("P-1").open_interest), (1234.0, 1234.0))
    finally: markets.kalshi_http.get = keep

import pipeline, config
@t("K17 a buy is sized on the market's current open interest, not what it was when first seen")
async def _():
    n_ = []
    def fresh(k): n_.append(k); m = M(k); m.open_interest = 5e6; return m
    w = W(); w._market_lookup["P-1"].open_interest = 10.; mw.fetch_market_by_ticker = fresh; await w._handle_trade_message(fill(20000)); await asyncio.sleep(.15); a = w.signal_queue.get_nowait()["market"].open_interest
    mw.fetch_market_by_ticker = lambda k: None; w._market_lookup["Q-1"].open_interest = 10.; await w._handle_trade_message(fill(20000, k="Q-1", ms=2)); await asyncio.sleep(.15); b = w.signal_queue.get_nowait()["market"].open_interest
    return eq((a, n_, b), (5e6, ["P-1"], 0))
@t("K18 a market seen for the first time is looked up once, not twice; sports and repeats aren't looked up again")
async def _():
    n_ = []; mw.fetch_market_by_ticker = lambda k: (n_.append(k), M(k))[1]; w = W(keep=True)
    await feed(w, fill(20000, k="P-7")); a = list(n_); await feed(w, fill(20000, k="P-7", ms=2), fill(20000, k="S-1", ms=3)); return eq((a, n_), (["P-7"], ["P-7"]))
@t("K19 two orders at once in one market are still one buy")
async def _():
    mw.fetch_market_by_ticker = lambda k: (time.sleep(.05), M(k))[1]; w = W(keep=True); return eq((len(await feed(w, fill(20000, ms=1), fill(20000, ms=2), fill(20000, side="no", ms=3), wait=.4)), len(SENT)), (1, 3))
@t("K20 orders at exactly $0.05 and $0.85 are within the limits, whatever their size")
def _():
    import random; rnd = random.Random(5); lost = []
    for y, side in ((.85, "yes"), (.05, "yes"), (.15, "no"), (.95, "no")):
        for n_ in (1, 12):
            for _ in range(3000):
                o = mw._merge([mw.KalshiTrade("i", "P-1", rnd.randint(1, 90000), y, round(1 - y, 4), side, 1) for _ in range(n_)])
                if not .05 <= o.side_price <= .85: lost.append((y, side, n_))
    hi = mw._merge([mw.KalshiTrade("i", "P-1", 9999, .85, .15, "yes", 1), mw.KalshiTrade("i", "P-1", 1, .86, .14, "yes", 1)]); return eq((len(lost), hi.side_price > .85), (0, True))
@t("K22 pieces that waited in the socket while the bot was busy still join their order")
async def _():
    w = W(); r = []; q = asyncio.Queue(); loop = asyncio.get_running_loop(); a, b = __import__("socket").socketpair(); rd, wr = await asyncio.open_connection(sock=a)
    async def reader():
        while line := await rd.readline(): await w._handle_trade_message(json.loads(line))
    k = asyncio.create_task(reader()); send = lambda f: b.sendall(json.dumps(f).encode() + b"\n")
    for i in range(12):
        w._last_signal.clear(); send(fill(10000, ms=i)); await asyncio.sleep(.01); send(fill(10000, ms=i)); time.sleep(.09); await asyncio.sleep(.12); r.append([w.signal_queue.get_nowait()["count"] for _ in range(w.signal_queue.qsize())])
    k.cancel(); wr.close(); b.close(); return eq(r, [[20000]] * 12)
@t("K23 the market lookup skips Kalshi's shared cache")
def _():
    keep, seen, markets.auth_headers = markets.kalshi_http.get, [], lambda *a: {}
    try: markets.kalshi_http.get = lambda u, **k: (seen.append(k.get("params")), R({"market": {"ticker": "P-1", "title": "q"}}))[1]; markets.fetch_market_by_ticker("P-1"); time.sleep(.002); markets.fetch_market_by_ticker("P-1")
    finally: markets.kalshi_http.get = keep
    return True if all(seen) and seen[0] != seen[1] else str(seen)
import datetime as dt
def at(h): return (dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=h)).strftime("%Y-%m-%dT%H:%M:%SZ")
def short(k, h, legs=()): m = M(k); m.end_date = at(h) if h is not None else ""; m.legs = list(legs); return m
sports._series_category.update({"F": "Crypto", "H": "Financials", "TPS": "Politics", "NEW": "Politics", "KXMVE": "Exotics"}); sports._series_frequency.update({"F": "fifteen_min", "H": "hourly", "TPS": "hourly", "KXMVE": "custom"})
@t("S1 whales in 15-minute and hourly markets are alerted at the sports threshold, but not copied")
async def _():
    now_ = {"F-1": short("F-1", .2), "H-1": short("H-1", 20), "P-1": short("P-1", .2), "S-1": short("S-1", 3)}; mw.fetch_market_by_ticker = now_.get; w = W(keep=True); w._market_lookup = dict(now_)
    r = await feed(w, *[fill(50000, k=k, ms=i) for i, k in enumerate(now_)]); return eq(([x[0] for x in r], {x["title"]: x["sports"] for x in SENT}, w.stats["whales_detected"]), (["P-1"], {"F-1": True, "H-1": True, "P-1": False, "S-1": True}, 4))
@t("S2 long markets in a series labelled hourly are copied: a week-long price, a mislabelled politics series")
def _(): return eq([sports.kalshi_is_short(m.condition_id, m.end_date, m.legs) for m in (short("H-1", 24), short("H-1", 25), short("H-1", 27), short("H-1", 168), short("TPS-1", 2000), short("P-1", 1))], [True, True, False, False, False, False])
@t("S3 unknown length counts as short only near the close, or if that's unknown too")
def _(): return eq([sports.kalshi_is_short("NEW-1", at(1)), sports.kalshi_is_short("NEW-1", at(500)), sports.kalshi_is_short("NEW-1", ""), sports.kalshi_is_short("H-1", ""), sports.kalshi_is_short("P-1", "")], [True, False, True, True, False])
@t("S4 a combo is short if any leg is")
def _(): return eq([sports.kalshi_is_short("KXMVE-1", at(1), l) for l in (["P-1", "F-1"], ["P-1"], [])], [True, False, False])
@t("S5 lengths come with the series list, or from a lookup if only the category is known")
def _():
    keep = httpx.get; sports._series_loaded_at = 0; n_ = []; sports._series_frequency.pop("NEW", None)
    try:
        httpx.get = lambda *a, **k: R({"series": [{"ticker": "ZZ", "category": "Crypto", "frequency": "hourly"}]}); sports.refresh_kalshi_series()
        httpx.get = lambda u, **k: (n_.append(u.split("/")[-1]), R({"series": {"category": "Politics", "frequency": "weekly"}}))[1]; sports.ensure_kalshi_series(["ZZ-1", "NEW-1", "P-1"]); sports.ensure_kalshi_series(["NEW-1"])
    finally: httpx.get = keep
    return eq((sports.kalshi_is_short("ZZ-1", at(1)), n_, sports.kalshi_is_short("NEW-1", at(1))), (True, ["NEW"], False))
@t("S6 a Polymarket event is sports if tagged so, or with a sport's name: Polymarket leaves the tag off some")
async def _():
    keep = sports._gamma; r = []
    for tags in (["sports", "nba"], ["nfl", "division", "football", "nfc-south"], ["tennis", "atp"], ["ufc", "mma"], ["nfl", "super-bowl", "music"], ["politics", "trump"], ["esports", "gaming"], []):
        async def g(c, u): return {"tags": [{"slug": x} for x in tags]}
        sports._gamma = g; sports._poly_event_sports.clear(); r.append(await sports.polymarket_is_sports("e"))
    sports._gamma = keep; return eq(r, [True, True, True, True, False, False, False, True])
@t("S7 a short market whose lookup failed still gets the higher alert threshold; an ordinary one doesn't")
async def _():
    mw.fetch_market_by_ticker = lambda k: None; w = W(keep=True); w._market_lookup = {}; r = await feed(w, fill(50000, k="F-1"), fill(50000, k="P-1", ms=2)); return eq((r, {x["title"]: x["sports"] for x in SENT}), ([], {"F-1": True, "P-1": False}))
async def bets(*cases):
    p = pipeline.PipelineV4(); p.market_watcher.signal_queue = asyncio.Queue(); p.signal_queue = asyncio.Queue(); out = []
    for count, oi, price in cases: m = M("P-1"); m.open_interest = oi; p.market_watcher.signal_queue.put_nowait({"type": "flow_signal", "market": m, "side": "YES", "size": count * price, "price": price, "count": count, "cluster_count": 1, "traded_at": time.time()})
    k = asyncio.create_task(p._process_flow_signals()); await asyncio.sleep(.05); k.cancel()
    while not p.signal_queue.empty(): out.append(p.signal_queue.get_nowait().bet_amount)
    return out
@t("K21 bets grow with the share of the market's contracts the whale took")
async def _(): return eq(await bets((10000, 1e6, .65), (100000, 1e6, .65), (250000, 1e6, .65), (900000, 1e6, .65), (10000, 0, .65)), [2.0, 20.0, 50.0, 50.0, 20.0])
print(f"{len(bad)} failing"); sys.exit(bool(bad))
