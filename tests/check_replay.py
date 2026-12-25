"""Replay a recorded live feed at its real pace; compare every merged order with one rebuilt from the raw trades."""
from common import *
import gzip, asyncio, collections, json, time, market_watcher as mw, logger, sports
from markets import Market
logger.init_db(); sports.refresh_kalshi_series(); A = json.load(gzip.open(DATA / "kalshi_trades.json.gz"))
A = [dict(d["msg"], _at=at) for at, d in A if d.get("type") == "trade"]; t0 = A[0]["_at"]
mw.fetch_market_by_ticker = lambda k: Market(condition_id=k, question=k, category="", yes_price=.4, no_price=.6, volume=0, end_date="", active=True, tokens=[], open_interest=1e6); got = []; sig = []
async def main():
    w = mw.MarketWatcher(); w.signal_queue = asyncio.Queue(); po = w._process_order
    async def order(t, s): got.append((t.ticker, t.taker_side, t.created_time, t.count, round(t.value_usd, 2))); await po(t, s)
    w._process_order = order; s = time.time()
    for a in A:
        d = (a["_at"] - t0) - (time.time() - s)
        if d > .001: await asyncio.sleep(d)
        await w._handle_trade_message({"type": "trade", "msg": a})
    await asyncio.sleep(1)
    while not w.signal_queue.empty(): x = w.signal_queue.get_nowait(); sig.append((x["market"].condition_id, x["side"], round(x["size"]), round(x["price"], 2)))
    return w
w = asyncio.run(main()); g = collections.defaultdict(list)
for t in {a["trade_id"]: a for a in A}.values():
    n = int(float(t["count_fp"])); s = t["taker_outcome_side"]
    if n: g[t["market_ticker"], s, t["ts_ms"]].append((n, float(t["yes_price_dollars"] if s == "yes" else t["no_price_dollars"])))
want = [(*k, sum(n for n, _ in f), round(sum(n * p for n, p in f), 2)) for k, f in g.items()]; big = [x for x in want if x[4] >= 5000 and .05 <= x[4] / x[3] <= .85]; notsp = [x for x in big if not x[0].startswith("KXMVE") and not sports.kalshi_is_sports(x[0]) and sports._series_frequency.get(x[0].split('-')[0]) not in ('fifteen_min', 'hourly')]
near = lambda a, b: len(a) == len(b) and all(x[:4] == y[:4] and abs(x[4] - y[4]) < .02 for x, y in zip(sorted(a), sorted(b)))
check("every order in the recording was rebuilt exactly once", near(want, got) and len(want) > 2000, f"{len(A)} trades, {len(want)} orders, {sum(len(f) > 1 for f in g.values())} in pieces, {len(big)} whales ({len(notsp)} not sports)")
check("one buy per market, no sports, nothing missed", {s[0] for s in sig} == {x[0] for x in notsp} and len(sig) == len({s[0] for s in sig}), f"buys {sig}; whale orders per market {collections.Counter(x[0] for x in notsp)}; before: {sum(n * p >= 5000 for x in notsp for n, p in g[x[:3]])} buys"); check("no errors", w.stats["ws_errors"] == 0)
sys.exit(bool(bad))
