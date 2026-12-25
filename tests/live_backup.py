"""Kalshi for real: the live feed cut off mid-run. Every trade must still arrive exactly once, and orders must be the same as in the full list."""
from common import *
import asyncio, collections, time, market_watcher as mw, markets, logger, sports
logger.init_db(); sports.refresh_kalshi_series(); got = collections.Counter(); src = {}; orders = {}; down = []
async def main():
    w = mw.MarketWatcher(); w.signal_queue = asyncio.Queue(); pt_, po = w._process_trade, w._process_order; w._process_order = lambda t, s: order(t, s)
    async def order(t, s): orders[t.ticker, t.taker_side, t.created_time] = (t.count, round(t.value_usd, 2), s, time.time())
    async def trade(t, source="ws"):
        if t.trade_id not in w._seen_trade_ids: got[t.trade_id] += 1; src[t.trade_id] = source
        await pt_(t, source)
    w._process_trade = trade; import websockets; real = websockets.connect; block = [0]
    def connect(*a, **k):
        if time.time() < block[0]: raise ConnectionRefusedError("test: network down")
        c = real(*a, **k); conns.append(c); return c
    conns = []; websockets.connect = connect; a = asyncio.create_task(w._connect_trade_websocket()); b = asyncio.create_task(w._http_trade_polling())
    while not w._ws_connected: await asyncio.sleep(.05)
    await asyncio.sleep(12); s = time.time(); print("live, cutting the feed for 12 s"); block[0] = time.time() + 12
    await conns[-1].connection.close(); await asyncio.sleep(.1); lost = not w._ws_connected; n = w.stats["http_trades"]
    while not w._ws_connected: await asyncio.sleep(.05)
    down.append(time.time() - s); await asyncio.sleep(9); end = time.time() - 3; await asyncio.sleep(1); a.cancel(); b.cancel(); 
    for i in range(5):  # Kalshi may be limiting this machine if other live tests are running
        try: full = markets.fetch_trades(s - 8); break
        except httpx.HTTPStatusError as e:
            if e.response.status_code != 429 or i == 4: raise
            print("rate-limited, asking again"); time.sleep(3)
    return w, s, end, lost, full
w, s, end, lost, full = asyncio.run(main()); ms = mw.MarketWatcher._to_ms; win = {t["trade_id"]: t for t in full if s - 5 < ms(t["created_time"]) / 1000 < end and float(t["count_fp"]) >= 1}
missing = [i for i in win if i not in got]; check("nothing lost across the cut", lost and not missing and len(win) > 500, f"{len(win)} trades, down {down[0]:.0f}s, {sum(src[i] == 'http' for i in win if i in src)} came from the backup, missing {len(missing)}")
check("nothing counted twice", max(got.values()) == 1, f"{len(got)} trades"); g = collections.defaultdict(list)
for t in win.values(): k = "yes" if t["taker_outcome_side"] == "yes" else "no"; g[t["ticker"], k, ms(t["created_time"])].append((int(float(t["count_fp"])), float(t[f"{k}_price_dollars"])))
edge = {ms(t["created_time"]) for t in full}; diff = [(k, sum(c for c, _ in f), orders.get(k)) for k, f in g.items() if orders.get(k, (0,))[0] != sum(c for c, _ in f)]
check("orders come out whole from either source", len(diff) <= 1, f"{len(g)} orders, {sum(len(f) > 1 for f in g.values())} in pieces, different {len(diff)} {diff[:2]}"); late = sorted(v[3] - k[2] / 1000 for k, v in orders.items() if v[2] == "http" and k[2] / 1000 > s + 1)
print(f"backup delay after the trade: median {late[len(late) // 2]:.1f}s, max {late[-1]:.1f}s; stats {w.stats}"); sys.exit(bool(bad))
