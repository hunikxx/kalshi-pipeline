"""Run the real watcher on Kalshi's live feed; rebuild whale orders independently from the raw messages and compare."""
from common import *
import asyncio, collections, json, time, market_watcher as mw, logger, sports, pipeline, config
logger.init_db(); sports.refresh_kalshi_series(); raw = collections.OrderedDict(); got = []; sig = []; lag = []
async def main():
    w = mw.MarketWatcher(); w.signal_queue = asyncio.Queue(); w._http_poll_interval = 999; h = w._handle_trade_message; po = w._process_order; first = {}
    async def handle(d):
        if d.get("type") == "trade":
            m = d["msg"]
            for t in m.get("trades") or [m]: raw.setdefault(t["trade_id"], t); first.setdefault((t["market_ticker"], t["taker_outcome_side"], t["ts_ms"]), time.time())
        await h(d)
    async def order(t, s):
        lag.append(time.time() - first[t.ticker, t.taker_side, t.created_time])
        if t.value_usd >= 5000 and .05 <= t.side_price <= .85: got.append((t.ticker, t.taker_side, t.created_time, t.count))
        await po(t, s)
    w._handle_trade_message, w._process_order = handle, order; k = asyncio.create_task(w._connect_trade_websocket()); await asyncio.sleep(50); k.cancel(); await asyncio.sleep(1.5)
    while not w.signal_queue.empty(): s = w.signal_queue.get_nowait(); sig.append((s["market"].condition_id, s["side"], round(s["size"]), round(s["price"], 2), s["count"], round(s["market"].open_interest), s["market"].question[:40]))
    return w
w = asyncio.run(main()); check("the feed delivered data", len(raw) > 1000, str(len(raw))); g = collections.defaultdict(list)
for t in raw.values(): g[t["market_ticker"], t["taker_outcome_side"], t["ts_ms"]].append((int(float(t["count_fp"])), float(t["yes_price_dollars"] if t["taker_outcome_side"] == "yes" else t["no_price_dollars"])))
want = []
for k, f in g.items():
    n = sum(c for c, _ in f); v = sum(c * p for c, p in f)
    if n and v >= 5000 and .05 <= v / n <= .85: want.append((*k, n))
single = sum(any(c * p >= 5000 for c, p in g[x[:3]]) for x in want); pieces = sum(sum(c * p >= 5000 for c, p in f) for f in g.values())
check("every whale order in the raw feed was rebuilt exactly once", sorted(want) == sorted(got), f"{len(raw)} trades, {len(g)} orders, {len(want)} whales; {len(want) - single} of them had no single $5K piece; {pieces} single $5K pieces" + ("" if sorted(want) == sorted(got) else f" want {sorted(want)[:4]} got {sorted(got)[:4]}"))
check("no errors, nothing left half-merged", w.stats["ws_errors"] == 0 and not w._fills and not w._orders, str(w.stats)); lag.sort()
check("one buy signal per market, none on sports", len({s[0] for s in sig}) == len(sig) and not any(sports.kalshi_is_sports(s[0]) for s in sig if not s[0].startswith("KXMVE")), f"{len(sig)} signals"); print("wait from first piece, ms: median", round(lag[len(lag)//2] * 1000), "p99", round(lag[int(len(lag) * .99)] * 1000), "max", round(lag[-1] * 1000))
for s in sig: print("  ", s, "share of open interest", f"{s[4] / s[5]:.2%}" if s[5] else "unknown")
sys.exit(bool(bad))
