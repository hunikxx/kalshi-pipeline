from common import *
import asyncio, time, httpx, statistics as st, followed, chain_watch, polymarket_tracker as pt
rows = httpx.get("https://data-api.polymarket.com/v2/trades", params={"limit": 1000, "_cb": time.time_ns()}, timeout=20).json()["data"]
import collections
busy = [w for w, _ in collections.Counter(r["proxy_wallet"] for r in rows).most_common(8)]
followed._load(); followed._addresses.clear(); followed._addresses.update(busy)
tr = pt.PolymarketTracker(); got = []; lat = []; pt.FOLLOWED_MIN_USD = 1
orig = chain_watch.decode_fill
def dec(e): f = orig(e); lat.append(time.time() - f["timestamp"]) if e.get("blockTimestamp") else None; return f
chain_watch.decode_fill = dec
async def h(t): got.append((time.time() - t.timestamp, t))
tr._handle_trade = h
async def main():
    try: await asyncio.wait_for(tr.watch_chain(), 45)
    except asyncio.TimeoutError: pass
asyncio.run(main())
check("live fills received", len(lat) > 5, f"({len(lat)} fills from 8 busy wallets in 45s)")
if lat: check("chain latency", st.median(lat) < 3, f"(median {st.median(lat):.2f}s, max {max(lat):.2f}s after the block)")
if got: check("ready to act, market looked up", st.median(g[0] for g in got) < 4, f"(median {st.median(g[0] for g in got):.2f}s; e.g. {got[0][1].side} {got[0][1].outcome!r} ${got[0][1].size:,.0f} @ {got[0][1].price:.2f} {got[0][1].market_title[:40]!r})")
api = {}
time.sleep(9)
for w in busy:
    for r in httpx.get("https://data-api.polymarket.com/v2/trades", params={"user": w, "limit": 300, "taker_only": "false", "_cb": time.time_ns()}, timeout=20).json()["data"]: api.setdefault((r["transaction_hash"], r["proxy_wallet"].lower()), []).append(r)
m = n = 0
for _, t in got:
    rs = [r for r in api.get((t.tx_hash, t.wallet), []) if r["title"] == t.market_title and r["outcome"] == t.outcome and r["side"] == t.side]
    if (t.tx_hash, t.wallet) in api: n += 1; m += bool(rs) and any(abs(r["price"] - t.price) < 0.02 for r in rs)
check("market, outcome, side and price agree with Polymarket's API", n and m / n > 0.97, f"({m}/{n})")
