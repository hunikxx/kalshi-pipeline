"""The real watcher for minutes on real trades, at a lower minimum so there are enough: every whale the poll lists must have come from the chain first."""
from common import *
import asyncio, collections, logging, statistics as st, time, httpx, polymarket_tracker as pt, chain_watch, sports, logger
logger.init_db(); MIN, SEC = 300, float(sys.argv[1]) if len(sys.argv) > 1 else 600; logging.basicConfig(level=logging.WARNING); chain, poll, tasks, done = {}, {}, set(), []
async def main():
    k = pt.PolymarketTracker(min_trade_usd=MIN); real = k._handle_trade
    async def h(tr):
        chain[tr.tx_hash, tr.wallet.lower()] = (time.time(), tr)
        if len(done) < 60: await real(tr); done.append(time.time() - chain[tr.tx_hash, tr.wallet.lower()][0])
    k._handle_trade = h; w = asyncio.create_task(k.watch_chain()); t0 = time.time()
    async with httpx.AsyncClient(timeout=10) as c:
        while time.time() < t0 + SEC + 12:
            try:
                for t in (await c.get(pt.TRADES_URL, params={"limit": 200, "filter_type": "CASH", "filter_amount": MIN, "taker_only": "true", "_cb": time.time_ns()})).json()["data"]: poll.setdefault((t["transaction_hash"], t["proxy_wallet"].lower()), (time.time(), t))
            except Exception as e: print("poll", type(e).__name__)
            await asyncio.sleep(5)
    w.cancel(); return t0, k
t0, k = asyncio.run(main()); win = {h: v for h, v in poll.items() if t0 + 8 < v[1]["timestamp"] < t0 + SEC and .05 <= v[1]["price"] <= .95}; combo = {h for h, (s, t) in win.items() if not t["slug"]}; want = win.keys() - combo; miss = [h for h in want if h not in chain]
check("the chain delivered every whale the poll listed", len(want) > 20 and not miss, f"{len(want)} over ${MIN} in {SEC / 60:.0f} min, missing {len(miss)} {[(win[h][1]['title'][:40], round(win[h][1]['size'] * win[h][1]['price']), h[0][:12]) for h in miss[:4]]}; combos left to the poll {len(combo)}")
diff = []
for h in want & chain.keys():
    a, t = chain[h][1], win[h][1]; b = (t["name"] or t["pseudonym"] or h[1][:10], t["title"], t["condition_id"], t["outcome"], t["side"], t["event_slug"] or a.event_slug, t["slug"], t["token_id"])
    if (a.name, a.market_title, a.condition_id, a.outcome, a.side, a.event_slug, a.market_slug, a.token_id) != b or abs(a.size - t["size"] * t["price"]) > .02 * a.size + .02 or abs(a.timestamp - t["timestamp"]) > 3: diff.append(((a.name, a.market_title, a.outcome, a.side, a.event_slug, round(a.size, 2), a.timestamp), b[:2] + (round(t["size"] * t["price"], 2), t["timestamp"])))
check("and read each the same way", not diff, f"different {len(diff)} {diff[:2]}")
extra = [h for h, (s, a) in chain.items() if t0 + 8 < a.timestamp < t0 + SEC - 5 and h not in poll and a.size > MIN * 1.02]; check("nothing the poll doesn't know", len(extra) <= len(chain) * .02, f"{len(extra)} of {len(chain)} {[(chain[h][1].market_title[:40], chain[h][1].size, h) for h in extra[:3]]}")
seen = sorted(chain[h][0] - chain[h][1].timestamp for h in want & chain.keys()); ahead = sorted(win[h][0] - chain[h][0] for h in want & chain.keys())
if seen: print(f"seen and looked up after the trade: median {st.median(seen):.1f}s p90 {seen[int(.9 * len(seen))]:.1f}s | ahead of the 5s poll by median {st.median(ahead):.1f}s | alert ready {st.median(done):.2f}s later (n={len(done)})")
sys.exit(bool(bad))
