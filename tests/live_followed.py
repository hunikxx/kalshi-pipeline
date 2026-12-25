"""Followed wallets' trades with the chain watcher off: the backup alone has to find them, each once."""
from common import *
import asyncio, collections, time, httpx, followed, polymarket_tracker as pt
TRADES = "https://data-api.polymarket.com/v2/trades"; SEC = 55
rows = httpx.get(TRADES, params={"limit": 1000, "filter_type": "CASH", "filter_amount": 100, "taker_only": "false", "_cb": time.time_ns()}, timeout=20).json()["data"]
busy = [w for w, _ in collections.Counter(r["proxy_wallet"].lower() for r in rows).most_common(23)]
followed._load(); followed._addresses.clear(); followed._addresses.update(busy); tr = pt.PolymarketTracker(); got = []; passes = []
async def h(t): got.append((time.time() - t.timestamp, t))
tr._handle_trade = h; one = tr._check_followed
async def counted(c, w): passes.append(w); return await one(c, w)
tr._check_followed = counted
async def main():
    x = asyncio.create_task(tr.watch_followed()); await asyncio.sleep(SEC); x.cancel(); await asyncio.gather(x, return_exceptions=True)
t0 = tr._started; asyncio.run(main()); end = time.time(); time.sleep(3); want = collections.Counter()  # one transaction can hold several fills of a wallet
for w in busy: want.update((r["transaction_hash"], w) for r in httpx.get(TRADES, params={"user": w, "taker_only": "false", "limit": 1000, "filter_type": "CASH", "filter_amount": 100, "start": int(t0) + 1, "_cb": time.time_ns()}, timeout=20).json()["data"] if r["timestamp"] < end - 25)
have = collections.Counter((t.tx_hash, t.wallet.lower()) for _, t in got); late = sorted(a for a, _ in got)
check("every trade of 23 busy wallets is found", want and want.keys() <= have.keys(), f"({len(want.keys() & have.keys())} of {len(want)}, {len(passes) // 23} passes)")
check("each once, none from before the start", all(have[k] == want[k] for k in want) and all(t.timestamp >= t0 for _, t in got), f"({len(got)}; {[(k[0][:12], have[k], want[k]) for k in want if have[k] != want[k]]}, {sum(n > 1 for n in want.values())} with several fills)")
if late: check("soon enough to act on", late[int(.9 * len(late))] < 30, f"(median {late[len(late) // 2]:.0f}s, 90% within {late[int(.9 * len(late))]:.0f}s)")
