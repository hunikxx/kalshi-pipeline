"""Each Polygon node on its own: with both running, one that has stopped delivering goes unnoticed."""
from common import *
import asyncio, collections, logging, time, httpx, chain_watch
SEC = 40; fills, errors = {}, {}; TRADES = "https://data-api.polymarket.com/v2/trades"; real = chain_watch.RPC_URLS; c = httpx.Client(timeout=20)
def trades(**k): return c.get(TRADES, params={"limit": 1000, "filter_type": "CASH", "_cb": time.time_ns(), **k}).json()["data"]
class Keep(logging.Handler):
    def emit(s, r): errors.setdefault(next((u for u in real if u in r.getMessage()), "?"), []).append(r.getMessage()[-120:])
chain_watch.log.addHandler(Keep())
taking = {r["proxy_wallet"] for r in trades(filter_amount=1)}
busy = [w for w, _ in collections.Counter(r["proxy_wallet"].lower() for r in trades(filter_amount=1, taker_only="false") if r["proxy_wallet"] not in taking).most_common(23)]
async def node(url):
    """watch() reads the list of nodes as it starts."""
    got = fills[url] = {}
    async def fill(f): got.setdefault((f["tx_hash"], f["wallet"].lower()), abs(time.time() - f["timestamp"]))
    chain_watch.RPC_URLS = [url]; x = asyncio.create_task(chain_watch.watch(busy, 200, fill)); await asyncio.sleep(0)
    await asyncio.sleep(SEC); x.cancel(); await asyncio.gather(x, return_exceptions=True)
async def main():
    ts = []
    for u in real: ts.append(asyncio.create_task(node(u))); await asyncio.sleep(.05)
    await asyncio.gather(*ts)
t0 = time.time(); asyncio.run(main()); time.sleep(8); chain_watch.RPC_URLS = real
def during(rows): return {(r["transaction_hash"], r["proxy_wallet"].lower()) for r in rows if t0 + 8 < r["timestamp"] < t0 + SEC - 4 and r["slug"]}  # combos (no slug) only come with the poll
whales = during(trades(filter_amount=210)); resting = set()  # which only the followed wallets' subscription carries
for w in busy: k = dict(user=w, filter_amount=1, start=int(t0)); resting |= during(trades(**k, taker_only="false")) - during(trades(**k))
for u in real:
    for what, want in (("whale's order", whales), ("followed wallet's resting order", resting)): n = len(want & fills[u].keys()); check(f"{u.split('/')[2]} delivers every {what} Polymarket lists", want and n >= .95 * len(want), f"({n} of {len(want)}) {[h[0][:12] for h in want - fills[u].keys()][:4]} {errors.get(u, '')}")
    late = sorted(fills[u].values()); check("with the right time", late and late[int(.95 * len(late))] < 5, f"(95% within {late[int(.95 * len(late))]:.1f}s of now)" if late else "")
people = collections.defaultdict(set)
for r in trades(filter_amount=5, taker_only="false"): people[r["transaction_hash"]].add(r["proxy_wallet"].lower()) if r["slug"] else None
some = [h for h, w in people.items() if len(w) > 1][:5]
async def ask(): return [await real_wallets_in(h) for h in some]
got = asyncio.run(ask()); check("everyone in a trade can be looked up", some and all(g and people[h] <= g for h, g in zip(some, got)), str([(len(people[h]), g and len(g)) for h, g in zip(some, got)]))
