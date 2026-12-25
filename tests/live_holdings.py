from common import *
import asyncio, time, httpx, json, polymarket_tracker as pt
c = httpx.Client(timeout=15); k = pt.PolymarketTracker(); T0 = time.time()
g = lambda e, **p: c.get(f"https://data-api.polymarket.com/v2/{e}", params={**p, "_cb": time.time_ns()}).json().get("data", [])
a = "0x0c0e270cf879583d6a0142fc817e05b768d0434e"   # converted 19,970 No on Van Hollen, sold none of the resulting Yes
w = dict(wallet=a, condition="0x4270ac599dd53df545ec79ef9026d53e72bfed723febe3450aaf5fdaa4f67429", outcome="No", peak=19970, faded=False, since=1796828000)
rows = g("positions", user=a, condition=w["condition"]) + g("positions", user=a, condition=w["condition"], status="CLOSED"); price = [p["current_price"] for p in rows]
got = [asyncio.run(k._whale_shares(w)), asyncio.run(k._whale_shares({**w, "since": 1796829000}))]
check("real conversion isn't read as selling; one from before our copy doesn't count", got[0] and got[0] >= 19000 and (got[1] or 0) < 100, f"held {got}, price {price}")
fol = [x["address"] for x in json.load(open(PROJECT / "followed_wallets.json"))["wallets"] if x.get("address")]; out = []; hedged = []
async def one(f):
    ps = [p for p in await asyncio.to_thread(g, "positions", user=f, limit=50) if .1 < p["current_price"] < .9 and p["current_size"] > 5000]
    both = {}
    for p in ps: both.setdefault(p["condition_id"], []).append(p["current_size"])
    hedged.extend(v for v in both.values() if len(v) == 2 and abs(v[0] - v[1]) < 1)
    ps = [p for p in ps if len(both[p["condition_id"]]) == 1]   # one-sided holdings only; the other row may be too small to list here
    if not ps: return
    p = ps[0]; t = pt.WhaleTrade(f, "h", "n", "q", p["condition_id"], p["opposite_outcome"], "BUY", 163, .5, int(time.time())); s = pt.WhaleTrade(f, "h", "n", "q", p["condition_id"], p["outcome"], "BUY", 163, .5, int(time.time()))
    b, m = await k._shares_behind(t), await k._shares_behind(s); out.append((round(p["current_size"]), round(b), round(m), k._opens_position(t, b), k._opens_position(s, m)))
async def main():
    for i in range(0, len(fol), 4): await asyncio.gather(*(one(f) for f in fol[i:i + 4]))
asyncio.run(main())
check("on followed wallets' real holdings, buying $163 of the other side is a trim and adding isn't", len(out) >= 3 and all(not o[3] and o[4] for o in out), f"{len(out)} wallets: {out[:4]}; equal on both sides: {hedged[:2]}")
print(f"{time.time()-T0:.0f}s")
