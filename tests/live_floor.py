from common import *
import importlib; importlib.reload(executor)
import httpx, time, collections, concurrent.futures as cf, config
class NoPost:
    def __call__(self, *a, **k): raise SystemExit("an order was about to be sent")
executor.kalshi_http.post = NoPost(); K = config.KALSHI_HOST; c = httpx.Client(timeout=15); ms = []; cur = ""
while len(ms) < 400:
    r = c.get(f"{K}/events", params={"status": "open", "limit": 200, "with_nested_markets": "true", **({"cursor": cur} if cur else {})})
    if r.status_code == 429: time.sleep(1); continue
    d = r.json(); cur = d.get("cursor"); ms += [m["ticker"] for e in d["events"] if e.get("category") != "Sports" for m in e.get("markets") or [] if m["status"] == "active" and float(m.get("volume_fp") or 0) > 0]
    if not cur: break
f = lambda m, k: round(float(m.get(k) or 0) * 10000)
def one(t):
    for _ in range(4):
        try:
            q = c.get(f"{K}/markets/{t}").json()["market"]; y, n = executor._best_prices(t, True), executor._best_prices(t, False); q2 = c.get(f"{K}/markets/{t}").json()["market"]
            if any(f(q, k) != f(q2, k) for k in ("yes_bid_dollars", "yes_ask_dollars", "no_bid_dollars", "no_ask_dollars")): continue   # moved while we looked
            return t, y, n, (f(q, "yes_bid_dollars"), f(q, "yes_ask_dollars") or 10000), (f(q, "no_bid_dollars"), f(q, "no_ask_dollars") or 10000)
        except (httpx.HTTPError, KeyError): time.sleep(1.5)
with cf.ThreadPoolExecutor(3) as ex: out = [x for x in ex.map(one, ms[::max(1, len(ms) // 120)][:120]) if x]
bad_ = [x for x in out if x[1] != x[3] or x[2] != x[4]]
check("best prices from the order book match Kalshi's own quotes, YES and NO", len(out) > 60 and not bad_, f"{len(out)} markets, differing: {bad_[:4]}")
sub = [x for x in out if x[1][0] % 100 or x[2][0] % 100]
wait = [x for x in out for b, a in (x[1], x[2]) if 0 < b < (b + a) / 4]
check("the floor would hold back only wide markets", all(a > 3 * b for x in wait for b, a in (x[1], x[2]) if 0 < b < (b + a) / 4), f"{len(wait)} of {2 * len(out)} sides wait; {len(sub)} markets quote fractions of a cent {[x[:3] for x in sub[:2]]}")
