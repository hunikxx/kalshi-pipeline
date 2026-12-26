from common import *
import asyncio, pipeline, logging, collections
errs = []
class H(logging.Handler):
    def emit(s, r): errs.append(f"{r.name}:{r.levelname}:{r.getMessage()[:110]}") if r.levelno >= 30 else None
logging.getLogger().addHandler(H())
import positions, httpx, time
def no(*a, **k): raise AssertionError("order sent")
executor._place = no; done = []
async def real_exec(sig): r = await asyncio.get_event_loop().run_in_executor(None, executor.execute_trade, sig); done.append((sig.market.condition_id, sig.is_exit, r["status"])); return r
pipeline.execute_trade_async = real_exec
K = config.KALSHI_HOST; g = lambda **p: httpx.get(f"{K}/markets", params={"status": "open", "limit": 200, **p}, timeout=15).json()["markets"]
norm, cur = [], ""
for _ in range(8):  # the first pages can be all long shots
    r = httpx.get(f"{K}/markets", params={"status": "open", "limit": 1000, "mve_filter": "exclude", "max_close_ts": int(time.time()) + 90 * 86400, "min_close_ts": int(time.time()) + 86400, "cursor": cur}, timeout=15).json(); cur = r.get("cursor")
    norm += [m for m in r["markets"] if .1 < float(m["yes_bid_dollars"]) < .9]
    if len(norm) > 1 or not cur: break
combo = g(mve_filter="only")[0]["ticker"]
rich, poor = norm[0], norm[-1]; b = float(rich["yes_bid_dollars"])
positions.record_buy(rich["ticker"], rich["title"], "YES", 10, b / 2); positions.record_buy(poor["ticker"], poor["title"], "YES", 10, .9); positions.record_buy(combo, "combo", "NO", 5, .95)
import market_watcher, polymarket_tracker
for m in (pipeline, market_watcher, polymarket_tracker): 
    for n in ("send_text", "send_whale_alert"):
        if hasattr(m, n): setattr(m, n, telegram_notifier.send_text)
import edgar_shadow; edgar_shadow.send_text = telegram_notifier.send_text
p = pipeline.PipelineV4(); known_at = []
async def main():
    t = asyncio.create_task(p.run()); t0 = time.time()
    while time.time() - t0 < 55 or not known_at and time.time() - t0 < 150:  # slower at busy hours
        await asyncio.sleep(1)
        if not known_at and p.poly_tracker.followed_known(): known_at.append((round(time.time() - t0), len(p.poly_tracker.index)))
    t.cancel()
    try: await t
    except asyncio.CancelledError: pass
asyncio.run(main())
from markets import fetch_quotes
check("saved position past its target sold in dry run, others kept", (rich["ticker"], True, "dry_run") in done and {p.ticker for p in positions.all_open()} >= {poor["ticker"], combo} and not positions.get(rich["ticker"]), str(done[:3]))
check("live bids readable, combo included", set(fetch_quotes([rich["ticker"], combo])) == {rich["ticker"], combo})
check("Kalshi positions readable (read-only)", isinstance(executor.held_positions(), dict), str(executor.held_positions()))
pt_ = p.poly_tracker; W_ = "0x458af96ee6b79565c40516940a9f4f9d6f9643f1"
r_ = httpx.get("https://data-api.polymarket.com/v2/trades", params={"limit": 50, "filter_type": "CASH", "filter_amount": 2000, "_cb": time.time_ns()}, timeout=15).json()["data"]
bt = [t for t in r_ if t["side"] == "BUY"][:4]; res = []
def undone(x):
    """Shares of its buy the wallet has since sold, or offset by buying the other outcome."""
    r = httpx.get("https://data-api.polymarket.com/v2/trades", params={"user": x.wallet, "condition": x.condition_id, "taker_only": "false", "limit": 500, "_cb": time.time_ns()}, timeout=15).json()["data"]
    return sum(t["size"] for t in r if t["timestamp"] >= x.timestamp - 5 and (t["side"] == "SELL") == (t["outcome"] == x.outcome))
for i, t in enumerate(bt):
    x = polymarket_tracker.WhaleTrade(t["proxy_wallet"], "h", "n", "q", t["condition_id"], t["outcome"], "BUY", t["size"] * t["price"], t["price"], t["timestamp"]); behind = asyncio.run(pt_._shares_behind(x))
    if behind is None: print('   lookup failed:', errs[-1:]); continue
    w = dict(wallet=x.wallet, condition=x.condition_id, outcome=x.outcome, peak=max(0, min(x.shares, behind)), faded=False, since=x.timestamp)
    positions.record_buy(f"X{i}", "q", "YES", 1, .5, w); res.append((round(x.shares), round(behind), round(asyncio.run(pt_._whale_shares(w)) or -1), asyncio.run(pt_._whale_left(positions.get(f"X{i}"), w)) and undone(x) < .4 * w["peak"])); positions.remove(f"X{i}")
check("wallets that just bought $2K+ aren't seen as having left, unless they have", len(res) > 1 and not any(x[3] for x in res), str(res))
check("no task crashed", not any("crashed" in e for e in errs), str([e for e in errs if "crashed" in e][:3]))
check("market index loaded while everything else runs", len(p.poly_tracker.index) > 30000, f"({len(p.poly_tracker.index)})")
c_ = positions.logger._conn(); n_ = c_.execute("select count(*) from followed_bets").fetchone()[0]; c_.close(); check("what the followed wallets hold is known soon after the start", known_at and known_at[0][1] > 30000 and n_ > 5, f"({n_} bets on Kalshi's markets, after {known_at[0][0] if known_at else '?'}s)")
s = p.market_watcher.stats; check("Kalshi feed kept up", s["ws_trades"] > 500 and s["ws_errors"] == 0, f"(ws_trades={s['ws_trades']}, errors={s['ws_errors']})")
check("Polymarket polled", p.poly_tracker.stats["polls"] > 3, f"(polls={p.poly_tracker.stats['polls']}, followed={p.poly_tracker.stats.get('followed_trades', 0)})")
print("   warnings:", collections.Counter(errs).most_common(5))
