"""The Mac logs in before Wi-Fi is up: the bot starts without a network, and must sort itself out once there is one."""
from common import *
import asyncio, socket, time, collections, logging, logger, pipeline, market_watcher, polymarket_tracker, edgar_shadow, sports, executor; from rich.console import Console
OFF = float(sys.argv[1]) if len(sys.argv) > 1 else 25; t0 = time.time(); real = socket.getaddrinfo
def gai(host, *a, **k):
    if time.time() < t0 + OFF: raise socket.gaierror(8, "nodename nor servname provided, or not known")
    return real(host, *a, **k)
socket.getaddrinfo = gai
def no(*a, **k): raise AssertionError("order sent")
executor._place = no
for m in (pipeline, market_watcher, polymarket_tracker, edgar_shadow):
    for n in ("send_text", "send_whale_alert"):
        if hasattr(m, n): setattr(m, n, telegram_notifier.send_text)
p = pipeline.PipelineV4()
async def main():
    x = asyncio.create_task(p.run()); feeds = lambda: p.market_watcher._ws_connected and p.market_watcher.stats["ws_trades"] > 200 and p.poly_tracker._primed and len(sports._series_category) > 1000 and p.market_watcher.all_markets
    while time.time() < t0 + OFF: await asyncio.sleep(.2)
    print("network back; trades so far", p.market_watcher.stats["ws_trades"], "| crashed tasks reported:", len(SENT)); s = time.time()
    while time.time() < s + 60 and not feeds(): await asyncio.sleep(.5)
    fed = bool(feeds())
    while time.time() < s + 180 and len(p.poly_tracker.index) < 30000: await asyncio.sleep(.5)  # 90 pages, slower at busy hours
    r = dict(feed=p.market_watcher._ws_connected, trades=p.market_watcher.stats["ws_trades"], index=len(p.poly_tracker.index), polled=p.poly_tracker._primed, series=len(sports._series_category), markets=len(p.market_watcher.all_markets), after=round(time.time() - s)); alive = not x.done(); x.cancel(); await asyncio.wait([x], timeout=5); return fed and r["index"] > 30000 and alive, r
good, r = asyncio.run(main()); check(f"started {OFF:.0f}s before the network, the feeds work within a minute of it and the market index within three", good, str(r)); print("messages to Telegram meanwhile:", collections.Counter(str(x)[:60] for x in SENT).most_common(4)); sys.exit(bool(bad))
