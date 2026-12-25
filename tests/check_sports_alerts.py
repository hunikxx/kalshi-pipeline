"""Followed wallets' sports trades: a Telegram alert from $1,000, never a copy."""
from common import *
import asyncio, inspect, io, re, time, followed, logger, polymarket_tracker as pt, positions, sports
from rich.console import Console
logger.init_db(); followed._load(); FOL = "0xf3ce7f04dde4f8c5aed19a20e5ecd8520e5ca57a"; SP = [True]
async def is_sports(*a): return SP[0]
sports.polymarket_is_sports = is_sports; # The real message and its thresholds; only the sending itself is replaced, and there's no real token to send with
import importlib.util; config.TELEGRAM_BOT_TOKEN, config.TELEGRAM_CHANNEL_IDS = "none", ["0"]
_s = importlib.util.spec_from_file_location("tn", telegram_notifier.__file__); tn = importlib.util.module_from_spec(_s); _s.loader.exec_module(tn); tn.send_text = telegram_notifier.send_text; pt.send_whale_alert = tn.send_whale_alert
def eq(got, want): return True if got == want else f"got {got}, want {want}"
def t(name):
    def run(fn):
        try: r = asyncio.run(fn()) if inspect.iscoroutinefunction(fn) else fn(); check(name, r is True, "" if r is True else str(r)[:400])
        except Exception as e: check(name, False, f"{type(e).__name__}: {str(e)[:300]}")
    return run
async def go(size, wallet=FOL, age=1, side="BUY", outcome="T1"):
    k = pt.PolymarketTracker(min_trade_usd=5000); k.signal_queue = asyncio.Queue(); SENT.clear()
    await k._handle_trade(pt.WhaleTrade(wallet=wallet, wallet_hash="h", name="Sisyphus-", market_title="LoL: T1 vs Gen.G", condition_id="c", outcome=outcome, side=side, size=size, price=.55, timestamp=int(time.time() - age), tx_hash="x", token_id="7", end_date=None)); await asyncio.sleep(.05); return k
@t("A1 a followed wallet's sports trade of $1,000 is alerted, not copied, and says so")
async def _():
    r = []
    for side in ("BUY", "SELL"): k = await go(1000, side=side); r.append((len(SENT), k.signal_queue.qsize(), k.stats["signals_emitted"])); m = str(SENT[0]) if SENT else ""; r.append([w in m for w in ("$1,000", side + " T1", "LoL: T1 vs Gen.G", "Sisyphus-", "FOLLOWED", "sports, not copied")])
    return eq(r, [(1, 0, 0), [True] * 6] * 2)
@t("A2 a smaller one isn't")
async def _(): await go(999.5); return eq(len(SENT), 0)
@t("A3 nor is anyone else's, whatever its size")
async def _(): await go(250_000, wallet="0xsomeoneelse"); return eq(len(SENT), 0)
@t("A4 nor one that's over a minute old")
async def _(): await go(5000, age=90); return eq(len(SENT), 0)
@t("A5 the dashboard shows it")
def _():
    import dashboard; c = Console(file=io.StringIO(), width=70); c.print(dashboard.render_status()); return eq([re.sub(r"\s+", " ", l.strip("│ ")) for l in c.file.getvalue().split("\n") if "Followed" in l], ["Followed Sports alerts from $1,000"])
print(f"{len(bad)} failing"); sys.exit(bool(bad))
