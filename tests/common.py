"""Shared by all checks: nothing here can send an order or a Telegram message, or touch the real database."""
import atexit, os, sys, pathlib, shutil, tempfile
PROJECT = pathlib.Path(__file__).resolve().parent.parent; DATA = PROJECT / "tests/data"
name = pathlib.Path(sys.argv[0]).stem; T = pathlib.Path(tempfile.mkdtemp(prefix=f"{name}_")); atexit.register(shutil.rmtree, T, ignore_errors=True)
os.environ["TRADES_DB"] = str(T / f"{name}.db")
os.environ.update(DRY_RUN="true", MAX_BET_USD="50", MAX_BET_SPORTS_USD="25", DAILY_LOSS_LIMIT_USD="200")  # not whatever .env says
sys.path.insert(0, str(PROJECT))
import wallet_scorer; wallet_scorer.STORE_PATH = T / f"{name}_wallets.json"
import telegram_notifier; SENT = []
async def _t(*a, **k): SENT.append(a[0] if a else k)
telegram_notifier.send_text = telegram_notifier.send_whale_alert = _t
import config; config.DRY_RUN = True
import httpx, kalshi_http
def _no_post(self, request, **k):  # at the bottom of every sync client, so no stub that stops fitting can let an order out
    if request.method != "GET" and "mock" not in type(self._transport).__name__.lower(): raise AssertionError(f"{request.method} {request.url} attempted by a test")
    return _send(self, request, **k)
_send, httpx.Client.send = httpx.Client.send, _no_post
import executor
async def _x(*a, **k): raise AssertionError("order attempted")
executor.execute_trade_async = _x
bad = []
def check(n, ok, info=""): bad.append(n) if not ok else None; print(f"{'OK ' if ok else 'BAD'} {n} {info}", flush=True)
import chain_watch  # asks public nodes who took part in a trade: in the checks, nobody we follow
real_wallets_in = getattr(chain_watch, "wallets_in", None)
async def _nobody(tx): return set()
chain_watch.wallets_in = _nobody
