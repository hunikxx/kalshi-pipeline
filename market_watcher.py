"""
Kalshi Market Watcher — loads all markets + real-time trade feed.
Uses WebSocket `trade` channel for instant whale detection (like polymaster).
While it's down, polls /markets/trades instead, which lists every trade too.
"""
from __future__ import annotations

import asyncio
import json
import time
import logging
from datetime import datetime, timezone, timedelta
from dataclasses import dataclass, field, replace

import sports
from telegram_notifier import send_whale_alert

import config
from markets import Market, fetch_active_markets, fetch_market_by_ticker, fetch_trades
from kalshi_auth import auth_headers
from rich.console import Console
from rich.markup import escape
import logger

_console = Console()
log = logging.getLogger(__name__)

WHALE_THRESHOLD_USD = 5000  # minimum trade value to display (dim)
WHALE_ALERT_USD = 5000  # threshold for whale alert + auto-trade (non-sports only)
MERGE_SECONDS = 0.05  # wait this long for the rest of an order's fills; they arrive within about 15 ms
SILENCE_SECONDS = 15  # reconnect if the live feed delivers nothing for this long
MAX_TRADE_AGE_SECONDS = 60  # trades missed for longer than this have no edge left
REPEAT_SECONDS = 300  # after a buy signal, ignore other whales in the same market for this long


@dataclass
class KalshiTrade:
    """A single executed trade on Kalshi."""
    trade_id: str
    ticker: str
    count: int  # number of contracts
    yes_price: float  # 0-100 cents
    no_price: float
    taker_side: str  # "yes" or "no"
    created_time: int  # in ms; every fill of one order has the same
    market_title: str = ""

    @property
    def price_dollars(self) -> float:
        """Price in dollars (0-1 range)."""
        return self.yes_price

    @property
    def side_price(self) -> float:
        """Price of the side the taker bought (0-1 range)."""
        return self.yes_price if self.taker_side == "yes" else 1.0 - self.yes_price

    @property
    def value_usd(self) -> float:
        """Trade value in USD = price × count."""
        price = self.price_dollars
        if self.taker_side == "no":
            price = 1.0 - price
        return price * self.count

    @property
    def side_label(self) -> str:
        return "YES" if self.taker_side == "yes" else "NO"


def _merge(fills: list[KalshiTrade]) -> KalshiTrade:
    """One order from its fills, at the average price."""
    count = sum(f.count for f in fills)
    return replace(
        fills[0], count=count,
        # Rounded so an order at exactly the price limit isn't pushed past it
        yes_price=round(sum(f.yes_price * f.count for f in fills) / count, 6),
        no_price=round(sum(f.no_price * f.count for f in fills) / count, 6),
    )


class MarketWatcher:
    """Loads Kalshi markets + streams trades via WebSocket."""

    def __init__(self):
        self.all_markets: list[Market] = []
        self.tracked_markets: list[Market] = []  # alias for compatibility
        self._market_lookup: dict[str, Market] = {}  # ticker → Market
        self._refresh_interval = 300
        self._ws_connected = False  # and delivering trades
        self._missed_some = True  # trades since the live feed last worked still have to be fetched
        self._heard_at = 0.0  # when the live feed last delivered a trade
        self._traded_at = 0.0  # and when that trade was made: after a sleep, old ones can still be waiting to be read
        self._seen_trade_ids: dict[str, None] = {}  # oldest first
        self._fills: dict[tuple, list[KalshiTrade]] = {}  # (ticker, side, time) → fills of one order so far
        self._orders: set[asyncio.Task] = set()  # whale orders being processed
        self._last_signal = logger.recent_buys("flow", REPEAT_SECONDS)  # ticker → time of the last buy signal
        self._last_ws_error_log = 0.0
        self._http_poll_interval = 3  # seconds between HTTP polls
        self.flow_alerts: list[dict] = []
        self._whale_cluster: dict[tuple[str, str], list[float]] = {}  # (ticker, side) → [timestamps]
        self.signal_queue: asyncio.Queue | None = None
        self.stats = {
            "ws_messages": 0,
            "ws_trades": 0,
            "http_trades": 0,
            "market_refreshes": 0,
            "whales_detected": 0,
            "ws_errors": 0,
        }

    async def refresh_markets(self):
        """Fetch all markets from Kalshi API."""
        try:
            await asyncio.get_event_loop().run_in_executor(None, sports.refresh_kalshi_series)
            all_markets = await asyncio.get_event_loop().run_in_executor(
                None, lambda: fetch_active_markets(limit=1000)
            )
            if len(all_markets) < len(self.all_markets) / 2:
                raise RuntimeError(f"only {len(all_markets)} markets came back, keeping the last {len(self.all_markets)}")
            self.all_markets[:] = all_markets  # in place: the Polymarket tracker shares this list
            self.tracked_markets = self.all_markets

            # Build lookup by ticker
            self._market_lookup = {m.condition_id: m for m in all_markets}

            self.stats["market_refreshes"] += 1
            _console.print(
                f"  [bright_green][kalshi][/bright_green] "
                f"Loaded {len(self.all_markets)} markets"
            )

        except Exception as e:
            _console.print(f"  [red][kalshi][/red] Market refresh error: {e}")

    async def _process_trade(self, trade: KalshiTrade, source: str = "ws"):
        """Collect the fills of one order: a large one fills in pieces, all with the same timestamp."""
        if source == "ws":
            self._traded_at = trade.created_time / 1000
        if trade.trade_id in self._seen_trade_ids:
            return
        self._seen_trade_ids[trade.trade_id] = None

        # Trim seen cache. It has to outlast the minute the backup can go back, at up to 400+ trades a second
        if len(self._seen_trade_ids) > 200_000:
            self._seen_trade_ids = dict.fromkeys(list(self._seen_trade_ids)[-100_000:])

        if source == "ws":
            self.stats["ws_trades"] += 1
        else:
            self.stats["http_trades"] += 1

        key = (trade.ticker, trade.taker_side, trade.created_time)
        if key in self._fills:
            self._fills[key].append(trade)
            return
        self._fills[key] = [trade]
        # In two steps: if something held up the loop, fills already received get read in between
        loop = asyncio.get_running_loop()
        loop.call_later(MERGE_SECONDS - 0.01, loop.call_later, 0.01, self._start_order, key, source)

    def _start_order(self, key: tuple, source: str):
        """Process an order once its fills are in, without holding up the feed."""
        task = asyncio.create_task(self._process_order(_merge(self._fills.pop(key)), source))
        self._orders.add(task)
        task.add_done_callback(self._order_done)

    def _order_done(self, task: asyncio.Task):
        self._orders.discard(task)
        if not task.cancelled() and task.exception():
            self._report_error(task.exception())

    def _report_error(self, e: BaseException):
        self.stats["ws_errors"] += 1
        # A bug here would silently drop every whale, so surface it (rate-limited)
        if time.time() - self._last_ws_error_log > 60:
            self._last_ws_error_log = time.time()
            log.warning(f"trade message error ({self.stats['ws_errors']} so far)", exc_info=e)

    async def _process_order(self, trade: KalshiTrade, source: str):
        """Detect whales and emit alerts. trade is a whole order, at its average price."""
        value = trade.value_usd

        # Skip small trades
        if value < WHALE_THRESHOLD_USD:
            return

        # Skip contracts with no upside — too cheap or too expensive
        if trade.side_price > 0.85 or trade.side_price < 0.05:
            return

        # Look up market title — fetch on-the-fly if unknown
        market = self._market_lookup.get(trade.ticker)
        cached = market is not None
        if not market and trade.ticker:
            try:
                market = await self._fetch_market(trade.ticker)
                if market:
                    self._market_lookup[trade.ticker] = market
            except Exception:
                pass
        if market:
            trade.market_title = market.question
        else:
            trade.market_title = trade.ticker

        # Display all trades above threshold (unified for all categories)
        if value >= WHALE_ALERT_USD:
            self.stats["whales_detected"] += 1
            color = "bright_red" if value >= 25_000 else ("bright_yellow" if value >= 10_000 else "bright_cyan")
            tier = "WHALE" if value >= 25_000 else ("BIG" if value >= 10_000 else "LARGE")
            oi_str = f" [OI: {market.open_interest:,.0f} contracts]" if market and market.open_interest > 0 else ""
            ts = datetime.now(timezone.utc).strftime("%H:%M:%S")
            _console.print(
                f"  [{ts}] [{color}][{tier}][/{color}] "
                f"${value:,.0f} {trade.side_label} "
                f"({trade.count} contracts @${trade.side_price:.2f}) "
                f"\"{trade.market_title[:45]}\"{oi_str} "
                f"[{source}]"
            )

            # Log to DB
            logger.log_flow_alert(
                ticker=trade.ticker,
                market_question=trade.market_title[:100],
                side=trade.side_label,
                size=value,
                price=trade.side_price,
                avg_size=0,
                multiple=value / WHALE_ALERT_USD,
                market_price=market.yes_price if market else trade.price_dollars,
            )

            alert = {
                "ticker": trade.ticker,
                "question": trade.market_title,
                "side": trade.side_label,
                "size": value,
                "price": trade.side_price,
                "count": trade.count,
                "created_at": datetime.now(timezone.utc).isoformat(),
            }
            self.flow_alerts.append(alert)
            self.flow_alerts = self.flow_alerts[-50:]

            is_sports = sports.kalshi_is_sports(trade.ticker, market.legs if market else ())
            is_short = sports.kalshi_is_short(
                trade.ticker, market.end_date if market else "", market.legs if market else ())

            # Telegram notification (sports and short markets use a higher threshold, handled inside)
            asyncio.create_task(send_whale_alert(
                source="Kalshi",
                title=trade.market_title,
                side=trade.side_label,
                value=value,
                price=trade.side_price,
                count=trade.count,
                sports=is_sports or is_short,
            ))

            # Track whale clustering — how many whales on this side of the market in last 10 min
            now = time.time()
            cluster = (trade.ticker, trade.side_label)
            if cluster not in self._whale_cluster:
                self._whale_cluster[cluster] = []
            self._whale_cluster[cluster].append(now)
            # Trim to last 10 min
            self._whale_cluster[cluster] = [
                t for t in self._whale_cluster[cluster] if now - t < 600
            ]
            cluster_count = len(self._whale_cluster[cluster])

            if cluster_count > 1:
                _console.print(
                    f"  [bright_yellow][CLUSTER x{cluster_count}][/bright_yellow] "
                    f"{trade.ticker} — {cluster_count} whales in 10 min"
                )

            # Emit trade signal for auto-trading (skip sports and short markets)
            if market and self.signal_queue and not is_sports and not is_short:
                waited = now - self._last_signal.get(trade.ticker, 0)
                if waited < REPEAT_SECONDS:
                    _console.print(
                        f"    [dim]→ skipped auto-trade (this market had a signal {waited:.0f}s ago, "
                        f"next one in {REPEAT_SECONDS - waited:.0f}s)[/dim]"
                    )
                    return
                self._last_signal[trade.ticker] = now
                if cached:
                    # The bet is sized on open interest, which in a new market grows by the second.
                    # Kalshi's figure is still 10-15s old, so bets in a market's first minute run high
                    market = await self._fetch_market(trade.ticker) or replace(market, open_interest=0)
                self.signal_queue.put_nowait({
                    "type": "flow_signal",
                    "market": market,
                    "side": trade.side_label,
                    "size": value,
                    "price": trade.side_price,
                    "multiple": value / WHALE_ALERT_USD,
                    "count": trade.count,
                    "cluster_count": cluster_count,
                    "traded_at": trade.created_time / 1000,
                })
            elif is_sports:
                _console.print(f"    [dim]→ skipped auto-trade (sports)[/dim]")
            elif is_short:
                _console.print(f"    [dim]→ skipped auto-trade (15-minute or hourly market)[/dim]")

        else:
            # Log smaller notable trades dimly
            _console.print(
                f"  [dim][trade] ${value:,.0f} {trade.side_label} "
                f"({trade.count}@${trade.side_price:.2f}) "
                f"\"{trade.market_title[:40]}\" [{source}][/dim]"
            )

    @staticmethod
    async def _fetch_market(ticker: str) -> Market | None:
        return await asyncio.get_running_loop().run_in_executor(None, lambda: fetch_market_by_ticker(ticker))

    async def _connect_trade_websocket(self):
        """Connect to Kalshi WebSocket trade channel — real-time trade feed."""
        try:
            import websockets
        except ImportError:
            _console.print("[yellow][kalshi] websockets not installed — using HTTP polling only[/yellow]")
            return

        backoff = 2
        while True:
            try:
                _console.print(f"  [bright_cyan][kalshi][/bright_cyan] Connecting WebSocket trade feed...")

                # Kalshi WS requires auth
                ws_path = "/trade-api/ws/v2"
                headers = auth_headers("GET", ws_path)
                # Use native keepalive (ping_interval/timeout) — more robust than manual ping loop
                async with websockets.connect(
                    config.KALSHI_WS_HOST,
                    additional_headers=headers,
                    ping_interval=10,
                    ping_timeout=10,
                    close_timeout=2,
                    max_queue=1024,
                ) as ws:
                    # Subscribe to trade channel (all trades, no ticker filter)
                    sub = {
                        "id": 1,
                        "cmd": "subscribe",
                        "params": {
                            "channels": ["trade"],
                        },
                    }
                    await ws.send(json.dumps(sub))
                    self._heard_at = time.time()
                    watchdog = asyncio.create_task(self._close_if_silent(ws))
                    try:
                        async for msg in ws:
                            self.stats["ws_messages"] += 1
                            data = json.loads(msg)
                            kind = data.get("type")
                            if kind == "error":
                                raise ConnectionError(f"Kalshi answered {data.get('msg')}")
                            if kind == "subscribed":
                                self._ws_connected = True
                                _console.print(f"  [bright_green][kalshi][/bright_green] WebSocket connected — streaming all trades")
                            elif kind == "trade":
                                self._heard_at = time.time()
                                backoff = 2
                                try:
                                    await self._handle_trade_message(data)
                                except Exception as e:
                                    self._report_error(e)
                    finally:
                        watchdog.cancel()
                raise ConnectionError("no trades came in" if time.time() - self._heard_at > SILENCE_SECONDS else "closed by Kalshi")

            except Exception as e:
                err_type = type(e).__name__
                _console.print(f"  [yellow][kalshi][/yellow] WebSocket error ({err_type}): {escape(str(e))}, reconnecting in {backoff}s")
            finally:
                self._ws_connected = False
                self._missed_some = True
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)

    async def _close_if_silent(self, ws):
        """Kalshi has several trades a second at any hour, so a silent connection is a dead one."""
        while time.time() - self._heard_at <= SILENCE_SECONDS:
            await asyncio.sleep(1)
        await ws.close()

    async def _handle_trade_message(self, data: dict):
        """Process a WebSocket trade message."""
        msg_type = data.get("type", "")
        if msg_type != "trade":
            return

        msg = data.get("msg", {})

        # Primary format: msg.trades is an array of trade objects
        trades_list = msg.get("trades", [])
        if trades_list:
            for t in trades_list:
                trade = self._parse_trade(t)
                if trade and trade.trade_id and trade.count > 0:
                    await self._process_trade(trade, source="ws")
        else:
            # Fallback: msg itself is a single trade object
            trade = self._parse_trade(msg)
            if trade and trade.trade_id and trade.count > 0:
                await self._process_trade(trade, source="ws")

    def _parse_trade(self, t: dict) -> KalshiTrade | None:
        """Parse a trade dict into a KalshiTrade."""
        try:
            # Kalshi WS uses: market_ticker, yes_price_dollars, no_price_dollars, count_fp, ts
            yes_p = float(t.get("yes_price_dollars", 0) or 0)
            no_p = float(t.get("no_price_dollars", 0) or 0)
            count = float(t.get("count_fp", t.get("count", 1)) or 1)

            return KalshiTrade(
                trade_id=t.get("trade_id", ""),
                ticker=t.get("market_ticker", t.get("ticker", "")),
                count=int(count),
                yes_price=yes_p,  # already in dollars (0-1)
                no_price=no_p,
                taker_side=t.get("taker_outcome_side") or t.get("taker_side", "yes"),  # taker_side is deprecated
                created_time=t.get("ts_ms") or self._to_ms(t["created_time"]),
            )
        except (ValueError, TypeError, KeyError):
            return None

    @staticmethod
    def _to_ms(stamp: str) -> int:
        """The REST API's "2026-12-25T05:53:50.661954Z" as the live feed gives it, cut off at the millisecond."""
        seconds, _, fraction = stamp.rstrip("Z").partition(".")
        return int(datetime.fromisoformat(f"{seconds}+00:00").timestamp()) * 1000 + int(fraction[:3].ljust(3, "0"))

    async def _http_trade_polling(self):
        """Poll /markets/trades while the WebSocket is down, and once more when it's back for what fell in between."""
        covered = time.time()  # every trade up to here has been seen
        while True:
            await asyncio.sleep(self._http_poll_interval)
            live, started = self._ws_connected, time.time()
            if live and not self._missed_some:
                covered = max(covered, self._traded_at)
                continue
            if live:
                self._missed_some = False
            try:
                since = max(covered - 5, started - MAX_TRADE_AGE_SECONDS)
                for t in await asyncio.get_running_loop().run_in_executor(None, fetch_trades, since):
                    trade = self._parse_trade(t)
                    if trade and trade.trade_id and trade.count > 0:
                        await self._process_trade(trade, source="http")
                covered = started
            except Exception as e:
                self._missed_some = True
                _console.print(f"  [red][kalshi][/red] HTTP trade poll error: {escape(f'{type(e).__name__}: {e}')}")

    async def run(self):
        """Start the market watcher — load markets + stream trades."""
        # Load markets first
        for attempt in range(10):
            await self.refresh_markets()
            if self.all_markets:
                break
            wait = min(5 * (attempt + 1), 30)
            _console.print(f"  [yellow][kalshi][/yellow] No markets loaded, retrying in {wait}s (attempt {attempt + 1}/10)")
            await asyncio.sleep(wait)

        async def refresh_loop():
            while True:
                await asyncio.sleep(self._refresh_interval)
                await self.refresh_markets()

        await asyncio.gather(
            refresh_loop(),
            self._connect_trade_websocket(),
            self._http_trade_polling(),
            return_exceptions=True,
        )

    def get_market_by_question(self, question_fragment: str) -> Market | None:
        """Find a tracked market by partial question match."""
        frag = question_fragment.lower()
        for m in self.all_markets:
            if frag in m.question.lower():
                return m
        return None
