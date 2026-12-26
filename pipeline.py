#!/usr/bin/env python3
"""
Kalshi Pipeline — V1 (synchronous) and V4 (async event-driven).
V1: Scrape → Score → Edge → Trade (loop-based)
V4: News stream → Match → Classify → Edge → Trade (event-driven)
"""
from __future__ import annotations

import asyncio
import html
import time
import logging
from collections import OrderedDict
from datetime import datetime
from zoneinfo import ZoneInfo

from rich.console import Console
from rich.markup import escape
from rich.table import Table
from rich.panel import Panel

import config
import logger
from scraper import scrape_all
from markets import Market, fetch_active_markets, fetch_quotes, filter_by_categories
from scorer import score_market, filter_news_for_market
from edge import detect_edge, detect_edge_v4, Signal
from executor import execute_trade, execute_trade_async, held_positions, settle_unknown
from news_stream import NewsAggregator, NewsEvent
from followed import is_followed
from market_watcher import MarketWatcher, MAX_TRADE_AGE_SECONDS, REPEAT_SECONDS
from matcher import match_news_to_markets, match_news_to_markets_broad
from classifier import classify_async
from polymarket_tracker import PolymarketTracker
from telegram_notifier import send_text
import edgar_shadow
import positions
import service
import sports

console = Console()
log = logging.getLogger(__name__)

EXIT_CHECK_SECONDS = 10
WHALE_CHECK_SECONDS = 60        # how often to check that copied wallets are still in
RECONCILE_SECONDS = 60          # how often to compare tracked positions with Kalshi's
EXIT_RETRY_SECONDS = 30         # doubles after each failed exit...
EXIT_RETRY_MAX_SECONDS = 300   # ...up to this


def _target_label(pos: positions.Position) -> str:
    if pos.target >= 1:
        return f"settlement (+{positions.TAKE_PROFIT_PCT:.0%} would be over $1)"
    return f"{pos.target:.2f} (+{positions.TAKE_PROFIT_PCT:.0%})"


# ============================================================
# V4: Event-Driven Pipeline
# ============================================================

class PipelineV4:
    """Async event-driven pipeline. Runs indefinitely."""

    CLUSTER_WINDOW = 10.0  # seconds to buffer similar headlines

    def __init__(self):
        self.news_queue: asyncio.Queue = asyncio.Queue()
        self.signal_queue: asyncio.Queue = asyncio.Queue()
        self.news_aggregator = NewsAggregator(self.news_queue)
        self.market_watcher = MarketWatcher()
        self.poly_tracker = PolymarketTracker(min_trade_usd=5_000)
        self.running = False
        # Clustering buffer
        self._cluster_buffer: list[NewsEvent] = []
        self._cluster_queue: asyncio.Queue = asyncio.Queue()
        # Open positions for exit strategy
        self._open_positions: OrderedDict[str, Signal] = OrderedDict()  # market_id → Signal
        self._max_open = 500
        self._exiting: set[str] = set()  # tickers with an exit order on its way
        # (ticker, whether it's a take-profit) → (not before, wait after the next failure)
        self._exit_retry: dict[tuple[str, bool], tuple[float, float]] = {}
        self._asking: set[asyncio.Task] = set()  # buys waiting for an answer from Polymarket
        self._reconciled_at = 0.0
        self._by_hand: dict[str, float] = {}  # contracts in the account that the bot didn't buy, negative for NO
        self.stats = {
            "news_processed": 0,
            "markets_matched": 0,
            "signals_found": 0,
            "trades_executed": 0,
            "clusters_formed": 0,
            "exits_triggered": 0,
        }

    async def run(self):
        """Start all pipeline components concurrently."""
        self.running = True
        # Connect signal queues so whale alerts can generate trades
        self.market_watcher.signal_queue = asyncio.Queue()
        self.poly_tracker.signal_queue = asyncio.Queue()
        mode = "[red bold]LIVE[/red bold]" if not config.DRY_RUN else "[yellow]DRY RUN[/yellow]"
        from market_watcher import WHALE_ALERT_USD
        console.print(Panel(f"Pipeline V5 Starting  |  Mode: {mode}", style="bright_green"))
        console.print(f"  Kalshi trade feed: WebSocket → whale trades ${WHALE_ALERT_USD:,.0f}+ → auto-trade")
        console.print(f"  Polymarket whale tracker: ${self.poly_tracker.min_trade_usd:,.0f}+ trades → match to Kalshi → auto-trade")
        console.print(f"  Max bet: ${config.MAX_BET_USD:.0f} (${config.MAX_BET_SPORTS_USD:.0f} sports) | Daily limit: ${config.DAILY_LOSS_LIMIT_USD:.0f}")
        console.print()

        if not config.DRY_RUN:
            self._warn_unfunded_shards()

        await self._show_holdings()

        try:
            await asyncio.gather(
                self._supervise("market watcher", self.market_watcher.run),           # Kalshi markets + WebSocket trade feed
                self._supervise("Kalshi whale signals", self._process_flow_signals),  # Kalshi whale trades → auto-trade
                self._supervise("Polymarket tracker", self.poly_tracker.run),         # Polymarket whale tracking → trade on Kalshi
                self._supervise("Polymarket signals", self._process_poly_signals),    # Polymarket whales → signals
                self._supervise("Kalshi market index", self._refresh_index),          # exact Kalshi counterparts
                self._supervise("chain watcher", self.poly_tracker.watch_chain),      # the same whales seconds sooner, and followed wallets
                self._supervise("followed wallets", self.poly_tracker.watch_followed),  # their smaller trades, if the chain watcher misses any
                self._supervise("SEC filings shadow test", lambda: edgar_shadow.run(self.poly_tracker.index)),  # logs only
                self._supervise("order executor", self._execute_signals),
                self._supervise("position exits", self._manage_positions),            # take-profit, exit retries
                self._supervise("copied wallets", self._watch_whales),                # exit when they've sold out
                self._supervise("status printer", self._status_printer),
            )
        except asyncio.CancelledError:
            self.running = False

    @staticmethod
    def _warn_unfunded_shards():
        """Kalshi splits markets across exchange shards, and API orders don't move cash between them."""
        from executor import shard_balances
        try:
            low = {i: b for i, b in sorted(shard_balances().items()) if b < config.MAX_BET_USD}
        except Exception as e:
            console.print(f"  [yellow]Couldn't check Kalshi balances: {escape(str(e))}[/yellow]")
            return
        if low:
            shards = ", ".join(f"shard {i} ${b:.2f}" for i, b in low.items())
            console.print(
                f"  [bold yellow]Kalshi cash below the ${config.MAX_BET_USD:.0f} max bet on {shards}. "
                f"Orders on markets traded there will be rejected. Move cash at "
                f"kalshi.com/account/exchange-indexes or set up auto-rebalancing.[/bold yellow]"
            )

    async def _supervise(self, name: str, task_fn):
        """Run a pipeline task; if it crashes, report it and start it again."""
        delay = 2
        last_alert = 0.0
        while True:
            started = time.time()
            try:
                return await task_fn()
            except asyncio.CancelledError:
                raise
            except Exception as e:
                if time.time() - started > 300:
                    delay = 2  # it had been healthy for a while, so retry quickly
                log.exception(f"{name} crashed")
                console.print(f"  [bold red]{escape(name)} crashed: {escape(f'{type(e).__name__}: {e}')} — restarting in {delay}s[/bold red]")
                if time.time() - last_alert > 600:
                    last_alert = time.time()
                    await send_text(
                        f"⚠️ <b>Bot task crashed: {name}</b>\n"
                        f"{html.escape(f'{type(e).__name__}: {e}')[:300]}\n"
                        f"Restarting in {delay}s"
                    )
                await asyncio.sleep(delay)
                delay = min(delay * 2, 60)

    # ------------------------------------------------------------------
    # Stage 1: Collect news into buffer
    # ------------------------------------------------------------------

    async def _collect_news(self):
        """Drain news queue into the cluster buffer."""
        while True:
            event: NewsEvent = await self.news_queue.get()
            self.stats["news_processed"] += 1
            console.print(
                f"  [bright_blue]NEWS[/bright_blue] [{event.source}] {event.headline[:80]}"
            )
            logger.log_news_event(
                headline=event.headline,
                source=event.source,
                received_at=event.received_at.isoformat(),
                latency_ms=event.latency_ms,
            )
            self._cluster_buffer.append(event)

    # ------------------------------------------------------------------
    # Stage 2: Periodically flush buffer into clusters
    # ------------------------------------------------------------------

    @staticmethod
    def _headline_fingerprint(headline: str) -> str:
        """Reduce headline to sorted content tokens for clustering."""
        stopwords = {
            "the", "a", "an", "is", "are", "was", "were", "be", "to", "of",
            "in", "on", "at", "by", "for", "and", "or", "not", "it", "its",
            "this", "that", "has", "have", "had", "will", "would", "could",
            "says", "said", "report", "reports", "breaking", "just",
        }
        tokens = sorted(set(
            w.strip(".,!?:;\"'()[]") for w in headline.lower().split()
            if w.strip(".,!?:;\"'()[]") not in stopwords
            and len(w.strip(".,!?:;\"'()[]")) > 2
        ))
        return " ".join(tokens[:8])

    def _build_clusters(self, events: list[NewsEvent]) -> list[list[NewsEvent]]:
        """Group events whose fingerprints overlap significantly."""
        clusters: dict[str, list[NewsEvent]] = {}
        for ev in events:
            fp = self._headline_fingerprint(ev.headline)
            fp_tokens = set(fp.split())
            merged = False
            for key in list(clusters.keys()):
                key_tokens = set(key.split())
                overlap = len(key_tokens & fp_tokens)
                needed = min(3, max(len(key_tokens), len(fp_tokens)) // 2)
                if overlap >= needed:
                    clusters[key].append(ev)
                    merged = True
                    break
            if not merged:
                clusters[fp] = [ev]
        return list(clusters.values())

    async def _flush_clusters(self):
        """Every CLUSTER_WINDOW seconds, drain buffer and emit clusters."""
        while True:
            await asyncio.sleep(self.CLUSTER_WINDOW)
            if not self._cluster_buffer:
                continue
            batch = self._cluster_buffer[:]
            self._cluster_buffer.clear()
            clusters = self._build_clusters(batch)
            self.stats["clusters_formed"] += len(clusters)
            for cluster in clusters:
                await self._cluster_queue.put(cluster)

    # ------------------------------------------------------------------
    # Stage 3: Process each cluster — classify + detect edge + check exits
    # ------------------------------------------------------------------

    async def _process_clusters(self):
        """Consume clusters: match → classify → edge → queue signal."""
        # Wait for markets to load before processing anything
        while not self.market_watcher.tracked_markets:
            console.print(f"  [dim]Waiting for markets to load before processing news...[/dim]")
            await asyncio.sleep(3)
        console.print(f"  [bright_green]Markets ready — {len(self.market_watcher.tracked_markets)} niche, {len(self.market_watcher.all_markets)} total. Processing news.[/bright_green]")

        while True:
            cluster: list[NewsEvent] = await self._cluster_queue.get()
            velocity = len(cluster)

            # Pick best representative (prefer lowest latency)
            cluster.sort(key=lambda e: e.latency_ms)
            primary = cluster[0]

            # Build combined headline for multi-source clusters
            if velocity > 1:
                sources = sorted(set(e.source for e in cluster))
                combined = (
                    f"{primary.headline}\n"
                    f"[{velocity} reports from: {', '.join(sources)}]"
                )
            else:
                combined = primary.headline

            # Match to markets (broad: keyword first, then category fallback)
            n_tracked = len(self.market_watcher.tracked_markets)
            matched = match_news_to_markets_broad(
                primary.headline,
                getattr(primary, 'summary', ''),
                self.market_watcher.tracked_markets,
            )
            if not matched:
                console.print(
                    f"    [dim]→ no match (0/{n_tracked} markets) for: {primary.headline[:60]}[/dim]"
                )
                continue

            self.stats["markets_matched"] += len(matched)
            console.print(
                f"    [bright_yellow]MATCH[/bright_yellow] {len(matched)} market(s) for: {primary.headline[:60]}"
            )

            for market in matched:
                try:
                    classification = await classify_async(
                        combined, market, primary.source
                    )

                    # --- Diagnostic: show every classification result ---
                    dir_color = {
                        "bullish": "bright_green",
                        "bearish": "red",
                        "neutral": "dim",
                    }.get(classification.direction, "dim")
                    console.print(
                        f"  [{dir_color}]CLASSIFY[/{dir_color}] "
                        f"{classification.direction} mat:{classification.materiality:.2f} "
                        f"\"{primary.headline[:50]}\" → \"{market.question[:40]}\" "
                        f"({classification.latency_ms}ms)"
                    )

                    # --- Exit check: does this contradict an open position? ---
                    existing = self._open_positions.get(market.condition_id)
                    if existing and self._is_contradicting(existing, classification):
                        exit_signal = self._build_exit_signal(existing, classification, primary)
                        await self.signal_queue.put(exit_signal)
                        del self._open_positions[market.condition_id]
                        console.print(
                            f"  [red]EXIT[/red] "
                            f"[{primary.source}] contradicting {existing.side} "
                            f"on \"{market.question[:40]}...\" "
                            f"→ {exit_signal.side} ${exit_signal.bet_amount}"
                        )
                        continue

                    signal = detect_edge_v4(market, classification, primary)
                    if not signal:
                        # Show why it was rejected
                        if classification.direction == "neutral":
                            reason = "neutral"
                        elif classification.materiality < config.MATERIALITY_THRESHOLD:
                            reason = f"mat {classification.materiality:.2f} < {config.MATERIALITY_THRESHOLD}"
                        elif classification.direction == "bullish" and market.yes_price > 0.85:
                            reason = f"price too high ({market.yes_price:.2f})"
                        elif classification.direction == "bearish" and market.yes_price < 0.15:
                            reason = f"price too low ({market.yes_price:.2f})"
                        else:
                            edge = classification.materiality * (
                                (1 - market.yes_price) if classification.direction == "bullish" else market.yes_price
                            )
                            reason = f"edge {edge:.3f} < {config.EDGE_THRESHOLD}"
                        console.print(f"    [dim]→ rejected: {reason}[/dim]")
                        continue

                    # Apply velocity bonus
                    if velocity >= 3:
                        signal.edge *= 1.3
                        signal.bet_amount = min(
                            round(signal.bet_amount * 1.3, 2), config.MAX_BET_USD
                        )
                    elif velocity >= 2:
                        signal.edge *= 1.15
                        signal.bet_amount = min(
                            round(signal.bet_amount * 1.15, 2), config.MAX_BET_USD
                        )

                    # Track as open position
                    self._open_positions[market.condition_id] = signal
                    while len(self._open_positions) > self._max_open:
                        self._open_positions.popitem(last=False)

                    self.stats["signals_found"] += 1
                    await self.signal_queue.put(signal)

                    vel_tag = f" vel:{velocity}x" if velocity > 1 else ""
                    console.print(
                        f"  [bright_green]SIGNAL[/bright_green] "
                        f"[{primary.source}] {classification.direction.upper()} "
                        f"mat:{classification.materiality:.2f}{vel_tag} "
                        f"→ {signal.side} ${signal.bet_amount} "
                        f"on \"{market.question[:40]}...\" "
                        f"({signal.total_latency_ms}ms)"
                    )
                except Exception as e:
                    log.warning(f"[pipeline] Classification error: {e}")

    # ------------------------------------------------------------------
    # Exit strategy helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _is_contradicting(existing: Signal, new_cls) -> bool:
        """Return True if new classification contradicts the open position."""
        if new_cls.direction == "neutral":
            return False
        if new_cls.materiality < config.MATERIALITY_THRESHOLD:
            return False
        # Bullish existing + bearish news = contradiction (and vice versa)
        if existing.side == "YES" and new_cls.direction == "bearish":
            return True
        if existing.side == "NO" and new_cls.direction == "bullish":
            return True
        return False

    @staticmethod
    def _build_exit_signal(existing: Signal, new_cls, event: NewsEvent) -> Signal:
        """Build a signal that closes the existing position."""
        # Flip the side to exit
        exit_side = "NO" if existing.side == "YES" else "YES"
        return Signal(
            market=existing.market,
            claude_score=new_cls.materiality,
            market_price=existing.market.yes_price,
            edge=existing.edge,  # exit at original edge for logging
            side=exit_side,
            bet_amount=existing.bet_amount,  # exit same size as entry
            reasoning=f"EXIT: {new_cls.reasoning}",
            is_exit=True,
            headlines=event.headline,
            news_source=event.source,
            classification=new_cls.direction,
            materiality=new_cls.materiality,
            news_latency_ms=event.latency_ms,
            classification_latency_ms=new_cls.latency_ms,
            total_latency_ms=event.latency_ms + new_cls.latency_ms,
        )

    async def _show_holdings(self):
        """List what the bot still holds from earlier runs. _manage_positions then sells what's above target."""
        held = {}
        if not config.DRY_RUN:
            try:
                held = await asyncio.get_event_loop().run_in_executor(None, held_positions)
                self._report_gone(positions.reconcile(held))
                self._by_hand = positions.by_hand(held)
            except Exception as e:
                console.print(f"  [yellow]Couldn't check Kalshi positions: {escape(str(e))}[/yellow]")
        open_ = positions.all_open()
        for pos in open_:
            console.print(
                f"  [bright_cyan]Holding[/bright_cyan] {pos.count:g} {pos.side} @{pos.entry_price:.2f} "
                f"\"{escape(pos.question[:50])}\" — sells at {_target_label(pos)}"
            )
        others = set(held) - {p.ticker for p in open_}
        if others:
            console.print(f"  [dim]{len(others)} other Kalshi positions weren't bought by the bot and are left alone[/dim]")

    async def _manage_positions(self):
        """Sell at the take-profit target, and keep retrying exits that haven't filled."""
        while True:
            await self._check_positions()
            await asyncio.sleep(EXIT_CHECK_SECONDS)

    async def _watch_whales(self):
        while True:
            try:
                await self.poly_tracker.check_whales_left()
            except Exception as e:
                log.warning(f"couldn't check copied wallets: {type(e).__name__}: {e}")
            await asyncio.sleep(WHALE_CHECK_SECONDS)

    async def _check_positions(self):
        loop = asyncio.get_event_loop()
        if not config.DRY_RUN and positions.pending():
            for line in await loop.run_in_executor(None, settle_unknown):
                console.print(f"  [bright_cyan]Lost order found[/bright_cyan] {escape(line)}")

        open_ = positions.all_open()
        self._exit_retry = {k: v for k, v in self._exit_retry.items() if k[0] in {p.ticker for p in open_}}
        reconcile = not config.DRY_RUN and time.time() - self._reconciled_at > RECONCILE_SECONDS
        if not open_ and not reconcile:
            return
        # Wanted exits first: they don't depend on the price
        for pos in open_:
            if pos.exit_reason:
                self._queue_exit(pos, pos.exit_reason)

        try:
            if reconcile:
                held = await loop.run_in_executor(None, held_positions)
                self._report_gone(positions.reconcile(held))
                self._by_hand = positions.by_hand(held)
                self._reconciled_at = time.time()
            quotes = await loop.run_in_executor(None, fetch_quotes, [p.ticker for p in open_])
        except Exception as e:
            console.print(f"  [yellow]Couldn't check positions, retrying: {type(e).__name__}: {escape(str(e))}[/yellow]")
            return

        for pos in positions.all_open():
            quote = quotes.get(pos.ticker)
            if not quote:
                continue
            if quote.get("result"):
                positions.remove(pos.ticker)
                console.print(
                    f"  [bright_cyan]SETTLED {quote['result'].upper()}[/bright_cyan] "
                    f"{pos.count:g} {pos.side} @{pos.entry_price:.2f} \"{escape(pos.question[:50])}\""
                )
                continue
            bid = float(quote.get("yes_bid_dollars" if pos.side == "YES" else "no_bid_dollars") or 0)
            # Kalshi shows a $1.00 "bid" on markets nobody has traded
            if pos.target <= bid < 1:
                self._queue_exit(pos, f"+{positions.TAKE_PROFIT_PCT:.0%} target", bid, floor=pos.target)

    def _queue_exit(self, pos: positions.Position, reason: str, bid: float = 0.0, floor: float = 0.0):
        """Queue the sale of a position, unless one is on its way or has just failed."""
        if pos.ticker in self._exiting or time.time() < self._exit_retry.get((pos.ticker, floor > 0), (0, 0))[0]:
            return
        self._exiting.add(pos.ticker)
        price = bid or pos.entry_price
        self.signal_queue.put_nowait(Signal(
            market=Market(
                condition_id=pos.ticker, question=pos.question, category="", yes_price=price, no_price=1 - price,
                volume=0, end_date="", active=True, tokens=[],
            ),
            claude_score=0,
            market_price=price,
            edge=0.0,
            side=pos.side,
            bet_amount=round(pos.count * price, 2),
            reasoning=f"EXIT: {reason} on {pos.question[:40]}",
            is_exit=True,
            limit_price=floor,
            headlines=f"Exit: {reason}",
            news_source="polymarket" if pos.whales else "flow",
            classification="exit",
        ))

    @staticmethod
    def _report_gone(changed: list[positions.Position]):
        for pos in changed:
            console.print(
                f"  [dim]Kalshi shows fewer than the {pos.count:g} {pos.side} tracked on "
                f"\"{escape(pos.question[:50])}\" (settled, or sold by hand); updated[/dim]"
            )

    async def _refresh_index(self):
        index = self.poly_tracker.index
        while True:
            try:
                await asyncio.get_event_loop().run_in_executor(None, index.refresh)
            except asyncio.CancelledError:
                index.stopped = True  # shutting down waits for the thread, which can take a minute
                raise
            if not self.stats.get("indexed"):
                console.print(f"  [bright_green][kalshi][/bright_green] Indexed {len(index)} non-sports markets for exact matching")
            self.stats["indexed"] = len(index)
            await asyncio.sleep(120)

    async def _process_poly_signals(self):
        """Convert Polymarket whale signals into Kalshi trades."""
        poly_q = self.poly_tracker.signal_queue
        if not poly_q:
            return
        while True:
            sig = await poly_q.get()
            if sig.get("type") == "poly_exit":
                pos = positions.get(sig["ticker"])
                if pos and pos.exit_reason:
                    self._queue_exit(pos, pos.exit_reason)
                continue
            if sig.get("type") != "poly_whale":
                continue

            market = sig["market"]
            side = sig["side"]
            score = sig["score"]
            size = sig["size"]
            pattern = sig.get("pattern", "")
            wallet = sig.get("wallet_name", "?")

            # Buy: scale bet by score, then apply wallet multiplier
            # Sports markets capped at MAX_BET_SPORTS_USD (the tracker already skips them)
            max_bet = config.MAX_BET_SPORTS_USD if sports.kalshi_is_sports(
                market.condition_id, market.legs
            ) else config.MAX_BET_USD
            bet_frac = min((score - 30) / 70.0, 1.0)
            wallet_mult = sig.get("wallet_multiplier", 1.0)
            bet_amount = round(max(1.0, min(max_bet, max_bet * bet_frac * wallet_mult)), 2)
            edge = min(score / 100.0 * 0.3, 0.30)

            wr = sig.get("wallet_win_rate", -1)
            wt = sig.get("wallet_tier", "unknown")
            wr_label = f" WR:{wr:.0f}%({wt})" if wr >= 0 else ""
            fade_label = " [FADE]" if sig.get("wallet_multiplier", 1.0) != wallet_mult else ""

            signal = Signal(
                market=market,
                claude_score=edge,
                market_price=market.yes_price,
                edge=edge,
                side=side,
                bet_amount=bet_amount,
                reasoning=f"POLY WHALE: ${size:,.0f} {side} by {wallet} (score:{score}, {pattern or 'new'}{wr_label}{fade_label})",
                headlines=f"Polymarket whale: {side} ${size:,.0f} @{sig.get('poly_price', 0):.2f}",
                news_source="polymarket",
                classification=f"poly_{side.lower()}",
                materiality=score / 100.0,
                limit_price=sig.get("limit_price", 0.0),
                traded_at=sig["traded_at"],
                whale=sig.get("whale"),
            )

            self.stats["signals_found"] += 1
            await self.signal_queue.put(signal)

            mult_str = f" ×{wallet_mult:.1f}" if wallet_mult != 1.0 else ""
            console.print(
                f"  [bright_magenta]POLY→KALSHI[/bright_magenta] "
                f"{side} ${bet_amount} edge:{edge:.1%} "
                f"whale:{wallet} ${size:,.0f} score:{score}{wr_label}{mult_str} "
                f"→ \"{market.question[:40]}...\""
            )

    async def _process_flow_signals(self):
        """Convert whale/flow alerts from market watcher into trade signals."""
        flow_q = self.market_watcher.signal_queue
        if not flow_q:
            return
        while True:
            flow = await flow_q.get()
            if flow.get("type") != "flow_signal":
                continue

            market = flow["market"]
            side = flow["side"]
            size = flow["size"]
            count = flow["count"]
            price = flow["price"]
            cluster_count = flow.get("cluster_count", 1)

            # OI ratio for scaling (no minimum threshold)
            oi = market.open_interest
            if oi > 0:
                oi_ratio = count / oi  # both in contracts
            else:
                oi_ratio = 0.10  # assume moderate if no OI data

            # --- Base edge from OI ratio ---
            base_edge = 0.12
            edge = min(base_edge * max(oi_ratio / 0.05, 1.0), 0.40)

            # --- (1) Sweet spot pricing: lower price = more upside = bigger bet ---
            # $0.20 → 1.5x, $0.40 → 1.25x, $0.60 → 1.0x, $0.80 → 0.75x
            price_mult = max(0.75, min(1.5, (0.80 - price) / 0.60 + 0.75))

            # --- (2) Whale clustering: multiple whales = stronger signal ---
            cluster_mult = 1.0
            if cluster_count >= 3:
                cluster_mult = 2.0
            elif cluster_count >= 2:
                cluster_mult = 1.5

            # --- Final bet calculation ---
            bet_frac = min(oi_ratio / 0.25, 1.0)
            bet_amount = config.MAX_BET_USD * bet_frac * price_mult * cluster_mult
            bet_amount = round(max(1.0, min(bet_amount, config.MAX_BET_USD)), 2)  # non-sports only (sports blocked)

            # Start at whale's price, executor will bump +1¢ increments if not filled
            limit_price = price

            signal = Signal(
                market=market,
                claude_score=edge,
                market_price=market.yes_price,
                edge=edge,
                side=side,
                bet_amount=bet_amount,
                reasoning=(
                    f"WHALE FLOW: ${size:,.0f} {side} "
                    f"(OI:{oi_ratio:.0%} price:{price_mult:.1f}x "
                    f"cluster:{cluster_count})"
                ),
                headlines=f"Flow alert: {side} ${size:,.0f}@{price:.2f} OI:{oi:,.0f}",
                news_source="flow",
                classification=f"flow_{side.lower()}",
                materiality=min(oi_ratio * 4, 1.0),
                limit_price=limit_price,
                traded_at=flow["traded_at"],
            )

            self.stats["signals_found"] += 1
            await self.signal_queue.put(signal)

            boosts = []
            if price_mult > 1.1:
                boosts.append(f"price:{price_mult:.1f}x")
            if cluster_count > 1:
                boosts.append(f"cluster:{cluster_count}x")
            boost_str = f" [{' '.join(boosts)}]" if boosts else ""

            console.print(
                f"  [bright_magenta]WHALE SIGNAL[/bright_magenta] "
                f"{side} ${bet_amount} edge:{edge:.1%} "
                f"(${size:,.0f} = {oi_ratio:.0%} of OI){boost_str} "
                f"on \"{market.question[:40]}...\""
            )

    def _why_not(self, signal: Signal) -> str | None:
        """A last look before a buy, for what was still fine, or not known, when the whale's trade came in."""
        ticker = signal.market.condition_id
        if signal.traded_at and time.time() - signal.traded_at > MAX_TRADE_AGE_SECONDS:
            return "the whale's trade is too old by now"
        if self._by_hand.get(ticker, 0) * (1 if signal.side == "YES" else -1) < 0:
            return "it would close contracts you bought by hand"
        if signal.whale and signal.whale.get("followed"):
            return None  # the tracker has made them wait for each other
        if logger.bought_since(ticker, REPEAT_SECONDS):
            return f"already bought in the last {REPEAT_SECONDS // 60} minutes"
        if not self.poly_tracker.followed_known():
            return "what the followed wallets hold isn't known yet"
        return None

    def _opponents(self, signal: Signal) -> list[dict]:
        """Bets by followed wallets on the other side of a buy, if they may still hold them."""
        if signal.is_exit or (signal.whale and signal.whale.get("followed")):
            return []
        return [w for w in positions.followed_against(signal.market.condition_id, signal.side)
                if is_followed(w["wallet"], None) and w not in signal.sold_out]

    async def _ask_opponents(self, signal: Signal, whales: list[dict]):
        """Ask Polymarket whether they're still in, while other orders go on. If not, the buy is looked at afresh."""
        if any(await asyncio.gather(*(self.poly_tracker.still_in(w) for w in whales))):
            self._not_bought(signal, "a followed wallet is on the other side")
        else:
            signal.sold_out += whales
            self.signal_queue.put_nowait(signal)

    @staticmethod
    def _not_bought(signal: Signal, problem: str):
        console.print(f"    [yellow]→ not bought ({problem}): \"{escape(signal.market.question[:45])}\"[/yellow]")

    async def _execute_signals(self):
        """Execute trades from the signal queue."""
        while True:
            signal: Signal = await self.signal_queue.get()
            ticker = signal.market.condition_id
            if signal.is_exit and not signal.limit_price:
                pos = positions.get(ticker)
                if pos and not pos.exit_reason:  # called off while it was queued
                    self._exiting.discard(ticker)
                    continue
            if not signal.is_exit and (problem := self._why_not(signal)):
                self._not_bought(signal, problem)
                continue
            if whales := self._opponents(signal):
                task = asyncio.create_task(self._ask_opponents(signal, whales))
                self._asking.add(task)
                task.add_done_callback(self._asking.discard)
                continue
            if signal.traded_at:
                signal.total_latency_ms = round((time.time() - signal.traded_at) * 1000)
            try:
                result = await execute_trade_async(signal)
            finally:
                if signal.is_exit:
                    self._exiting.discard(ticker)
            status = result["status"]
            if signal.is_exit:
                kind = (ticker, signal.limit_price > 0)
                if status in ("filled", "partial", "dry_run"):
                    self._exit_retry.pop(kind, None)
                elif status == "low_bid":  # not a failure: keep looking for a fair price
                    self._exit_retry[kind] = (time.time() + EXIT_RETRY_SECONDS, EXIT_RETRY_SECONDS)
                else:
                    not_before, wait = self._exit_retry.get(kind, (0, EXIT_RETRY_SECONDS))
                    if time.time() - not_before > wait:
                        wait = EXIT_RETRY_SECONDS  # the last failure was a while ago
                    self._exit_retry[kind] = (time.time() + wait, min(wait * 2, EXIT_RETRY_MAX_SECONDS))
            if result.get("repeated"):
                continue
            self.stats["trades_executed"] += 1
            side = result["side"]
            is_exit = signal.is_exit
            self.stats["exits_triggered"] += is_exit
            src = signal.news_source or "—"

            if status == "filled":
                status_str = "[bold bright_white on green] FILLED [/bold bright_white on green]"
            elif status == "partial":
                status_str = "[bold bright_white on green] PARTIAL [/bold bright_white on green]"
            elif status == "cancelled":
                status_str = "[bold white on red] CANCELLED [/bold white on red]"
            elif status == "dry_run":
                status_str = "[bold black on yellow] DRY RUN [/bold black on yellow]"
            elif status == "low_bid":
                status_str = "[bold black on yellow] WAITING [/bold black on yellow]"
            else:
                status_str = f"[bold white on red] {status[:10].upper()} [/bold white on red]"

            if is_exit:
                action_str = "[bold white on red] SELL [/bold white on red]"
            elif side == "YES":
                action_str = "[bold white on green] BUY YES [/bold white on green]"
            else:
                action_str = "[bold white on magenta] BUY NO [/bold white on magenta]"

            from datetime import datetime, timezone
            ts = datetime.now(timezone.utc).strftime("%H:%M:%S")

            console.print()
            console.print(
                f"  [{ts}] {status_str} {action_str} "
                f"[bold]${result['amount']:.2f}[/bold] "
                f"on [bold]\"{result['market'][:45]}\"[/bold]"
            )
            console.print(
                f"    price: [bold]${signal.market_price:.2f}[/bold] | "
                f"edge: [bold]{result['edge']:.1%}[/bold] | "
                f"source: [bold]{src}[/bold] | "
                f"{signal.reasoning[:60] if signal.reasoning else ''}"
            )
            if signal.traded_at and (status in logger.ORDERED or status.startswith("error_http_")):
                console.print(f"    ordered {signal.total_latency_ms / 1000:.1f}s after the whale")
            if result.get("detail"):
                console.print(f"    {escape(result['detail'][:200])}")
            console.print()

    async def _status_printer(self):
        """Print periodic status updates."""
        while True:
            await asyncio.sleep(30)
            ws = self.market_watcher.stats
            ps = self.poly_tracker.stats
            ws_status = "WS" if self.market_watcher._ws_connected else "HTTP"
            service.trim_log()
            console.print(
                f"\n  [bright_magenta]STATUS {datetime.now(ZoneInfo('America/Los_Angeles')):%b %-d %H:%M:%S} PT:[/bright_magenta] "
                f"kalshi={len(self.market_watcher.all_markets)} "
                f"feed={ws_status} "
                f"ws_trades={ws['ws_trades']} "
                f"http_trades={ws['http_trades']} "
                f"whales={ws['whales_detected']} "
                f"| poly_polls={ps.get('polls', 0)} "
                f"poly_chain={ps['chain_trades']} "
                f"poly_whales={ps.get('whales_detected', 0)} "
                f"matched={ps.get('kalshi_matches', 0)} "
                f"| signals={self.stats['signals_found']} "
                f"trades={self.stats['trades_executed']}\n"
            )


def run_pipeline_v4():
    """Entry point for V4 event-driven pipeline."""
    if not service.claim():
        bot = service.running()
        console.print(
            f"[yellow]The bot is already running{' ' + service.describe(bot) + service.mode(bot) if bot else ''}, "
            f"so this one didn't start.[/yellow]\n"
            f"See what it's doing with: python cli.py service log\n"
            f"Stop the one in the background with: python cli.py service off"
        )
        raise SystemExit(1)
    pipeline = PipelineV4()
    try:
        asyncio.run(pipeline.run())
    except KeyboardInterrupt:
        pass
    console.print(f"\n[bright_green]Pipeline stopped. {pipeline.stats}[/bright_green]")


# ============================================================
# V1: Synchronous Loop Pipeline (preserved for backward compat)
# ============================================================

def run_pipeline(
    max_markets: int = 10,
    lookback_hours: int | None = None,
    categories: list[str] | None = None,
) -> list[dict]:
    """V1: Run the full pipeline once. Returns list of trade results."""

    run_id = logger.log_run_start()
    results = []
    signals: list[Signal] = []

    mode = "[yellow]DRY RUN[/yellow]" if config.DRY_RUN else "[red bold]LIVE[/red bold]"
    console.print(Panel(f"Pipeline V1 Run #{run_id}  |  Mode: {mode}", style="cyan"))
    if not config.DRY_RUN:
        for line in settle_unknown():
            console.print(f"   Lost order found: {escape(line)}")

    # Step 1: Scrape News
    console.print("\n[bold]1. Scraping news...[/bold]")
    news = scrape_all(lookback_hours)
    console.print(f"   Found {len(news)} unique headlines")

    if not news:
        console.print("[yellow]   No news found. Aborting run.[/yellow]")
        logger.log_run_end(run_id, 0, 0, 0, "no_news")
        return results

    # Step 2: Fetch Markets
    console.print("\n[bold]2. Fetching Kalshi markets...[/bold]")
    all_markets = fetch_active_markets(limit=100)
    markets = filter_by_categories(all_markets, categories)[:max_markets]
    console.print(f"   {len(markets)} markets in target categories (of {len(all_markets)} total)")

    if not markets:
        console.print("[yellow]   No markets found. Aborting run.[/yellow]")
        logger.log_run_end(run_id, 0, 0, 0, "no_markets")
        return results

    # Step 3: Score Each Market
    console.print(f"\n[bold]3. Scoring {len(markets)} markets against news...[/bold]")

    for i, market in enumerate(markets):
        console.print(f"\n   [{i+1}/{len(markets)}] {market.question[:80]}")
        console.print(f"   Market price: YES={market.yes_price:.2f} NO={market.no_price:.2f}")

        relevant_news = filter_news_for_market(market, news)
        console.print(f"   Relevant headlines: {len(relevant_news)}")

        score_result = score_market(market, relevant_news)
        claude_score = score_result["confidence"]
        reasoning = score_result["reasoning"]
        console.print(f"   Claude score: {claude_score:.2f}  (market: {market.yes_price:.2f})")

        headlines_str = "\n".join(n.headline for n in relevant_news[:5])
        signal = detect_edge(market, claude_score, reasoning, headlines_str)

        if signal:
            edge_pct = signal.edge * 100
            console.print(f"   [green bold]SIGNAL: {signal.side} | Edge: {edge_pct:.1f}% | Size: ${signal.bet_amount}[/green bold]")
            signals.append(signal)
        else:
            edge = abs(claude_score - market.yes_price)
            console.print(f"   [dim]No edge (diff: {edge:.2f}, threshold: {config.EDGE_THRESHOLD})[/dim]")

        time.sleep(0.5)

    # Step 4: Execute Trades
    if signals:
        console.print(f"\n[bold]4. Executing {len(signals)} trades...[/bold]")
        for signal in signals:
            result = execute_trade(signal)
            results.append(result)
            status_color = "green" if result["status"] in ("dry_run", "executed") else "red"
            console.print(f"   [{status_color}]{result['status']}[/{status_color}] {result['market'][:60]} | {result['side']} ${result['amount']}")
    else:
        console.print("\n[bold]4. No signals — nothing to execute.[/bold]")

    logger.log_run_end(run_id, len(markets), len(signals), len(results))
    _print_summary(results, len(markets), len(signals))
    return results


def _print_summary(results: list[dict], markets_scanned: int, signals_found: int):
    table = Table(title="Pipeline Summary", show_header=True, header_style="bold cyan")
    table.add_column("Metric", style="bold")
    table.add_column("Value", justify="right")
    table.add_row("Markets scanned", str(markets_scanned))
    table.add_row("Signals found", str(signals_found))
    table.add_row("Trades placed", str(len(results)))
    table.add_row("Mode", "DRY RUN" if config.DRY_RUN else "LIVE")
    console.print(table)


if __name__ == "__main__":
    run_pipeline()
