"""
Polymarket Whale Tracker — monitors large trades on Polymarket,
matches to Kalshi markets, and emits trade signals.

Data sources: the Polygon chain, and Polymarket's Data API behind it (public, no auth required)
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import time
import logging
import math
from datetime import date, datetime, timezone, timedelta
from dataclasses import dataclass, field, replace

from telegram_notifier import send_whale_alert
from wallet_scorer import get_cached_stats, get_wallet_stats, WalletStats
from followed import followed_addresses, followed_name, is_followed
from kalshi_index import KalshiIndex, _day
import chain_watch
import sports
from difflib import SequenceMatcher

import httpx

import config
import logger as db_logger
import positions
from markets import Market
from rich.console import Console

log = logging.getLogger(__name__)
_console = Console()

TRADES_URL = "https://data-api.polymarket.com/v2/trades"
PROFILE_URL = "https://gamma-api.polymarket.com/public-profile"
MARKETS_URL = "https://gamma-api.polymarket.com/markets"
POSITIONS_URL = "https://data-api.polymarket.com/v2/positions"
ACTIVITY_URL = "https://data-api.polymarket.com/v2/activity"
PRICES_URL = "https://data-api.polymarket.com/v2/prices-history"
POSITION_LAG_SECONDS = 10  # for a trade to show in the wallet's position
FOLLOWED_MIN_USD = 100  # smaller fills by followed wallets are tests or dust
FOLLOWED_SPORTS_ALERT_USD = 1_000  # sports are never copied, but followed wallets' trades are alerted from here
POLL_INTERVAL = 5  # seconds between polls, for whales the chain watcher misses
FOLLOWED_POLL_INTERVAL = 10  # and between looks at the followed wallets' own trades, for the smaller ones
FOLLOWED_LOOKBACK_SECONDS = 300
HOLDINGS_INTERVAL = 3600  # between looks at all they hold, e.g. for bets Kalshi has only listed since
HOLDINGS_LAG_SECONDS = 30  # a trade can take a moment to show there
MAX_TRADE_AGE_SECONDS = 60  # older trades (restart backlog, feed lag) have no edge left

# Only for the label shown with each trade: every sector but sports is tracked
SECTOR_KEYWORDS = {
    "politics": [
        "president", "election", "trump", "biden", "congress", "senate", "governor",
        "democrat", "republican", "vote", "primary", "nominee", "impeach", "cabinet",
        "speaker", "mayor", "prime minister", "parliament", "poll", "inaugur",
        "tariff", "executive order", "veto", "legislation", "party",
    ],
    "crypto": [
        "bitcoin", "btc", "ethereum", "eth", "crypto", "blockchain", "solana",
        "defi", "token", "coin", "nft", "binance", "coinbase", "altcoin",
        "stablecoin", "mining", "halving", "sec crypto", "etf bitcoin",
    ],
    "economy": [
        "fed", "federal reserve", "inflation", "interest rate", "gdp", "recession",
        "unemployment", "jobs", "cpi", "treasury", "bond", "stock", "s&p", "nasdaq",
        "dow", "trade deficit", "debt ceiling", "fiscal", "monetary",
    ],
    "ai_tech": [
        "openai", "chatgpt", "google", "apple", "microsoft", "meta", "nvidia",
        "artificial intelligence", "ai ", "machine learning", "robot", "self-driving",
        "spacex", "tesla", "semiconductor", "chip", "tech", "startup",
    ],
    "science": [
        "climate", "nasa", "space", "mars", "moon", "asteroid", "vaccine",
        "pandemic", "virus", "fda", "drug", "trial", "scientific", "discovery",
        "earthquake", "hurricane", "weather", "temperature", "carbon",
    ],
    "world": [
        "war", "ukraine", "russia", "china", "nato", "military", "invasion",
        "ceasefire", "sanctions", "nuclear", "missile", "un ", "united nations",
        "refugee", "border", "coup", "protest", "treaty", "diplomacy",
    ],
    "entertainment": [
        "oscar", "emmy", "grammy", "box office", "movie", "film", "netflix",
        "disney", "spotify", "album", "concert", "celebrity", "tv show",
        "streaming", "music", "award", "billboard",
    ],
}


@dataclass
class WhaleTrade:
    wallet: str
    wallet_hash: str
    name: str
    market_title: str
    condition_id: str
    outcome: str  # "Yes", "No", or custom
    side: str  # "BUY" or "SELL"
    size: float  # USD value
    price: float
    timestamp: int
    tx_hash: str = ""
    event_slug: str = ""
    market_slug: str = ""
    token_id: str = ""
    end_date: date | None = None  # when the market ends

    @property
    def direction(self) -> str:
        """Effective direction: BUY YES = bullish, SELL YES = bearish, etc."""
        if self.outcome.lower() in ("yes", "0"):
            return "bullish" if self.side == "BUY" else "bearish"
        elif self.outcome.lower() in ("no", "1"):
            return "bearish" if self.side == "BUY" else "bullish"
        return "unknown"

    @property
    def shares(self) -> float:
        return self.size / self.price

    @property
    def age_seconds(self) -> float:
        return time.time() - self.timestamp


@dataclass
class WalletProfile:
    wallet_hash: str
    name: str
    trades: list[WhaleTrade] = field(default_factory=list)
    first_seen: float = 0.0
    total_volume: float = 0.0

    @property
    def trade_count(self) -> int:
        return len(self.trades)

    @property
    def is_repeat(self) -> bool:
        """2+ trades in tracking window."""
        return self.trade_count >= 2

    @property
    def is_heavy(self) -> bool:
        """5+ trades or $100k+ volume."""
        return self.trade_count >= 5 or self.total_volume >= 100_000

    def add_trade(self, trade: WhaleTrade):
        self.trades.append(trade)
        self.total_volume += trade.size
        if not self.first_seen:
            self.first_seen = trade.timestamp
        # Keep last 50 trades
        self.trades = self.trades[-50:]


class PolymarketTracker:
    """Polls Polymarket for whale trades and emits signals."""

    def __init__(self, min_trade_usd: int = 25_000):
        self.min_trade_usd = min_trade_usd
        self._seen_tx: dict[tuple[str, str], None] = {}  # (tx hash, wallet) already processed, oldest first
        self._chain_tx: set[tuple[str, str]] = set()  # of those, followed wallets' trades first seen on-chain
        self._last_bets: dict[tuple[str, str], WhaleTrade] = {}  # (wallet, condition) → latest trade
        self._sale_checks: dict[tuple[str, str], asyncio.Task] = {}  # (wallet, condition) → check under way
        self._tokens: dict[str, dict] = {}  # outcome token id → its market
        self._stale = 0
        self.index = KalshiIndex()  # exact Kalshi counterparts, for followed wallets
        self._names: dict[str, str] = {}  # wallet → display name
        self._primed = False  # first successful poll only records what is already in the feed
        self._started = time.time()
        self._followed_seen: dict[str, float] = {}  # followed wallet → until when all its bets are known
        self._holdings_at: dict[str, float] = {}  # followed wallet → when all it holds was last looked through
        self._followed_traded: dict[str, float] = {}  # followed wallet → when its last trade came in
        self._wallets: dict[str, WalletProfile] = {}  # hash → profile
        self._market_cache: dict[str, str] = {}  # poly condition_id → kalshi ticker
        self.signal_queue: asyncio.Queue | None = None
        self.recent_alerts: list[dict] = []  # for dashboard
        self._signal_cooldown = 300  # 5 min cooldown per market
        self._recent_signals: dict[tuple[str, bool], float] = {  # (kalshi ticker, from a followed wallet) → last signal timestamp
            (ticker, f): at for ticker, at in db_logger.recent_buys("polymarket", self._signal_cooldown).items() for f in (True, False)}
        # Exit strategy
        self.stats = {
            "polls": 0,
            "chain_trades": 0,
            "trades_seen": 0,
            "whales_detected": 0,
            "repeat_whales": 0,
            "kalshi_matches": 0,
            "signals_emitted": 0,
            "exits_reversal": 0,
        }

    @staticmethod
    def _hash_wallet(wallet: str) -> str:
        return hashlib.sha256(wallet.encode()).hexdigest()[:16]

    @staticmethod
    def _detect_sector(title: str) -> str | None:
        """Which sector a market title sounds like."""
        lower = title.lower()
        for sector, keywords in SECTOR_KEYWORDS.items():
            if any(kw in lower for kw in keywords):
                return sector
        return None

    async def _fetch_trades(self) -> list[WhaleTrade]:
        """Fetch recent large trades from Polymarket."""
        try:
            async with httpx.AsyncClient() as client:
                resp = await client.get(
                    TRADES_URL,
                    params={
                        "limit": "100",
                        "filter_type": "CASH",
                        "filter_amount": str(self.min_trade_usd),
                        "taker_only": "true",
                        # The feed sits behind a 300s CDN cache; a unique param forces a fresh read
                        "_cb": str(time.time_ns()),
                    },
                    timeout=15,
                )
                resp.raise_for_status()
                raw = resp.json().get("data") or []

            trades = [trade for trade in map(self._new_trade, raw) if trade]

            if not self._primed:
                # Startup: these trades predate this run, and a previous run may already have
                # acted on them, so record them as seen without trading. One may still be a
                # copied wallet turning around, which check_whales_left() looks for
                self._primed = True
                self._seen_tx.update(dict.fromkeys(self._trade_key(t) for t in raw))
                for trade in trades:
                    self._note_bet(trade)
                _console.print(f"  [dim][poly] startup: {len(raw)} recent trades marked seen, not traded[/dim]")
                return []

            # Trim seen cache
            if len(self._seen_tx) > 10_000:
                self._seen_tx = dict.fromkeys(list(self._seen_tx)[-5_000:])

            return trades

        except Exception as e:
            _console.print(f"  [red][poly][/red] Fetch error: {e}")
            return []

    @staticmethod
    def _trade_key(t: dict) -> tuple[str, str]:
        """Both sides of a trade share its transaction, and a followed wallet can be the other side of a whale's."""
        return t.get("transaction_hash", ""), t.get("proxy_wallet", "").lower()

    def _new_trade(self, t: dict) -> WhaleTrade | None:
        """A row of the Data API's trades list, unless it was seen before or there's nothing in it to copy."""
        key = self._trade_key(t)
        wallet = t.get("proxy_wallet", "")
        if key in self._seen_tx or not wallet:
            return None

        trade_price = float(t.get("price", 0))

        # Skip contracts with no upside ($0.95+ or $0.05-)
        if trade_price > 0.95 or trade_price < 0.05:
            return None

        self._seen_tx[key] = None
        return self._as_trade(t)

    def _as_trade(self, t: dict) -> WhaleTrade:
        wallet = t.get("proxy_wallet", "")
        trade_price = float(t.get("price", 0))
        return WhaleTrade(
            wallet=wallet,
            wallet_hash=self._hash_wallet(wallet),
            name=t.get("name", "") or t.get("pseudonym", "") or wallet[:10],
            market_title=t.get("title", ""),
            condition_id=t.get("condition_id", ""),
            outcome=t.get("outcome", ""),
            side=t.get("side", ""),
            size=float(t.get("size", 0)) * trade_price,  # the API's size is shares
            price=trade_price,
            timestamp=int(t.get("timestamp", time.time())),
            tx_hash=t.get("transaction_hash", ""),
            event_slug=t.get("event_slug", ""),
            market_slug=t.get("slug", ""),
            token_id=t.get("token_id", ""),
        )

    def _track_wallet(self, trade: WhaleTrade) -> WalletProfile:
        """Update wallet profile with new trade. Returns it as of this trade: others can be added before it's scored."""
        h = trade.wallet_hash
        if h not in self._wallets:
            self._wallets[h] = WalletProfile(
                wallet_hash=h,
                name=trade.name,
            )
        profile = self._wallets[h]
        profile.add_trade(trade)
        return replace(profile, trades=list(profile.trades))

    def _detect_pattern(self, trade: WhaleTrade, profile: WalletProfile) -> str | None:
        """Detect whale behavior pattern."""
        if profile.trade_count < 2:
            return None

        prev_trades = [t for t in profile.trades[:-1]
                       if t.condition_id == trade.condition_id]

        if prev_trades:
            last = prev_trades[-1]
            if last.outcome == trade.outcome and last.side == trade.side:
                return "doubling_down"
            elif last.outcome == trade.outcome and last.side != trade.side:
                return "flip"
            elif last.outcome != trade.outcome:
                return "hedge"

        if profile.is_heavy:
            return "heavy_actor"
        if profile.is_repeat:
            return "repeat_whale"

        return None

    def _score_alert(self, trade: WhaleTrade, profile: WalletProfile, pattern: str | None, wallet_stats: WalletStats | None = None) -> int:
        """Score the alert 0-100. Higher = more actionable."""
        score = 0

        # Trade size
        if trade.size >= 250_000:
            score += 25
        elif trade.size >= 100_000:
            score += 20
        elif trade.size >= 50_000:
            score += 15
        elif trade.size >= 25_000:
            score += 10

        # Wallet history
        if profile.is_heavy:
            score += 20
        elif profile.is_repeat:
            score += 10

        # Pattern
        if pattern == "doubling_down":
            score += 20
        elif pattern == "flip":
            score += 15
        elif pattern == "heavy_actor":
            score += 10

        # Extreme price (high conviction)
        if trade.price > 0.90 or trade.price < 0.10:
            score += 10

        # Contrarian (buying NO side or selling high-probability)
        if trade.side == "BUY" and trade.outcome.lower() == "no":
            score += 10

        # Wallet win rate bonus/penalty (up to +20 / -20)
        if wallet_stats and wallet_stats.is_reliable:
            if wallet_stats.win_rate >= 0.65:
                score += 20  # Sharp whale
            elif wallet_stats.win_rate >= 0.55:
                score += 10  # Good whale
            elif wallet_stats.win_rate < 0.35:
                score -= 20  # Consistently wrong — fade candidate

        return max(0, min(score, 100))

    def _check_exit_reversal(self, trade: WhaleTrade) -> list[tuple[positions.Position, dict]]:
        """Exit 1: The same wallet that triggered our entry now bets the opposite way."""
        return [(pos, w) for pos in positions.all_open() for w in pos.deciding if self._turned_around(pos, w, trade)]

    @staticmethod
    def _turned_around(pos: positions.Position, whale: dict, trade: WhaleTrade) -> bool:
        """Whether a trade by the wallet we copied, made after the one we copied, goes against our position."""
        if (trade.wallet, trade.condition_id) != (whale["wallet"], whale["condition"]):
            return False
        if trade.direction == "unknown" or trade.timestamp <= whale["since"]:
            return False
        now_backs = "YES" if trade.direction == "bullish" else "NO"
        # A faded wallet was on the other side from us to begin with
        return now_backs == pos.side if whale["faded"] else now_backs != pos.side

    def _note_bet(self, trade: WhaleTrade):
        """Remember a wallet's latest trade in a market. Followed wallets are judged on what they hold instead."""
        last = self._last_bets.get((trade.wallet, trade.condition_id))
        if not is_followed(trade.wallet, trade.name) and (not last or trade.timestamp > last.timestamp):
            self._last_bets[trade.wallet, trade.condition_id] = trade

    @staticmethod
    def _note_followed(trade: WhaleTrade, market: Market | None):
        """Remember what a followed wallet bought, so nobody is copied against it while it holds that."""
        if market and trade.side == "BUY" and trade.direction != "unknown":
            positions.note_followed(market.condition_id, "YES" if trade.direction == "bullish" else "NO", {
                "wallet": trade.wallet, "condition": trade.condition_id, "outcome": trade.outcome,
                "since": trade.timestamp, "peak": trade.shares,
            })

    async def still_in(self, whale: dict) -> bool:
        """Whether a followed wallet still holds what it bought. True if that can't be told."""
        if time.time() - whale["since"] < positions.KALSHI_LAG_SECONDS:  # may not show in its positions yet
            return True
        shares = await self._whale_shares(whale)
        return shares is None or shares >= 1

    def _request_exit(self, pos: positions.Position, reason: str):
        """Ask the pipeline to sell. The request is saved with the position, so it's retried until it fills."""
        positions.request_exit(pos.ticker, reason)
        if self.signal_queue:
            self.signal_queue.put_nowait({"type": "poly_exit", "ticker": pos.ticker})
        _console.print(
            f"  [bright_red]EXIT {reason.upper()}[/bright_red] "
            f"{pos.count:g} {pos.side} on \"{pos.question[:40]}...\" (bought @{pos.entry_price:.2f})"
        )

    async def _handle_trade(self, trade: WhaleTrade):
        """Alert on one trade and, if it qualifies, emit a signal to copy it on Kalshi."""
        self.stats["trades_seen"] += 1

        # Check if this is a followed wallet (auto-trade all their non-sports trades)
        followed = is_followed(trade.wallet, trade.name)
        if followed:
            self._followed_traded[trade.wallet.lower()] = time.time()

        # Sports exclusion — applies to both followed and regular paths
        if await sports.polymarket_is_sports(trade.event_slug, trade.market_slug):
            if followed and trade.size >= FOLLOWED_SPORTS_ALERT_USD and trade.age_seconds <= MAX_TRADE_AGE_SECONDS:
                _console.print(
                    f"  [bright_magenta][WHALE FOLLOWED][/bright_magenta] SPORTS ${trade.size:,.0f} {trade.side} {trade.outcome} "
                    f"@{trade.price:.2f} by {trade.name[:15]} \"{trade.market_title[:40]}...\" [dim](alert only)[/dim]"
                )
                asyncio.create_task(send_whale_alert(
                    source="Polymarket",
                    title=trade.market_title,
                    side=f"{trade.side} {trade.outcome}",
                    value=trade.size,
                    price=trade.price,
                    username=trade.name,
                    extra="⭐ FOLLOWED | sports, not copied",
                    force=True,
                ))
            return

        sector = self._detect_sector(trade.market_title) or "other"

        self.stats["whales_detected"] += 1
        if followed:
            self.stats.setdefault("followed_trades", 0)
            self.stats["followed_trades"] += 1

        # --- EXIT CHECK 1: Whale reversal (same wallet flips) ---
        # A followed wallet selling is taking profit, not betting the other way: it never opens a
        # position, and only closes our copy once most of the wallet's position is gone. Buying the
        # other outcome is another way to sell, unless they buy well past what they held
        self._note_bet(trade)
        against = self._check_exit_reversal(trade)
        followed_sale = followed and (
            trade.side == "SELL" or bool(against) and not self._opens_position(trade, await self._shares_behind(trade)))
        if not followed_sale:
            for pos, _ in self._check_exit_reversal(trade):  # again: it may have changed during the wait above
                self.stats["exits_reversal"] += 1
                self._request_exit(pos, "reversal")
        elif against and (trade.wallet, trade.condition_id) not in self._sale_checks:
            self._sale_checks[trade.wallet, trade.condition_id] = asyncio.create_task(self._exit_if_sold(trade))

        # Track wallet
        profile = self._track_wallet(trade)
        if profile.is_repeat:
            self.stats["repeat_whales"] += 1

        # A stale trade still counts for the exit check and wallet history above,
        # but is too old to alert or trade on
        if trade.age_seconds > MAX_TRADE_AGE_SECONDS:
            if followed:
                self._note_followed(trade, await self._exact_match(trade))
            self._stale += 1
            return

        # Fetch wallet win rate from Polymarket, and meanwhile look for the same market on Kalshi
        if followed:
            # Their stats are only displayed, so don't hold up the trade for them
            wallet_stats = get_cached_stats(trade.wallet) or WalletStats(wallet=trade.wallet, name=trade.name)
            kalshi_market = await self._exact_match(trade)
        else:
            wallet_stats, kalshi_market = await asyncio.gather(
                get_wallet_stats(trade.wallet, trade.name), self._exact_match(trade))

        if followed:
            self._note_followed(trade, kalshi_market)

        # Detect pattern
        pattern = self._detect_pattern(trade, profile)

        # Score — followed wallets get max score (100) to bypass thresholds
        score = self._score_alert(trade, profile, pattern, wallet_stats)
        if followed:
            score = 100

        # Display
        tier_color = "bright_magenta" if followed else ("bright_red" if score >= 60 else ("bright_yellow" if score >= 35 else "dim"))
        tier = "FOLLOWED" if followed else ("HIGH" if score >= 60 else ("MED" if score >= 35 else "LOW"))
        pattern_str = f" [{pattern}]" if pattern else ""
        wr_str = f" WR:{wallet_stats.win_rate_pct:.0f}%({wallet_stats.tier})" if wallet_stats.is_reliable else ""

        sector_color = "bright_cyan" if sector == "crypto" else "bright_blue"
        _console.print(
            f"  [{tier_color}][WHALE {tier}][/{tier_color}] "
            f"[{sector_color}]{sector.upper()}[/{sector_color}] "
            f"${trade.size:,.0f} {trade.side} {trade.outcome} "
            f"@{trade.price:.2f}{pattern_str} "
            f"by {trade.name[:15]} "
            f"(score:{score}{wr_str}) "
            f"\"{trade.market_title[:40]}...\""
        )

        # Store alert
        alert = {
            "wallet_hash": trade.wallet_hash,
            "name": trade.name,
            "market_title": trade.market_title,
            "outcome": trade.outcome,
            "side": trade.side,
            "size": trade.size,
            "price": trade.price,
            "pattern": pattern or "",
            "score": score,
            "direction": trade.direction,
            "created_at": datetime.now(timezone.utc).isoformat(),
        }
        self.recent_alerts.append(alert)
        self.recent_alerts = self.recent_alerts[-100:]

        # Telegram notification (non-sports only, handled inside)
        wr_tg = f" | WR:{wallet_stats.win_rate_pct:.0f}%({wallet_stats.tier})" if wallet_stats.is_reliable else ""
        followed_tg = "⭐ FOLLOWED | " if followed else ""
        asyncio.create_task(send_whale_alert(
            source="Polymarket",
            title=trade.market_title,
            side=f"{trade.side} {trade.outcome}",
            value=trade.size,
            price=trade.price,
            username=trade.name,
            extra=f"{followed_tg}score:{score}{pattern_str}{wr_tg}",
            force=followed,
        ))

        # Log to DB
        db_logger.log_flow_alert(
            ticker=f"POLY:{trade.condition_id[:20]}",
            market_question=trade.market_title[:100],
            side=f"{trade.side}_{trade.outcome}",
            size=trade.size,
            price=trade.price,
            avg_size=profile.total_volume / max(profile.trade_count, 1),
            multiple=score / 10.0,
            market_price=trade.price,
        )

        if followed_sale:
            return

        # Match to Kalshi and emit signal
        if score >= 35:
            if kalshi_market and sports.kalshi_is_sports(kalshi_market.condition_id, kalshi_market.legs):
                _console.print(f"    [dim]→ skipped (matched Kalshi market is sports: {kalshi_market.condition_id})[/dim]")
                return
            if kalshi_market and not followed and sports.kalshi_is_short(
                    kalshi_market.condition_id, kalshi_market.end_date, kalshi_market.legs):
                _console.print(f"    [dim]→ skipped (matched a 15-minute or hourly market: {kalshi_market.condition_id})[/dim]")
                return
            if kalshi_market:
                self.stats["kalshi_matches"] += 1
                _console.print(
                    f"    [bright_green]→ KALSHI MATCH:[/bright_green] "
                    f"\"{kalshi_market.question[:50]}\" "
                    f"(YES:{kalshi_market.yes_price:.2f})"
                )

                if self.signal_queue and score >= 30:
                    # Outcomes other than Yes/No (Up/Down, Over/Under, team names) have no YES/NO side
                    # What the whale paid for the side it backed; selling Yes at p is buying No at 1 - p
                    whale_price = trade.price if trade.side == "BUY" else 1 - trade.price
                    if not 0.05 <= whale_price <= 0.99:
                        _console.print(f"    [dim]→ skipped (whale price {whale_price:.3f} leaves nothing to copy)[/dim]")
                        return
                    if trade.direction == "unknown":
                        _console.print(f"    [dim]→ skipped (outcome {trade.outcome!r} has no YES/NO direction)[/dim]")
                        return

                    side = "YES" if trade.direction == "bullish" else "NO"

                    # Fade logic: if wallet is a consistent loser, bet opposite
                    # (Skipped for followed wallets — we trust them by definition)
                    wallet_mult = wallet_stats.bet_multiplier if wallet_stats else 1.0
                    if followed:
                        wallet_mult = 2.0  # Max bet for followed wallets
                    elif wallet_mult < 0:
                        side = "NO" if side == "YES" else "YES"
                        whale_price = 1 - whale_price
                        _console.print(
                            f"    [bright_magenta]→ FADE:[/bright_magenta] "
                            f"wallet WR {wallet_stats.win_rate_pct:.0f}% — betting OPPOSITE ({side})"
                        )
                        wallet_mult = abs(wallet_mult)

                    problem, behind, against = await asyncio.gather(
                        self._quote_problem(trade, kalshi_market, side, whale_price), self._shares_behind(trade),
                        self._meets_followed(trade))
                    problem = problem or against
                    if followed and not self._opens_position(trade, behind):
                        problem = "it closes a position of theirs" if behind is not None else "couldn't read their position"
                    if problem:
                        _console.print(f"    [yellow]→ skipped ({problem})[/yellow]")
                        return

                    if not followed and any((trade.tx_hash, w) in self._chain_tx for w in followed_addresses()):
                        _console.print("    [dim]→ skipped (a followed wallet was the other side of this trade)[/dim]")
                        return

                    # Cooldown: one signal per market per 5 min. Followed wallets only wait for each other
                    now = time.time()
                    ticker = kalshi_market.condition_id
                    last = max(self._recent_signals.get((ticker, f), 0) for f in ([True] if followed else [True, False]))
                    if now - last < self._signal_cooldown:
                        _console.print(
                            f"    [dim]→ skipped (cooldown {int(self._signal_cooldown - (now - last))}s remaining)[/dim]"
                        )
                        return
                    self._recent_signals[ticker, followed] = now

                    self.stats["signals_emitted"] += 1
                    self.signal_queue.put_nowait({
                        "type": "poly_whale",
                        "market": kalshi_market,
                        "side": side,
                        "size": trade.size,
                        "score": score,
                        "pattern": pattern,
                        "wallet_name": trade.name,
                        "poly_price": trade.price,
                        "limit_price": whale_price,
                        "traded_at": trade.timestamp,
                        "wallet_win_rate": wallet_stats.win_rate_pct if wallet_stats else -1,
                        "wallet_tier": "followed" if followed else (wallet_stats.tier if wallet_stats else "unknown"),
                        "wallet_multiplier": wallet_mult,
                        "followed": followed,
                        # Kept with the position if the order fills, to notice when the whale gets out
                        "whale": {
                            "wallet": trade.wallet, "condition": trade.condition_id, "outcome": trade.outcome,
                            "faded": not followed and wallet_stats.bet_multiplier < 0, "followed": followed,
                            "since": trade.timestamp,
                            "peak": max(0, min(trade.shares, behind)) if behind is not None else trade.shares,
                        },
                    })
                    _console.print(
                        f"    [bright_magenta]→ SIGNAL {side}[/bright_magenta] "
                        f"score:{score} ${trade.size:,.0f} whale "
                        f"→ Kalshi \"{kalshi_market.question[:40]}...\""
                    )

    async def _exact_match(self, trade: WhaleTrade) -> Market | None:
        try:
            ends = trade.end_date or (await self._token_market(trade.token_id))["end_date"]
        except Exception as e:
            log.warning(f"no end date for {trade.market_title!r}: {type(e).__name__}: {e}")
            return None
        return self.index.find(trade.market_title, ends)

    async def _exit_if_sold(self, trade: WhaleTrade):
        """After a followed wallet's sale: once it shows in the wallet's position, exit if most of that is gone."""
        try:
            await asyncio.sleep(POSITION_LAG_SECONDS)
            for pos, whale in self._check_exit_reversal(trade):
                if await self._whale_left(pos, whale):
                    self.stats["exits_reversal"] += 1
                    self._request_exit(pos, "reversal")
        finally:
            del self._sale_checks[trade.wallet, trade.condition_id]

    async def check_whales_left(self):
        """Ask for an exit wherever a copied wallet has sold out, in case its sales weren't seen."""
        for ticker in [p.ticker for p in positions.all_open()]:
            pos = positions.get(ticker)  # it may have changed while the ones before it were checked
            if not pos or pos.exit_reason:
                continue
            bets = [(w, self._last_bets.get((w["wallet"], w["condition"]))) for w in pos.deciding]
            if any(bet and self._turned_around(pos, w, bet) for w, bet in bets):
                # Its turnaround came before our order was recorded, or while the bot was off
                self._request_exit(pos, "reversal")
                continue
            if pos.is_new:  # Polymarket's data may not show the copied trade yet
                continue
            for w in pos.deciding:
                if w["peak"] and await self._whale_left(pos, w):
                    self._request_exit(pos, "whale left")
                    break

    async def _whale_left(self, pos: positions.Position, whale: dict) -> bool:
        """Whether a copied wallet has sold over half of the most it held since we copied it."""
        shares = await self._whale_shares(whale)
        # Meanwhile the position may have been sold, or replaced by one that isn't this wallet's
        now = positions.get(pos.ticker)
        whale = now.watched(whale) if now and now.side == pos.side else None
        if shares is None or not whale:
            return False
        if shares > whale["peak"]:
            positions.raise_peak(pos.ticker, whale, shares)
            return False
        return shares < 0.5 * whale["peak"]

    async def _whale_shares(self, whale: dict) -> float | None:
        """Shares the wallet holds of the outcome it bought, net of the other. None if unknown or the market is decided."""
        try:
            held = await self._holdings(whale["wallet"], whale["condition"])
            if whale["outcome"] not in held:  # sold-out positions are only listed as closed
                held = {**await self._holdings(whale["wallet"], whale["condition"], status="CLOSED"), **held}
            ours = held.get(whale["outcome"])
            # Winnings get redeemed once a market is decided, which isn't selling
            if not ours or not 0 < float(ours["current_price"]) < 1:
                return None
            shares = self._net(held, whale["outcome"])
            if shares < 0.5 * whale["peak"] and whale["outcome"] == "No" and ours["negative_risk"]:
                # No can be converted into Yes on every other outcome of the event, which is the same bet
                shares = min(whale["peak"], shares + await self._converted(whale, ours["event_id"]))
            return shares
        except Exception as e:
            log.warning(f"couldn't check {whale['wallet'][:10]}'s position: {type(e).__name__}: {e}")
            return None

    async def _shares_behind(self, trade: WhaleTrade) -> float | None:
        """Shares the wallet holds of what it just bought, net of the other outcome. 0 for a sale, None if unknown."""
        if trade.side == "SELL":
            return 0
        while True:
            try:
                held = await self._holdings(trade.wallet, trade.condition_id)
            except Exception as e:
                log.warning(f"couldn't check {trade.wallet[:10]}'s position: {type(e).__name__}: {e}")
                return None
            net = self._net(held, trade.outcome)
            ours = held.get(trade.outcome)
            if ours and ours["last_event_at"] >= trade.timestamp:
                return net
            # The API may not know of this trade yet. Its sizes update about 2s before last_event_at,
            # so for a moment the trade can't be told apart from what the wallet held before
            other = sum(float(p["current_size"]) for o, p in held.items() if o != trade.outcome)
            if other < 0.5 * trade.shares:
                return net + trade.shares  # a buy that opens a position, even if counted twice
            if trade.age_seconds >= POSITION_LAG_SECONDS:
                return net
            await asyncio.sleep(0.5)

    @staticmethod
    def _opens_position(trade: WhaleTrade, behind: float | None) -> bool:
        """Whether a buy mostly added to a position, rather than closing one in the other outcome."""
        return behind is not None and behind >= 0.5 * trade.shares

    @staticmethod
    def _net(held: dict[str, dict], outcome: str) -> float:
        """Equal shares of both outcomes cancel out: together they always pay $1."""
        return sum(float(p["current_size"]) * (1 if o == outcome else -1) for o, p in held.items())

    async def _holdings(self, wallet: str, condition: str, **params) -> dict[str, dict]:
        """The wallet's positions in a market, by outcome."""
        async with httpx.AsyncClient(timeout=10) as client:
            resp = await client.get(POSITIONS_URL, params={
                "user": wallet, "condition": condition, "_cb": str(time.time_ns()), **params})
        resp.raise_for_status()
        return {p["outcome"]: p for p in resp.json()["data"]}

    async def _converted(self, whale: dict, event_id: str) -> float:
        async with httpx.AsyncClient(timeout=10) as client:
            resp = await client.get(ACTIVITY_URL, params={
                "user": whale["wallet"], "event_id": event_id, "type": "CONVERSION", "start": whale["since"],
                "limit": 500, "_cb": str(time.time_ns())})
        resp.raise_for_status()
        return sum(float(a["size"]) for a in resp.json()["data"])

    async def _quote_problem(self, trade: WhaleTrade, market: Market, side: str, price: float) -> str | None:
        """Why Kalshi's price says not to buy side there at price (what it cost on Polymarket), if it does.

        Kalshi asking much less than Polymarket is an opportunity if it's just slow to react, but
        if the two venues already disagreed before the trade, their settlement rules probably differ.
        """
        def apart(a: float, b: float) -> bool:
            return abs(a - b) > 0.08 or min(a, b) < 0.6 * max(a, b)

        try:
            async with httpx.AsyncClient(timeout=5) as client:
                book, history = await asyncio.gather(
                    client.get(f"{config.KALSHI_HOST}/markets/{market.condition_id}/orderbook", params={"depth": 1}),
                    client.get(PRICES_URL, params={"token_id": trade.token_id, "start": trade.timestamp - 5400,
                                                   "end": trade.timestamp - 1800}))
            book.raise_for_status()
            # Buying one side fills against bids for the other
            against = "no_dollars" if side == "YES" else "yes_dollars"
            bids = (book.json().get("orderbook_fp") or {}).get(against) or []
        except Exception as e:
            return f"couldn't read Kalshi's quote: {type(e).__name__}"
        if not bids:
            return "nothing for sale on Kalshi"
        ask = 1 - float(bids[-1][0])
        if ask >= price or not apart(ask, price):
            return None
        past = (history.json().get("data") or []) if history.status_code == 200 else []
        if past:
            before = float(past[-1]["price"])
            traded = "YES" if (trade.direction == "bullish") == (trade.side == "BUY") else "NO"
            if not apart(ask, before if side == traded else 1 - before):
                return None
        return f"Kalshi asks {ask:.2f} for {side} but Polymarket {price:.2f}, and not because of news: rules probably differ"

    async def watch_chain(self):
        """Take trades straight from the chain, about half a second after they happen.

        Whales' orders from the minimum size up, and followed wallets' trades of any size.
        """
        wallets = followed_addresses()
        _console.print(f"  [bright_magenta][poly][/bright_magenta] Watching whales and {len(wallets)} followed wallets on-chain")
        await chain_watch.watch(wallets, self.min_trade_usd, self._on_chain_fill)

    async def _on_chain_fill(self, fill: dict):
        wallet, tx = fill["wallet"], (fill["tx_hash"], fill["wallet"].lower())
        followed = is_followed(wallet, None)
        if followed and fill["usd"] < FOLLOWED_MIN_USD or not followed and not 0.05 <= fill["price"] <= 0.95:
            return
        if tx in self._seen_tx and tx not in self._chain_tx:
            return
        if followed:  # their resting orders can fill in several pieces at once
            self._chain_tx.add(tx)
        self._seen_tx[tx] = None  # the poll will show it again in a few seconds
        try:
            name, market = await asyncio.gather(self._wallet_name(wallet), self._token_market(fill["token_id"]))
        except Exception:
            self._seen_tx.pop(tx, None)
            if followed:
                raise
            return  # left to the poll
        self.stats["chain_trades"] += 1
        await self._handle_trade(WhaleTrade(
            wallet=wallet, wallet_hash=self._hash_wallet(wallet), name=name, side=fill["side"], size=fill["usd"],
            price=fill["price"], timestamp=fill["timestamp"], tx_hash=fill["tx_hash"], **market,
        ))

    async def _meets_followed(self, trade: WhaleTrade) -> str | None:
        """Why not to copy a whale that traded straight against a followed wallet: we'd be betting against them.

        The followed wallet's side may not have reached us, so this looks at the transaction itself.
        """
        if is_followed(trade.wallet, trade.name):
            return None
        wallets = await chain_watch.wallets_in(trade.tx_hash)
        if wallets is None:
            return "couldn't see who was on the other side of the trade"
        return "a followed wallet was the other side of this trade" if wallets & set(followed_addresses()) else None

    async def watch_followed(self):
        """Look through the followed wallets' own trades for any the chain watcher missed.

        The poll can't show those: it only lists trades of min_trade_usd and up.
        """
        while True:
            wallets = followed_addresses()
            async with httpx.AsyncClient(limits=httpx.Limits(max_connections=5)) as client:
                results = await asyncio.gather(*(self._check_followed(client, w) for w in wallets), return_exceptions=True)
            failed = [r for r in results if isinstance(r, Exception)]
            if failed:
                log.warning(f"Couldn't check {len(failed)} of {len(wallets)} followed wallets for missed trades "
                            f"({type(failed[0]).__name__}), trying again in {FOLLOWED_POLL_INTERVAL}s")
            await asyncio.sleep(FOLLOWED_POLL_INTERVAL)

    def followed_known(self) -> bool:
        """Whether the followed wallets' bets are known up to now, including those from while the bot wasn't running."""
        return all(time.time() - self._followed_seen.get(w, 0) <= MAX_TRADE_AGE_SECONDS for w in followed_addresses())

    async def _note_holdings(self, client: httpx.AsyncClient, wallet: str):
        """Remember everything a followed wallet holds that Kalshi has too, for bets the bot wasn't there to see."""
        cursor = None
        while True:
            resp = await client.get(POSITIONS_URL, params={
                "user": wallet, "limit": "1000", "filter_type": "CASH", "filter_amount": "1",  # leaves out worthless ones
                "_cb": str(time.time_ns()), **({"cursor": cursor} if cursor else {})}, timeout=15)
            resp.raise_for_status()
            page = resp.json()
            for p in page["data"]:
                price = float(p["current_price"])
                worth = max(float(p["current_size"]) * price, float(p.get("total_cost_usdc") or 0))
                if not 0 < price < 1 or worth < FOLLOWED_MIN_USD:  # decided, or leftovers
                    continue
                self._note_followed(WhaleTrade(
                    wallet=wallet, wallet_hash=self._hash_wallet(wallet), name=p.get("name") or "",
                    market_title=p["title"], condition_id=p["condition_id"], outcome=p["outcome"], side="BUY",
                    size=float(p["current_size"]) * price, price=price, timestamp=p.get("last_event_at") or 0,
                    tx_hash="",
                ), self.index.find(p["title"], _day(p.get("end_date"))))
            cursor = (page.get("pagination") or {}).get("next_cursor")
            if not cursor:
                return

    async def _check_followed(self, client: httpx.AsyncClient, wallet: str):
        now = time.time()
        resp = await client.get(
            TRADES_URL,
            params={
                "user": wallet,
                "taker_only": "false",  # their resting orders too
                "limit": "1000",
                "filter_type": "CASH",
                "filter_amount": str(FOLLOWED_MIN_USD),
                # A previous run may already have acted on anything from before this one
                "start": str(math.ceil(max(self._started, time.time() - FOLLOWED_LOOKBACK_SECONDS))),
                "_cb": str(time.time_ns()),
            },
            timeout=15,
        )
        resp.raise_for_status()
        new = [t for t in resp.json().get("data") or [] if self._trade_key(t) not in self._seen_tx]
        self._seen_tx.update(dict.fromkeys(map(self._trade_key, new)))
        for t in reversed(new):  # oldest first
            try:
                await self._handle_trade(self._as_trade(t))
            except Exception:
                log.exception(f"followed wallet's trade failed: {t.get('transaction_hash')}")
        if not len(self.index):  # nothing to match its bets to yet
            return
        waited = now - self._holdings_at.get(wallet, 0)
        if (now - self._followed_seen.get(wallet, 0) > FOLLOWED_LOOKBACK_SECONDS or waited > HOLDINGS_INTERVAL
                # After a trade, now and once it must show: looking up what it was a bet on can have failed
                or waited > HOLDINGS_LAG_SECONDS and now - waited < self._followed_traded.get(wallet, 0) + HOLDINGS_LAG_SECONDS):
            await self._note_holdings(client, wallet)
            self._holdings_at[wallet] = now
        self._followed_seen[wallet] = now

    async def _wallet_name(self, wallet: str) -> str:
        """The name Polymarket shows for a wallet, which the chain doesn't know."""
        if is_followed(wallet, None):
            return followed_name(wallet)
        if wallet not in self._names:
            async with httpx.AsyncClient() as client:
                resp = await client.get(PROFILE_URL, params={"address": wallet}, timeout=5)
            if resp.status_code != 404:  # no profile
                resp.raise_for_status()
            profile = resp.json()
            self._names[wallet] = profile.get("name") or profile.get("pseudonym") or wallet[:10]
        return self._names[wallet]

    async def _token_market(self, token_id: str) -> dict:
        """The market and outcome behind a Polymarket outcome token."""
        if token_id not in self._tokens:
            async with httpx.AsyncClient() as client:
                resp = await client.get(MARKETS_URL, params={"clob_token_ids": token_id}, timeout=5)
            resp.raise_for_status()
            m = resp.json()[0]
            self._tokens[token_id] = {
                "market_title": m["question"], "condition_id": m["conditionId"], "market_slug": m.get("slug") or "",
                "outcome": json.loads(m["outcomes"])[json.loads(m["clobTokenIds"]).index(token_id)],
                "event_slug": ((m.get("events") or [{}])[0]).get("slug") or "",
                "token_id": token_id, "end_date": _day(m.get("endDate")),
            }
        return self._tokens[token_id]

    async def run(self):
        """Main polling loop."""
        _console.print(
            f"  [bright_magenta][poly][/bright_magenta] "
            f"Polymarket whale tracker started | "
            f"sectors: all but sports | "
            f"threshold: ${self.min_trade_usd:,} | "
            f"poll: {POLL_INTERVAL}s"
        )

        while True:
            trades = await self._fetch_trades()
            self.stats["polls"] += 1
            self._stale = 0

            for trade in trades:
                await self._handle_trade(trade)

            if self._stale:
                _console.print(f"  [dim][poly] skipped {self._stale} trades older than {MAX_TRADE_AGE_SECONDS}s[/dim]")

            await asyncio.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    async def _test():
        tracker = PolymarketTracker(min_trade_usd=10_000)
        await tracker.run()
    asyncio.run(_test())
