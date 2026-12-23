"""
Polymarket Whale Tracker — monitors large trades on Polymarket,
matches to Kalshi markets, and emits trade signals.

Data source: Polymarket Data API (public, no auth required)
Whale threshold: $25,000+ trades (server-side filtered)
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import time
import logging
from datetime import date, datetime, timezone, timedelta
from dataclasses import dataclass, field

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
from markets import Market
from rich.console import Console

log = logging.getLogger(__name__)
_console = Console()

TRADES_URL = "https://data-api.polymarket.com/v2/trades"
MARKETS_URL = "https://gamma-api.polymarket.com/markets"
POSITIONS_URL = "https://data-api.polymarket.com/v2/positions"
PRICES_URL = "https://data-api.polymarket.com/v2/prices-history"
POSITION_LAG_SECONDS = 10  # for a sale to show in the wallet's position
FOLLOWED_MIN_USD = 100  # smaller fills by followed wallets are tests or dust
POLL_INTERVAL = 5  # seconds between polls (speed premium)
MAX_TRADE_AGE_SECONDS = 60  # older trades (restart backlog, feed lag) have no edge left

# Only track whales in these sectors
TRACKED_SECTORS = {"politics", "crypto", "economy", "ai_tech", "science", "world", "entertainment"}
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


@dataclass
class OpenPosition:
    """Tracks an open position for exit strategy."""
    kalshi_ticker: str
    kalshi_market: Market
    poly_condition_id: str
    side: str  # "YES" or "NO"
    entry_price: float  # Kalshi price at entry
    bet_amount: float
    entry_time: float  # timestamp
    entry_wallet: str  # wallet hash that triggered entry
    entry_score: int
    poly_title: str

    @property
    def age_seconds(self) -> float:
        return time.time() - self.entry_time


class PolymarketTracker:
    """Polls Polymarket for whale trades and emits signals."""

    def __init__(self, min_trade_usd: int = 25_000):
        self.min_trade_usd = min_trade_usd
        self._seen_tx: set[str] = set()  # tx hashes already processed
        self._chain_tx: set[str] = set()  # of those, the ones first seen on-chain
        self._tokens: dict[str, dict] = {}  # outcome token id → its market
        self._stale = 0
        self.index = KalshiIndex()  # exact Kalshi counterparts, for followed wallets
        self._primed = False  # first successful poll only records what is already in the feed
        self._wallets: dict[str, WalletProfile] = {}  # hash → profile
        self._market_cache: dict[str, str] = {}  # poly condition_id → kalshi ticker
        self.signal_queue: asyncio.Queue | None = None
        self.kalshi_markets: list[Market] = []  # set by pipeline
        self.recent_alerts: list[dict] = []  # for dashboard
        self._recent_signals: dict[str, float] = {}  # kalshi ticker → last signal timestamp
        self._signal_cooldown = 300  # 5 min cooldown per market
        # Exit strategy
        self.open_positions: dict[str, OpenPosition] = {}  # kalshi ticker → position
        self._price_target_pct = 0.69  # exit when price moves 69% above entry
        self.stats = {
            "polls": 0,
            "trades_seen": 0,
            "whales_detected": 0,
            "repeat_whales": 0,
            "kalshi_matches": 0,
            "signals_emitted": 0,
            "exits_reversal": 0,
            "exits_price_target": 0,
            "exits_contradicting": 0,
        }

    @staticmethod
    def _hash_wallet(wallet: str) -> str:
        return hashlib.sha256(wallet.encode()).hexdigest()[:16]

    @staticmethod
    def _detect_sector(title: str) -> str | None:
        """Check if a market title belongs to a tracked sector."""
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

            if not self._primed:
                # Startup: these trades predate this run, and a previous run may already have
                # acted on them, so record them as seen without trading
                self._primed = True
                self._seen_tx.update(t.get("transaction_hash", "") for t in raw)
                _console.print(f"  [dim][poly] startup: {len(raw)} recent trades marked seen, not traded[/dim]")
                return []

            trades = []
            for t in raw:
                tx = t.get("transaction_hash", "")
                if tx in self._seen_tx:
                    continue

                wallet = t.get("proxy_wallet", "")
                if not wallet:
                    continue

                trade_price = float(t.get("price", 0))

                # Skip contracts with no upside ($0.95+ or $0.05-)
                if trade_price > 0.95 or trade_price < 0.05:
                    continue

                trade = WhaleTrade(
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
                    tx_hash=tx,
                    event_slug=t.get("event_slug", ""),
                    market_slug=t.get("slug", ""),
                    token_id=t.get("token_id", ""),
                )
                trades.append(trade)
                self._seen_tx.add(tx)

            # Trim seen cache
            if len(self._seen_tx) > 10_000:
                self._seen_tx = set(list(self._seen_tx)[-5_000:])

            return trades

        except Exception as e:
            _console.print(f"  [red][poly][/red] Fetch error: {e}")
            return []

    def _track_wallet(self, trade: WhaleTrade) -> WalletProfile:
        """Update wallet profile with new trade."""
        h = trade.wallet_hash
        if h not in self._wallets:
            self._wallets[h] = WalletProfile(
                wallet_hash=h,
                name=trade.name,
            )
        profile = self._wallets[h]
        profile.add_trade(trade)
        return profile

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

    _STOPWORDS = {
        "will", "the", "a", "an", "be", "by", "in", "on", "at", "to",
        "of", "for", "is", "it", "this", "that", "and", "or", "not",
        "before", "after", "end", "yes", "no", "any", "has", "have",
        "does", "do", "than", "more", "less", "over", "under", "above",
        "below", "through", "during", "between", "reach", "exceed",
        "next", "first", "last", "new", "become", "win", "get",
    }

    @staticmethod
    def _extract_keywords(title: str) -> set[str]:
        """Extract meaningful keywords, ignoring boilerplate."""
        words = title.lower().split()
        return {
            w.strip("?.,!\"'()[]")
            for w in words
            if w.strip("?.,!\"'()[]") not in PolymarketTracker._STOPWORDS
            and len(w.strip("?.,!\"'()[]")) > 2
        }

    def _match_to_kalshi(self, poly_title: str) -> Market | None:
        """Find best matching Kalshi market by keyword overlap."""
        if not self.kalshi_markets:
            return None

        poly_kw = self._extract_keywords(poly_title)
        if not poly_kw:
            return None

        best_match = None
        best_score = 0.0

        for market in self.kalshi_markets:
            kalshi_kw = self._extract_keywords(market.question)
            if not kalshi_kw:
                continue

            overlap = len(poly_kw & kalshi_kw)
            if overlap == 0:
                continue

            # Jaccard similarity — overlap / union
            union = len(poly_kw | kalshi_kw)
            score = overlap / union

            if score > best_score:
                best_score = score
                best_match = market

        # Need at least 30% keyword overlap to match cross-platform
        if best_score >= 0.30 and best_match:
            return best_match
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

    def _check_exit_reversal(self, trade: WhaleTrade) -> OpenPosition | None:
        """Exit 1: The same wallet that triggered our entry now bets the opposite way."""
        for ticker, pos in self.open_positions.items():
            if pos.poly_condition_id != trade.condition_id:
                continue
            if trade.wallet_hash != pos.entry_wallet:
                continue
            # Same wallet, same market — check if direction flipped
            if trade.direction == "bullish" and pos.side == "NO":
                return pos
            if trade.direction == "bearish" and pos.side == "YES":
                return pos
        return None

    def _check_exit_contradicting(self, trade: WhaleTrade) -> OpenPosition | None:
        """Exit 4: A BIGGER whale bets the opposite way on the same market."""
        for ticker, pos in self.open_positions.items():
            if pos.poly_condition_id != trade.condition_id:
                continue
            # Must be opposite direction
            if trade.direction == "bullish" and pos.side == "YES":
                continue
            if trade.direction == "bearish" and pos.side == "NO":
                continue
            # Must be a bigger trade than what triggered our entry
            if trade.size >= pos.bet_amount * 5:  # 5x our entry size in USD
                return pos
        return None

    def _check_exit_price_target(self) -> list[OpenPosition]:
        """Exit 2: Kalshi price moved enough in our favor."""
        exits = []
        for ticker, pos in self.open_positions.items():
            # Refresh current Kalshi price
            current_market = None
            for m in self.kalshi_markets:
                if m.condition_id == pos.kalshi_ticker:
                    current_market = m
                    break
            if not current_market:
                continue

            current_price = current_market.yes_price
            if pos.side == "YES":
                profit = current_price - pos.entry_price
            else:
                profit = pos.entry_price - current_price

            # Proportionate target: 39% of entry price
            target = pos.entry_price * self._price_target_pct
            if profit >= target:
                exits.append(pos)
        return exits

    def _emit_exit_signal(self, pos: OpenPosition, reason: str):
        """Send exit signal to pipeline."""
        if not self.signal_queue:
            return

        exit_side = "NO" if pos.side == "YES" else "YES"

        self.signal_queue.put_nowait({
            "type": "poly_exit",
            "market": pos.kalshi_market,
            "side": exit_side,
            "size": pos.bet_amount,
            "score": pos.entry_score,
            "pattern": reason,
            "wallet_name": f"EXIT:{reason}",
            "poly_price": 0,
        })

        _console.print(
            f"  [bright_red]EXIT {reason.upper()}[/bright_red] "
            f"{exit_side} ${pos.bet_amount:.2f} "
            f"on \"{pos.kalshi_market.question[:40]}...\" "
            f"(was {pos.side} @{pos.entry_price:.2f})"
        )

        # Remove position
        if pos.kalshi_ticker in self.open_positions:
            del self.open_positions[pos.kalshi_ticker]

    async def _handle_trade(self, trade: WhaleTrade):
        """Alert on one trade and, if it qualifies, emit a signal to copy it on Kalshi."""
        self.stats["trades_seen"] += 1

        # Check if this is a followed wallet (auto-trade all their non-sports trades)
        followed = is_followed(trade.wallet, trade.name)

        # Sports exclusion — applies to both followed and regular paths
        if await sports.polymarket_is_sports(trade.event_slug, trade.market_slug):
            return

        if followed:
            sector = self._detect_sector(trade.market_title) or "followed"
        else:
            # Regular path: must match a tracked sector
            sector = self._detect_sector(trade.market_title)
            if not sector:
                return

        self.stats["whales_detected"] += 1
        if followed:
            self.stats.setdefault("followed_trades", 0)
            self.stats["followed_trades"] += 1

        # --- EXIT CHECK 1: Whale reversal (same wallet flips) ---
        # A followed wallet's sale too small for the polled feed may just be a trim: that isn't a bet
        # the other way, and it only closes our copy once most of the position is gone
        trimming = followed and trade.side == "SELL" and trade.size < self.min_trade_usd
        rev_pos = self._check_exit_reversal(trade)
        if rev_pos and trimming and not (
                await self._mostly_sold(trade) and self.open_positions.get(rev_pos.kalshi_ticker) is rev_pos):
            rev_pos = None
        if rev_pos:
            self.stats["exits_reversal"] += 1
            self._emit_exit_signal(rev_pos, "reversal")

        # Track wallet
        profile = self._track_wallet(trade)
        if profile.is_repeat:
            self.stats["repeat_whales"] += 1

        # A stale trade still counts for the exit check and wallet history above,
        # but is too old to alert or trade on
        if trade.age_seconds > MAX_TRADE_AGE_SECONDS:
            self._stale += 1
            return

        # Fetch wallet win rate from Polymarket
        if followed:
            # Their stats are only displayed, so don't hold up the trade for them
            wallet_stats = get_cached_stats(trade.wallet) or WalletStats(wallet=trade.wallet, name=trade.name)
        else:
            wallet_stats: WalletStats = await get_wallet_stats(trade.wallet, trade.name)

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

        if trimming:
            return

        # Match to Kalshi and emit signal
        if score >= 35:
            if followed:
                kalshi_market = await self._exact_match(trade)
            else:
                kalshi_market = self._match_to_kalshi(trade.market_title)
            if kalshi_market and sports.kalshi_is_sports(kalshi_market.condition_id, kalshi_market.legs):
                _console.print(f"    [dim]→ skipped (matched Kalshi market is sports: {kalshi_market.condition_id})[/dim]")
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

                    if followed and (problem := await self._quote_problem(trade, kalshi_market, whale_price)):
                        _console.print(f"    [yellow]→ skipped ({problem})[/yellow]")
                        return

                    # Cooldown: one signal per market per 5 min
                    now = time.time()
                    last = self._recent_signals.get(kalshi_market.condition_id, 0)
                    if now - last < self._signal_cooldown:
                        _console.print(
                            f"    [dim]→ skipped (cooldown {int(self._signal_cooldown - (now - last))}s remaining)[/dim]"
                        )
                        return
                    self._recent_signals[kalshi_market.condition_id] = now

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
                        "wallet_win_rate": wallet_stats.win_rate_pct if wallet_stats else -1,
                        "wallet_tier": "followed" if followed else (wallet_stats.tier if wallet_stats else "unknown"),
                        "wallet_multiplier": wallet_mult,
                        "followed": followed,
                    })
                    # Track open position for exit strategy
                    bet_frac = min((score - 30) / 70.0, 1.0)
                    bet_amt = round(max(1.0, config.MAX_BET_USD * bet_frac), 2)
                    self.open_positions[kalshi_market.condition_id] = OpenPosition(
                        kalshi_ticker=kalshi_market.condition_id,
                        kalshi_market=kalshi_market,
                        poly_condition_id=trade.condition_id,
                        side=side,
                        entry_price=kalshi_market.yes_price,
                        bet_amount=bet_amt,
                        entry_time=time.time(),
                        entry_wallet=trade.wallet_hash,
                        entry_score=score,
                        poly_title=trade.market_title,
                    )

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

    async def _mostly_sold(self, trade: WhaleTrade) -> bool:
        """Whether the wallet now holds under half of what it ever bought of this outcome."""
        await asyncio.sleep(POSITION_LAG_SECONDS)
        try:
            async with httpx.AsyncClient() as client:
                resp = await client.get(POSITIONS_URL, timeout=10, params={
                    "user": trade.wallet, "condition": trade.condition_id, "_cb": str(time.time_ns())})
            resp.raise_for_status()
            held = [p for p in resp.json()["data"] if p["outcome"] == trade.outcome]
        except Exception as e:
            log.warning(f"couldn't check {trade.name}'s position: {type(e).__name__}: {e}")
            return False
        return not held or float(held[0]["current_size"]) < 0.5 * float(held[0]["total_size"])

    async def _quote_problem(self, trade: WhaleTrade, market: Market, whale_price: float) -> str | None:
        """Why Kalshi's price says not to copy, if it does.

        Kalshi asking much less than the whale paid is an opportunity if it's just slow to react, but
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
            against = "no_dollars" if trade.direction == "bullish" else "yes_dollars"
            bids = (book.json().get("orderbook_fp") or {}).get(against) or []
        except Exception as e:
            return f"couldn't read Kalshi's quote: {type(e).__name__}"
        if not bids:
            return "nothing for sale on Kalshi"
        ask = 1 - float(bids[-1][0])
        if ask >= whale_price or not apart(ask, whale_price):
            return None
        past = (history.json().get("data") or []) if history.status_code == 200 else []
        if past:
            before = float(past[-1]["price"])
            if not apart(ask, before if trade.side == "BUY" else 1 - before):
                return None
        return f"Kalshi asks {ask:.2f} but the whale paid {whale_price:.2f}, and not because of news: rules probably differ"

    async def watch_followed(self):
        """Copy followed wallets straight from the chain: ~1s after they trade, at any size."""
        wallets = followed_addresses()
        _console.print(f"  [bright_magenta][poly][/bright_magenta] Watching {len(wallets)} followed wallets on-chain")
        if wallets:
            await chain_watch.watch(wallets, self._on_chain_fill)

    async def _on_chain_fill(self, fill: dict):
        tx = fill["tx_hash"]
        if fill["usd"] < FOLLOWED_MIN_USD or (tx in self._seen_tx and tx not in self._chain_tx):
            return
        self._chain_tx.add(tx)
        self._seen_tx.add(tx)  # the polled feed will show it again in a few seconds
        try:
            market = await self._token_market(fill["token_id"])
        except Exception:
            self._seen_tx.discard(tx)
            raise
        await self._handle_trade(WhaleTrade(
            wallet=fill["wallet"], wallet_hash=self._hash_wallet(fill["wallet"]), name=followed_name(fill["wallet"]),
            side=fill["side"], size=fill["usd"], price=fill["price"], timestamp=fill["timestamp"], tx_hash=tx, **market,
        ))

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
        sectors = ", ".join(s.upper() for s in TRACKED_SECTORS)
        _console.print(
            f"  [bright_magenta][poly][/bright_magenta] "
            f"Polymarket whale tracker started | "
            f"sectors: {sectors} | "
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

            # --- EXIT CHECK 2: Price target reached ---
            price_exits = self._check_exit_price_target()
            for pos in price_exits:
                self.stats["exits_price_target"] += 1
                self._emit_exit_signal(pos, "price_target")

            # Show open positions count
            if self.open_positions:
                _console.print(
                    f"  [dim][poly] {len(self.open_positions)} open positions[/dim]"
                )

            await asyncio.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    async def _test():
        tracker = PolymarketTracker(min_trade_usd=10_000)
        await tracker.run()
    asyncio.run(_test())
