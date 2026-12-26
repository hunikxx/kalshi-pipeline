# Kalshi Pipeline V5

A whale-following prediction market bot that tracks large trades on both Polymarket and Kalshi, then auto-trades on Kalshi.

```
Kalshi WebSocket Trade Feed (real-time)
        ↓ detect $5K+ whale trades (sports only for alerts)
        ↓ add up the pieces of an order that fills in several trades
        ↓ fetch unknown markets on-the-fly
        ↓ price filter ($0.05–$0.85)
        ↓ OI-weighted bet sizing + sweet spot pricing + whale clustering
        ↓ buy at up to the whale's price +3¢, cancel what doesn't fill at once
        ↓ auto-trade on Kalshi

Polymarket trades from the Polygon chain (0.5s behind), with its API polled as backup
        ↓ detect $5K+ whale trades (everything but sports)
        ↓ track wallets — patterns: doubling down, flip, hedge, repeat
        ↓ score 0–100 → threshold 35+ to trade
        ↓ find the same market on Kalshi (same question and deadline), check its price
        ↓ auto-trade on Kalshi

Both → SQLite log → live dashboard (P/L from Kalshi API) → exit on whale reversal or +69% price target
```

## Version History

### V1 → V2: The Classification Pivot

V1 scraped RSS feeds (5-60 min delay), asked Claude "what's the probability?" (wrong question for LLMs), and competed on high-volume markets (where every bot already operates).

V2 inverted all three:
- **Speed**: Real-time Twitter/Telegram streams instead of stale RSS
- **Classification**: Claude classifies "bullish or bearish?" instead of estimating probability — a task LLMs are actually good at
- **Niche markets**: Only trades markets under $500K volume where the crowd is small and slow

### V2 → V3: Hardened for Production

V2 had critical bugs that would bite in 24/7 operation. V3 fixes them:

- **Race condition fix**: `asyncio.Lock` protects `tracked_markets` and `snapshots` from concurrent WebSocket + refresh modification
- **Robust JSON parsing**: Replaced brittle backtick-split with 3-strategy extractor (code fence regex → brace extraction → raw parse)
- **Memory leak fix**: Unbounded dedup sets replaced with `OrderedDict` with FIFO eviction (5K/10K caps)
- **Graceful shutdown**: Named `asyncio.Task`s, proper SIGINT/SIGTERM handlers, awaited cleanup
- **Circuit breaker**: Pauses classification for 60s after 10 consecutive failures, prevents cascade

### V4 → V5: Whale Following

V4 relied on news classification with Claude. V5 pivots to a pure whale-following strategy with zero LLM cost:

**Dual-source whale tracking:**
- **Kalshi WebSocket**: Real-time trade feed via `trade` channel — every executed trade streamed instantly
- **Polymarket on-chain**: $5K+ trades in every sector but sports, read from the Polygon chain about 0.5s after they happen; behind it, the public API is polled every 5s, and the followed wallets' own trades every 10s
- **On-the-fly market fetch**: Unknown tickers are fetched from Kalshi API and cached — never misses a whale

**Wallet intelligence (Polymarket):**
- Tracks wallet addresses (SHA-256 hashed) with full trade history
- Detects patterns: doubling_down, flip, hedge, heavy_actor, repeat_whale
- Scores alerts 0–100 based on trade size, wallet history, pattern, price extremity
- Score 30+ triggers auto-trade on matched Kalshi market

**Cross-platform matching:**
- A Polymarket trade is copied only if Kalshi has the same market: same question and deadline. Most other differences in the settlement rules aren't checked
- Skipped if Kalshi was already much cheaper before the whale traded
- 5-minute cooldown per market prevents duplicate trades. Followed wallets only wait for each other

**Smart bet sizing:**
- **Open interest weighting**: The whale's contracts as % of the market's open interest scale the bet
- **Sweet spot pricing**: Lower-priced contracts (more upside) get up to 1.5x bet multiplier
- **Whale clustering**: 2+ whales on the same side of a market in 10 min = 1.5–2x bet boost
- Price filter: only trade contracts between $0.05–$0.85

**Order execution:**
- One order per buy, at up to the whale's price +3¢; whatever doesn't fill at once is cancelled
- Sports markets are never auto-traded

**Exit strategy:**
- Whale reversal: the wallet we copied flips to the opposite side, or sells most of its position → sell
- Price target: best bid 69% above what we paid → sell
- Positions are saved, so a restart picks up where it left off

**Live dashboard:**
- Real-time P/L from Kalshi portfolio API (cached 30s)
- Balance, unrealized P/L, realized P/L, total value
- Timestamped trade log with fill status (FILLED/CANCELLED/DRY RUN)

---

## Setup (2 minutes)

### One-Command Setup

```bash
git clone https://github.com/hunikxx/kalshi-pipeline.git
cd kalshi-pipeline
bash setup.sh
```

### Manual Setup

```bash
git clone https://github.com/hunikxx/kalshi-pipeline.git
cd kalshi-pipeline
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

Add your keys to `.env`:

```
ANTHROPIC_API_KEY=sk-ant-...         # Required
TWITTER_BEARER_TOKEN=...             # Optional — real-time news stream
TELEGRAM_BOT_TOKEN=...               # Optional — channel monitoring
KALSHI_API_KEY_ID=...                # Optional — live trading only
KALSHI_PRIVATE_KEY_PATH=./key.pem    # Optional — private key for Kalshi (RSA or Ed25519)
```

### Verify

```bash
python cli.py verify
```

---

## How to Use

### V2: Event-Driven Pipeline (Recommended)

```bash
# Start the real-time pipeline — monitors news streams, classifies, trades
python cli.py watch

# Enable live trading
python cli.py watch --live
```

The `watch` command runs indefinitely. It connects to your configured news sources (Twitter, Telegram, RSS fallback), matches breaking headlines to niche Kalshi markets, classifies each with Claude, and executes trades when it finds edge.

### Keep It Running (Mac)

```bash
python cli.py service on        # run in the background, and start again at every login
python cli.py service           # is it running, since when, dry run or live?
python cli.py service log       # follow what it's doing (Ctrl+C stops looking, not the bot)
python cli.py service restart   # after changing the code or .env
python cli.py service off       # stop it, and don't start it again
```

macOS starts the bot again within 30 seconds if it crashes. Stopping or restarting it lets an order that's being sent finish first.

- **Dry run or live** is decided by `DRY_RUN` in `.env`. Restart the bot after changing it.
- **Sleep:** the Mac stays awake while it's plugged in. Closing the lid can still put it to sleep, and so can running on battery. The bot sees nothing until the Mac wakes up.
- **One bot at a time:** `python cli.py watch` won't start while the bot runs in the background, because two would trade everything twice.
- **Log:** `~/Library/Logs/kalshi-pipeline.log`. It's cut back to its newest 5 MB whenever it reaches 20 MB.

### V1: Synchronous Pipeline

```bash
# Single scan — scrape RSS, score markets, log signals
python cli.py run

python cli.py run --max 15 --hours 12
```

### Live Dashboard

```bash
python cli.py dashboard
```

### Backtest

```bash
# Validate the V2 strategy against resolved markets
python cli.py backtest

python cli.py backtest --limit 50 --category ai
```

### Tests

```bash
python tests/run.py                       # about a minute, from made-up and recorded data; no keys needed
python tests/run.py check_service         # just one
python tests/run.py --live                # against the real Kalshi and Polymarket feeds; needs the keys in .env
python tests/run.py demo_orders           # real orders with fake money, on Kalshi's demo site
```

Apart from `demo_orders`, the tests can't send orders. None can send Telegram messages, and all use their own temporary database. `demo_orders` can only reach Kalshi's demo site: it needs a demo account's key saved as `kalshi-demo-key.pem`, and its ID as `KALSHI_DEMO_KEY_ID` in `.env`. `check_service` needs a Mac.

### All Commands

| Command | What it does |
|---|---|
| `python cli.py watch` | V2: Real-time event-driven pipeline |
| `python cli.py service` | Keep it running in the background on a Mac: `on`, `off`, `restart`, `status`, `log` |
| `python cli.py run` | V1: Synchronous RSS-based pipeline |
| `python cli.py dashboard` | Live terminal dashboard |
| `python cli.py backtest` | Backtest against resolved markets |
| `python cli.py calibrate` | Classification accuracy report |
| `python cli.py niche` | Browse niche markets (volume-filtered) |
| `python cli.py verify` | Check all API keys and connections |
| `python cli.py scrape` | Test news scraper |
| `python cli.py markets` | Browse all active markets |
| `python cli.py trades` | View trade log |
| `python cli.py stats` | Performance + latency (from a whale's trade to our order) + calibration stats |

---

## Architecture

### V5 Pipeline (Whale Following)

```
market_watcher.py      Kalshi WebSocket trade feed + HTTP fallback — real-time whale detection
chain_watch.py         Polymarket trades from the Polygon chain
kalshi_http.py         Requests to Kalshi: reads share connections, orders open their own
polymarket_tracker.py  Polymarket $20K+ whale tracking — wallet profiling, pattern detection
pipeline.py            Orchestrator — dual whale feeds → signal scoring → auto-trade (asyncio)
markets.py             Kalshi market loading via /events API + on-the-fly ticker fetch
executor.py            Trade execution — dry-run + live Kalshi orders (async)
kalshi_auth.py         Request signing for the Kalshi API (RSA or Ed25519 keys)
```

### Shared Infrastructure

```
logger.py           SQLite — trades, news events, calibration, latency tracking
config.py           All settings, API keys, thresholds
dashboard.py        Bloomberg Terminal-style live dashboard
service.py          Keeps the bot running in the background on a Mac, one at a time
cli.py              CLI — watch, run, backtest, calibrate, niche, verify, etc.
```

---

## How It Actually Works

### 1. Kalshi Trade Feed
WebSocket connects to `wss://api.elections.kalshi.com/trade-api/ws/v2` and subscribes to the `trade` channel. Every executed trade on Kalshi streams in real-time.

If the connection drops, or delivers nothing for 15 seconds, the bot reconnects. Until it's back, it reads the same trades from `/markets/trades` every 3 seconds, and once more afterwards for what fell in between. Trades it couldn't see for more than 60 seconds, for example while the computer was asleep, are skipped.

### 2. Polymarket Whale Detection
Trades of $5K+ are read from the Polygon chain, where Polymarket settles them, through two public nodes (`chain_watch.py`). They arrive about half a second after the trade. The public API is polled every 5 seconds as well: it runs a few seconds behind, but catches any the nodes miss. It only lists trades of $5K+, so the followed wallets' own trades are also looked through every 10 seconds, for their smaller ones ($100+). Sports are left out, going by each event's own tags. The one exception is wallets in `followed_wallets.json`: their sports trades of $1,000 or more are sent to Telegram, but never copied.

Each trade's wallet address is tracked — the system builds a profile of repeat whales and detects behavioral patterns (doubling down, flipping, hedging).

### 3. Kalshi Whale Detection
Trades of $5K+ trigger auto-trade signals. Sports markets are never auto-traded, only alerted from $30K. Unknown market tickers are fetched on-the-fly from the Kalshi API and cached. Contracts priced below $0.05 or above $0.85 are filtered out.

A large order usually fills in several trades that share one timestamp. The bot waits 0.05s for all of them and treats them as one order, at the average price paid. After a buy signal, other whales in that market are still shown and alerted, but not copied for 5 minutes.

Whales in 15-minute and hourly markets (Bitcoin, S&P 500 and so on) are never copied, and only alerted from $30K, like sports. A market counts as one if Kalshi labels its series that way and it closes within 26 hours. A followed wallet's trade is still copied.

### 4. Cross-Platform Matching
A Polymarket whale trade is copied only onto the same market on Kalshi: the question and the deadline have to agree, including any deadline in Kalshi's rules (`kalshi_index.py`). Similar wording isn't enough, so most Polymarket markets have no match. Kalshi markets on someone leaving a job are left out unless announcing it is enough, as on Polymarket. Other differences in the rules aren't read and can slip through: for example, one site may pay when an IPO is priced and the other when trading starts. A trade is skipped if Kalshi was already much cheaper before the whale traded, which catches some of them. Trades are scored 0–100 — score 35+ triggers a trade.

### 5. Bet Sizing
Polymarket copies are sized by the whale's score and win rate; followed wallets always get the maximum. Kalshi copies ($1 up to the maximum) are sized by:
- **OI ratio**: the whale's contracts as a percentage of the market's open interest. Before the two multipliers below, 25% or more is a full-size bet and 5% a fifth of one. The minimum is $1. The figure is looked up right before the bet but Kalshi's data runs 10–15s behind, so bets in a market's first minute come out somewhat too big. If there's no figure, the bot assumes 10%
- **Sweet spot pricing**: lower-priced contracts have more upside, so 1.5x at $0.35 and below, 1x at $0.65, down to 0.75x at $0.80 and above
- **Whale clustering**: multiple whales on the same side of a market in 10 min = 1.5–2x boost

### 6. Order Execution
Each buy is one order at up to 3¢ above the whale's price. It fills what it can at once, and the rest is cancelled. Dry-run by default. The maximum bet and the daily limit are set in `.env`.

Right before a buy is sent, the bot looks once more, and skips it if:
- the whale's trade is over 60 seconds old by then, for example because the computer slept
- something was already bought in that market in the last 5 minutes, after a whale on either site. A followed wallet's trade only waits for other followed wallets
- a followed wallet has bet on the other side and still holds that, or it can't be told whether it does. This doesn't depend on whether the bot copied that bet. Bets made while the bot wasn't running count too: at each start, after a gap of over 5 minutes, after each of their trades and once an hour, it looks through everything they hold ($100+). Until that's done, about a minute after a start, only followed wallets are copied
- the account holds contracts on the other side that you bought by hand, as the buy would close them

### 7. Exit Strategy
- **Followed wallets decide**: once a position copies a followed wallet, other whales can add to it but can't close it, reverse it or bet against it
- **Never against a followed wallet**: before copying any other whale, the bot looks up who took part in its trade, and skips it if a wallet followed by address did, or if that can't be looked up
- **Whale reversal**: the Polymarket wallet we copied flips to the opposite side → sell. A followed wallet's sale only counts once it has sold most of its position, and never opens a bet. Buying the other outcome counts as a sale too, unless it goes well past what the wallet held
- **Whale left**: every 60s the bot checks that each copied wallet still holds at least half of the most it has held since we copied it (its shares minus those of the other outcome) → otherwise sell. Redeeming a decided market isn't selling
- **Price floor**: when a whale reverses or leaves, the bot sells at the best bid (down to 3¢ below it), but never below half the market price, the midpoint between the best bid and ask. If the best bid is under that, it keeps the position and looks again every 30s, so a losing position can be held longer. Meanwhile it skips new copies on that side of the market, and still sells once the bid is fair, even if the whale has come back
- **Price target**: best bid 69% above what we paid → sell. Contracts bought above about $0.59 can't reach it and are held to settlement
- **Tracking**: positions are recorded when an order fills and saved in `trades.db`, so they survive restarts. A sale that doesn't fill is retried. Contracts you bought by hand are never sold, or closed by a buy on the other side
- Exits always go through, even after the daily limit is used up

---

## Configuration

| Setting | Default | What it does |
|---|---|---|
| `DRY_RUN` | `true` | Set to `false` for live trading |
| `MAX_BET_USD` | `50` | Maximum single bet |
| `DAILY_LOSS_LIMIT_USD` | `100` | Most the bot spends on buys per day (UTC). Sales don't count and are never blocked |
| `WHALE_ALERT_USD` | `5000` | Kalshi trade size to auto-trade (`market_watcher.py`). Polymarket's is also $5K, set in `pipeline.py` |
| `MERGE_SECONDS` | `0.05` | How long to wait for the rest of a Kalshi order's trades (`market_watcher.py`) |
| `REPEAT_SECONDS` | `300` | Kalshi whales in a market aren't copied again for this long (`market_watcher.py`) |
| `SILENCE_SECONDS` | `15` | Reconnect if Kalshi's live feed delivers nothing for this long (`market_watcher.py`) |
| `PRICE_FILTER` | `$0.05–$0.85` | Only trade contracts in this range |
| `TAKE_PROFIT_PCT` | `69%` | Sell when the bid is this far above what was paid (`positions.py`) |
| `MIN_EXIT_SHARE` | `50%` | When a whale leaves, never sell below this share of the market price (`executor.py`) |

---

## Safety

- Dry-run mode ON by default
- Maximum bet and daily limit (`MAX_BET_USD` and `DAILY_LOSS_LIMIT_USD` in `.env`)
- Price filter: only trade contracts $0.05–$0.85
- Duplicate trade prevention — 5-minute cooldown per market
- Exit strategy — whale reversal + price target (+69%)
- Trade deduplication by trade_id (Kalshi) and by transaction and wallet (Polymarket)
- Wallet addresses are hashed in memory; `wallet_stats.json` and `trades.db` store them in full, on this computer only
- All API keys in `.env`, never committed
- Zero LLM cost — no Claude API calls in V5

---

Built by [@hunikxx](https://github.com/hunikxx)

---

## Disclaimer

This project is for **entertainment and educational purposes only**. It is not financial advice. The authors are not responsible for any financial losses incurred through the use of this software. Prediction market trading carries significant risk — you can lose money. Never trade with funds you cannot afford to lose. Past performance of any strategy does not guarantee future results. Use at your own risk.
