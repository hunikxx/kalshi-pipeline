"""
Shadow test: could the bot beat Kalshi to SEC filings?

Kalshi lists markets on when companies file their 10-Q/10-K ("before Dec 10, 2026?"), settled by
EDGAR's official filing date. This polls EDGAR for the companies with open markets and, when a
filing appears, records what a max-size order could have bought on Kalshi right then and over the
next minutes. It never places orders; results go to the edgar_shadow table, the terminal and
Telegram.

SEC requires automated clients to identify themselves, so it needs EDGAR_USER_AGENT in .env,
e.g. EDGAR_USER_AGENT="Jane Doe jane@example.com".
"""
from __future__ import annotations

import asyncio
import html
import json
import logging
import re
import time
from datetime import date, datetime, timedelta

import httpx
from rich.console import Console
from rich.markup import escape

import config
import logger
from executor import MAX_ENTRY_CENTS
from kalshi_index import KalshiIndex
from telegram_notifier import send_text

log = logging.getLogger(__name__)
_console = Console()

SUBMISSIONS_URL = "https://data.sec.gov/submissions/CIK{:010d}.json"
TICKERS_URL = "https://www.sec.gov/files/company_tickers.json"
SERIES = re.compile(r"^KX([A-Z]+?)10(QK|Q|K)-Q(\d20\d\d)-")  # KXNVDA10Q-Q32027-10DEC26
FORMS = {"QK": {"10-Q", "10-K"}, "Q": {"10-Q"}, "K": {"10-K"}}
MAX_FILING_AGE_SECONDS = 3600  # older ones were filed while the company had no market open
MAX_REQUESTS_PER_SECOND = 5  # SEC allows 10
SNAPSHOT_OFFSETS = (0, 5, 15, 30, 60, 300)  # seconds after detection


def fiscal_period(report_date: str, year_end: str) -> str:
    """"32027" (Q3 FY2027) for a period ending on report_date, given the fiscal year end ("0131")."""
    # 52/53-week years end up to a week either side of the month's end
    d = date.fromisoformat(report_date) - timedelta(days=15)
    month = int(year_end[:2])
    return f"{(d.month - month - 1) % 12 // 3 + 1}{d.year + (d.month > month)}"


def filing_markets(index: KalshiIndex) -> dict[str, list[tuple]]:
    """Company ticker -> [(market, forms, strike, period)]; YES if the filing date is before the strike."""
    found: dict[str, list[tuple]] = {}
    for market, deadline in index.markets():
        m = SERIES.match(market.condition_id)
        if m and deadline and re.fullmatch(r"<\d{4}-\d\d-\d\d", deadline):
            found.setdefault(m.group(1), []).append((market, FORMS[m.group(2)], deadline[1:], m.group(3)))
    return found


def new_filings(submissions: dict, known: set[str]) -> list[dict]:
    """Original 10-Q/10-K filings not in known (which is updated)."""
    r = submissions["filings"]["recent"]
    fresh = []
    for i, accession in enumerate(r["accessionNumber"]):
        if accession in known:
            continue
        known.add(accession)
        if r["form"][i] in ("10-Q", "10-K"):
            fresh.append({"accession": accession, "form": r["form"][i], "filing_date": r["filingDate"][i],
                          "report_date": r["reportDate"][i], "accepted_at": r["acceptanceDateTime"][i],
                          "period": fiscal_period(r["reportDate"][i], submissions["fiscalYearEnd"])})
    return fresh


def fillable(book: dict, buy_yes: bool, budget: float) -> tuple[float, float, float | None]:
    """(contracts, cost, best ask) an immediate order could get within MAX_ENTRY_CENTS and budget."""
    # Buying one side fills against bids for the other; levels are ascending, the best is last
    bids = book.get("no_dollars" if buy_yes else "yes_dollars") or []
    asks = [(1 - float(p), float(n)) for p, n in reversed(bids)]
    count = cost = 0.0
    for price, size in asks:
        if price * 100 > MAX_ENTRY_CENTS + 1e-6 or cost >= budget:
            break
        n = min(size, (budget - cost) / price)
        count, cost = count + n, cost + n * price
    return count, cost, asks[0][0] if asks else None


async def _record(client: httpx.AsyncClient, company: str, filing: dict, markets: list[tuple], detected: float):
    accepted = datetime.fromisoformat(filing["accepted_at"].replace("Z", "+00:00")).timestamp()
    latency = detected - accepted
    markets = [(m, strike) for m, forms, strike, period in markets if filing["form"] in forms and filing["period"] == period]
    if latency > MAX_FILING_AGE_SECONDS or not markets:
        log.info(f"ignoring {company} {filing['form']} for {filing['report_date']}: old, or no market on it")
        return
    best, unread = None, 0
    for offset in SNAPSHOT_OFFSETS:
        await asyncio.sleep(max(0.0, detected + offset - time.time()))
        for market, strike in markets:
            buy_yes = filing["filing_date"] < strike
            try:
                url = f"{config.KALSHI_HOST}/markets/{market.condition_id}/orderbook"
                resp = await client.get(url, timeout=10)
                if resp.status_code == 429:
                    await asyncio.sleep(1)
                    resp = await client.get(url, timeout=10)
                resp.raise_for_status()
            except httpx.HTTPError as e:
                unread += offset == 0
                log.warning(f"orderbook for {market.condition_id}: {e}")
                continue
            count, cost, ask = fillable(resp.json().get("orderbook_fp") or {}, buy_yes, config.MAX_BET_USD)
            avg = cost / count if count else 0.0
            profit = count - cost - 0.07 * count * avg * (1 - avg)  # taker fee: 7% of p(1-p) a contract
            logger.log_edgar_shadow(company=company, detect_latency_s=round(latency, 1), ticker=market.condition_id,
                                    side="YES" if buy_yes else "NO", offset_s=offset, best_ask=ask,
                                    contracts=round(count, 2), cost=round(cost, 2), profit_if_right=round(profit, 2),
                                    **{k: v for k, v in filing.items() if k != "period"})
            if offset == 0 and (best is None or profit > best[0]):
                best = (profit, market, "YES" if buy_yes else "NO", count, avg)
        if offset == 0:
            line = (f"{company} filed its {filing['form']} (seen {latency:.0f}s after EDGAR accepted it). "
                    + (f"Could have bought {best[3]:.0f} {best[2]} at {best[4] * 100:.0f}¢ on "
                       f"\"{best[1].question}\" for about ${best[0]:.2f} profit."
                       if best and best[3] else
                       f"Couldn't read {unread} of {len(markets)} order books, so the result is unknown." if unread else
                       f"Nothing left to buy at {MAX_ENTRY_CENTS}¢ or less."))
            _console.print(f"  [bright_cyan]EDGAR shadow test:[/bright_cyan] {escape(line)}")
            await send_text(f"🧪 <b>EDGAR shadow test</b> (no order placed)\n{html.escape(line)}")


async def run(index: KalshiIndex):
    if not config.EDGAR_USER_AGENT:
        _console.print("  [dim]EDGAR shadow test off: set EDGAR_USER_AGENT=\"Your Name you@example.com\" in .env[/dim]")
        return
    known: dict[str, set[str]] = {}  # company -> accession numbers already seen
    recording: set[asyncio.Task] = set()
    watching: set[str] = set()
    async with httpx.AsyncClient(headers={"User-Agent": config.EDGAR_USER_AGENT}, timeout=15) as sec, \
            httpx.AsyncClient() as kalshi:
        resp = await sec.get(TICKERS_URL)
        resp.raise_for_status()
        cik = {c["ticker"]: c["cik_str"] for c in resp.json().values()}
        while True:
            markets = {c: ms for c, ms in filing_markets(index).items() if c in cik}
            if set(markets) != watching:
                watching = set(markets)
                _console.print(f"  [bright_cyan]EDGAR shadow test:[/bright_cyan] watching {', '.join(sorted(watching)) or 'nothing (no open filing markets)'}")
            for company, ms in markets.items():
                started = time.time()
                try:
                    resp = await sec.get(SUBMISSIONS_URL.format(cik[company]))
                    resp.raise_for_status()
                    first = company not in known
                    filings = new_filings(resp.json(), known.setdefault(company, set()))
                    for filing in [] if first else filings:
                        task = asyncio.create_task(_record(kalshi, company, filing, ms, time.time()))
                        recording.add(task)
                        task.add_done_callback(recording.discard)
                except (httpx.HTTPError, json.JSONDecodeError, KeyError) as e:
                    log.warning(f"EDGAR {company}: {type(e).__name__}: {e}")
                await asyncio.sleep(max(0.0, 1 / MAX_REQUESTS_PER_SECOND - (time.time() - started)))
            await asyncio.sleep(0.5 if markets else 60)
