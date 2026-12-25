"""
Index of every open non-sports Kalshi market, for finding the exact counterpart of a Polymarket
market.

Each title is reduced to a key of (words, numbers, deadline), and two markets match only if their
keys are equal: "Lutnick out as Secretary of Commerce by December 31?" is the same bet as "Will
Howard Lutnick be out as Secretary of Commerce before 2027?" only if every name, number and date
agrees. Anything less exact is treated as no match, because a wrong match is a wrong bet.
"""
from __future__ import annotations

import logging
import re
import time
import unicodedata
from datetime import date, datetime, timedelta
from typing import Iterator

import httpx

import config
import sports
from markets import Market

log = logging.getLogger(__name__)

FULL_REFRESH_SECONDS = 6 * 3600
LISTING_LAG_SECONDS = 15 * 60  # updates can take this long to show up in Kalshi's event listing
SAME_DEADLINE = timedelta(days=7)

_MONTHS = {m: i for i, names in enumerate(
    ("january jan", "february feb", "march mar", "april apr", "may", "june jun", "july jul", "august aug",
     "september sep sept", "october oct", "november nov", "december dec"), 1) for m in names.split()}
_MONTH = r"\b(" + "|".join(sorted(_MONTHS, key=len, reverse=True)) + r")\.?"
_DAY = r"(\d{1,2})(?:st|nd|rd|th)?"
_YEAR = r"(?<![\w$,.])(20\d\d)"  # not the 2027 in "FY2027"
_PREP = r"(?:\b(by|before|on|in|through|until|during)\s+)?(?:the\s+)?"
_MONTH_DAY = re.compile(rf"{_PREP}{_MONTH}\s+{_DAY}(?!\s*[-–]\s*\d)(?:,?\s+{_YEAR})?\b")
_MONTH_ONLY = re.compile(rf"{_PREP}(end\s+of\s+)?{_MONTH}(?:,?\s+{_YEAR})?\b(?!\s*\d)")
_YEAR_ONLY = re.compile(rf"{_PREP}(end\s+of\s+(?:the\s+year\s+)?)?{_YEAR}\b")

_PHRASES = [
    (r"\bhead of state\b", "leader"), (r"\bgubernatorial\b", "governor"), (r"\bperson of the year\b", "poty"),
    (r"\bprime minister\b", "pm"), (r"\bunited states\b|\bu\.s\.", "us"), (r"\bout as\b|\bleave(?:s)?\b", "out"),
    (r"\bfederal reserve\b", "fed"), (r"\binterest rates?\b", "rate"),
    (r"\bfy(\d\d)\b", r"fy20\1"),
]
# Words that never change what is being bet on
_FILLER = set("""a an the will be become is are was to of for its it this that and or at with as s who what
    when which his her their""".split())


# Kalshi's departure markets differ on whether announcing it is enough
_DEPARTURE = re.compile(r"\bout\b|\bleaves?\b|\bresigns?\b")
_MUST_LEAVE = re.compile(r"actually leave|actual departure date|alone (?:does|is|do) not|not sufficient")


def _parse_deadline(text: str, ends: date | None) -> tuple[str, str | None]:
    """Remove date phrases from text; return (rest, deadline).

    A deadline is "<D" (must happen before day D), "=D" (on day D), "~YYYY-MM" (in a month) or
    "in YYYY" (in a year that hasn't started). Several dates in one title are all kept, so they must
    all agree. A date without a year takes the one nearest to when the market ends; if that isn't
    known the deadline contains "?", which never matches.
    """
    found = []

    def year_for(month: int, day: int, year: str | None) -> int:
        if year:
            return int(year)
        if ends is None:
            found.append("?")
            return 2000
        return min((ends.year - 1, ends.year, ends.year + 1),
                   key=lambda y: abs((date(y, month, min(day, 28)) - ends).days))

    def month_day(m):
        prep, month, day = m.group(1), _MONTHS[m.group(2)], int(m.group(3))
        try:
            d = date(year_for(month, day, m.group(4)), month, day)
        except ValueError:
            return m.group(0)
        if prep in ("by", "through", "until"):
            found.append(f"<{d + timedelta(days=1)}")
        elif prep == "before":
            found.append(f"<{d}")
        else:
            found.append(f"={d}")
        return " "

    def month_only(m):
        if m.group(3) == "may" and not (m.group(1) or m.group(4)):
            return m.group(0)  # the verb
        month = _MONTHS[m.group(3)]
        year = year_for(month, 15, m.group(4))
        first, after = date(year, month, 1), date(year + month // 12, month % 12 + 1, 1)
        if m.group(1) == "before" and not m.group(2):
            found.append(f"<{first}")
        elif m.group(1) == "by" and not m.group(2):
            found.append(f"by {first:%Y-%m}")  # start or end of the month? ambiguous
        elif m.group(1) in ("by", "before", "through", "until"):
            found.append(f"<{after}")
        else:
            found.append(f"~{first:%Y-%m}")
        return " "

    def year_only(m):
        prep, end_of, year = m.group(1), m.group(2), int(m.group(3))
        if end_of and not prep:
            found.append(f"={date(year, 12, 31)}")
        elif prep == "before" and not end_of:
            found.append(f"<{date(year, 1, 1)}")
        elif prep in ("by", "until") and not end_of:
            found.append(f"by {year}")  # start or end of the year? ambiguous
        elif prep in (None, "in", "during") and year > date.today().year:
            found.append(f"in {year}")  # not the same as "before the next year": it can't happen yet
        else:  # "in 2026", "by end of 2026", "the 2026 ... election"
            found.append(f"<{date(year + 1, 1, 1)}")
        return " "

    text = _MONTH_DAY.sub(month_day, text)
    text = _MONTH_ONLY.sub(month_only, text)
    text = _YEAR_ONLY.sub(year_only, text)
    return text, "&".join(sorted(set(found))) or None


def _number(tok: str) -> str | None:
    m = re.fullmatch(r"-?\$?(\d[\d,]*(?:\.\d+)?)(k|m|b|bn|t|%)?", tok)
    if not m:
        return None
    sign = "-" if tok.startswith("-") else ""
    n = float(m.group(1).replace(",", "")) * {"k": 1e3, "m": 1e6, "b": 1e9, "bn": 1e9, "t": 1e12}.get(m.group(2), 1)
    return f"{sign}{n:g}{'%' if m.group(2) == '%' else ''}"


def match_key(title: str, ends: date | None) -> tuple[str, frozenset, tuple, str | None]:
    """(subject, words, numbers, deadline). The subject keeps "Israel strikes Iran" apart from the reverse."""
    text = unicodedata.normalize("NFKD", title).encode("ascii", "ignore").decode().lower()
    text = re.sub(r"['’]s\b|\(\$?[a-z.]{1,6}\)", "", text)  # possessives, stock tickers like "(NVDA)"
    text, deadline = _parse_deadline(text, ends)
    for pat, rep in _PHRASES:
        text = re.sub(pat, rep, text)
    words, numbers = {}, []
    for tok in re.findall(r"(?<![\w.])-?\$?\d[\d,]*(?:\.\d+)?(?:[kmbt]n?|%)?(?![a-z\d])|\$?\d[\d,]*(?:\.\d+)?(?:[kmbt]n?|%)?(?![a-z\d])|[a-z\d]+", text):
        num = _number(tok)
        if num is not None:
            numbers.append(num)
        elif tok not in _FILLER:
            words[tok[:-1] if len(tok) > 3 and tok.endswith("s") and not tok.endswith("ss") else tok] = True
    return next(iter(words), ""), frozenset(words), tuple(numbers), deadline


def _day(timestamp: str | None) -> date | None:
    """The US Eastern day of an API timestamp; markets ending at midnight ET end the day before."""
    if not timestamp:
        return None
    return (datetime.fromisoformat(timestamp.replace("Z", "+00:00")) - timedelta(hours=5)).date()


def _deadlines(deadline: str | None) -> list[date]:
    return [date.fromisoformat(d[1:]) for d in (deadline or "").split("&") if d.startswith("<")]


def _disagree(title: list[date], rule: list[date]) -> bool:
    return bool(title and rule) and all(abs((t - r).days) > 2 for t in title for r in rule)


class KalshiIndex:
    def __init__(self):
        self._by_key: dict[tuple, dict[str, Market]] = {}  # key -> {ticker: Market}
        self._keys: dict[str, tuple] = {}  # ticker -> key
        self._opens: dict[str, str] = {}  # ticker -> open time; markets are listed before they open
        self._rule_dates: dict[str, list[date]] = {}  # ticker -> deadlines in its settlement rule
        self._full_at = 0.0
        self._since = 0
        self.stopped = False  # the bot is shutting down, so give up loading

    def __len__(self) -> int:
        return len(self._keys)

    def refresh(self):
        """Load all open events, or just those updated since the last call. Synchronous."""
        started = int(time.time())
        # Also after midnight, because "in 2027" means something else once 2027 has started
        full = started - self._full_at > FULL_REFRESH_SECONDS or date.fromtimestamp(self._full_at) != date.today()
        extra = {} if full else {"min_updated_ts": self._since - LISTING_LAG_SECONDS}
        fresh = KalshiIndex() if full else self  # built aside, so lookups never see a half-loaded index
        for status in ("open", "unopened"):
            for e in self._fetch({"status": status, **extra}):
                if self.stopped:
                    return
                fresh.add_event(e)
        if full:
            self._by_key, self._keys, self._opens = fresh._by_key, fresh._keys, fresh._opens
            self._rule_dates, self._full_at = fresh._rule_dates, started
        self._since = started

    @staticmethod
    def _fetch(extra: dict) -> Iterator[dict]:
        """One page at a time: all of them together take over 1 GB."""
        cursor = None
        with httpx.Client(timeout=30) as client:
            while True:
                params = {"limit": 200, "with_nested_markets": "true", **extra}
                if cursor:
                    params["cursor"] = cursor
                for attempt in range(5):
                    resp = client.get(f"{config.KALSHI_HOST}/events", params=params)
                    if resp.status_code != 429:
                        break
                    time.sleep(2 * (attempt + 1))
                resp.raise_for_status()
                page = resp.json()
                yield from page.pop("events", None) or []
                cursor = page.get("cursor")
                if not cursor:
                    return

    def add_event(self, event: dict):
        if event.get("category") == "Sports":
            return
        sports.note_kalshi_series(event.get("series_ticker", ""), event.get("category", ""))
        listed = [m for m in event.get("markets") or [] if not m["ticker"].startswith("KXMVE")]
        titles = [m.get("title") or "" for m in listed]
        for m, title in zip(listed, titles):
            ticker = m["ticker"]
            self._by_key.get(self._keys.pop(ticker, None), {}).pop(ticker, None)
            if m.get("status") not in ("open", "active", "initialized"):
                continue
            # Markets of one event can share a title and differ only in the subtitle
            sub = m.get("yes_sub_title") or ""
            text = title
            if sub and title.endswith(f": {sub}"):  # "Athlete of the Year in 2026: Jalen Brunson"
                text = f"{sub} {title[:-len(sub) - 2]}"
            elif titles.count(title) > 1:
                text = f"{sub} {title}"
            rule, fine_print = ((m.get(k) or "").lower() for k in ("rules_primary", "rules_secondary"))
            # Polymarket pays departures on the announcement; many Kalshi ones only on actually leaving
            if _DEPARTURE.search(title.lower()) and (_MUST_LEAVE.search(rule + fine_print) or not (
                    "announc" in rule or "based on when the departure is publicly announced" in fine_print)):
                continue
            ends = _day(m.get("expected_expiration_time") or m.get("close_time"))
            key = match_key(text, ends)
            rule_dates = _deadlines(_parse_deadline(rule, ends)[1])
            if "?" in (key[3] or "") or _disagree(_deadlines(key[3]), rule_dates):
                continue
            self._opens[ticker] = m.get("open_time") or ""
            self._rule_dates[ticker] = rule_dates
            last = float(m.get("last_price_dollars") or 0) or 0.5
            self._keys[ticker] = key
            self._by_key.setdefault(key, {})[ticker] = Market(
                condition_id=ticker, question=title, category=(event.get("category") or "").lower(),
                yes_price=last, no_price=1 - last, volume=0, end_date=m.get("close_time") or "", active=True,
                tokens=[], event_ticker=event.get("event_ticker", ""),
                open_interest=float(m.get("open_interest_fp") or 0),
            )

    def markets(self) -> list[tuple[Market, str | None]]:
        """Every open market with its deadline ("<2026-12-10" = before Dec 10)."""
        return [(m, key[3]) for key, found in list(self._by_key.items()) for m in list(found.values()) if self._is_open(m)]

    def _is_open(self, market: Market) -> bool:
        return self._opens.get(market.condition_id, "") <= time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

    def find(self, poly_title: str, ends: date | None) -> Market | None:
        """The Kalshi market that is the same bet as a Polymarket market ending on a day, if there is one."""
        key = match_key(poly_title, ends)
        found = [m for m in list((self._by_key.get(key) or {}).values()) if self._is_open(m)]
        if key[3] is None:
            # Undated titles ("Who meets next in Turkey?") can still have deadlines in the rules
            found = [m for m in found if not (dates := self._rule_dates.get(m.condition_id))
                     or (ends and abs(max(dates) - ends) <= SAME_DEADLINE)]
        if len({m.event_ticker for m in found}) < len(found):
            return None  # markets of one event that the key can't tell apart
        # Kalshi sometimes lists the same bet in two events; take the more liquid one
        return max(found, key=lambda m: m.open_interest, default=None)
