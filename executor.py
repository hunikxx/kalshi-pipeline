from __future__ import annotations

import asyncio
import math
import sqlite3
import time
import uuid
from urllib.parse import urlparse

import httpx
from rich.console import Console
from rich.markup import escape

import config
import kalshi_http
import logger
import positions
from edge import Signal
from kalshi_auth import sign_request

_console = Console()

# Kalshi's V2 order endpoint quotes every order on the YES leg: buying YES is a bid at p and
# buying NO at q is an ask at 1 - q; selling a position is the reverse of buying it.
ORDERS_PATH = "/portfolio/events/orders"
ENTRY_SLIPPAGE_CENTS = 3  # pay up to the whale's price + 3¢ (the old +1/+2/+3¢ ladder's ceiling)
MAX_ENTRY_CENTS = 96      # above this, fees and the odd wrong copy cost more than the upside
EXIT_SLIPPAGE_CENTS = 3   # sell down to the best bid - 3¢
MIN_EXIT_SHARE = 0.5      # ...but when a whale leaves, never below this share of the market price (bid-ask midpoint)
UNKNOWN_CHECK_SECONDS = 60     # when to look up an order whose response was lost
UNKNOWN_GIVE_UP_SECONDS = 180  # not listed by then: it never reached Kalshi


class OrderUnknown(Exception):
    """An order was sent but whether it executed couldn't be confirmed. settle_unknown() finds out later."""


def execute_trade(signal: Signal) -> dict:
    """Execute a trade on Kalshi or log a dry-run. Synchronous."""
    # The limit is on buying; it must never stop the bot from getting out of a position
    if not signal.is_exit and abs(logger.get_daily_pnl()) + signal.bet_amount > config.DAILY_LOSS_LIMIT_USD:
        return _log_and_return(signal, status="rejected_daily_limit", order_id=None)

    return _execute_live(signal)


async def execute_trade_async(signal: Signal) -> dict:
    """Async wrapper around execute_trade."""
    return await asyncio.get_event_loop().run_in_executor(None, execute_trade, signal)


def _execute_live(signal: Signal) -> dict:
    """Place one immediate-or-cancel order: it fills what it can at once and cancels the rest."""
    if not config.DRY_RUN and any(o.ticker == signal.market.condition_id for o in positions.pending()):
        return _log_and_return(signal, status="order_pending", order_id=None,
                               detail="waiting to learn what an earlier order in this market did")
    try:
        return _exit(signal) if signal.is_exit else _enter(signal)
    except Exception as e:
        status, detail = _explain(e)
        return _log_and_return(signal, status=status, order_id=None, detail=detail)


def _explain(e: Exception) -> tuple[str, str]:
    """Print an error; returns the (status, detail) to log for it."""
    if isinstance(e, httpx.HTTPStatusError):
        body = e.response.text[:500]
        _console.print(f"    [red]HTTP {e.response.status_code}: {escape(body)}[/red]")
        return f"error_http_{e.response.status_code}", body
    _console.print(f"    [red]{type(e).__name__}: {escape(str(e))}[/red]")
    return f"error_{type(e).__name__}", str(e)[:500]


def _enter(signal: Signal) -> dict:
    buy_yes = signal.side == "YES"
    pos = positions.get(signal.market.condition_id)
    if pos and pos.exit_reason and pos.side == signal.side:
        return _log_and_return(signal, status="skipped_exiting", order_id=None, detail="this position is being sold")
    if pos and pos.side != signal.side and any(w.get("followed") for w in pos.whales):
        # Buying the other side would sell it, and that's up to the wallet it copies
        if not (signal.whale and signal.whale.get("followed")):
            return _log_and_return(signal, status="skipped_followed", order_id=None,
                                   detail=f"would undo the {pos.side} copied from a followed wallet")

    price = signal.limit_price or (signal.market.yes_price if buy_yes else signal.market.no_price)
    if not 0 < price < 1:
        return _log_and_return(signal, status="error_bad_price", order_id=None, detail=f"price {price}")

    # Whole cents are valid on every market's price grid
    limit = min(MAX_ENTRY_CENTS, round(price * 100) + ENTRY_SLIPPAGE_CENTS)
    count = int(signal.bet_amount * 100 // limit)
    if count < 1:
        return _log_and_return(signal, status="error_zero_contracts", order_id=None)

    if config.DRY_RUN:
        positions.record_buy(signal.market.condition_id, signal.market.question, signal.side, count, limit / 100, signal.whale)
        return _log_and_return(signal, status="dry_run", order_id=None)

    return _send(signal, count, {
        "side": "bid" if buy_yes else "ask",
        "count": str(count),
        "price": _dollars(limit if buy_yes else 100 - limit),
    })


def _exit(signal: Signal) -> dict:
    """Sell what the bot bought in the market, but not contracts bought there by hand."""
    ticker = signal.market.condition_id
    pos = positions.get(ticker)
    if not pos or pos.side != signal.side:  # sold, or flipped by a later buy, while this exit was queued
        return _log_and_return(signal, status="no_position", order_id=None)

    sell_yes = pos.side == "YES"
    count = pos.count
    if not config.DRY_RUN:
        held = _position(ticker) * (1 if sell_yes else -1)  # Kalshi counts NO contracts as negative
        count = min(pos.count, held)
        if count <= 0:
            if not pos.is_new:
                positions.remove(ticker)
            return _log_and_return(signal, status="no_position", order_id=None)

    bid, ask = _best_prices(ticker, sell_yes)
    limit = 100 * max(1, math.ceil(bid / 100) - EXIT_SLIPPAGE_CENTS)  # like bid, in hundredths of a cent
    if signal.limit_price:  # take-profit: not below the target, which may have moved since this was queued
        if not bid:
            return _log_and_return(signal, status="no_bids", order_id=None)
        limit = max(limit, round(pos.target * 10000))
    else:
        fair = (bid + ask) / 2
        floor = fair * MIN_EXIT_SHARE
        if bid < floor:
            return _wait_for_bid(signal, bid, fair)
        # Whole cents are on every price grid, and so is the best bid, where a whole cent would be too high
        limit = min(bid, max(limit, 100 * math.ceil(floor / 100)))

    if config.DRY_RUN:
        positions.record_sale(ticker, pos.count)
        return _log_and_return(signal, status="dry_run", order_id=None)

    return _send(signal, count, {
        "side": "ask" if sell_yes else "bid",
        "count": f"{count:.2f}",
        "price": _dollars((limit if sell_yes else 10000 - limit) / 100),
        "reduce_only": True,
    })


def _best_prices(ticker: str, yes: bool) -> tuple[int, int]:
    """Best bid and ask for a side, in hundredths of a cent. 0 if nobody is buying, 10000 if nobody is selling."""
    book = _orderbook(ticker)
    best = lambda side: round(float(book[side][-1][0]) * 10000) if book.get(side) else 0  # ascending; the best is last
    ours, other = ("yes_dollars", "no_dollars") if yes else ("no_dollars", "yes_dollars")
    return best(ours), 10000 - best(other)


def _wait_for_bid(signal: Signal, bid: int, fair: float) -> dict:
    """Keep a position rather than sell it for far less than it's worth. Only the start of a wait is logged."""
    detail = f"best offer {bid / 100:g}¢, market price about {fair / 100:g}¢; waiting for a better one"
    if logger.last_sale_status(signal.market.condition_id) == "low_bid":
        return {**_result(signal, 0, "low_bid", None, None, detail), "repeated": True}
    return _log_and_return(signal, status="low_bid", order_id=None, detail=detail)


def _send(signal: Signal, count: float, fields: dict) -> dict:
    """Send an order and record what it did. It's written down first, so its fill can't get lost."""
    order_id = str(uuid.uuid4())
    trade_id = positions.begin_order(order_id, signal.market.condition_id, signal.market.question, signal.side, count,
                                     signal.is_exit, signal.whale, _trade_row(signal))
    order = outcome = None
    try:
        order = _place({"ticker": signal.market.condition_id, "client_order_id": order_id, **fields})
    except OrderUnknown as e:
        return _unknown(signal, trade_id, str(e))
    except Exception as e:  # rejected, or never reached Kalshi
        status, detail = _explain(e)
        outcome = (0.0, 0.0, status, None, None, detail)
    try:
        outcome = outcome or _outcome(order, signal.side, signal.is_exit, count)
        positions.finish_order(order_id, *outcome)
    except (sqlite3.Error, TypeError, ValueError, AttributeError) as e:  # couldn't be saved, or makes no sense
        return _unknown(signal, trade_id, f"{type(e).__name__}: {e}, for {order}")
    _, _, status, amount, kalshi_id, detail = outcome
    return _result(signal, trade_id, status, kalshi_id, amount, detail)


def _unknown(signal: Signal, trade_id: int, why: str) -> dict:
    _console.print(f"    [red]Order outcome unknown: {escape(why)}[/red]")
    return _result(signal, trade_id, "unknown", None, None, why)


def _outcome(order: dict, side: str, is_exit: bool, count: float) -> tuple[float, float, str, float | None, str | None, str]:
    """What an order did, as finish_order() takes it: contracts, price on the position's side, status, dollars, id, detail."""
    order_id = order.get("order_id")
    filled = float(order.get("fill_count") or 0)
    if not filled:
        return 0.0, 0.0, "cancelled", None, order_id, f"0/{count:g} filled at limit"
    # average_fill_price is on the YES leg; a NO contract's price is 1 minus it
    avg = float(order.get("average_fill_price") or 0)
    price = avg if side == "YES" else 1 - avg
    fees = filled * float(order.get("average_fee_paid") or 0)
    # Cash paid for an entry, cash received for an exit
    amount = filled * price - fees if is_exit else filled * price + fees
    detail = f"{filled:g}/{count:g} @ {price:.4f}, fees ${fees:.2f}{order.get('_note', '')}"
    return filled, price, "filled" if filled >= count else "partial", round(amount, 2), order_id, detail


def settle_unknown() -> list[str]:
    """Look up orders whose outcome was never recorded and record it. Returns what was found out."""
    settled = []
    for o in positions.pending():
        if o.age < UNKNOWN_CHECK_SECONDS:
            continue  # may still be on its way
        try:
            order = _lookup_order(o.ticker, o.client_order_id, "bid" if (o.side == "YES") != o.is_exit else "ask", o.sent_at)
        except Exception:
            continue
        if order is None and o.age < UNKNOWN_GIVE_UP_SECONDS:
            continue
        outcome = _outcome(order or {}, o.side, o.is_exit, o.count)
        if positions.finish_order(o.client_order_id, *outcome):
            settled.append(f"{'sale' if o.is_exit else 'buy'} of {o.count:g} {o.side} on {o.ticker}: {outcome[-1]}")
    return settled


def _place(fields: dict) -> dict:
    """POST one immediate-or-cancel order and return the V2 create-order response."""
    body = {
        **fields,
        "time_in_force": "immediate_or_cancel",
        "self_trade_prevention_type": "taker_at_cross",
    }
    headers = _headers("POST", ORDERS_PATH)
    sent = time.time()
    try:
        resp = kalshi_http.post(f"{config.KALSHI_HOST}{ORDERS_PATH}", headers=headers, json=body, timeout=10)
        resp.raise_for_status()
        return resp.json()
    except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout):
        raise  # the request never reached Kalshi
    except Exception as e:
        if isinstance(e, httpx.HTTPStatusError) and e.response.status_code < 500 and e.response.status_code != 408:
            raise  # Kalshi rejected the order (408 means it timed out, maybe after filling it)
        # The order may have executed even though no usable response came back
        found = _find_order(body["ticker"], body["client_order_id"], body["side"], since=sent)
        if found is None:
            raise OrderUnknown(f"{body['ticker']} after {type(e).__name__}: {e}") from e
        return found


def _find_order(ticker: str, client_order_id: str, side: str, since: float) -> dict | None:
    """Look up an order just sent, giving it a few seconds to show."""
    for attempt in range(3):
        time.sleep(1 + attempt)  # orders show up here after a short delay
        try:
            found = _lookup_order(ticker, client_order_id, side, since)
        except Exception:
            continue
        if found:
            return found
    return None


def _lookup_order(ticker: str, client_order_id: str, side: str, since: float) -> dict | None:
    """Find an order by client_order_id, shaped like a create-order response. None if it isn't listed."""
    endpoints = ["/portfolio/orders"]
    if time.time() - since > 86400:
        endpoints.append("/historical/orders")  # Kalshi moves finished orders there after a while
    for endpoint in endpoints:
        resp = kalshi_http.get(f"{config.KALSHI_HOST}{endpoint}", headers=_headers("GET", endpoint),
                         params={"ticker": ticker, "min_ts": int(since) - 60, "limit": 1000}, timeout=10)
        resp.raise_for_status()
        for o in resp.json()["orders"]:
            if o.get("client_order_id") == client_order_id:
                return _as_response(o, side)
    return None


def _as_response(o: dict, side: str) -> dict:
    if o.get("status") == "resting":
        raise ValueError("listing not up to date yet")  # an immediate-or-cancel order never rests
    filled = float(o.get("fill_count_fp") or 0)
    cost = float(o.get("taker_fill_cost_dollars") or 0) + float(o.get("maker_fill_cost_dollars") or 0)
    fees = float(o.get("taker_fees_dollars") or 0) + float(o.get("maker_fees_dollars") or 0)
    # Fill cost is on the outcome side the order positions for (YES for a bid, NO for an
    # ask); the create-order response this stands in for quotes the YES leg
    paid = cost / filled if filled else 0
    return {
        "order_id": o.get("order_id"),
        "fill_count": str(filled),
        "average_fill_price": str(paid if side == "bid" else 1 - paid),
        "average_fee_paid": str(fees / filled) if filled else "0",
        "_note": " (recovered after a lost response)",
    }


def shard_balances() -> dict[int, float]:
    """Cash on each exchange shard. An API order can only use the shard its market trades on."""
    endpoint = "/portfolio/balance"
    resp = kalshi_http.get(f"{config.KALSHI_HOST}{endpoint}", headers=_headers("GET", endpoint), timeout=10)
    resp.raise_for_status()
    return {b["exchange_index"]: float(b.get("balance") or 0) for b in resp.json().get("balance_breakdown") or []}


def _position(ticker: str) -> float:
    endpoint = "/portfolio/positions"
    resp = kalshi_http.get(f"{config.KALSHI_HOST}{endpoint}", headers=_headers("GET", endpoint),
                     params={"ticker": ticker}, timeout=10)
    resp.raise_for_status()
    return sum(float(p.get("position_fp") or 0)
               for p in resp.json().get("market_positions") or [] if p.get("ticker") == ticker)


def held_positions() -> dict[str, float]:
    """Contracts held in each market: positive for YES, negative for NO."""
    endpoint = "/portfolio/positions"
    held, params = {}, {"count_filter": "position", "limit": 1000}
    while True:
        resp = kalshi_http.get(f"{config.KALSHI_HOST}{endpoint}", headers=_headers("GET", endpoint), params=params, timeout=10)
        resp.raise_for_status()
        data = resp.json()
        held.update({p["ticker"]: float(p["position_fp"]) for p in data["market_positions"]})
        if not data.get("cursor"):
            return held
        params["cursor"] = data["cursor"]


def _orderbook(ticker: str) -> dict:
    resp = kalshi_http.get(f"{config.KALSHI_HOST}/markets/{ticker}/orderbook", params={"depth": 1}, timeout=10)
    resp.raise_for_status()
    return resp.json().get("orderbook_fp") or {}


def _headers(method: str, endpoint: str) -> dict:
    headers = sign_request(method, urlparse(f"{config.KALSHI_HOST}{endpoint}").path)
    headers["Content-Type"] = "application/json"
    return headers


def _dollars(cents: float) -> str:
    return f"{cents / 100:.2f}" if cents == int(cents) else f"{cents / 100:.4f}"


def _log_and_return(signal: Signal, status: str, order_id: str | None, detail: str = "") -> dict:
    """Log trade to SQLite and return result dict."""
    if config.DRY_RUN and status.startswith("error"):
        status = f"dry_run_{status}"  # so the dashboard can tell it from a live order's error
    trade_id = logger.log_trade(**_trade_row(signal), order_id=order_id, status=status, detail=detail)
    return _result(signal, trade_id, status, order_id, None, detail)


def _trade_row(signal: Signal) -> dict:
    return dict(
        market_id=signal.market.condition_id,
        market_question=signal.market.question,
        claude_score=signal.claude_score,
        market_price=signal.market_price,
        edge=signal.edge,
        side=signal.side,
        amount_usd=signal.bet_amount,
        reasoning=signal.reasoning,
        headlines=signal.headlines,
        news_source=signal.news_source,
        classification=signal.classification,
        materiality=signal.materiality,
        news_latency_ms=signal.news_latency_ms,
        classification_latency_ms=signal.classification_latency_ms,
        total_latency_ms=signal.total_latency_ms,
    )


def _result(signal: Signal, trade_id: int, status: str, order_id: str | None, amount: float | None, detail: str) -> dict:
    return {
        "trade_id": trade_id,
        "market": signal.market.question,
        "side": signal.side,
        "amount": signal.bet_amount if amount is None else amount,
        "edge": signal.edge,
        "status": status,
        "order_id": order_id,
        "detail": detail,
        "classification": signal.classification,
        "materiality": signal.materiality,
        "latency_ms": signal.total_latency_ms,
    }
