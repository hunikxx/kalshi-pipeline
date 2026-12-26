"""Positions the bot has bought and not yet sold.

Kept in trades.db, so a restart doesn't lose them. A position is recorded when an order fills and
removed when its exit fills. Dry-run positions are kept apart from real ones.

Real orders are also written down before they're sent (pending_orders, and the trade log as
"unknown") and crossed off in the same step that records their fill, so a lost response or a crash
can't lose or double-count one.
"""
from __future__ import annotations

import json
import math
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass, field, replace

import config
import logger

TAKE_PROFIT_PCT = 0.69     # sell once the price is this far above what was paid
KALSHI_LAG_SECONDS = 60    # a new fill can take a moment to show in Kalshi's positions

_lock = threading.Lock()   # orders run in a worker thread


@dataclass
class Position:
    ticker: str
    question: str
    side: str  # "YES" or "NO"
    count: float  # contracts
    entry_price: float  # average paid per contract for the side held, before fees
    # Polymarket wallets it copies: {"wallet", "condition", "outcome", "faded", "followed", "since", "peak"}. since is
    # when the copied trade happened; peak is the most shares the wallet has held since then, net of the
    # other outcome (0 if it has none to watch, e.g. because the copied trade was a sale)
    whales: list[dict] = field(default_factory=list)
    filled_at: float = 0.0  # last buy
    exit_reason: str = ""  # set once an exit is wanted, until it fills

    @property
    def target(self) -> float:
        """Take-profit price, in whole cents like the orders."""
        return math.ceil(round(self.entry_price * (1 + TAKE_PROFIT_PCT) * 100, 6)) / 100

    @property
    def is_new(self) -> bool:
        return time.time() - self.filled_at < KALSHI_LAG_SECONDS

    @property
    def deciding(self) -> list[dict]:
        """The wallets that can close it by getting out: the followed ones, if it copies any."""
        return [w for w in self.whales if w.get("followed")] or self.whales

    def watched(self, whale: dict) -> dict | None:
        """This position's own entry for a wallet's holding, if it's one that can close it."""
        return next((w for w in self.deciding if _same_holding(w, whale) and w["peak"]), None)


@dataclass
class PendingOrder:
    client_order_id: str
    ticker: str
    question: str
    side: str  # side of the position it adds to or, for an exit, sells
    count: float
    is_exit: bool
    whale: dict | None
    sent_at: float

    @property
    def age(self) -> float:
        return time.time() - self.sent_at


@contextmanager
def _db():
    """One change at a time, all of it or none of it."""
    with _lock:
        conn = logger._conn()
        try:
            with conn:
                yield conn
        finally:
            conn.close()


def all_open() -> list[Position]:
    conn = logger._conn()
    try:
        return _positions(conn)
    finally:
        conn.close()


def get(ticker: str) -> Position | None:
    return next((p for p in all_open() if p.ticker == ticker), None)


def pending() -> list[PendingOrder]:
    """Orders sent whose outcome hasn't been recorded."""
    conn = logger._conn()
    try:
        return _pending(conn)
    finally:
        conn.close()


def record_buy(ticker: str, question: str, side: str, count: float, price: float, whale: dict | None = None) -> None:
    with _db() as conn:
        _add(conn, ticker, question, side, count, price, whale)


def record_sale(ticker: str, count: float) -> None:
    with _db() as conn:
        if pos := _find(conn, ticker):
            _shrink(conn, pos, pos.count - count)


def begin_order(client_order_id: str, ticker: str, question: str, side: str, count: float, is_exit: bool,
                whale: dict | None, trade: dict) -> int:
    """Write down an order about to be sent. trade is its row for logger.log_trade; returns that row's id."""
    with _db() as conn:
        conn.execute(
            """INSERT INTO pending_orders (client_order_id, ticker, question, side, count, is_exit, whale, sent_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
            (client_order_id, ticker, question, side, count, int(is_exit), json.dumps(whale), time.time()),
        )
        # Counted toward the daily limit as if it filled, until finish_order()
        return logger.log_trade(**{**trade, "order_id": client_order_id, "status": "unknown",
                                   "detail": "sent, outcome not known yet"}, conn=conn)


def finish_order(client_order_id: str, filled: float, price: float, status: str, amount: float | None,
                 order_id: str | None, detail: str) -> bool:
    """Record what an order did. Returns False, changing nothing, if that was already recorded.

    amount is the money that changed hands; None keeps the amount the order was for.
    """
    with _db() as conn:
        order = next((o for o in _pending(conn) if o.client_order_id == client_order_id), None)
        if not order or not conn.execute(
                "DELETE FROM pending_orders WHERE client_order_id = ?", (client_order_id,)).rowcount:
            return False
        conn.execute(
            """UPDATE trades SET status = ?, amount_usd = COALESCE(?, amount_usd), order_id = ?, detail = ?
               WHERE order_id = ? AND status = 'unknown'""",
            (status, amount, order_id, detail, client_order_id),
        )
        if filled and not order.is_exit:
            _add(conn, order.ticker, order.question, order.side, filled, price, order.whale)
        elif filled and (pos := _find(conn, order.ticker)):
            _shrink(conn, pos, pos.count - filled)
        return True


def request_exit(ticker: str, reason: str) -> None:
    """Mark a position to be sold; it stays marked, across restarts, until the sale fills."""
    with _db() as conn:
        conn.execute("UPDATE positions SET exit_reason = ? WHERE ticker = ? AND dry_run = ?",
                     (reason, ticker, int(config.DRY_RUN)))


def raise_peak(ticker: str, whale: dict, shares: float) -> None:
    """Note that a copied wallet holds more than it was seen holding before."""
    with _db() as conn:
        if pos := _find(conn, ticker):
            for w in pos.whales:
                if _same_holding(w, whale):
                    w["peak"] = max(w["peak"], shares)
            _save(conn, pos)


def remove(ticker: str) -> None:
    with _db() as conn:
        _delete(conn, ticker)


def reconcile(held: dict[str, float]) -> list[Position]:
    """Follow contracts that left the account another way: sold by hand, or settled.

    held is Kalshi's {ticker: contracts}, negative for NO. Positions only ever shrink here, so
    contracts bought by hand are never taken over. Returns the positions that changed, as they were.
    """
    changed = []
    with _db() as conn:
        busy = {o.ticker for o in _pending(conn)}  # Kalshi may already show a fill not yet recorded here
        for pos in _positions(conn):
            count = held.get(pos.ticker, 0.0) * (1 if pos.side == "YES" else -1)
            if count < pos.count and not pos.is_new and pos.ticker not in busy:
                changed.append(replace(pos))
                _shrink(conn, pos, max(0.0, count))
    return changed


def by_hand(held: dict[str, float]) -> dict[str, float]:
    """The contracts in the account that the bot didn't buy. held is Kalshi's, as for reconcile()."""
    ours = {p.ticker: p.count if p.side == "YES" else -p.count for p in all_open()}
    return {t: n - ours.get(t, 0) for t, n in held.items()
            if n * ours.get(t, 0) >= 0 and abs(n) - abs(ours.get(t, 0)) > 0.005}


def note_followed(ticker: str, side: str, whale: dict) -> None:
    """Remember that a followed wallet bet on a side of a market, whatever becomes of our copy."""
    with _db() as conn:
        conn.execute("INSERT OR REPLACE INTO followed_bets (ticker, wallet, side, whale) VALUES (?, ?, ?, ?)",
                     (ticker, whale["wallet"], side, json.dumps(whale)))


def followed_against(ticker: str, side: str) -> list[dict]:
    """Bets by followed wallets on the other side of a market: noted, or copied in a dry run or for real."""
    conn = logger._conn()
    try:
        noted = conn.execute("SELECT whale FROM followed_bets WHERE ticker = ? AND side != ?", (ticker, side)).fetchall()
        copied = conn.execute("SELECT whales FROM positions WHERE ticker = ? AND side != ?", (ticker, side)).fetchall()
    finally:
        conn.close()
    found = [json.loads(r["whale"]) for r in noted] + [w for r in copied for w in json.loads(r["whales"]) if w.get("followed")]
    return list({w["wallet"]: w for w in reversed(found)}.values())  # as noted, if it's both


def _positions(conn) -> list[Position]:
    rows = conn.execute("SELECT * FROM positions WHERE dry_run = ? ORDER BY filled_at", (int(config.DRY_RUN),)).fetchall()
    return [Position(ticker=r["ticker"], question=r["question"], side=r["side"], count=r["count"],
                     entry_price=r["entry_price"], whales=json.loads(r["whales"]), filled_at=r["filled_at"],
                     exit_reason=r["exit_reason"]) for r in rows]


def _pending(conn) -> list[PendingOrder]:
    return [PendingOrder(client_order_id=r["client_order_id"], ticker=r["ticker"], question=r["question"],
                         side=r["side"], count=r["count"], is_exit=bool(r["is_exit"]), whale=json.loads(r["whale"]),
                         sent_at=r["sent_at"]) for r in conn.execute("SELECT * FROM pending_orders").fetchall()]


def _same_holding(a: dict, b: dict) -> bool:
    return all(a[k] == b[k] for k in ("wallet", "condition", "outcome"))


def _find(conn, ticker: str) -> Position | None:
    return next((p for p in _positions(conn) if p.ticker == ticker), None)


def _add(conn, ticker: str, question: str, side: str, count: float, price: float, whale: dict | None) -> None:
    pos = _find(conn, ticker)
    if pos and pos.side != side:
        # Kalshi nets YES against NO, so this first closes what was held
        _shrink(conn, pos, pos.count - count)
        count -= pos.count
        pos = None
        if count < 0.005:
            return
    if not pos:
        pos = Position(ticker, question, side, 0.0, 0.0)
    pos.entry_price = (pos.count * pos.entry_price + count * price) / (pos.count + count)
    pos.count += count
    pos.filled_at = time.time()
    if whale:
        if whale.get("followed") and not any(w.get("followed") for w in pos.whales):
            pos.exit_reason = ""  # only wallets that no longer decide can have asked for it
        same = [w for w in pos.whales if (w["wallet"], w["condition"]) == (whale["wallet"], whale["condition"])]
        peak = max([whale["peak"]] + [w["peak"] for w in same if _same_holding(w, whale)])
        pos.whales = [w for w in pos.whales if w not in same] + [{**whale, "peak": peak}]
    _save(conn, pos)


def _shrink(conn, pos: Position, count: float) -> None:
    if count < 0.005:
        _delete(conn, pos.ticker)
    else:
        _save(conn, replace(pos, count=count))


def _save(conn, pos: Position) -> None:
    conn.execute(
        """INSERT OR REPLACE INTO positions
           (ticker, dry_run, question, side, count, entry_price, whales, filled_at, exit_reason)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
        (pos.ticker, int(config.DRY_RUN), pos.question, pos.side, pos.count, pos.entry_price,
         json.dumps(pos.whales), pos.filled_at, pos.exit_reason),
    )


def _delete(conn, ticker: str) -> None:
    conn.execute("DELETE FROM positions WHERE ticker = ? AND dry_run = ?", (ticker, int(config.DRY_RUN)))
