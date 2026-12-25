"""
Watches Polymarket trades on Polygon as they settle: everyone's large ones, and some wallets' at any size.

Every fill emits OrderFilled from one of Polymarket's exchange contracts, with the order's owner and
the other side as indexed topics. The order that caused a trade gets one log for all of it, with the
exchange itself as the other side. These logs arrive about half a second after the trade; Polymarket's
own data API runs ~4s behind, and its live feed leaves out many newer markets.
"""
from __future__ import annotations

import asyncio
import json
import logging
import secrets
import time
from collections import OrderedDict
from typing import Awaitable, Callable

import httpx
import websockets

log = logging.getLogger(__name__)

# Independent public nodes: each fill is reported once, by whichever sees it first
RPC_URLS = ["wss://polygon-bor-rpc.publicnode.com", "wss://polygon.gateway.tenderly.co"]
EXCHANGES = [
    "0xE111180000d2663C0091e4f400237545B87B996B",  # CTF exchange
    "0xe2222d279d744050d28e00520010520000310F59",  # negative-risk exchange
    "0xe3333700cA9d93003F00f0F71f8515005F6c00Aa",  # exchange v3
]
# OrderFilled(bytes32 orderHash, address maker, address taker, uint8 side, uint256 tokenId,
#             uint256 makerAmountFilled, uint256 takerAmountFilled, uint256 fee, bytes32, bytes32)
ORDER_FILLED = "0xd543adfd945773f1a62f74f0ee55a5e3b9b1a28262980ba90b1a89f2ea84d8ee"
BLOCK_SECONDS = 1.5
BACKFILL_BLOCKS = 40  # a minute
SILENCE_SECONDS = 60  # reconnect after hearing nothing for this long; someone trades every second or so


def _topic(address: str) -> str:
    return "0x" + address.lower()[2:].rjust(64, "0")


def decode_fill(entry: dict) -> dict:
    """One OrderFilled log, from the point of view of the order's owner (the maker topic)."""
    data = entry["data"][2:]
    side, token, gave, got, _fee = (int(data[i:i + 64], 16) for i in range(0, 320, 64))
    shares, usd = (got, gave) if side == 0 else (gave, got)
    return {
        "tx_hash": entry["transactionHash"],
        "wallet": "0x" + entry["topics"][2][-40:],
        "side": "BUY" if side == 0 else "SELL",
        "token_id": str(token),
        "usd": usd / 1e6,
        "price": usd / shares if shares else 0.0,
        "timestamp": int(entry["blockTimestamp"], 16),
    }


async def wallets_in(tx_hash: str) -> set[str] | None:
    """Everyone whose order took part in a transaction, or None if no node can say."""
    exchanges = {e.lower() for e in EXCHANGES}

    async def ask(url: str) -> set[str] | None:
        try:
            resp = await client.post(url.replace("wss://", "https://"), timeout=3, json={
                "jsonrpc": "2.0", "id": 1, "method": "eth_getTransactionReceipt", "params": [tx_hash]})
            return {
                "0x" + entry["topics"][2][-40:].lower() for entry in resp.json()["result"]["logs"]
                if entry["address"].lower() in exchanges and entry["topics"][:1] == [ORDER_FILLED]
            }
        except Exception:
            return None

    async with httpx.AsyncClient() as client:
        for wait in (0, 1):  # a node can be a block behind the one the trade came from
            await asyncio.sleep(wait)
            for answer in asyncio.as_completed([ask(url) for url in RPC_URLS]):
                wallets = await answer
                if wallets is not None:
                    return wallets
    return None


async def watch(wallets: list[str], whale_usd: float, on_fill: Callable[[dict], Awaitable]):
    """Call on_fill for every new fill by these wallets, and for anyone's order that took whale_usd or more. Runs forever."""
    followed = {w.lower() for w in wallets}
    topics = [ORDER_FILLED, None, [_topic(w) for w in wallets]]
    takers = [ORDER_FILLED, None, None, [_topic(e) for e in EXCHANGES]]
    seen: OrderedDict[tuple, None] = OrderedDict()
    tasks: set[asyncio.Task] = set()

    async def handle(fill: dict):
        try:
            await on_fill(fill)
        except Exception:
            log.exception(f"on-chain fill failed: {fill['tx_hash']}")

    def deliver(entry: dict):
        fill = decode_fill(entry)
        if fill["usd"] < whale_usd and fill["wallet"].lower() not in followed:
            return
        key = (entry["transactionHash"], entry["logIndex"])
        if entry.get("removed") or key in seen:
            return
        seen[key] = None
        if len(seen) > 5000:
            seen.popitem(last=False)
        task = asyncio.create_task(handle(fill))
        tasks.add(task)
        task.add_done_callback(tasks.discard)

    async def listen(url: str):
        backoff, reconnecting = 1, False
        head = None  # number and time of the newest block this node has told us about

        def timed(entry: dict) -> bool:
            """Not every node says when a log happened, but the block's number tells. False if there's nothing to go by."""
            if not entry.get("blockTimestamp"):
                if not head:
                    return False
                number, at = head
                entry["blockTimestamp"] = hex(round(at + (int(entry["blockNumber"], 16) - number) * BLOCK_SECONDS))
            return True

        async def close_if_silent(ws):
            # not wait_for() around each read: before Python 3.12 that can ignore being cancelled
            while time.time() - heard_at <= SILENCE_SECONDS:
                await asyncio.sleep(1)
            await ws.close()

        while True:
            watchdog, heard_at = None, time.time()
            try:
                async with websockets.connect(url, ping_interval=20, ping_timeout=20, close_timeout=3) as ws:
                    async def send(id_: int, method: str, params: list):
                        await ws.send(json.dumps({"jsonrpc": "2.0", "id": id_, "method": method, "params": params}))

                    # A node can serve identical subscriptions from one shared feed, and go on doing so when that
                    # feed has died. A made-up extra address makes these unlike any before
                    addresses = EXCHANGES + ["0x" + secrets.token_hex(20)]
                    await send(5, "eth_subscribe", ["newHeads"])
                    await send(4, "eth_subscribe", ["logs", {"address": addresses, "topics": takers}])
                    if wallets:
                        await send(1, "eth_subscribe", ["logs", {"address": addresses, "topics": topics}])
                    if wallets and reconnecting:  # pick up what they did while disconnected; the poll shows the whales
                        await send(2, "eth_blockNumber", [])
                    watchdog = asyncio.create_task(close_if_silent(ws))
                    async for raw in ws:
                        msg = json.loads(raw)
                        if msg.get("error"):
                            raise ConnectionError(msg["error"])
                        event = msg["params"]["result"] if msg.get("method") == "eth_subscription" else None
                        if event and "topics" not in event:  # a new block, which doesn't show that trades still come
                            head = int(event["number"], 16), int(event["timestamp"], 16)
                            continue
                        heard_at = time.time()
                        if event:
                            backoff = 1
                            if timed(event):  # if not, it's left to the other node and the poll
                                deliver(event)
                        elif msg.get("id") == 1:
                            reconnecting = True
                        elif msg.get("id") == 2:
                            since = hex(int(msg["result"], 16) - BACKFILL_BLOCKS)
                            await send(3, "eth_getLogs", [{"fromBlock": since, "address": EXCHANGES, "topics": topics}])
                        elif msg.get("id") == 3:
                            for entry in msg["result"]:
                                if timed(entry):
                                    deliver(entry)
                    raise ConnectionError("closed, or silent for too long")
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning(f"Polygon node {url} disconnected ({type(e).__name__}: {e}), retrying in {backoff}s")
            finally:
                if watchdog:
                    watchdog.cancel()
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)

    await asyncio.gather(*(listen(u) for u in RPC_URLS))
