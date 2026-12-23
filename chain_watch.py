"""
Watches wallets' Polymarket trades on Polygon as they settle.

Every fill emits OrderFilled from one of Polymarket's exchange contracts, with the order's owner as
an indexed topic. Subscribing to those logs for a few wallets sees each trade about 1s after it
happens, at any size; Polymarket's own data API runs ~6s behind.
"""
from __future__ import annotations

import asyncio
import json
import logging
import time
from collections import OrderedDict
from typing import Awaitable, Callable

import websockets

log = logging.getLogger(__name__)

# Independent public nodes: each fill is reported once, by whichever sees it first
RPC_URLS = ["wss://polygon-bor-rpc.publicnode.com", "wss://rpc-mainnet.matic.quiknode.pro"]
EXCHANGES = [
    "0xE111180000d2663C0091e4f400237545B87B996B",  # CTF exchange
    "0xe2222d279d744050d28e00520010520000310F59",  # negative-risk exchange
    "0xe3333700cA9d93003F00f0F71f8515005F6c00Aa",  # exchange v3
]
# OrderFilled(bytes32 orderHash, address maker, address taker, uint8 side, uint256 tokenId,
#             uint256 makerAmountFilled, uint256 takerAmountFilled, uint256 fee, bytes32, bytes32)
ORDER_FILLED = "0xd543adfd945773f1a62f74f0ee55a5e3b9b1a28262980ba90b1a89f2ea84d8ee"
BLOCK_SECONDS = 2
BACKFILL_BLOCKS = 30


def decode_fill(entry: dict) -> dict:
    """One OrderFilled log, from the point of view of the order's owner (the maker topic)."""
    data = entry["data"][2:]
    side, token, gave, got, _fee = (int(data[i:i + 64], 16) for i in range(0, 320, 64))
    shares, usd = (got, gave) if side == 0 else (gave, got)
    stamp = entry.get("blockTimestamp")
    return {
        "tx_hash": entry["transactionHash"],
        "wallet": "0x" + entry["topics"][2][-40:],
        "side": "BUY" if side == 0 else "SELL",
        "token_id": str(token),
        "usd": usd / 1e6,
        "price": usd / shares if shares else 0.0,
        "timestamp": int(stamp, 16) if stamp else int(time.time()),
    }


async def watch(wallets: list[str], on_fill: Callable[[dict], Awaitable]):
    """Call on_fill for every new fill by these wallets. Runs forever."""
    topics = [ORDER_FILLED, None, ["0x" + w.lower()[2:].rjust(64, "0") for w in wallets]]
    seen: OrderedDict[tuple, None] = OrderedDict()
    tasks: set[asyncio.Task] = set()

    async def handle(entry: dict):
        try:
            await on_fill(decode_fill(entry))
        except Exception:
            log.exception(f"followed-wallet fill failed: {entry.get('transactionHash')}")

    def deliver(entry: dict):
        key = (entry["transactionHash"], entry["logIndex"])
        if entry.get("removed") or key in seen:
            return
        seen[key] = None
        if len(seen) > 5000:
            seen.popitem(last=False)
        task = asyncio.create_task(handle(entry))
        tasks.add(task)
        task.add_done_callback(tasks.discard)

    async def listen(url: str):
        backoff, reconnecting = 1, False
        while True:
            try:
                async with websockets.connect(url, ping_interval=20, ping_timeout=20, close_timeout=3) as ws:
                    async def send(id_: int, method: str, params: list):
                        await ws.send(json.dumps({"jsonrpc": "2.0", "id": id_, "method": method, "params": params}))

                    await send(1, "eth_subscribe", ["logs", {"address": EXCHANGES, "topics": topics}])
                    if reconnecting:  # pick up anything missed while disconnected
                        await send(2, "eth_blockNumber", [])
                    async for raw in ws:
                        msg = json.loads(raw)
                        if msg.get("error"):
                            raise ConnectionError(msg["error"])
                        if msg.get("method") == "eth_subscription":
                            backoff = 1
                            deliver(msg["params"]["result"])
                        elif msg.get("id") == 1:
                            reconnecting = True
                        elif msg.get("id") == 2:
                            since = hex(int(msg["result"], 16) - BACKFILL_BLOCKS)
                            await send(3, "eth_getLogs", [{"fromBlock": since, "address": EXCHANGES, "topics": topics}])
                        elif msg.get("id") == 3:
                            for entry in msg["result"]:
                                deliver(entry)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning(f"Polygon node {url} disconnected ({type(e).__name__}: {e}), retrying in {backoff}s")
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)

    await asyncio.gather(*(listen(u) for u in RPC_URLS))
