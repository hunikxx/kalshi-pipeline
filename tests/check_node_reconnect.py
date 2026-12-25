from common import *
import asyncio, json, websockets, chain_watch
w = "0x" + "ab" * 20
def lg(tx, i, side=0): return {"transactionHash": tx, "logIndex": hex(i), "topics": [chain_watch.ORDER_FILLED, "0x0", "0x" + w[2:].rjust(64, "0"), "0x0"], "data": "0x" + "".join(f"{v:064x}" for v in (side, 777, 40_000_000, 100_000_000, 0, 0, 0)), "blockTimestamp": hex(1)}
conns = []
async def srv(ws):
    conns.append(1); me = len(conns)
    async for raw in ws:
        r = json.loads(raw)
        if r["params"] == ["newHeads"]: await ws.send(json.dumps({"id": r["id"], "result": "0x3"}))
        elif r["method"] == "eth_subscribe" and r["params"][1]["topics"][2] is None: await ws.send(json.dumps({"id": r["id"], "result": "0x2"}))
        elif r["method"] == "eth_subscribe":
            await ws.send(json.dumps({"id": r["id"], "result": "0x1"}))
            if me == 1:
                await ws.send(json.dumps({"method": "eth_subscription", "params": {"result": lg("0xa", 1)}}))
                await ws.send(json.dumps({"method": "eth_subscription", "params": {"result": dict(lg("0xr", 1), removed=True)}}))
                await asyncio.sleep(.1); await ws.close(); return
        if r["method"] == "eth_blockNumber": await ws.send(json.dumps({"id": r["id"], "result": hex(1000)}))
        if r["method"] == "eth_getLogs":
            conns.append(r["params"][0]["fromBlock"]); await ws.send(json.dumps({"id": r["id"], "result": [lg("0xa", 1), lg("0xb", 1), lg("0xc", 1, 1)]}))
async def main():
    async with websockets.serve(srv, "127.0.0.1", 8799):
        chain_watch.RPC_URLS = ["ws://127.0.0.1:8799"]; got = []
        async def f(x):
            got.append(x)
            if x["tx_hash"] == "0xa": raise ValueError("handler bug")
        try: await asyncio.wait_for(chain_watch.watch([w], 5000, f), 4)
        except asyncio.TimeoutError: pass
        check("dropped connection: missed fills backfilled, each reported once, reorged one ignored", [g["tx_hash"] for g in got] == ["0xa", "0xb", "0xc"], str([g["tx_hash"] for g in got]))
        check("backfill starts a minute back", hex(1000 - round(60 / chain_watch.BLOCK_SECONDS)) in conns)
        check("decode BUY 100 sh for $40", got[1]["side"] == "BUY" and got[1]["price"] == .4 and got[1]["usd"] == 40)
        check("decode SELL", got[2]["side"] == "SELL" and got[2]["usd"] == 100 and got[2]["price"] == 2.5)
import logging; logging.disable(50); asyncio.run(main())
