from common import *
import httpx, json, logger, positions
from edge import Signal; from markets import Market
config.DRY_RUN = False; config.DAILY_LOSS_LIMIT_USD = 1e6; posts = []; mode = {}
class R:
    def __init__(s, c, d): s.status_code, s.d, s.text = c, d, json.dumps(d)
    def json(s): return s.d
    def raise_for_status(s):
        if s.status_code >= 400: raise httpx.HTTPStatusError("e", request=httpx.Request("POST", "https://x"), response=s)
def post(u, headers=None, json=None, timeout=None):
    posts.append(json)
    if mode.get("err"): return R(mode["err"], {"message": "no"})
    n = float(json["count"]) * mode.get("frac", 1); return R(201, {"order_id": "o", "fill_count": str(n), "average_fill_price": json["price"], "average_fee_paid": "0.01"} if n else {"order_id": "o", "fill_count": "0"})
def get(u, headers=None, params=None, timeout=None):
    if "positions" in u: return R(200, {"market_positions": [{"ticker": params["ticker"], "position_fp": str(mode["pos"])}]})
    return R(200, {"orderbook_fp": {"yes_dollars": [["0.5500", "9"]], "no_dollars": [["0.3000", "9"]]}})
executor.kalshi_http.post, executor.kalshi_http.get = post, get; executor.sign_request = lambda *a: {}
def go(side, limit, exit=False, **m):
    mode.clear(); mode.update(m)
    if not exit: positions.remove('T')
    r = executor.execute_trade(Signal(market=Market("T", "q", "", .4, .6, 0, "", True, []), claude_score=0, market_price=.4, edge=.1, side=side, bet_amount=50, reasoning="", headlines="", limit_price=limit, is_exit=exit)); return r, posts[-1]
for side, lim, want in (("YES", .386, ("bid", "0.42", "119")), ("NO", .90, ("ask", "0.07", "53")), ("YES", .97, ("bid", "0.96", "52")), ("NO", .985, ("ask", "0.04", "52")), ("YES", .0, ("bid", "0.43", "116"))):
    r, b = go(side, lim); check(f"{side} whale at {lim}", (b["side"], b["price"], b["count"]) == want and b["time_in_force"] == "immediate_or_cancel" and r["status"] == "filled", f"-> {b['side']} {b['price']} x{b['count']}")
check("partial / none / rejected", [go("YES", .4, frac=f)[0]["status"] for f in (.5, 0)] == ["partial", "cancelled"] and go("YES", .4, err=400)[0]["status"] == "error_http_400")
positions.remove('T'); positions.record_buy("T", "q", "YES", 20, .4); _, b = go("YES", 0, exit=True, pos=20); check("exit held YES", (b["side"], b["price"], b["reduce_only"]) == ("ask", "0.52", True))
positions.remove("T"); positions.record_buy("T", "q", "NO", 15, .4); _, b = go("NO", 0, exit=True, pos=-15); check("exit held NO", (b["side"], b["price"], b["count"]) == ("bid", "0.73", "15.00"))
import base64, kalshi_auth  # Kalshi hands out two kinds of keys, each signed its own way
from cryptography.hazmat.primitives import hashes, serialization as ser
from cryptography.hazmat.primitives.asymmetric import ed25519, padding, rsa
def signed(key):
    p = T / "key.pem"; p.write_bytes(key.private_bytes(ser.Encoding.PEM, ser.PrivateFormat.PKCS8, ser.NoEncryption())); config.KALSHI_PRIVATE_KEY_PATH = str(p); kalshi_auth._load_private_key.cache_clear()
    h = kalshi_auth.sign_request("GET", "/trade-api/v2/x"); return base64.b64decode(h["KALSHI-ACCESS-SIGNATURE"]), f"{h['KALSHI-ACCESS-TIMESTAMP']}GET/trade-api/v2/x".encode()
for kind, key, how in (("RSA", rsa.generate_private_key(65537, 2048), (padding.PSS(padding.MGF1(hashes.SHA256()), 32), hashes.SHA256())), ("Ed25519", ed25519.Ed25519PrivateKey.generate(), ())):
    try: key.public_key().verify(*signed(key), *how); ok = True
    except Exception as e: ok = f"{type(e).__name__}: {e}"
    check(f"signs with an {kind} key", ok is True, ok)
