from common import *
import asyncio, json, copy, time, sqlite3, httpx, edgar_shadow as es, logger
from kalshi_index import KalshiIndex
es.send_text = telegram_notifier.send_text; config.EDGAR_USER_AGENT = "Test test@example.com"; es.SNAPSHOT_OFFSETS = (0, 1); es.MAX_FILING_AGE_SECONDS = 1e9
D = DATA
subs = json.load(open(D / "nvidia_sec_filings.json")); before = copy.deepcopy(subs); r = before["filings"]["recent"]; i = r["accessionNumber"].index("0001045810-26-000101")
for k in r: del r[k][:i + 1]
ix = KalshiIndex(); ms = json.load(open(D / "nvidia_10q_markets.json"))["markets"]
for m in ms: m["status"] = "active"
ix.add_event({"event_ticker": "KXNVDA10Q-Q32027", "series_ticker": "KXNVDA10Q", "category": "Financials", "markets": ms + [{"ticker": "KXNVDA10Q-Q32027-05DEC26", "title": "Will NVIDIA file its Q3 FY2027 10-Q before Dec 5, 2026?", "status": "active", "close_time": "2026-12-05T05:00:00Z"}]})
fm = es.filing_markets(ix); check("finds NVIDIA's strike-date markets", set(fm) == {"NVDA"} and len(fm["NVDA"]) == len(ms) + 1, f"({len(fm['NVDA'])})")
book = {"no_dollars": [["0.0200", "50"], ["0.0600", "100"], ["0.1300", "20"]], "yes_dollars": [["0.1000", "300"]]}
c, cost, ask = es.fillable(book, True, 50); check("walks the book within 96c and $50", abs(ask - .87) < 1e-9 and abs(cost - 50) < 1e-6 and abs(c - (20 + (50 - 17.4) / .94)) < 1e-6, f"({c:.1f} contracts, ${cost:.2f})")
check("nothing at or under 96c", es.fillable({"no_dollars": [["0.0200", "9"]]}, True, 50)[0] == 0)
calls = {"sec": 0}; uas = set()
def handler(req):
    u = str(req.url); uas.add(req.headers.get("user-agent", "")) if "sec.gov" in u else None
    if u == es.TICKERS_URL: return httpx.Response(200, json={"0": {"cik_str": 1045810, "ticker": "NVDA"}})
    if "submissions" in u: calls["sec"] += 1; return httpx.Response(500) if calls["sec"] == 2 else httpx.Response(200, json=before if calls["sec"] < 4 else subs)
    return httpx.Response(200, json={"orderbook_fp": book})
real = httpx.AsyncClient; es.httpx.AsyncClient = lambda **k: real(transport=httpx.MockTransport(handler), **k)
async def main():
    try: await asyncio.wait_for(es.run(ix), 6)
    except asyncio.TimeoutError: pass
import logging; logging.disable(50); asyncio.run(main())
con = sqlite3.connect(logger.DB_PATH); con.row_factory = sqlite3.Row; rows = con.execute("select * from edgar_shadow").fetchall()
check("one new filing recorded, history ignored, 500 survived", {x["accession"] for x in rows} == {"0001045810-26-000101"} and len(rows) == 2 * (len(ms) + 1), f"({len(rows)} rows)")
side = {x["ticker"][-7:]: x["side"] for x in rows}; check("filed Dec 9: YES before Dec 10, NO before Dec 5", side["10DEC26"] == "YES" and side["05DEC26"] == "NO")
check("one Telegram summary, says no order placed", len(SENT) == 1 and "no order placed" in SENT[0], SENT[0].split("\n")[1][:170] if SENT else "")
check("identifies itself to the SEC", uas == {"Test test@example.com"})
config.EDGAR_USER_AGENT = ""; check("off without a contact", asyncio.run(es.run(ix)) is None)
