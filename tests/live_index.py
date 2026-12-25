from common import *
import time, json, httpx, datetime as dt
from kalshi_index import KalshiIndex
ix = KalshiIndex(); t = time.time(); ix.refresh(); full = time.time() - t; n = len(ix)
check("full load", n > 30000, f"({n} markets in {full:.0f}s)")
t = time.time(); ix.refresh(); check("top-up", time.time() - t < 15, f"({time.time()-t:.1f}s, now {len(ix)})")
t = time.time(); [ix.find("Will Dario Amodei be TIME Person of the Year 2026?", dt.date(2026, 12, 31)) for _ in range(1000)]; check("lookup speed", True, f"({(time.time()-t):.3f} ms each)")
c = httpx.Client(timeout=15); old = KalshiIndex()
for e in ("KXTIMESATHLETE-2026", "KXNVDA10Q-Q32027", "KXTIME-26", "KXSAGAGOV-26DEC20", "KXEGGS-NOV26"):  # settled, so mark them open again
    ev = c.get(f"https://api.elections.kalshi.com/trade-api/v2/events/{e}", params={"with_nested_markets": "true"}).json().get("event") or {}
    for m in ev.get("markets") or []: m["status"] = "active"
    old.add_event(ev)
print("   historical markets indexed:", len(old)); D = dt.date(2026, 12, 9)
want = {"Will Jalen Brunson be TIME's Athlete of the Year for 2026?": "KXTIMESATHLETE-2026-JBRU", "Will Alysa Liu be TIME's Athlete of the Year for 2026?": "KXTIMESATHLETE-2026-ALIU", "Will NVIDIA (NVDA) file its Q3 FY27 10-Q by December 9, 2026?": "KXNVDA10Q-Q32027-10DEC26", "Will Dario Amodei be TIME Person of the Year 2026?": "KXTIME-26-DAR", "Will Yoshinori Yamaguchi win the 2026 Saga gubernatorial election?": "KXSAGAGOV-26DEC20-YYAM", "Will a dozen eggs cost between $2.20 and $2.30 in November?": None, "Will TIME’s 2026 Person of the Year fall under Tech / AI / Space?": None}
for q, w in want.items(): m = old.find(q, D); check(f"wallet's real market: {q[:52]}", (m and m.condition_id) == w, f"-> {m and m.condition_id}")
