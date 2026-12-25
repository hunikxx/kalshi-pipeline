from common import *
import importlib; importlib.reload(executor)
import random, positions, logger; from fractions import Fraction as F
from edge import Signal; from markets import Market
config.DRY_RUN = False; logger.init_db(); random.seed(7); sent = []; bad_ = {}; n = dict(wait=0, sell=0, tp=0)
executor._position = lambda t: held; executor._orderbook = lambda t: book; executor.positions.get = lambda t: pos; executor.positions.remove = lambda t: None
executor._send = lambda s, c, f: sent.append(f) or {"status": "filled"}; executor._wait_for_bid = lambda s, b, f: {"status": "low_bid"}; executor.positions.pending = lambda: []
g = lambda p: p % 10 == 0 if p < 1000 or p > 9000 else p % 100 == 0
grids = {"cent": [p for p in range(100, 10000, 100)], "deci": [p for p in range(10, 10000, 10)], "tapered": [p for p in range(10, 10000, 10) if g(p)], "half": [p for p in range(50, 10000, 50)]}
for i in range(24000):
    kind = random.choice(list(grids)); G = grids[kind]; b, a = sorted(random.sample(G, 2)); b, a = (b if random.random() > .05 else 0), (a if random.random() > .05 else 10000); side = random.choice(("YES", "NO"))
    ours, other = ("yes_dollars", "no_dollars") if side == "YES" else ("no_dollars", "yes_dollars"); book = {}
    if b: book[ours] = [[f"{b/1e4:.4f}", "5"]]
    if a < 10000: book[other] = [[f"{(10000-a)/1e4:.4f}", "5"]]
    tp = random.random() < .3; held = 100 if side == "YES" else -100; pos = positions.Position(**{**dict(ticker="T", question="q", side=side, count=100.0, entry_price=random.choice(range(2, 58)) / 100, whales=[], exit_reason="x", filled_at=0)}) if i == 0 else pos.__class__(**{**pos.__dict__, "side": side, "entry_price": random.choice(range(2, 58)) / 100})
    sent.clear(); r = executor._exit(Signal(market=Market(condition_id="T", question="q", category="", yes_price=.5, no_price=.5, volume=0, end_date="", active=True, tokens=[]), claude_score=0, market_price=.5, edge=0, side=side, bet_amount=1, reasoning="", headlines="", is_exit=True, limit_price=.5 if tp else 0, classification="exit")) if not (tp and not b) else {"status": "skip"}
    if r["status"] == "skip": continue
    half = F(b + a, 4); p = sent and round(float(sent[0]["price"]) * 10000); p = (p if side == "YES" else 10000 - p) if sent else None; err = None
    if tp:
        n["tp"] += 1; t = round(pos.target * 10000)
        if p is None or p < t or (b >= t and p > b): err = "take-profit"
    elif b < half: n["wait"] += 1; err = None if not sent else "sold when it should wait"
    else:
        n["sell"] += 1
        if p is None: err = "waited on a fair bid"
        elif p < half: err = "below half"
        elif p > b: err = "can't fill"
        elif b - p > 300: err = "more than 3c under the bid"
        elif p not in G: err = "off the price grid"
    if err: bad_.setdefault(err, []).append((kind, side, b, a, p))
check("price floor against an independent model", not bad_ and min(n.values()) > 1000, f"{n} {({k: (len(v), v[:2]) for k, v in bad_.items()})}")
