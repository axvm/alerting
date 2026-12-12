"""Load check for a running engine: 5,100 rules of 300 users on 100 EVAL symbols,
then tick batches through POST /eval/ticks. Prints rates and verifies that every
expected alert exists exactly once.

Usage: python3 scripts/loadtest.py [url] [eval token]
"""
import json, sys, time, random, urllib.request, concurrent.futures as cf, datetime as dt
B = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8080"
TOK = sys.argv[2] if len(sys.argv) > 2 else "dev-token"
RUN = f"{random.randrange(10**6):06d}"
USERS, SYMS, PER_USER = 300, 100, 17
syms = [f"EVAL:L{RUN}S{i}" for i in range(SYMS)]

def call(method, path, body=None, auth=False):
    req = urllib.request.Request(B + path, data=json.dumps(body).encode() if body is not None else None, method=method)
    if auth: req.add_header("Authorization", "Bearer " + TOK)
    t = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=60) as r: return r.status, json.loads(r.read() or b"{}"), time.perf_counter() - t
    except urllib.error.HTTPError as e: return e.code, json.loads(e.read() or b"{}"), time.perf_counter() - t

def pct(xs, p): xs = sorted(xs); return xs[min(len(xs) - 1, int(len(xs) * p))]

conds = [
    lambda: {"left": {"price": {}}, "op": "gt", "right": {"value": 100}},                       # fires once when price > 100
    lambda: {"left": {"price": {}}, "op": "crosses_above", "right": {"value": 150}},
    lambda: {"left": {"price": {}}, "op": "lt", "right": {"value": 0}},                          # never
    lambda: {"all": [{"left": {"price": {}}, "op": "gt", "right": {"value": 100}},
                     {"left": {"indicator": {"name": "sma", "interval": "1min", "time_period": 3}}, "op": "gt", "right": {"value": 0}}]},
]
jobs = []
for u in range(USERS):
    for k in range(PER_USER):
        jobs.append((f"load{RUN}u{u}", {"name": f"r{k}", "symbols": random.sample(syms, 3), "condition": conds[k % 4]()}, k % 4))
t0 = time.perf_counter()
with cf.ThreadPoolExecutor(32) as ex:
    res = list(ex.map(lambda j: call("POST", f"/users/{j[0]}/rules", j[1]), jobs))
el = time.perf_counter() - t0
bad = [r for r in res if r[0] != 201]
print(f"rules: {len(jobs)} ({len(jobs)*3} rule-symbol pairs) created in {el:.1f}s = {len(jobs)/el:.0f}/s, failures {len(bad)}, p50 {pct([r[2] for r in res],.5)*1000:.0f} ms, p99 {pct([r[2] for r in res],.99)*1000:.0f} ms")
if bad: print("  first failure:", bad[0][:2])

base = dt.datetime(2026, 12, 12, 17, 0, 0, tzinfo=dt.timezone.utc)
def ticks(minute, second, price): return [{"symbol": s, "price": price, "timestamp": (base + dt.timedelta(minutes=minute, seconds=second)).strftime("%Y-%m-%dT%H:%M:%S.000Z")} for s in syms]
lat = []
# minute 0..2 below thresholds, then rising: gt-100 fires at minute 3; sma gate fires when 3 candles closed; crossing 150 at minute 5
plan = [(0, 1, 50), (0, 30, 60), (1, 1, 70), (2, 1, 80), (3, 1, 120), (3, 30, 130), (4, 1, 140), (5, 1, 160), (5, 30, 170), (6, 1, 180)]
for m, s, p in plan:
    code, body, el = call("POST", "/eval/ticks", {"ticks": ticks(m, s, p)}, auth=True)
    lat.append(el)
    print(f"  eval batch {m}:{s:02d} price {p}: {code} {body} in {el*1000:.0f} ms")
# a large batch: 200 more ticks per symbol
big = []
for i in range(200):
    big += ticks(7 + i // 60, i % 60, 180 + (i % 7))
code, body, el = call("POST", "/eval/ticks", {"ticks": big}, auth=True)
print(f"  big batch of {len(big)} ticks: {code} {body} in {el*1000:.0f} ms = {len(big)/el:.0f} ticks/s")

huge = []
for i in range(2000):
    huge += ticks(20 + i // 60, i % 60, 180 + (i % 7))
code, body, el = call("POST", "/eval/ticks", {"ticks": huge}, auth=True)
print(f"  huge batch of {len(huge)} ticks: {code} {body} in {el*1000:.0f} ms = {len(huge)/el:.0f} ticks/s")
# expected firings per pair: kind0 once, kind1 once, kind2 never, kind3 once
expected = sum(3 for j in jobs if j[2] in (0, 1, 3))
users = sorted({j[0] for j in jobs})
def alerts(u): return call("GET", f"/users/{u}/alerts?since=2026-01-01T00:00:00Z&limit=10000")[1].get("alerts", [])
with cf.ThreadPoolExecutor(16) as ex: all_alerts = [a for lst in ex.map(alerts, users) for a in lst]
keys = [(a["rule_id"], a["symbol"]) for a in all_alerts]
print(f"alerts: {len(all_alerts)} (expected {expected}), duplicates {len(keys)-len(set(keys))}, unique ids {len({a['alert_id'] for a in all_alerts})}")
print("RUN", RUN)
