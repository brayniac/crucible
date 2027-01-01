#!/usr/bin/env python3
"""Pool the seeds of each CRUCIBLE-122 cell and print markdown tables.

Refusals: pooled events / pooled attempts with an exact (Garwood) 95%
Poisson interval, and the range of per-seed rates. A cell with no events is
"< 3 / attempts".
"""
import json, math, os, sys, glob, collections

def gammp(a, x):
    """Regularized lower incomplete gamma P(a, x)."""
    if x <= 0:
        return 0.0
    gln = math.lgamma(a)
    if x < a + 1:
        ap, s, d = a, 1.0 / a, 1.0 / a
        for _ in range(100000):
            ap += 1; d *= x / ap; s += d
            if abs(d) < abs(s) * 1e-15: break
        return s * math.exp(-x + a * math.log(x) - gln)
    b = x + 1 - a; c = 1e300; d = 1 / b; h = d
    for i in range(1, 100000):
        an = -i * (i - a); b += 2
        d = an * d + b; d = 1e-300 if abs(d) < 1e-300 else d
        c = b + an / c; c = 1e-300 if abs(c) < 1e-300 else c
        d = 1 / d; de = d * c; h *= de
        if abs(de - 1) < 1e-15: break
    return 1 - math.exp(-x + a * math.log(x) - gln) * h

def solve(f, target, lo, hi):
    for _ in range(200):
        mid = (lo + hi) / 2
        if f(mid) < target: lo = mid
        else: hi = mid
    return (lo + hi) / 2

def poisson_ci(k):
    # P(X >= k; mu) = P(k, mu); P(X <= k; mu) = 1 - P(k+1, mu)
    hi_mu = solve(lambda m: gammp(k + 1, m), 0.975, 0, 10 * k + 20)
    lo_mu = 0.0 if k == 0 else solve(lambda m: gammp(k, m), 0.025, 0, 10 * k + 20)
    return lo_mu, hi_mu

def fmt(x):
    if x == 0: return "0"
    return f"{x:.2e}"

def load(dirpath):
    cells = collections.defaultdict(list)
    for p in sorted(glob.glob(os.path.join(dirpath, "*.json"))):
        with open(p) as f:
            for line in f:
                line = line.strip()
                if not line: continue
                r = json.loads(line)
                name = r["label"].rsplit("-s", 1)[0]
                cells[name].append(r)
    return cells

def pooled(rs):
    rs = [r for r in rs if not r.get("cut_short")]
    if not rs: return None
    k = sum(r["refused"] for r in rs); n = sum(r["attempts"] for r in rs)
    rates = [r["refused"] / r["attempts"] for r in rs]
    lo, hi = poisson_ci(k)
    w = lambda key, wkey: sum(r[key] * r[wkey] for r in rs) / sum(r[wkey] for r in rs)
    out = dict(seeds=len(rs), events=k, attempts=n, rate=k / n,
               lo=lo / n, hi=hi / n, rmin=min(rates), rmax=max(rates),
               mismatches=sum(r.get("mismatches", 0) for r in rs),
               hit_scanned=w("hit_scanned", "hits"),
               hit_lines_prefetch=w("hit_lines_prefetch", "hits"),
               hit_lines_none=w("hit_lines_none", "hits"),
               miss_scanned=w("miss_scanned", "misses"),
               miss_lines=w("miss_lines", "misses"),
               slots=rs[0]["slots"], live=rs[0]["live"], arm=rs[0]["arm"],
               took_ghost=sum(r.get("took_ghost", 0) for r in rs),
               took_match=sum(r.get("took_matching_ghost", 0) for r in rs),
               deepest=max(r.get("deepest", 0) for r in rs),
               seconds=max(r["seconds"] for r in rs),
               cut=sum(1 for r in rs if r.get("cut_short")))
    if out["arm"] == "cascade":
        out["levels"] = rs[0]["levels"]
        tot = [sum(r["level_inserts"][i] for r in rs) for i in range(len(out["levels"]))]
        out["level_share"] = [t / sum(tot) for t in tot]
    return out

def refusal(p):
    if p["events"] == 0:
        return f"< 3 / {p['attempts']:.3g} (< {3 / p['attempts']:.1e})", "0"
    rng = f"{fmt(p['rmin'])}–{fmt(p['rmax'])}"
    return f"{fmt(p['rate'])} [{fmt(p['lo'])}, {fmt(p['hi'])}] ({p['events']} / {p['attempts']:.3g})", rng

ARMS = {"A": "2 choices", "B": "3 choices", "C": "4 choices", "D": "5 choices",
        "E": "6 choices", "F": "7 choices", "G": "8 choices",
        "H": "cascade, 8-slot", "I": "cascade, 16-slot"}

def table(cells, prefix, loads):
    for load in loads:
        rows = []
        for arm in ARMS:
            rs = cells.get(f"{prefix}-{arm}-{load}")
            if not rs: continue
            p = pooled(rs)
            if p is None:
                rows.append(f"| {arm}: {ARMS[arm]} | cut short | | | | | | | | |"); continue
            ref, rng = refusal(p)
            none = f"{p['hit_lines_none']:.3f}" if p["arm"] == "cascade" else "—"
            rows.append(f"| {arm}: {ARMS[arm]} | {p['slots']:,} | {ref} | {rng} | {p['seeds']} | "
                        f"{p['hit_scanned']:.3f} | {p['hit_lines_prefetch']:.3f} | {none} | "
                        f"{p['miss_scanned']:.3f} | {p['miss_lines']:.3f} | {p['mismatches']} |")
        if not rows: continue
        live = pooled(cells[f"{prefix}-A-{load}"])["live"] if cells.get(f"{prefix}-A-{load}") else ""
        print(f"\n### {prefix}, load {load} (live entries {live:,})\n")
        print("| Arm | Slots | Refused per attempt, pooled [95% Poisson] (events / attempts) | Range over seeds | Seeds | "
              "Buckets scanned / hit | Lines / hit, prefetched | Lines / hit, none prefetched | "
              "Buckets scanned / miss | Lines / miss | Model–table mismatches |")
        print("|---|---|---|---|---|---|---|---|---|---|---|")
        print("\n".join(rows))

if __name__ == "__main__":
    d = sys.argv[1] if len(sys.argv) > 1 else os.path.join(os.path.dirname(os.path.abspath(__file__)), "results")
    cells = load(d)
    if "--json" in sys.argv:
        print(json.dumps({k: pooled(v) for k, v in cells.items()}, indent=1)); sys.exit()
    for prefix, loads in [("control", ["0.75", "0.80"]),
                          ("main", ["0.70", "0.75", "0.80", "0.85", "0.90"]),
                          ("ghost", ["0.80", "0.85"]), ("large", ["0.80", "0.85"])]:
        table(cells, prefix, loads)
