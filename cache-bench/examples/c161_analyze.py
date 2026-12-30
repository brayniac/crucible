#!/usr/bin/env python3
"""CRUCIBLE-161: summarise cache-bench runs printed with the C161 probe lines.

usage: c161_analyze.py <runs dir> [early_intervals]

Run names are <cell>_<arm>_s<seed>; fill-only runs start with `fill_`.
Each interval is report_interval_records (1e5) records.
"""
import os
import re
import sys
from collections import defaultdict

runs = sys.argv[1]
EARLY = int(sys.argv[2]) if len(sys.argv) > 2 else 10


def parse(name):
    out = open(os.path.join(runs, name + ".out")).read()
    err = open(os.path.join(runs, name + ".err")).read()
    r = {"intervals": []}
    for line in out.splitlines():
        if line.startswith("C161 FILL") or line.startswith("C161 END"):
            tag = line.split()[1]
            r[tag] = {k: int(v) for k, v in re.findall(r"(\w+)=(\d+)", line)}
        elif line.startswith("C161 INTERVAL"):
            _, _, i, g, m = line.split()
            r["intervals"].append((int(g), int(m)))
    m = re.search(r"warmup:\s+(\d+) gets \((\d+) miss\)", err)
    r["warm_gets"], r["warm_misses"] = (int(m.group(1)), int(m.group(2))) if m else (0, 0)
    r["rejected"] = "run rejected" in err
    return r


def ratio(iv):
    g = sum(x[0] for x in iv)
    return sum(x[1] for x in iv) / g if g else float("nan")


cells = defaultdict(lambda: defaultdict(dict))
fills = defaultdict(dict)
for f in sorted(os.listdir(runs)):
    if not f.endswith(".out"):
        continue
    name = f[:-4]
    m = re.match(r"(fill_)?(.*)_(A0|A1|M)_s(\d+)$", name)
    if not m:
        continue
    r = parse(name)
    if "END" not in r:
        continue
    if m.group(1):
        fills[m.group(2)][m.group(3)] = r
    else:
        if "FILL" in r:
            cells[m.group(2)][m.group(3)][int(m.group(4))] = r


def fmt_spread(vals, f="{:.4f}"):
    if not vals:
        return "n/a"
    mean = sum(vals) / len(vals)
    return (f + " [{}–{}]").format(mean, f.format(min(vals)), f.format(max(vals)))


for cell in sorted(cells):
    arms = cells[cell]
    print(f"## {cell}")
    mfill = [r["FILL"]["resident_items"] for r in arms.get("M", {}).values() if "FILL" in r]
    mref = sum(mfill) / len(mfill) if mfill else None
    print("arm | fill items | % of M | fill live MiB | early miss | last-half miss | whole miss | "
          "l0 evict | l1 evict | demotions | ghosted | ghost slots end | cold writes | ht evictions")
    summary = {}
    for arm in ("A0", "A1", "M"):
        if arm not in arms:
            continue
        rs = [arms[arm][s] for s in sorted(arms[arm])]
        fi = [r["FILL"]["resident_items"] for r in rs]
        fb = [r["FILL"]["live_bytes"] / 2**20 for r in rs]
        early = [ratio(r["intervals"][:EARLY]) for r in rs]
        half = [ratio(r["intervals"][len(r["intervals"]) // 2:]) for r in rs]
        whole = [ratio(r["intervals"]) for r in rs]
        warm = [r["warm_misses"] / r["warm_gets"] if r["warm_gets"] else float("nan") for r in rs]
        rej = sum(r["rejected"] for r in rs)
        e = lambda k: fmt_spread([r["END"][k] for r in rs], "{:.0f}")
        pct = fmt_spread([100 * x / mref for x in fi], "{:.1f}") if mref else "n/a"
        print(f"{arm} (n={len(rs)}) | {fmt_spread(fi, '{:.0f}')} | {pct} | {fmt_spread(fb, '{:.1f}')} | "
              f"{fmt_spread(early)} | {fmt_spread(half)} | {fmt_spread(whole)} | {e('l0_evictions')} | "
              f"{e('l1_evictions')} | {e('demotions')} | {e('ghosted')} | {e('ghost_slots')} | "
              f"{e('cold_writes')} | {e('hashtable_evictions')} | fill-window miss {fmt_spread(warm)} | rejected {rej}/{len(rs)} | "
              f"end items {e('resident_items')} | end free segs {e('free_segments')}")
        summary[arm] = (rs, early, half)
    # Convergence of A0: band = largest |interval - own last-half| over the
    # last half, across seeds; converged at the first interval after which
    # every interval stays inside the band.
    if "A0" in summary:
        rs, _, half = summary["A0"]
        band = 0.0
        for r, h in zip(rs, half):
            iv = r["intervals"]
            for g, m in iv[len(iv) // 2:]:
                band = max(band, abs(m / g - h))
        conv = []
        for r, h in zip(rs, half):
            iv = r["intervals"]
            last_out = -1
            for i, (g, m) in enumerate(iv):
                if abs(m / g - h) > band:
                    last_out = i
            conv.append((last_out + 1) * 100_000)
        print(f"A0 converged after (requests, per seed): {conv}; band ±{band:.4f}")
        if "M" in summary:
            mrs, _, mhalf = summary["M"]
            target = sum(mhalf) / len(mhalf) + band
            reach = []
            for r in rs:
                hit = next((i for i, (g, m) in enumerate(r["intervals"]) if m / g <= target), None)
                reach.append("never" if hit is None else (hit + 1) * 100_000)
            print(f"A0 first interval at or below M's last half + band ({target:.4f}): {reach}")
    for a, b in (("A1", "A0"), ("M", "A0"), ("A1", "M")):
        if a in summary and b in summary:
            for label, idx in (("early", 1), ("last-half", 2)):
                va, vb = summary[a][idx], summary[b][idx]
                d = sum(va) / len(va) - sum(vb) / len(vb)
                floor = max(max(va) - min(va), max(vb) - min(vb))
                sep = "outside" if abs(d) > floor else "within"
                print(f"{a}-{b} {label}: {d:+.4f} (floor {floor:.4f}, {sep})")
    if cell in fills:
        print("fill-only runs (stop at N, seed 1): " + ", ".join(
            f"{arm} items={fills[cell][arm]['END']['resident_items']} live_MiB="
            f"{fills[cell][arm]['END']['live_bytes']/2**20:.1f}"
            for arm in ("A0", "A1", "M") if arm in fills[cell] and "END" in fills[cell][arm]))
    print()


# Trace-seed floor: cells named tseed_<cell>_t<seed>_p<power> plus the
# original <cell>_p<power> (hashtable seed 1 only).
groups = defaultdict(lambda: defaultdict(list))
for cell, arms in cells.items():
    m = re.match(r"tseed_(.*)_t\d+_(p\d+)$", cell)
    key = f"{m.group(1)}_{m.group(2)}" if m else cell
    for arm, bys in arms.items():
        if 1 in bys:
            groups[key][arm].append(bys[1])
print("# Trace-seed groups (hashtable seed 1, one run per trace)")
for key in sorted(groups):
    arms = groups[key]
    if min(len(v) for v in arms.values()) < 2:
        continue
    print(f"## {key}")
    stats = {}
    for arm in ("A0", "A1", "M"):
        if arm not in arms:
            continue
        rs = arms[arm]
        early = [ratio(r["intervals"][:EARLY]) for r in rs]
        half = [ratio(r["intervals"][len(r["intervals"]) // 2:]) for r in rs]
        stats[arm] = (early, half)
        print(f"{arm} (n={len(rs)}) early {fmt_spread(early)} last-half {fmt_spread(half)} "
              f"fill items {fmt_spread([r['FILL']['resident_items'] for r in rs], '{:.0f}')}")
    for a, b in (("A1", "A0"), ("M", "A0")):
        if a in stats and b in stats:
            for label, idx in (("early", 0), ("last-half", 1)):
                va, vb = stats[a][idx], stats[b][idx]
                diffs = [x - y for x, y in zip(va, vb)]
                d = sum(diffs) / len(diffs)
                floor = max(max(va) - min(va), max(vb) - min(vb))
                print(f"{a}-{b} {label}: mean {d:+.4f}, paired per trace {[round(x, 4) for x in diffs]}, "
                      f"trace-seed floor {floor:.4f} ({'outside' if abs(d) > floor else 'within'})")
    print()
