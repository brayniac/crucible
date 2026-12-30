#!/usr/bin/env python3
"""CRUCIBLE-161: markdown tables from the runs (uses c161_analyze's parser)."""
import importlib.util, sys, io, contextlib
spec = importlib.util.spec_from_file_location("a", sys.argv[0].replace("c161_tables.py", "c161_analyze.py"))
a = importlib.util.module_from_spec(spec)
with contextlib.redirect_stdout(io.StringIO()):
    spec.loader.exec_module(a)
cells = a.cells
order = ["w1a_64_0.9_p17", "w1a_64_0.6_p17", "w1a_64_0.9_p15", "w1b_64_0.9_p17", "w1b_64_0.6_p17",
         "w1a_1024_0.9_p21", "w1a_1024_0.6_p21", "w1b_1024_0.9_p21", "w1b_1024_0.6_p21",
         "w2_c34_64MB_p16", "w2_c34_1GB_p20", "w2_c45_64MB_p17", "w2_c45_1GB_p21"]
def mean(v): return sum(v) / len(v)
def rng(v, f): return f.format(max(v) - min(v))
print("### Fill\n")
print("| cell | arm | n | items at fill (mean) | % of M | live MiB | spread of items (max-min) |")
print("|---|---|---|---|---|---|---|")
for c in order:
    m = mean([r["FILL"]["resident_items"] for r in cells[c]["M"].values()])
    for arm in ("A0", "A1", "M"):
        rs = list(cells[c][arm].values())
        it = [r["FILL"]["resident_items"] for r in rs]
        print(f"| {c} | {arm} | {len(rs)} | {mean(it):,.0f} | {100*mean(it)/m:.1f} | "
              f"{mean([r['FILL']['live_bytes']/2**20 for r in rs]):.1f} | {max(it)-min(it)} |")
print("\n### Miss ratios\n")
print("| cell | arm | fill window | early (first 1e6 after fill) | last half | whole measured | seed spread early / last half |")
print("|---|---|---|---|---|---|---|")
for c in order:
    for arm in ("A0", "A1", "M"):
        rs = list(cells[c][arm].values())
        w = [r["warm_misses"]/r["warm_gets"] for r in rs]
        e = [a.ratio(r["intervals"][:10]) for r in rs]
        h = [a.ratio(r["intervals"][len(r["intervals"])//2:]) for r in rs]
        wh = [a.ratio(r["intervals"]) for r in rs]
        print(f"| {c} | {arm} | {mean(w):.4f} | {mean(e):.4f} | {mean(h):.4f} | {mean(wh):.4f} | "
              f"{rng(e,'{:.4f}')} / {rng(h,'{:.4f}')} |")
print("\n### Eviction counters (cumulative to the end of the run, mean of seeds)\n")
print("| cell | arm | L0 segments evicted | L1 eviction passes | demotions L0->L1 | demotion failures | items ghosted | ghost slots at fill | ghost slots at end | hashtable evictions | A1 layer-1 writes | end items | end free segs |")
print("|---|---|---|---|---|---|---|---|---|---|---|---|---|")
for c in order:
    for arm in ("A0", "A1", "M"):
        rs = list(cells[c][arm].values())
        E = lambda k: f"{mean([r['END'][k] for r in rs]):,.0f}"
        F = lambda k: f"{mean([r['FILL'][k] for r in rs]):,.0f}"
        print(f"| {c} | {arm} | {E('l0_evictions')} | {E('l1_evictions')} | {E('demotions')} | {E('demotion_failures')} | "
              f"{E('ghosted')} | {F('ghost_slots')} | {E('ghost_slots')} | {E('hashtable_evictions')} | {E('cold_writes')} | "
              f"{E('resident_items')} | {E('free_segments')} |")
