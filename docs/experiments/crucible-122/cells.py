#!/usr/bin/env python3
"""Print the CRUCIBLE-122 cells, one shell command per line, in run order.

Usage: cells.py <phase>... where phase is control, validate, main-0.70 ...
main-0.90, ghost, large. Each command writes one JSON line to results/<name>.json
(not in git). Cells already in results.jsonl are left out. To keep new results,
delete any file with `"cut_short":true` that is to be run again, run
`cat results/*.json >> results.jsonl` and remove results/. RERUN=1
prints every cell, to compare with results.jsonl; do not append those results,
they would be counted twice.
"""
import json, os, sys
sys.path.insert(0, os.path.dirname(__file__))
from shapes import SHAPES, live

BIN = os.path.join(os.environ["CARGO_TARGET_DIR"], "release/examples/cascade_vs_choices")
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "results")
SEEDS = [1, 2, 3, 4]
LIMIT = 1800  # seconds per cell

def finished():
    with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "results.jsonl")) as f:
        return {json.loads(line)["label"] for line in f}

DONE = set() if os.environ.get("RERUN") else finished()

def cmd(name, args):
    if name in DONE:
        return ""
    path = os.path.join(OUT, name + ".json")
    return (f"test -s {path} || (timeout {LIMIT} {BIN} {args} --label {name} > {path}.tmp "
            f"&& mv {path}.tmp {path} || echo '{{\"label\":\"{name}\",\"cut_short\":true}}' > {path})")

def main(phase):
    if phase == "control":
        for load in ["0.75", "0.80"]:
            for s in SEEDS:
                n = live(load) // 16
                yield cmd(f"control-A-{load}-s{s}",
                          f"choices --n 2 --power 16 --live {n} --seed {s} --discard 3 --measure 3")
    elif phase == "validate":
        # Real table in lockstep with the slot model, 2^16 buckets, one seed.
        for ghosts in ["", " --ghosts"]:
            for load in ["0.80", "0.85", "0.90"]:
                for n in range(2, 9):
                    tag = "ghost" if ghosts else "plain"
                    yield cmd(f"validate-{tag}-{n}-{load}-s1",
                              f"choices --n {n} --power 16 --live {live(load) // 16}{ghosts} --seed 1 --discard 3 --measure 3")
    elif phase.startswith("main-"):
        load = phase[5:]
        L = live(load)
        for s in SEEDS:
            for n in range(2, 9):
                arm = "ABCDEFG"[n - 2]
                yield cmd(f"main-{arm}-{load}-s{s}",
                          f"choices --n {n} --power 20 --live {L} --no-real --seed {s} --discard 3 --measure 20")
            for slots, arm in [(8, "H"), (16, "I")]:
                lv = ",".join(map(str, SHAPES[(slots, load)]))
                yield cmd(f"main-{arm}-{load}-s{s}",
                          f"cascade --slots {slots} --levels {lv} --live {L} --seed {s} --discard 3 --measure 20")
    elif phase == "ghost":
        for load in ["0.80", "0.85"]:
            for s in SEEDS:
                for n, arm in [(2, "A"), (6, "E")]:
                    yield cmd(f"ghost-{arm}-{load}-s{s}",
                              f"choices --n {n} --power 20 --live {live(load)} --ghosts --no-real --seed {s} --discard 3 --measure 20")
    elif phase == "large":
        for load in ["0.80", "0.85"]:
            L = live(load) * 16
            for n in range(2, 9):
                arm = "ABCDEFG"[n - 2]
                yield cmd(f"large-{arm}-{load}-s1",
                          f"choices --n {n} --power 24 --live {L} --no-real --seed 1 --discard 3 --measure 3")
            for slots, arm in [(8, "H"), (16, "I")]:
                shape = SHAPES[(slots, load)]
                lv = ",".join(str(x * 16) for x in shape[:-1]) + f",{shape[-1]}"
                yield cmd(f"large-{arm}-{load}-s1",
                          f"cascade --slots {slots} --levels {lv} --live {L} --seed 1 --discard 3 --measure 3")
    else:
        sys.exit(f"unknown phase {phase}")

if __name__ == "__main__":
    os.makedirs(OUT, exist_ok=True)
    for p in sys.argv[1:]:
        for c in main(p):
            if c:
                print(c)
