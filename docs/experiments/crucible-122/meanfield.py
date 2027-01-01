#!/usr/bin/env python3
"""Mean-field refusal rate for least-full placement among d buckets of 8 slots
under replacement (the model in research/crucible-117-multitable-load-factor):
dx_k/dt = lam (x_{k-1}^d - x_k^d) - k (x_k - x_{k+1}); refusal = x_8^d.
lam is set so that accepted arrivals equal departures at the given load."""
import sys

def run(d, lam, s=8, t=40.0, dt=0.005):
    x = [1.0] + [0.0] * (s + 1)
    for _ in range(int(t / dt)):
        p = [v ** d for v in x]
        x = [1.0] + [x[k] + dt * (lam * (p[k-1] - p[k]) - k * (x[k] - x[k+1]))
                     for k in range(1, s + 1)] + [0.0]
    return x

def steady(d, load, s=8):
    """Bisect the arrival rate so the live count per bucket is s * load."""
    lo, hi = 0.0, 4 * s
    for _ in range(50):
        lam = (lo + hi) / 2
        x = run(d, lam, s)
        if sum(x[1:s+1]) < s * load: lo = lam
        else: hi = lam
    return x[s] ** d

if __name__ == "__main__":
    for load in [0.70, 0.75, 0.80, 0.85, 0.90]:
        row = [f"{steady(d, load):.2g}" for d in range(2, 9)]
        print(load, " ".join(row))
