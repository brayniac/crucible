---
status: open
opened: 2026-12-30
updated: 2026-12-30
---

# Segment s3fifo cold start: the cache holds 6-10% after a write-only fill

Status: OPEN. The measurement is done (CRUCIBLE-161). Adopting the fix is CRUCIBLE-164.

Autobahn doc: `experiments/crucible-161-segment-s3fifo-cold-start`. Background: `research/crucible-159-sr-gadgets`.

## Measured

In-process `cache-bench`, `threads = 1`, 3 hashtable seeds per arm. Run logs are in `cache-bench/examples/c161_results/` on branch `task/crucible-161`.

- After a write-only fill of merge's item capacity, `policy = "s3fifo"` holds 5.8% of merge's items at 64 MiB and 9.8% at 1 GiB. Layer 0 evicts, and unread items become ghosts, while layer 1 is empty.
- At 1 GiB it is still half empty after 10^7 Zipf requests. Its last-half miss ratio is 0.15-0.20 above merge's (W1(a)).
- The prototype writes buffered SETs to layer 1 while it has more than 4 free segments.
  - It holds 88% (64 MiB) and 99% (1 GiB) of merge's items after the fill.
  - Its early miss ratio is lower by 0.15-0.74 (W1(a)).
  - It is never worse in the last half on W1(b) or on Twitter clusters 34 and 45.
  - It is worse by +0.0022 at a 106%-loaded hashtable.

## Not done

- The streamed SET path.
- Per-cache state.
- TTL-diverse layer 1. On cluster 34 at 64 MiB the prototype closed after 695 writes.

All three are in CRUCIBLE-164.
