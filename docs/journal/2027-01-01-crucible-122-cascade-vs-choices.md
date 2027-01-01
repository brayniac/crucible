---
status: done
opened: 2027-01-01
updated: 2027-01-01
---

# More choices match an overload-sized cascade on refusals up to 0.80 load

Full results: autobahn doc `experiments/crucible-122-cascade-vs-choices`
(project CRUCIBLE). Harness: `cargo run --release -p cache-core --example
cascade_vs_choices`; driver, raw results and summaries in
`docs/experiments/crucible-122/`. Run locally, no SystemsLab.

- Under steady replacement at 2^20 buckets (4 seeds, 20 measured turnovers),
  refused inserts for 2 to 8 choices match the mean-field model of
  `research/crucible-117-multitable-load-factor` within ×0.96–2.1 wherever
  refusals occur. At 0.85: 5 choices 8.5e-5, 6 choices 3.7e-6, 7 choices
  1.2e-7.
- 95% upper bound below 1e-6: 3+ choices at 0.70, 4+ at 0.75, 5+ at 0.80,
  7+ at 0.85, none at 0.90.
- The cascade decision rule for CRUCIBLE-123 did not pass: wherever a cascade
  probes at most 8 lines per miss (0.70 to 0.80), N-choice arms with no more
  lines per miss also had zero refusals (ties). At 0.80 the 8-slot cascade
  scans 1.45 buckets per hit against 2.59 for 6 choices, and fetches 7 lines
  per miss against 6.
- At 0.90 the task's cascade shapes refuse 7.9% (8-slot) and 1.4% (16-slot).
- The model used for the 2^20 cells agreed with the real table on every insert
  in 50 lockstep cells at 2^16, with and without ghosts.
- `hashtable_load.rs` now uses `insert_if_absent`; with `insert` it counted
  no refusals after PR #76.
- Not run: ghosts at 2^20 and the 2^24 cells.
