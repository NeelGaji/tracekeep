# Retention budgets and baseline methods (S4 to S6)

Owner: Sreesritha. Code: `src/retention/selection/budget.py` and `baselines.py`.
Runner: `scripts/run_baselines.py`. Only held-out windows are evaluated. Calibration windows are excluded.

## Budget

For each window and budget fraction f:
`budget_bytes = floor(f * sum of logical_bytes of every trace in the window)`.
All methods get the same number. Fractions and seeds come from `configs/base.yaml`.

## Fill rule

Walk the traces in priority order. Keep a trace if it fits in the remaining bytes. If it does
not fit, skip it and keep going. This matters because a few huge traces hold a large share of
the bytes (the top 1% held about 16% in archives 0 and 1), and stopping at the first miss would
let one of them block everything behind it. `allocation_summary` reports bytes used against the
budget per window, and the tests require at least 98% utilization.

## Interface (proposed)

`select(features, fraction, seed) -> bool array aligned to the rows of features`, where
`features` is a pandas table with `trace_id`, `window_id`, `logical_bytes` and whatever the
method needs. `greedy_fill` has a `blocked` argument so M3 and M4 can fill their sub-quotas in
turn and refill what is left without picking a trace twice.

## Methods

- **M1 random:** each (seed, trace_id) pair gets a fixed pseudo-random priority. It does not
  depend on row order, so the same seed always gives the same traces.
- **M2 latency-aware:** highest `max_valid_duration_ms` first. Ties are broken by the same seeded
  random value, so M2 can vary slightly between seeds.

## Notes

- The budget is in bytes, not traces. A method that prefers large traces keeps fewer traces than
  M1 under the same budget.
- Traces flagged `slice_edge` are included. They may be cut off.

## To agree with Neel

- Budget per window as a fraction of that window's bytes, and the skip-and-continue fill rule.
- The `select` interface above, and where M3 and M4 live (`selection/` next to these files).
- The README gives M1 to M4 and the budgets to Neel, and the wave table gives S4 to S6 to Sreesritha.
  I have built S4 to S6 so nothing is blocked. Whoever owns them should say so in the issues.

## Method contract and run_id (N1)

Owner: Neel. Code: `src/retention/selection/base.py` and `methods.py`.

- Agreed interface: Sreesritha's `select(features, fraction, seed) -> bool array` above, unchanged. `methods.py`
  registers every method twice: `METHODS` (bool) and `STEP_METHODS` (which step kept each trace, for the audit).
- `run_method(features, RunConfig(method, budget, seed, run_id, schema_version, params))` runs one method on
  scored features and returns one decision row per trace in the audit schema.
- `make_run_id(config)` = first 10 hex of sha256 over the canonical JSON config, `-`, git short hash
  (`-dirty` with uncommitted changes). One run_id covers the whole experiment, all methods, budgets and seeds.
- `tests/test_method_contract.py` is the conformance test every method must pass: budget respected and at
  least 98% used in every window, same result for the same seed, same result in any row order, and decision
  rows with the audit columns.
