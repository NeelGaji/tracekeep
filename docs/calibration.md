# Calibration (S3)

Owner: Sreesritha. Code: `src/retention/features/calibration.py`.
Command: `scripts/build_calibration.py` (settings come from `configs/base.yaml`).

## What is fit, and on what

Calibration uses the first 20% of the slice's windows, whole windows only and at least one.
With archives 0 to 9 that is windows 0 and 1. The other windows never enter any threshold or
count. A test checks this by adding an outlier to a held-out window and confirming the
calibration does not change.

## Outputs

`calibration.json`, `edge_counts/` and `fingerprint_counts/`:

- `slow_call_threshold_ms`: 95th percentile of `max_valid_duration_ms`.
- `numeric_stats`: p50, p90, p95, p99 and max for duration, call_count, distinct_edges,
  max_fan_out, depth and logical_bytes. These are for normalizing L(t) and for the structure score.
- `edge_counts`: number of calibration traces that contain each edge.
- `fingerprint_counts`: number of calibration traces with each edge fingerprint.

`build_features.py` also writes `trace_edges/` (trace_id, window_id, edge_id) and `edge_dim/`
(edge_id, um, dm). `edge_id` is a 64-bit hash of (um, dm).

## Markers

`apply_markers(features, trace_edges, calibration)` adds four booleans per trace, using only
the calibration tables:

| Marker | True when |
|---|---|
| slow_call | max duration is above the calibration threshold |
| rare_pattern | the trace's edge fingerprint was seen at most 5 times in calibration, including never |
| rare_edge | some edge was seen 1 to 5 times in calibration |
| unseen_dependency | some edge was never seen in calibration |

`unusual_structure` is not defined here. It needs the A(t) definition, and the quantiles in
`numeric_stats` are there for it.

## Limits

- The "at most 5" threshold is an absolute count, so the share of traces marked rare depends on
  how large the calibration set is. On archives 0 and 1, about 30% of window 1 traces had a
  fingerprint seen at most 5 times in window 0.
- Unknown names remove edges and change fingerprints, which raises rarity.
- The markers are proxy labels for evaluation, not confirmed incidents.

## To agree with Neel

- Keep `rare_pattern` on the whole-trace fingerprint (as in the plan), or use the edge-level
  markers only.
- Keep the threshold at 5.
