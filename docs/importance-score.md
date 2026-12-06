# Importance score I(t) and reason codes (N2)

Owner: Neel. Code: `src/retention/scoring/importance.py`. Inputs: the trace feature table, `trace_edges/`
and the S3 calibration output. Only calibration statistics are used, so held-out data never moves a
threshold (`tests/test_importance.py::test_held_out_data_cannot_move_the_score`).

    I(t) = 0.45 L(t) + 0.35 R(t) + 0.20 A(t)      weights from configs/base.yaml, overridable for ablations

All three components are in [0, 1]. Durations and counts are heavy-tailed, so L and A use a log scale:
`log_scaled(x, lo, hi)` is 0 at or below `lo`, 1 at or above `hi`, linear in `log1p(x)` between.

| Component | Definition |
|---|---|
| L latency | `log_scaled(max_valid_duration_ms, cal p50, cal p99)` |
| R rarity | `0.5 * r(fingerprint count) + 0.5 * r(count of the trace's rarest edge)`, with `r(c) = 1 - log1p(c) / log1p(n_cal_traces)`. Never seen gives 1. A trace with no known edges gets edge rarity 0 (no evidence) |
| A structure | max over call_count, max_fan_out, depth, distinct_edges of `log_scaled(x, cal p50, cal p99)` |

## Reason codes

Stored in fixed order in `reason_codes` (array<string>) for every trace and every method.

| Code | True when | Same as S3 `apply_markers` |
|---|---|---|
| slow_call | duration > calibration p95 | yes (parity test against Spark) |
| rare_pattern | edge fingerprint seen <= 5 times in calibration, including never | yes |
| rare_edge | some edge seen 1 to 5 times in calibration | yes |
| unseen_dependency | some edge never seen in calibration | yes |
| unusual_structure | any of call_count, max_fan_out, depth, distinct_edges above its calibration p99 | new here |

`rare_pattern` is not in the plan's list of four. It is kept because M4's diversity reserve and the
evaluation's rare-pattern coverage both use it.

## Choices to argue about

- The p50 to p99 range for L and A. p99 saturates a little more than 1% of traces at 1. Using `max` instead
  would let one calibration outlier squash everything else toward 0.
- R averages fingerprint and edge rarity. Fingerprint rarity alone marks about 30% of traces rare on real data
  (see calibration.md), so the edge half is what separates truly new dependencies from new combinations.
- Any change here must be judged on calibration windows only. Tuning on the held-out windows is leakage.
