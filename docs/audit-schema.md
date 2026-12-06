# Decision-audit schema v1 (X3)

Code: `src/retention/audit/schema.py` (`AUDIT_SCHEMA`). That pyarrow schema is the only definition:
import it, do not copy it. Writer: `audit/writer.py`. Check: `audit/verify.py`.

One row per eligible trace, per method, budget and seed, per run. Eligible = every row of the held-out
trace feature table (calibration windows are not decided on). Stored as Parquet, separate from retained traces:

    <audit root>/run_id=<id>/method=<M>/budget=<b>/seed=<s>/decisions.parquet
    <audit root>/run_id=<id>/excluded_inputs.parquet      raw rows that failed S1 validation

| Field | Type | Notes |
|---|---|---|
| trace_id | string | |
| window_id | int64 | `earliest_ts // 300000`, same as the feature table (was string in the draft) |
| schema_version | string | audit schema version, "1.0" |
| importance_score | double, nullable | I(t); set only for methods that rank by it (M4, M4B), null for M1 to M3 |
| reason_codes | list<string> | slow_call, rare_pattern, rare_edge, unseen_dependency, unusual_structure. Same for every method |
| method | string | M1..M4, M4B |
| budget | double | 0.10 / 0.25 / 0.50 |
| seed | int32 | |
| selected | bool | |
| selection_step | string, nullable | which bucket kept the trace (latency, rarity, importance, diversity, random, refill); null if dropped |
| est_trace_bytes | int64 | `logical_bytes` from the feature table |
| processing_time_ms | double | the method's selection wall time divided evenly over its traces (scoring not included) |
| run_id | string | first 10 hex of sha256(config) + `-` + git short hash (`-dirty` if uncommitted changes) |

## Invariant

For each (run_id, method, budget, seed): every eligible trace_id appears exactly once, no other trace_id
appears, and kept `est_trace_bytes` <= `floor(budget * window bytes)` in every window.
`verify.assert_complete` checks all four; `scripts/run_methods.py` (added with M4) runs it after every experiment.

## Immutability

Each decision file is written once and then `chmod 444`. Writing the same partition again raises
`FileExistsError`. Since run_id includes the commit and the config hash, a deliberate rerun means deleting
that run_id directory.

## Note for the evaluation code

run_id covers the whole experiment, not one (method, budget, seed). Completeness must be grouped by
(run_id, method, budget, seed). `evaluation.metrics.audit_completeness` groups by (method, run_id) only,
so on a real run it reports every trace as duplicated (once per budget and seed).
