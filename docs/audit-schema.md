# Decision-audit schema (draft, agree before Nov 30)

One row per eligible trace, per method, per run. Stored as Parquet, separate from retained traces.

| Field | Type | Notes |
|---|---|---|
| trace_id | string | |
| window_id | string | five-minute window of earliest call timestamp |
| schema_version | string | feature/schema version |
| importance_score | double | null for methods that don't score |
| reason_codes | array<string> | slow_call, rare_edge, unseen_dependency, unusual_structure |
| method | string | M1..M4 |
| budget | double | 0.10 / 0.25 / 0.50 |
| seed | int | |
| selected | boolean | |
| est_trace_bytes | long | logical serialized bytes |
| processing_time_ms | double | |
| run_id | string | config hash + commit |

Invariant: for each (run_id, method, budget, seed), every eligible trace_id appears exactly once.
