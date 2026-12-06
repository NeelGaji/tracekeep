# Trace feature contract (v0.1, owner: Sreesritha)

One row per trace, written as Parquet by `scripts/build_features.py` to `<out>/trace_features/`.
Built from the cleaned records described in `docs/ingest-rules.md`.
Code: `src/retention/features/traces.py`.

| Column | Type | Definition |
|---|---|---|
| trace_id | string | traceid from the raw data |
| earliest_ts | long | smallest timestamp (ms) over the trace's calls |
| window_id | long | `earliest_ts // 300000`. A trace belongs to the window of its earliest call, even if later calls fall in the next window |
| max_valid_duration_ms | int | largest `abs(rt)` over the trace's calls |
| call_count | long | sum of estimated calls (rule 6 in ingest-rules.md) |
| distinct_edges | long | number of distinct (um, dm) pairs where both names are known |
| edge_fingerprint | string | first 16 hex characters of sha256 over the sorted edge set. The same set of edges gives the same fingerprint in any order. Traces with no known edges share one fingerprint |
| max_fan_out | long | most distinct child rpcids under one parent rpcid (parent = rpcid minus its last segment). Repeated calls under one rpcid count once, `call_count` has them |
| depth | int | most segments in any rpcid (`0.1.1.2` has 4) |
| logical_bytes | long | for each clean record: lengths of traceid, rpcid, um, dm, rpctype and interface, plus 12 for timestamp and rt. Summed over the trace. Unknown names count as 0 |
| unknown_edge_share | double | share of the trace's call groups with an unknown um or dm |
| quality_flags | array<string> | `has_unknown_names`, `no_known_edges`, `slice_edge` |

Also written: `invalid_rows/` (rows that failed validation, with a reason) and `quality_summary.json`.

## Notes and limits

- Every row in this table is an eligible trace for the audit invariant (one decision per trace per method per run).
- `slice_edge` marks traces that start in the last window of the slice. They may be missing calls that fall after it. Traces that began before the first archive cannot be detected.
- `logical_bytes` is an estimate, not the Parquet size. All methods use the same value, so budgets are comparable.
- Rarity and slow-call thresholds are not in this table. They come from the calibration step (S3).
- A check for a missing root call has not been done.

## To agree with Neel

- `logical_bytes` definition (it sets the budget for every method).
- Whether `slice_edge` traces are kept in evaluation or excluded.
- `window_id` is an integer here. `audit-schema.md` has it as a string.

S1 details (schema, rt conventions, dedup, missing names): `docs/ingest-rules.md`.

## S7 addition

`interior_orphan_share` (double), placed after `unknown_edge_share`: the share of the trace's
distinct rpcids whose parent rpcid is not in the trace. Only rpcids of depth 3 or more count.
A depth-2 rpcid has the top-level call as its parent, and that call is often not logged.
It is a number and not a flag, because most traces have some gap (see ingest-rules.md).
