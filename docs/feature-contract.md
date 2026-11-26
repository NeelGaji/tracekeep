# Trace feature contract (draft, owner: Sreesritha)

To be filled after inspecting the real MS_CallGraph schema. One row per trace:

- trace_id, earliest_ts, window_id
- max_valid_duration_ms
- distinct_edges, edge_fingerprint
- call_count, max_fan_out, depth
- logical_bytes
- quality_flags

Document here: observed column names, response-time conventions, the RPC dedup rule, and how missing services are handled.
