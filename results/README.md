# Results

Small per-run metric tables, written by `scripts/run_methods.py --out`. Raw traces, features
and audit Parquet stay out of git (see `.gitignore`).

| File | What | Notes |
|---|---|---|
| `real_m1-m4_v1.csv` | Real Alibaba run, M1 to M4, budgets 10/25/50%, seeds 0 to 2 (Sreesritha, 2026-12-06) | Before M4B. Byte budgets fully used (`storage_reduction` = 1 - budget for every method, so it is not a result). M4 keeps only ~2% of traces at 10%: see the M4B note in `docs/retention-methods.md`. Held-out trace and window counts were not recorded with this file. |

Columns: `traces_kept_pct` (share of held-out traces kept), `storage_reduction` (1 - kept bytes / all
bytes), `slow_recall`, `rare_pattern_coverage` (distinct rare patterns kept / all), `unseen_dep_recall`,
`select_ms` (selection wall time, all windows). Add the next run (with M4B) as `real_m1-m4b_v2.csv`;
don't overwrite v1.
