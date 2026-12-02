# Ingest rules (S1)

Owner: Sreesritha. Based on MSCallGraph_0 and MSCallGraph_1, checked on Nov 30.
Code: `src/retention/ingest/calls.py`. Tests: `tests/test_ingest_calls.py`.

## Observed files

- CSV with a header row. The first column is an unnamed index (`_c0` in Spark) and is dropped.
- Columns in file order: traceid, timestamp, rpcid, um, rpctype, dm, interface, rt. The Alibaba README lists them in a different order, so always read by name.
- One archive is one 5-minute window. Archive 0 covers timestamps 2 to 299,999 and archive 1 covers 300,000 to 599,999. Timestamps are absolute milliseconds from the start of the 12 hours, so `window_id = timestamp // 300000`, which equals the archive number.
- About 1% of traces cross an archive boundary: 1,375 of the 130,512 traceids in archive 0 also appear in archive 1. A slice has to be processed together, and traces that start in its last archive may be incomplete.
- Archive 0 has 6,088,846 rows and 130,512 traces. No nulls in traceid, timestamp, rpcid or rt.

## rt

Milliseconds. Values under 1 ms are stored as 0. Rows by call type in archive 0:

| rpctype | rows | rt > 0 | rt = 0 | rt < 0 |
|---|---|---|---|---|
| rpc | 2,504,738 | 1,332,945 | 288,977 | 882,816 |
| mc | 2,829,496 | 1,416,552 | 1,412,944 | 0 |
| http | 294,980 | 106,477 | 2,201 | 186,302 |
| userDefined | 164,780 | 146,739 | 18,041 | 0 |
| db | 158,156 | 107,350 | 50,806 | 0 |
| mq | 136,696 | 22,152 | 44,083 | 70,461 |

- rpc, http and mq are logged from both sides: positive is the upstream side, negative is the downstream side (per the Alibaba README).
- mc, db and userDefined are logged once and are never negative. `userDefined` is not in the Alibaba README.
- A zero on a paired type does not tell us which side it came from.

## Keys and duplicates

- `(traceid, rpcid)` is not a unique call. The same rpcid shows up with different um/dm pairs, and up to 4,098 times in one trace. Calls are grouped by `(traceid, rpcid, um, dm, rpctype)`.
- Exact duplicate rows are 8.6% of archive 0 (524,973 rows). By type: mc 11.2%, userDefined 8.3%, rpc 7.0%, db 4.6%, mq 4.8%, http 2.6%.
- Repeated identical mc rows are probably real calls: mc rt is almost always 0 or 1, and some traces have hundreds of mc calls under one rpcid. Repeated identical rpc rows (same timestamp, same rt) look more like the same call logged twice. This is an assumption we cannot prove from the data.

## Missing names

- um is blank in 70,248 rows and `(?)` in 329,786. dm is only ever `(?)` (445,381). No `NAN` strings in archive 0.
- After exact dedup, http is missing um in 67% of rows and dm in 30%. rpc is missing dm in 14%. mc and db are almost never missing a name. The Alibaba README says `(?)` often marks a second proxy.
- Filling an unknown dm from another record with the same rpcid is not safe: only 38% of rpc rpcids with an unknown dm have exactly one known candidate, and the same rpcid is used with different um/dm pairs. We do not fill.

## Rules (v1)

1. Read by column name, drop the index column, `window_id = timestamp // 300000`.
2. Rows with a null traceid, rpcid, timestamp or rt, or a timestamp or rt that is not a number, go to the invalid-rows log with a reason. They are not used in features.
3. Exact duplicate rows are dropped for rpc, http and mq. For mc, db and userDefined all rows are kept. Config switch: `by_type` (default), `all`, `none`.
4. A service name is unknown if it is null or `(?)`. The call is kept, the name is set to null, and `um_unknown` / `dm_unknown` are set. Calls with an unknown name are left out of edge features. Names are never filled from other records.
5. Call duration is `abs(rt)`. A trace's max duration is the max over its calls.
6. Call count per `(traceid, rpcid, um, dm, rpctype)` group: for mc, db and userDefined, the number of rows. For rpc, http and mq, `max(rows with rt > 0, rows with rt < 0, ceil(rows with rt = 0 / 2))`, the busier side of the pair.

## Expected numbers for archive 0 (by_type)

Raw 6,088,846 rows, invalid 0, removed by dedup 188,523, clean 5,900,323, traces 130,512.

## Limits

- The call count for rpc, http and mq is an estimate. A group with two positive rows could be one call logged twice or two calls.
- abs(rt) mixes upstream and downstream timings. Upstream time includes network time, downstream time does not.
- Traces cut off at the edge of a slice are not detected yet.

## To agree with Neel

- Duration uses abs(rt) instead of positive-only (feeds L(t)).
- Unknown names are excluded from edges and flagged per trace (feeds R(t)).
- `window_id` is an integer here. `audit-schema.md` has it as a string.
- Shared slice: archives 0 to 9, with 0 and 1 for calibration. `configs/base.yaml` still says `MSCallGraph_0`.

## Trace completeness (S7)

Measured on archives 0 and 1 (262,722 traces). The parent of an rpcid is the rpcid without its last
segment (`0.1.3.2` has parent `0.1.3`).

| Traces | Count | Share |
|---|---|---|
| no missing parents | 56,922 | 21.7% |
| only the top-level call is missing | 42,847 | 16.3% |
| at least one interior call is missing (parent of an rpcid at depth 3 or more) | 162,953 | 62.0% |

- Across both archives, 11.2% of distinct rpcids (1,045,689 of 9,339,551) have no parent in their trace.
- In traces with interior gaps, the median share of affected rpcids is 12.5%, the 90th percentile is 30%.
- Roots: 256,963 traces use rpcids starting with `0`, 4,935 start with `9`, and 824 use both.
- Only 56% of traces contain a single-segment rpcid (a root call).

What it means:
- Most traces are incomplete in the released data, before any retention method touches them.
- Depth and fan-out come from the rpcid strings, so a missing parent does not change them. Missing
  leaves and siblings still lower them.
- The edge fingerprint changes when calls are missing, so incomplete traces may look rare.
- Evaluation results should be reported with and without traces that have interior gaps.
- Traces that start with `9` are not treated specially yet.
