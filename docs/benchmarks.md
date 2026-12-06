# Batch benchmark (S8)

Owner: Sreesritha. Script: `scripts/benchmark.py`. Results are appended to `data/sample/benchmark.csv`
(not committed).

Setup: one MacBook Air with 8 cores, Spark in local mode (`local[*]`), 4 GB driver memory, 200 shuffle
partitions. The input is the first N rows of MSCallGraph archives 0 to 3. Each run reads the rows, cleans
them (`ingest`), and builds the trace feature table (`features`), written as Parquet.

Command:

    python scripts/benchmark.py --raw "data/raw/MSCallGraph_*.csv" --sizes 100000 1000000 5000000 10000000 --out data/sample/benchmark.csv

| Raw rows | Total | Rows per second | Read | Clean | Features | Traces | Feature Parquet |
|---|---|---|---|---|---|---|---|
| 100,000 | 18.1 s | 5,515 | 9.2 s | 1.7 s | 7.2 s | 2,351 | 0.1 MB |
| 1,000,000 | 53.0 s | 18,861 | 27.4 s | 5.5 s | 20.1 s | 22,019 | 1.0 MB |
| 5,000,000 | 228.5 s | 21,883 | 56.0 s | 25.8 s | 146.7 s | 107,260 | 4.5 MB |
| 10,000,000 | 433.7 s | 23,055 | 82.4 s | 62.3 s | 289.0 s | 211,635 | 8.5 MB |

## Findings

- Throughput is about 22,000 rows per second from 5M rows up. Time grew 1.9x when the rows doubled from
  5M to 10M, so the pipeline looks linear in this range.
- A five-minute window has about 6.1M raw rows, so processing one window takes about 4.5 minutes here.
  The original proposal's target was 60 seconds per window after it closes. On this machine the batch
  pipeline is 4 to 5 times slower than that target. The proposal called it a benchmark target and not a
  promise.
- The feature stage takes about two thirds of the time at 5M and 10M rows. Reading is next.
- The 100,000 row run includes Spark start-up and is not representative.

## Shuffle partitions

Total time and feature-stage time at 5M rows:

| Partitions | Total | Features |
|---|---|---|
| 16 | 208.1 s | 146.2 s |
| 48 | 220.2 s | 161.1 s |
| 96 | 239.7 s | 173.3 s |
| 200 | 228.5 s | 146.7 s |

No clear effect. The differences are within run-to-run noise, so the default stays at 200. The read times
differ because the first run read the files cold, so only the feature stage is compared.

## Cores on one machine

Total time at 1M rows:

| Cores | Total | Speedup |
|---|---|---|
| 1 | 116.4 s | 1.0x |
| 2 | 85.7 s | 1.4x |
| 4 | 66.1 s | 1.8x |
| 8 (`local[*]`) | 53.0 s | 2.2x |

Scaling is well below linear. Reading scales worst (69 s down to 27 s), partly because `limit(N)` reads
the CSV mostly in sequence. This is core count on one laptop, not a cluster, so it does not answer the
two-worker and four-worker question from the proposal.

## Possible speed-ups (not verified on the full data)

The physical plan of the feature build has 19 shuffles. Two ideas were tried on a small synthetic dataset
(1M rows, one core): repartitioning by trace first, and caching the collapsed calls table. Neither was
faster, and both gave identical output. Reducing the number of passes over the data is the idea left.

## Limits

- One machine. `local[N]` compares core counts, not workers on a cluster.
- The first N rows come from the earliest archives, so larger sizes cover more windows.
- A row limit cuts some traces in half. That affects quality, not speed, and is fine for timing.
- Shuffle volume was collected from the Spark UI, but the numbers do not scale with the data and are not reported here.
