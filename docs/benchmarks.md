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
