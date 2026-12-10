# TraceKeep: Kafka, Spark Structured Streaming and HDFS lab

This directory extends, rather than replaces, the existing batch project. It implements a **finite historical replay of complete observed traces**, one closed five-minute source window at a time. This is not a production always-on streaming service or an intrusion detection system. A Docker lab runs Apache Kafka 3.9.1, Spark 3.5.5 and Hadoop HDFS 3.4.1. It uses the existing TraceKeep calibration, score, method registry, byte-budget verifier and audit schema.

**Status:** code/configuration supplied; Docker integration and real-data results must be verified before claiming success. The smoke input is synthetic. Do not use smoke results as real Alibaba evidence. Existing real batch results are unchanged.

## Architecture and what counts as a completed window

1. HDFS stores original CSV inputs and reconstructed features/edges. Existing Spark ingest rules clean and reconstruct all observed calls per trace (including traces crossing source file boundaries). Calibration is fitted on chronological calibration windows only, or copied from a previous independent calibration. A deterministic trace subset, if requested, is taken **after** reconstruction; do not present a 2,000-trace subset as a full archive.
2. Spark writes one complete trace envelope to HDFS Parquet and to a local replay mirror. Each envelope includes the original cleaned calls, features and known edge IDs. The producer reads Parquet and sends each envelope to Kafka, keyed by trace ID, pacing the replay at the requested rate. Each run uses one fresh topic for one historical five-minute window, and a manifest is published only after all sends are acknowledged.
3. Spark Structured Streaming consumes Kafka using the native Parquet sink and an HDFS checkpoint. The consumer can run concurrently with the producer (`--live`) or drain a sealed replay (`availableNow`). Offsets/trace IDs and counts are checked against the producer manifest. After the window is sealed and all messages are consumed, the existing scoring and byte-budget selection run **once per full replayed window**, not once per microbatch. This preserves fair per-window budgets. HDFS receives all observed cleaned calls belonging to selected traces and a decision audit for every eligible trace. The audit uses the existing Parquet writer and a local copy is compatible with the dashboard.
4. Metrics include replay rate, consumer throughput, time from replay close to committed retention/audit output, and p95 send-to-final-window-output time. These are replay measurements, not production request latency. The five-minute window is the original source timestamp interval; replay may compress it in wall-clock time. A single topic per window is a deliberate lab boundary; no late-event/watermark handling across arbitrary open windows is claimed.

## 1. First smoke test (Windows)

Install/start Docker Desktop, Linux containers (WSL 2). Allow at least 8 GB Docker RAM for smoke, preferably 12–16 GB for four workers/real data, and tens of GB free disk. Internet is needed initially for images and Spark's Maven connector. If RAM is limited, run smoke locally with 1 worker and ask a teammate with resources to run larger experiments. All service ports published to the host are loopback-only; no deployment needed. The broker and HDFS are unsecured **inside this isolated development network**, not production configurations. Don't expose them publicly.

Copy the entire `streaming/` folder into the TraceKeep root (next to `src`, `scripts`, `dashboard`). Open PowerShell there:

```powershell
powershell -ExecutionPolicy Bypass -File streaming/smoke.ps1
```

This uses a new dataset name, starts the stack, generates synthetic CSV, uploads it to HDFS, prepares features and calibration, replays one complete window, consumes it through Structured Streaming, scores/selects M4B, checks the audit, and writes retained calls/audit to HDFS. An actual successful terminal run is required. If `hdfs dfsadmin -report` shows fewer than two live DataNodes, wait/check `docker compose -f streaming/compose.yaml logs datanode` before proceeding. Verify the UI at http://localhost:9870 (HDFS) and http://localhost:8080 (Spark master). `data/sample/streaming/smoke-...` contains the result and local audit. Run again with a fresh label if it fails; do not reuse a partially written topic or output path. `docker compose -f streaming/compose.yaml logs --tail 100` shows service errors.

## 2. Real data replay (Sreesritha or whoever has archives 0–3)

Run from the repo root, with the same raw CSV archives as v2 under `data/raw/`. The full feature computation is needed once. These commands use PowerShell; Bash users can run the same Docker commands with their own shell variables. The raw glob is explicitly archives 0–3; check filenames first and adapt if needed. Use a new dataset name when repeating. For a quick demo use 2,000 completed traces per held-out window; for the full-window test set `--max-traces-per-window 0` and check memory/disk. Full replay can take substantial time. The subset experiment is separate from the existing full batch results.

```powershell
docker compose -f streaming/compose.yaml up -d --build --scale datanode=2 --scale worker=1
docker compose -f streaming/compose.yaml exec -T namenode /opt/hadoop/bin/hdfs dfs -mkdir -p /tracekeep/alibaba-demo/raw
docker compose -f streaming/compose.yaml exec -T namenode bash -c '/opt/hadoop/bin/hdfs dfs -put /workspace/data/raw/MSCallGraph_0.csv /workspace/data/raw/MSCallGraph_1.csv /workspace/data/raw/MSCallGraph_2.csv /workspace/data/raw/MSCallGraph_3.csv /tracekeep/alibaba-demo/raw/'
docker compose -f streaming/compose.yaml exec -T runner /opt/spark/bin/spark-submit --driver-memory 4g streaming/prepare.py --dataset alibaba-demo --raw 'hdfs://namenode:8020/tracekeep/alibaba-demo/raw/*.csv' --max-traces-per-window 2000
```

Use the generated `data/sample/streaming/alibaba-demo/manifest.json` to verify calibration/held-out window IDs, sample size and dataset path. Use the same prepared window for different replay rates. Below is a **live** experiment: open two PowerShell windows in the repo. Run the init command once, then start the consumer in terminal A. Immediately start the producer in terminal B. Repeat with fresh tags and rates (e.g. `r100` and `r500`). If running from a downloaded ZIP, provide the actual code commit to `consume.py --commit` (do not invent it). Otherwise use a git clone so the runner can record the hash; Docker may not have git, so explicit `--commit` is preferred.

```powershell
# Create a fresh Kafka topic first (no messages yet).
docker compose -f streaming/compose.yaml exec -T runner python3 streaming/replay.py --dataset alibaba-demo --window 1 --tag r100 --init-only
# Terminal A: Structured Streaming reads while the producer runs.
docker compose -f streaming/compose.yaml exec -T runner /opt/spark/bin/spark-submit --driver-memory 3g --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 streaming/consume.py --dataset alibaba-demo --window 1 --tag r100 --workers 1 --live --budget 0.1 --method M4B
# Terminal B: replay and seal the window.
docker compose -f streaming/compose.yaml exec -T runner python3 streaming/replay.py --dataset alibaba-demo --window 1 --tag r100 --rate 100
```

For a bounded replay instead, run the producer before the consumer and omit `--live`. This is real Structured Streaming but includes backlog drain after the producer stops. Don't mix the two modes in one timing comparison. Record the actual achieved replay rate, not just the requested rate. Repeat on held-out windows 2/3 if feasible, and report only measured rates/windows. With `--rate 0` the producer sends as fast as possible. Kafka uses one partition per window for simplicity, so this is not a Kafka partition scalability study. The max message limit is 15 MiB; oversize traces cause explicit failure, not silent truncation.

Output: `data/sample/streaming/alibaba-demo/*.result.csv`, replay manifest, local `audit/run_id=.../.../decisions.parquet`, plus HDFS `.../stream/<topic>/received`, `checkpoint`, `retained_calls`, `audit`. A successful check requires expected input = received = distinct IDs = audit rows and selected logical bytes within the budget. The staging and checkpoint are experimental overhead and are **not** a production retention footprint. Use the existing physical-storage script for the batch comparison. Check `window_close_to_output_s <= 60` against the stated target; if not, report the measured failure. Do not imply a 2,000-trace demo meets the full-scale 60-second target.

## 3. HDFS proof

```powershell
docker compose -f streaming/compose.yaml exec -T namenode /opt/hadoop/bin/hdfs dfsadmin -report
docker compose -f streaming/compose.yaml exec -T namenode /opt/hadoop/bin/hdfs dfs -ls -R /tracekeep/alibaba-demo/stream
docker compose -f streaming/compose.yaml exec -T namenode /opt/hadoop/bin/hdfs fsck /tracekeep/alibaba-demo/stream -files -blocks -locations
```

Show two live DataNodes, actual output files and block locations/replication. This is a local two-DataNode HDFS lab, not two physical machines. Raw inputs also live in HDFS. The Spark master and worker containers are separate processes on the same host. Keep this distinction in slides.

## 4. Local vs 2 vs 4 Spark workers benchmark

Prepare fixed identical input workloads once to avoid benchmarking different samples. Use the same input sizes and settings for each run. The timing includes reading the frozen CSV from HDFS, validation, feature extraction and Parquet write, not Kafka or sampling. The fixed workload can cut traces at the row limit: appropriate for runtime, not for utility metrics. The Spark UI API records shuffle bytes when available; null is missing, not zero. Record machine CPU/RAM, Docker allocation, image versions, actual worker/executor count and the source commit. For meaningful timing repeat the same configuration with a fresh tag and report variability, warm/cold caching, and resource contention.

```powershell
docker compose -f streaming/compose.yaml exec -T runner /opt/spark/bin/spark-submit --driver-memory 4g streaming/prepare_benchmarks.py --dataset alibaba-demo --raw 'hdfs://namenode:8020/tracekeep/alibaba-demo/raw/*.csv' --sizes 1000000 5000000 10000000
# Local Spark comparison (2 local cores, explicit setting). Run from a cloned repo to capture the commit, or provide --commit.
docker compose -f streaming/compose.yaml exec -T runner /opt/spark/bin/spark-submit --driver-memory 3g streaming/benchmark_cluster.py --dataset alibaba-demo --raw hdfs://namenode:8020/tracekeep/alibaba-demo/workloads/n1000000 --size 1000000 --workers 0 --tag trial1
# Standalone cluster: scale actual worker containers, then verify the number of executors.
docker compose -f streaming/compose.yaml up -d --scale datanode=2 --scale worker=2
docker compose -f streaming/compose.yaml exec -T runner /opt/spark/bin/spark-submit --driver-memory 3g streaming/benchmark_cluster.py --dataset alibaba-demo --raw hdfs://namenode:8020/tracekeep/alibaba-demo/workloads/n1000000 --size 1000000 --workers 2 --tag trial1
docker compose -f streaming/compose.yaml up -d --scale datanode=2 --scale worker=4
docker compose -f streaming/compose.yaml exec -T runner /opt/spark/bin/spark-submit --driver-memory 3g streaming/benchmark_cluster.py --dataset alibaba-demo --raw hdfs://namenode:8020/tracekeep/alibaba-demo/workloads/n1000000 --size 1000000 --workers 4 --tag trial1
```

Repeat the benchmark commands at 5M/10M with matching input path and `--size`; scale to 2 or 4 before the respective run. If Docker can't allocate four workers, report that resource limit. This satisfies a **multi-worker configuration on one physical host**, not a true multi-host cluster experiment. The original existing laptop benchmark remains useful but differs in input preparation and settings; don't compare its timings directly as speedup ratios. For fair core comparisons, 2 worker cores vs local[2] is the matching core count; four workers adds cores.

## 5. Remaining batch validation and figures

The previously merged `scripts/measure_storage.py` still needs original archives, the original feature/calibration files and the exact **V2** audit run (with M4B). See `docs/final-evaluation.md`. Run it with `--seeds 0 1 2` if feasible; default is seed 0 only. Commit `results/storage_overhead.csv`, not raw records or Parquet files. For the main V2 run, record its actual run ID from the V2 audit manifest; V1 `0d07672c31-a1711e1` must not be used as the V2 ID. `results/ablations.csv` already exists; do not rerun unless testing M4B ablations or checking reproducibility.

To validate M4B on fresh Alibaba archives, use later unseen windows (not 0–3) with the original calibration and unchanged weights. The existing batch `build_features.py` then `run_methods.py` can do this using the earlier calibration directory. Do not fit new weights based on the fresh evaluation. The streaming preparation also accepts `--calibration-from data/sample/streaming/alibaba-demo/calibration` for a fresh dataset; label new data separately and use only later archives. An actual independent run is necessary to claim independent validation. A slice with overlapping trace IDs at archive boundaries may need exclusion; use separated later windows and disclose slice-edge flags.

Run the existing full tests and nested evaluation tests on the final main branch, using the original environment. Save only measured result CSVs and documented run IDs; do not commit the 213 MB audit archive, raw data or HDFS outputs. Add static figures to the report after results exist. The supplemental `figures.py` script generates ablation/runtime charts immediately and optional physical storage/streaming/cluster charts from real CSVs when available.

## 6. Shut down after demo

```powershell
docker compose -f streaming/compose.yaml stop
```

This preserves containers and their data. To remove containers, use `down` only when you're sure you no longer need the lab data. Never use `down -v` unless you explicitly want to delete stored HDFS/Kafka data and caches. Do not run this lab on a production system.

## References

- Apache Kafka 3.9 Docker: https://kafka.apache.org/39/getting-started/docker/
- Spark 3.5.5 Structured Streaming Kafka connector: https://ftp.fau.de/apache/spark/docs/3.5.5/structured-streaming-kafka-integration.html
- Spark Docker images: https://github.com/apache/spark-docker
- Apache Hadoop Docker: https://hadoop.apache.org/docs/r3.5.0/hadoop-project-dist/hadoop-common/HadoopDocker.html
