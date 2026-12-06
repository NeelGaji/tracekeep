"""Benchmark the batch pipeline (S8): runtime, throughput and shuffle volume.

Example:
    python scripts/benchmark.py --raw "data/raw/MSCallGraph_*.csv" \
        --sizes 1000000 5000000 10000000 --out data/sample/benchmark.csv

--master sets the number of local cores (for example local[1], local[2], local[4]), which
compares core counts on one machine. It is not a cluster. Rows are appended to --out, so the
same file can collect runs with different settings.
"""
import argparse
import json
import shutil
import tempfile
import time
import urllib.request
from pathlib import Path

import pandas as pd
from pyspark import StorageLevel
from pyspark.sql import SparkSession

from retention.features.traces import build_trace_features
from retention.ingest.calls import clean, read_raw


def shuffle_write_bytes(spark):
    """Total shuffle bytes written so far, from the Spark UI's REST API (None if unavailable)."""
    try:
        sc = spark.sparkContext
        port = sc.uiWebUrl.rsplit(":", 1)[1]
        url = f"http://localhost:{port}/api/v1/applications/{sc.applicationId}/stages"
        with urllib.request.urlopen(url, timeout=5) as r:
            return sum(s.get("shuffleWriteBytes", 0) for s in json.load(r))
    except Exception:
        return None


def folder_mb(path: Path) -> float:
    return sum(f.stat().st_size for f in path.rglob("*") if f.is_file()) / 1e6


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--raw", required=True, help="CSV path or glob")
    p.add_argument("--sizes", type=int, nargs="+", required=True, help="number of raw rows per run")
    p.add_argument("--master", default="local[*]")
    p.add_argument("--shuffle-partitions", type=int, default=200)
    p.add_argument("--driver-memory", default="4g")
    p.add_argument("--out", required=True, help="CSV file the results are appended to")
    args = p.parse_args()

    spark = (
        SparkSession.builder.master(args.master)
        .config("spark.driver.memory", args.driver_memory)
        .config("spark.sql.shuffle.partitions", str(args.shuffle_partitions))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    rows = []
    for n in args.sizes:
        tmp = Path(tempfile.mkdtemp(prefix="bench_"))
        shuffle0 = shuffle_write_bytes(spark)

        t0 = time.perf_counter()
        raw = read_raw(spark, args.raw).limit(n).persist(StorageLevel.MEMORY_AND_DISK)
        raw_rows = raw.count()
        t1 = time.perf_counter()

        records, _ = clean(raw)
        records = records.persist(StorageLevel.MEMORY_AND_DISK)
        clean_rows = records.count()
        t2 = time.perf_counter()

        build_trace_features(records).write.mode("overwrite").parquet(str(tmp / "trace_features"))
        t3 = time.perf_counter()

        shuffle1 = shuffle_write_bytes(spark)
        traces = spark.read.parquet(str(tmp / "trace_features")).count()
        total = t3 - t0
        shuffle_mb = None
        if shuffle0 is not None and shuffle1 is not None:
            shuffle_mb = round((shuffle1 - shuffle0) / 1e6, 1)
        rows.append({
            "master": args.master,
            "shuffle_partitions": args.shuffle_partitions,
            "rows_requested": n,
            "raw_rows": raw_rows,
            "clean_rows": clean_rows,
            "traces": traces,
            "read_s": round(t1 - t0, 1),
            "clean_s": round(t2 - t1, 1),
            "features_s": round(t3 - t2, 1),
            "total_s": round(total, 1),
            "rows_per_s": round(raw_rows / total),
            "shuffle_mb": shuffle_mb,
            "parquet_mb": round(folder_mb(tmp / "trace_features"), 1),
        })
        print(rows[-1])
        records.unpersist()
        raw.unpersist()
        shutil.rmtree(tmp, ignore_errors=True)

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows).to_csv(out, mode="a", header=not out.exists(), index=False)
    print("appended to", out)


if __name__ == "__main__":
    main()
