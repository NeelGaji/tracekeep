"""Build trace features from raw MSCallGraph CSVs.

Example:
    python scripts/build_features.py --raw "data/raw/MSCallGraph_*.csv" --out data/sample/features

Writes trace_features/, trace_edges/, edge_dim/ and invalid_rows/ (Parquet)
and quality_summary.json to --out.
"""
import argparse
import json
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from retention.features.traces import build_trace_edges, build_trace_features
from retention.ingest.calls import DEDUP_MODES, clean, quality_summary, read_raw


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--raw", required=True, help="CSV path or glob")
    p.add_argument("--out", required=True, help="output directory")
    p.add_argument("--dedup-mode", default="by_type", choices=DEDUP_MODES)
    p.add_argument("--window-minutes", type=int, default=5)
    p.add_argument("--driver-memory", default="4g")
    args = p.parse_args()

    window_ms = args.window_minutes * 60 * 1000
    spark = (
        SparkSession.builder.master("local[*]")
        .config("spark.driver.memory", args.driver_memory)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    raw = read_raw(spark, args.raw)
    records, invalid = clean(raw, args.dedup_mode, window_ms)
    records = records.persist(StorageLevel.MEMORY_AND_DISK)

    last_window = records.agg(F.max("window_id")).first()[0]
    features = build_trace_features(records, window_ms, last_window_id=last_window)

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    features.write.mode("overwrite").parquet(str(out / "trace_features"))
    invalid.write.mode("overwrite").parquet(str(out / "invalid_rows"))

    # Edge tables join against the saved features, so the features are not recomputed.
    saved = spark.read.parquet(str(out / "trace_features"))
    trace_edges, edge_dim = build_trace_edges(records, saved)
    trace_edges.write.mode("overwrite").parquet(str(out / "trace_edges"))
    edge_dim.write.mode("overwrite").parquet(str(out / "edge_dim"))

    summary = quality_summary(raw, invalid, records)
    summary.update(
        raw=args.raw,
        dedup_mode=args.dedup_mode,
        window_minutes=args.window_minutes,
        last_window_id=last_window,
        trace_rows_written=saved.count(),
        trace_edge_rows_written=spark.read.parquet(str(out / "trace_edges")).count(),
        distinct_edges=spark.read.parquet(str(out / "edge_dim")).count(),
    )
    (out / "quality_summary.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
