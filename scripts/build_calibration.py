"""Fit calibration tables from the trace features written by build_features.py.

Example:
    python scripts/build_calibration.py --features data/sample/features --out data/sample/calibration

Fraction, slow-call percentile and rare-pattern count come from the config file.
Writes calibration.json, edge_counts/ and fingerprint_counts/ to --out.
"""
import argparse
import json
from pathlib import Path

import yaml
from pyspark.sql import SparkSession

from retention.features.calibration import fit_calibration


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--features", required=True, help="directory written by build_features.py")
    p.add_argument("--out", required=True, help="output directory")
    p.add_argument("--config", default="configs/base.yaml")
    p.add_argument("--driver-memory", default="4g")
    args = p.parse_args()

    cfg = yaml.safe_load(Path(args.config).read_text())["calibration"]
    spark = (
        SparkSession.builder.master("local[*]")
        .config("spark.driver.memory", args.driver_memory)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    feats = Path(args.features)
    features = spark.read.parquet(str(feats / "trace_features"))
    trace_edges = spark.read.parquet(str(feats / "trace_edges"))

    cal = fit_calibration(
        features,
        trace_edges,
        fraction=cfg["fraction"],
        slow_percentile=cfg["slow_call_percentile"],
        rare_max_count=cfg["rare_pattern_max_count"],
    )
    cal.save(args.out)
    print(json.dumps(
        {
            "calibration_windows": cal.window_ids,
            "calibration_traces": cal.n_traces,
            "slow_call_threshold_ms": cal.slow_call_threshold_ms,
            "distinct_edges_seen": cal.edge_counts.count(),
            "distinct_fingerprints_seen": cal.fingerprint_counts.count(),
            "rare_max_count": cal.rare_max_count,
            "numeric_stats": cal.numeric_stats,
        },
        indent=2,
    ))


if __name__ == "__main__":
    main()
