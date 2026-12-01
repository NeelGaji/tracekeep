"""Calibration (S3): statistics fit only on the first part of the timeline.

Everything later steps need to flag slow, rare or unseen behaviour comes from
these tables, so held-out windows never influence a threshold or a count.
See docs/calibration.md.
"""
from __future__ import annotations

import json
import math
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

NUMERIC_FEATURES = [
    "max_valid_duration_ms",
    "call_count",
    "distinct_edges",
    "max_fan_out",
    "depth",
    "logical_bytes",
]
_QUANTILES = {"p50": 0.5, "p90": 0.9, "p95": 0.95, "p99": 0.99, "max": 1.0}


@dataclass
class Calibration:
    window_ids: list
    fraction: float
    slow_percentile: float
    rare_max_count: int
    n_traces: int
    slow_call_threshold_ms: float
    numeric_stats: dict
    edge_counts: DataFrame          # edge_id, trace_count
    fingerprint_counts: DataFrame   # edge_fingerprint, trace_count

    def save(self, path: str) -> None:
        out = Path(path)
        out.mkdir(parents=True, exist_ok=True)
        meta = {
            k: getattr(self, k)
            for k in (
                "window_ids", "fraction", "slow_percentile", "rare_max_count",
                "n_traces", "slow_call_threshold_ms", "numeric_stats",
            )
        }
        (out / "calibration.json").write_text(json.dumps(meta, indent=2))
        self.edge_counts.write.mode("overwrite").parquet(str(out / "edge_counts"))
        self.fingerprint_counts.write.mode("overwrite").parquet(str(out / "fingerprint_counts"))

    @classmethod
    def load(cls, spark: SparkSession, path: str) -> "Calibration":
        out = Path(path)
        meta = json.loads((out / "calibration.json").read_text())
        return cls(
            **meta,
            edge_counts=spark.read.parquet(str(out / "edge_counts")),
            fingerprint_counts=spark.read.parquet(str(out / "fingerprint_counts")),
        )


def calibration_window_ids(features: DataFrame, fraction: float = 0.20) -> list:
    """The first `fraction` of the slice's windows (at least one), in time order."""
    ids = sorted(r[0] for r in features.select("window_id").distinct().collect())
    n_cal = max(1, math.ceil(round(fraction * len(ids), 6)))
    return ids[:n_cal]


def fit_calibration(
    features: DataFrame,
    trace_edges: DataFrame,
    fraction: float = 0.20,
    slow_percentile: float = 95,
    rare_max_count: int = 5,
) -> Calibration:
    """Fit thresholds and counts on the calibration windows only."""
    cal_ids = calibration_window_ids(features, fraction)
    cal = features.filter(F.col("window_id").isin(cal_ids))
    n_traces = cal.count()
    if n_traces == 0:
        raise ValueError("no traces in the calibration windows")

    probs = list(_QUANTILES.values())
    per_feature = cal.approxQuantile(NUMERIC_FEATURES, probs, 0.0)
    stats = {
        name: dict(zip(_QUANTILES, qs)) for name, qs in zip(NUMERIC_FEATURES, per_feature)
    }
    slow = cal.approxQuantile("max_valid_duration_ms", [slow_percentile / 100], 0.0)[0]

    edge_counts = (
        trace_edges.filter(F.col("window_id").isin(cal_ids))
        .groupBy("edge_id")
        .agg(F.count("*").alias("trace_count"))
    )
    fingerprint_counts = cal.groupBy("edge_fingerprint").agg(F.count("*").alias("trace_count"))
    return Calibration(
        window_ids=cal_ids,
        fraction=fraction,
        slow_percentile=slow_percentile,
        rare_max_count=rare_max_count,
        n_traces=n_traces,
        slow_call_threshold_ms=slow,
        numeric_stats=stats,
        edge_counts=edge_counts,
        fingerprint_counts=fingerprint_counts,
    )


def apply_markers(
    features: DataFrame, trace_edges: DataFrame, cal: Calibration
) -> DataFrame:
    """Add boolean proxy markers to each trace, using only calibration statistics.

    slow_call:           max duration above the calibration percentile threshold
    rare_pattern:        edge fingerprint seen at most rare_max_count times in
                         calibration (including never seen)
    rare_edge:           some edge seen 1..rare_max_count times in calibration
    unseen_dependency:   some edge never seen in calibration
    """
    fp = cal.fingerprint_counts.withColumnRenamed("trace_count", "fp_count")
    df = (
        features.join(fp, "edge_fingerprint", "left")
        .withColumn(
            "slow_call",
            F.col("max_valid_duration_ms") > F.lit(cal.slow_call_threshold_ms),
        )
        .withColumn(
            "rare_pattern",
            F.coalesce(F.col("fp_count"), F.lit(0)) <= F.lit(cal.rare_max_count),
        )
        .drop("fp_count")
    )

    ec = trace_edges.join(cal.edge_counts, "edge_id", "left").withColumn(
        "edge_count", F.coalesce(F.col("trace_count"), F.lit(0))
    )
    per_trace = ec.groupBy("trace_id").agg(
        F.max(
            ((F.col("edge_count") >= 1) & (F.col("edge_count") <= cal.rare_max_count)).cast("int")
        ).alias("rare_edge"),
        F.max((F.col("edge_count") == 0).cast("int")).alias("unseen_dependency"),
    )
    return (
        df.join(per_trace, "trace_id", "left")
        .withColumn("rare_edge", F.coalesce(F.col("rare_edge"), F.lit(0)) == 1)
        .withColumn("unseen_dependency", F.coalesce(F.col("unseen_dependency"), F.lit(0)) == 1)
    )
