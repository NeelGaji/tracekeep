"""Trace-level features (S2): one row per trace.

Definitions are in docs/feature-contract.md. Keep the two in sync.
Input is the cleaned records table from retention.ingest.calls.clean().
"""
from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from retention.ingest.calls import DEFAULT_WINDOW_MS, collapse_calls

# Fixed part of one record: timestamp (8 bytes) + rt (4 bytes).
FIXED_RECORD_BYTES = 12
_STRING_COLUMNS = ("traceid", "rpcid", "um", "dm", "rpctype", "interface")

FEATURE_COLUMNS = [
    "trace_id",
    "earliest_ts",
    "window_id",
    "max_valid_duration_ms",
    "call_count",
    "distinct_edges",
    "edge_fingerprint",
    "max_fan_out",
    "depth",
    "logical_bytes",
    "unknown_edge_share",
    "interior_orphan_share",
    "quality_flags",
]


def record_bytes() -> F.Column:
    """Estimated serialized size of one record: string lengths + 12 bytes.

    Unknown names were set to null in the ingest step, so they count as 0.
    """
    total = F.lit(FIXED_RECORD_BYTES)
    for c in _STRING_COLUMNS:
        total = total + F.coalesce(F.length(F.col(c)), F.lit(0))
    return total


def _call_level(calls: DataFrame) -> DataFrame:
    edge = F.when(
        F.col("um").isNotNull() & F.col("dm").isNotNull(),
        F.concat_ws("->", F.col("um"), F.col("dm")),
    )
    has_unknown = (F.col("um").isNull() | F.col("dm").isNull()).cast("double")
    fingerprint = F.substring(
        F.sha2(F.concat_ws("|", F.array_sort(F.collect_set(edge))), 256), 1, 16
    )
    return calls.groupBy("traceid").agg(
        F.min("first_ts").alias("earliest_ts"),
        F.max("max_abs_rt").alias("max_valid_duration_ms"),
        F.sum("n_calls").alias("call_count"),
        F.countDistinct(edge).alias("distinct_edges"),
        fingerprint.alias("edge_fingerprint"),
        F.max(F.size(F.split(F.col("rpcid"), r"\."))).alias("depth"),
        F.avg(has_unknown).alias("unknown_edge_share"),
        F.countDistinct("rpcid").alias("n_rpcids"),
    )


def _fan_out(calls: DataFrame) -> DataFrame:
    """Largest number of distinct child rpcids under one parent rpcid."""
    parent = F.when(
        F.col("rpcid").contains("."), F.regexp_replace(F.col("rpcid"), r"\.[^.]*$", "")
    )
    return (
        calls.select("traceid", "rpcid")
        .distinct()
        .withColumn("parent", parent)
        .filter(F.col("parent").isNotNull())
        .groupBy("traceid", "parent")
        .agg(F.countDistinct("rpcid").alias("n_children"))
        .groupBy("traceid")
        .agg(F.max("n_children").alias("max_fan_out"))
    )


def _interior_orphans(calls: DataFrame) -> DataFrame:
    """Per trace: rpcids of depth 3 or more whose parent rpcid is not in the trace.

    Depth-2 rpcids (parent is the top-level call) are not counted: the top-level
    call is often not logged at all.
    """
    rp = (
        calls.select("traceid", "rpcid")
        .distinct()
        .withColumn("depth", F.size(F.split(F.col("rpcid"), r"\.")))
        .withColumn(
            "parent",
            F.when(F.col("rpcid").contains("."), F.regexp_replace(F.col("rpcid"), r"\.[^.]*$", "")),
        )
    )
    have = rp.select("traceid", F.col("rpcid").alias("parent"), F.lit(1).alias("found"))
    return (
        rp.filter(F.col("depth") >= 3)
        .join(have, ["traceid", "parent"], "left")
        .filter(F.col("found").isNull())
        .groupBy("traceid")
        .agg(F.count("*").alias("interior_orphans"))
    )


def build_trace_features(
    records: DataFrame,
    window_ms: int = DEFAULT_WINDOW_MS,
    last_window_id: int | None = None,
) -> DataFrame:
    """One feature row per trace. last_window_id (the last window of the slice)
    adds the slice_edge flag to traces that start in it, since they may be cut off."""
    calls = collapse_calls(records)
    sizes = records.groupBy("traceid").agg(
        F.sum(record_bytes()).cast("long").alias("logical_bytes")
    )
    df = (
        _call_level(calls)
        .join(_fan_out(calls), "traceid", "left")
        .join(_interior_orphans(calls), "traceid", "left")
        .join(sizes, "traceid", "left")
        .withColumn("max_fan_out", F.coalesce(F.col("max_fan_out"), F.lit(0)))
        .withColumn(
            "interior_orphan_share",
            F.coalesce(F.col("interior_orphans"), F.lit(0)) / F.col("n_rpcids"),
        )
        .withColumn(
            "window_id", F.floor(F.col("earliest_ts") / F.lit(window_ms)).cast("long")
        )
    )
    slice_edge = (
        F.when(F.col("window_id") == F.lit(last_window_id), F.lit("slice_edge"))
        if last_window_id is not None
        else F.lit(None).cast("string")
    )
    flags = F.array(
        F.when(F.col("unknown_edge_share") > 0, F.lit("has_unknown_names")),
        F.when(F.col("distinct_edges") == 0, F.lit("no_known_edges")),
        slice_edge,
    )
    return df.withColumn(
        "quality_flags", F.filter(flags, lambda x: x.isNotNull())
    ).select(F.col("traceid").alias("trace_id"), *FEATURE_COLUMNS[1:])


def build_trace_edges(
    records: DataFrame, features: DataFrame
) -> tuple[DataFrame, DataFrame]:
    """Edge-level tables for rarity counts.

    Returns (trace_edges, edge_dim):
      trace_edges: trace_id, window_id, edge_id (one row per trace and distinct known edge)
      edge_dim:    edge_id, um, dm
    edge_id is a 64-bit hash of (um, dm).
    """
    edges = (
        records.filter(F.col("um").isNotNull() & F.col("dm").isNotNull())
        .select(F.col("traceid").alias("trace_id"), "um", "dm")
        .distinct()
        .withColumn("edge_id", F.xxhash64(F.col("um"), F.col("dm")))
    )
    windows = features.select("trace_id", "window_id")
    trace_edges = edges.join(windows, "trace_id").select("trace_id", "window_id", "edge_id")
    edge_dim = edges.select("edge_id", "um", "dm").distinct()
    return trace_edges, edge_dim
