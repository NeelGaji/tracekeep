"""Importance score I(t) and reason codes (N2).

    I(t) = w_L * L(t) + w_R * R(t) + w_A * A(t),   each component in [0, 1]

Everything here reads only the calibration tables written by S3
(`calibration.json`, `edge_counts/`, `fingerprint_counts/`), so held-out data
never moves a threshold. See docs/importance-score.md for the definitions and
why they were chosen.

Works on pandas tables (the same shape run_baselines.py uses), not Spark, so
the selection methods can run on one machine after the Spark feature step.
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np
import pandas as pd

DEFAULT_WEIGHTS = {"latency": 0.45, "rarity": 0.35, "structure": 0.20}

# Structural features used by A(t). Each is scored against its own calibration
# p50..p99 range; A(t) is the most unusual one.
STRUCT_FEATURES = ["call_count", "max_fan_out", "depth", "distinct_edges"]

# Order is fixed so reason_codes lists are comparable across runs.
REASON_CODES = ["slow_call", "rare_pattern", "rare_edge", "unseen_dependency", "unusual_structure"]

SCORE_COLUMNS = [
    "L_latency", "R_rarity", "A_structure", "importance_score",
    "fp_count", "min_edge_count", *REASON_CODES, "reason_codes",
]


@dataclass
class CalibrationTables:
    """Pandas view of the S3 calibration output. Read-only input to scoring."""

    slow_call_threshold_ms: float
    rare_max_count: int
    n_traces: int
    numeric_stats: dict
    window_ids: list
    edge_counts: pd.DataFrame = field(repr=False)         # edge_id, trace_count
    fingerprint_counts: pd.DataFrame = field(repr=False)  # edge_fingerprint, trace_count

    @classmethod
    def load(cls, path) -> CalibrationTables:
        p = Path(path)
        meta = json.loads((p / "calibration.json").read_text())
        return cls(
            slow_call_threshold_ms=float(meta["slow_call_threshold_ms"]),
            rare_max_count=int(meta["rare_max_count"]),
            n_traces=int(meta["n_traces"]),
            numeric_stats=meta["numeric_stats"],
            window_ids=list(meta["window_ids"]),
            edge_counts=pd.read_parquet(p / "edge_counts"),
            fingerprint_counts=pd.read_parquet(p / "fingerprint_counts"),
        )


def log_scaled(x, lo: float, hi: float) -> np.ndarray:
    """Map x to [0, 1] on a log scale: 0 at or below `lo`, 1 at or above `hi`.

    Durations and call counts are heavy-tailed, so a linear scale would put
    almost every trace near 0. If hi <= lo (a flat calibration feature), the
    result is 1 for anything above lo and 0 otherwise.
    """
    x = np.log1p(np.maximum(np.asarray(x, dtype="float64"), 0))
    a, b = np.log1p(max(lo, 0)), np.log1p(max(hi, 0))
    if b <= a:
        return (x > a).astype("float64")
    return np.clip((x - a) / (b - a), 0.0, 1.0)


def count_rarity(count, n_cal: int) -> np.ndarray:
    """1 for never seen in calibration, falling to 0 for seen in every calibration trace."""
    c = np.minimum(np.asarray(count, dtype="float64"), n_cal)
    return 1.0 - np.log1p(c) / np.log1p(max(n_cal, 1))


def edge_stats(trace_edges: pd.DataFrame, cal: CalibrationTables) -> pd.DataFrame:
    """Per trace: rarest edge count, and number of rare / unseen edges.

    trace_edges: trace_id, edge_id (one row per distinct known edge of a trace).
    Traces with no known edges do not appear; callers fill them in.
    """
    ec = trace_edges[["trace_id", "edge_id"]].merge(
        cal.edge_counts.rename(columns={"trace_count": "edge_count"}), on="edge_id", how="left"
    )
    ec["edge_count"] = ec["edge_count"].fillna(0).astype("int64")
    k = cal.rare_max_count
    ec["_rare"] = ec["edge_count"].between(1, k)
    ec["_unseen"] = ec["edge_count"] == 0
    return ec.groupby("trace_id").agg(
        min_edge_count=("edge_count", "min"),
        n_rare_edges=("_rare", "sum"),
        n_unseen_edges=("_unseen", "sum"),
    )


def score_traces(
    features: pd.DataFrame,
    trace_edges: pd.DataFrame,
    cal: CalibrationTables,
    weights: dict | None = None,
) -> pd.DataFrame:
    """Return a copy of `features` with the score components, I(t), markers and reason codes.

    features needs: trace_id, edge_fingerprint, max_valid_duration_ms and STRUCT_FEATURES.
    weights: {"latency", "rarity", "structure"}; override for ablations (e.g. rarity only).
    """
    w = {**DEFAULT_WEIGHTS, **(weights or {})}
    out = features.copy()
    stats = cal.numeric_stats
    k = cal.rare_max_count

    # L: slow-call severity, calibration median -> 0, calibration p99 -> 1.
    d = stats["max_valid_duration_ms"]
    out["L_latency"] = log_scaled(out["max_valid_duration_ms"], d["p50"], d["p99"])

    # R: half pattern rarity (whole-trace edge fingerprint), half edge rarity (rarest edge).
    fp = cal.fingerprint_counts.set_index("edge_fingerprint")["trace_count"]
    out["fp_count"] = out["edge_fingerprint"].map(fp).fillna(0).astype("int64")
    es = edge_stats(trace_edges, cal)
    out = out.merge(es, left_on="trace_id", right_index=True, how="left")
    no_edges = out["min_edge_count"].isna()
    # No known edges -> no evidence of a rare edge: edge rarity 0, no rare/unseen flags.
    out["min_edge_count"] = out["min_edge_count"].fillna(-1).astype("int64")
    out[["n_rare_edges", "n_unseen_edges"]] = out[["n_rare_edges", "n_unseen_edges"]].fillna(0).astype("int64")
    r_fp = count_rarity(out["fp_count"], cal.n_traces)
    r_edge = np.where(no_edges, 0.0, count_rarity(out["min_edge_count"].clip(lower=0), cal.n_traces))
    out["R_rarity"] = 0.5 * r_fp + 0.5 * r_edge

    # A: the most unusual structural feature, median -> 0, p99 -> 1.
    parts = [log_scaled(out[c], stats[c]["p50"], stats[c]["p99"]) for c in STRUCT_FEATURES]
    out["A_structure"] = np.max(np.vstack(parts), axis=0)

    out["importance_score"] = (
        w["latency"] * out["L_latency"]
        + w["rarity"] * out["R_rarity"]
        + w["structure"] * out["A_structure"]
    )

    # Reason codes. slow_call / rare_pattern / rare_edge / unseen_dependency match
    # apply_markers in features/calibration.py; unusual_structure is defined here.
    out["slow_call"] = out["max_valid_duration_ms"] > cal.slow_call_threshold_ms
    out["rare_pattern"] = out["fp_count"] <= k
    out["rare_edge"] = out["n_rare_edges"] > 0
    out["unseen_dependency"] = out["n_unseen_edges"] > 0
    unusual = np.zeros(len(out), dtype=bool)
    for c in STRUCT_FEATURES:
        unusual |= out[c].to_numpy() > stats[c]["p99"]
    out["unusual_structure"] = unusual

    flags = out[REASON_CODES].to_numpy()
    names = np.array(REASON_CODES, dtype=object)
    out["reason_codes"] = [list(names[row]) for row in flags]
    return out.drop(columns=["n_rare_edges", "n_unseen_edges"]).reset_index(drop=True)
