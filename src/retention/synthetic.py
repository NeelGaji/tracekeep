"""Synthetic features + calibration tables for tests and for trying methods without real data (N1).

Shapes match docs/feature-contract.md and the S3 calibration output. Window 0 is
the calibration window; the rest are held out.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from retention.scoring.importance import CalibrationTables

STRUCT = ["call_count", "max_fan_out", "depth", "distinct_edges", "max_valid_duration_ms", "logical_bytes"]


def make_traces(n_per_window=1500, windows=(0, 1, 2, 3), n_edges=60, seed=11):
    """Return (features, trace_edges). Edge popularity is Zipf-like, so some edges and patterns are rare."""
    rng = np.random.default_rng(seed)
    pop = 1.0 / np.arange(1, n_edges + 1) ** 1.3
    pop /= pop.sum()
    feats, edges = [], []
    for w in windows:
        for i in range(n_per_window):
            tid = f"w{w}-t{i}"
            k = int(rng.integers(1, 5))
            e = np.unique(rng.choice(n_edges, size=k, p=pop))
            if w > 0 and rng.random() < 0.02:          # a few never-seen dependencies after calibration
                e = np.append(e, n_edges + int(rng.integers(0, 20)))
            fp = "fp-" + "-".join(map(str, sorted(e)))
            calls = int(rng.lognormal(2.5, 0.8)) + len(e)
            feats.append({
                "trace_id": tid, "window_id": w, "earliest_ts": w * 300_000 + i,
                "max_valid_duration_ms": int(rng.lognormal(3, 1.4)),
                "call_count": calls, "distinct_edges": len(e),
                "edge_fingerprint": fp,
                "max_fan_out": int(rng.integers(1, 4)) + (int(rng.integers(5, 40)) if rng.random() < 0.01 else 0),
                "depth": int(rng.integers(2, 6)),
                "logical_bytes": int(calls * rng.integers(60, 120)),
            })
            edges += [{"trace_id": tid, "window_id": w, "edge_id": int(x)} for x in e]
    return pd.DataFrame(feats), pd.DataFrame(edges)


def fit_tables(features, trace_edges, cal_windows=(0,), slow_percentile=95, rare_max_count=5) -> CalibrationTables:
    """Pandas twin of features/calibration.fit_calibration, for tests only."""
    cal = features[features["window_id"].isin(cal_windows)]
    q = {"p50": 0.5, "p90": 0.9, "p95": 0.95, "p99": 0.99, "max": 1.0}
    stats = {c: {k: float(cal[c].quantile(v, interpolation="lower")) for k, v in q.items()} for c in STRUCT}
    ce = trace_edges[trace_edges["window_id"].isin(cal_windows)]
    return CalibrationTables(
        slow_call_threshold_ms=float(cal["max_valid_duration_ms"].quantile(slow_percentile / 100, interpolation="lower")),
        rare_max_count=rare_max_count,
        n_traces=len(cal),
        numeric_stats=stats,
        window_ids=list(cal_windows),
        edge_counts=ce.groupby("edge_id").size().rename("trace_count").reset_index(),
        fingerprint_counts=cal.groupby("edge_fingerprint").size().rename("trace_count").reset_index(),
    )
