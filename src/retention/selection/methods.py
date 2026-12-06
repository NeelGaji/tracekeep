"""M3 hybrid and M4 importance-aware retention (N4, N5), plus the M1-M4B registry.

M4B is M4 ranked by I(t) per logical byte instead of I(t).

Same interface as the baselines (docs/retention-methods.md):
    select(features, fraction, seed, **params) -> bool array aligned to the rows of features
and a `*_steps` twin that returns which step kept each trace, for the audit.

M3 and M4 need the columns added by retention.scoring.importance.score_traces.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from retention.selection.allocate import Bucket, allocate_buckets
from retention.selection.baselines import seeded_uniform, select_latency, select_random

HYBRID_MIX = {"latency": 0.50, "rarity": 0.30, "random": 0.20}
IMPORTANCE_MIX = {"importance": 0.70, "diversity": 0.20, "random": 0.10}


def hybrid_steps(features: pd.DataFrame, fraction: float, seed: int, mix: dict | None = None) -> np.ndarray:
    """M3: longest duration, then rarest edge pattern, then random; refill at random.

    Rarity here is the raw calibration count of the trace's edge fingerprint
    (fp_count), not R(t), so M3 stays a baseline that does not use the score.
    """
    m = {**HYBRID_MIX, **(mix or {})}
    u = seeded_uniform(features["trace_id"], seed)
    dur = features["max_valid_duration_ms"].to_numpy(dtype="float64")
    fp = features["fp_count"].to_numpy(dtype="float64")
    return allocate_buckets(
        features, fraction,
        buckets=[
            Bucket("latency", m["latency"], [-dur, u]),
            Bucket("rarity", m["rarity"], [fp, u]),
            Bucket("random", m["random"], [u]),
        ],
        refill=Bucket("refill", 0.0, [u]),
    )


def importance_value(features: pd.DataFrame, per_byte: bool = False) -> np.ndarray:
    """The ranking value M4 sorts by: I(t), or I(t) per logical byte when per_byte (M4B)."""
    i = features["importance_score"].to_numpy(dtype="float64")
    if not per_byte:
        return i
    return i / np.maximum(features["logical_bytes"].to_numpy(dtype="float64"), 1.0)


def diversity_rank(features: pd.DataFrame, u: np.ndarray, value: np.ndarray | None = None) -> np.ndarray:
    """Within each window and edge fingerprint, 0 for the highest-value trace, 1 for the next...

    value defaults to I(t); M4B passes I(t) per byte, so the cheapest good
    representative of a pattern goes first.
    """
    v = features["importance_score"].to_numpy(dtype="float64") if value is None else np.asarray(value, dtype="float64")
    df = pd.DataFrame({
        "w": features["window_id"].to_numpy(),
        "fp": features["edge_fingerprint"].to_numpy(),
        "neg_i": -v,
        "u": u,
    })
    df = df.sort_values(["w", "fp", "neg_i", "u"])
    df["rank"] = df.groupby(["w", "fp"]).cumcount()
    return df["rank"].sort_index().to_numpy()


def importance_steps(features: pd.DataFrame, fraction: float, seed: int, mix: dict | None = None,
                     per_byte: bool = False) -> np.ndarray:
    """M4: highest I(t) first, then a rare-pattern diversity reserve, then random; refill by I(t).

    Diversity reserve: only rare_pattern traces (fingerprint seen <= k times in
    calibration, including never). It takes one trace per fingerprint first
    (rarest fingerprint first, best I(t) within it), then a second per
    fingerprint, and so on, so the reserve spreads over distinct patterns
    instead of piling onto one.

    per_byte=True is M4B: every I(t) ordering above uses I(t) / logical_bytes
    instead, so the byte budget is not spent on a few huge traces just because
    large traces score high on structure and rarity.
    """
    m = {**IMPORTANCE_MIX, **(mix or {})}
    u = seeded_uniform(features["trace_id"], seed)
    value = importance_value(features, per_byte)
    neg_i = -value
    fp = features["fp_count"].to_numpy(dtype="float64")
    rank = diversity_rank(features, u, value)
    return allocate_buckets(
        features, fraction,
        buckets=[
            Bucket("importance", m["importance"], [neg_i, u]),
            Bucket("diversity", m["diversity"], [rank, fp, neg_i, u],
                   eligible=features["rare_pattern"].to_numpy(dtype=bool)),
            Bucket("random", m["random"], [u]),
        ],
        refill=Bucket("refill", 0.0, [neg_i, u]),
    )


def select_hybrid(features, fraction, seed, mix=None) -> np.ndarray:
    return hybrid_steps(features, fraction, seed, mix) != None


def select_importance(features, fraction, seed, mix=None) -> np.ndarray:
    return importance_steps(features, fraction, seed, mix) != None


def importance_per_byte_steps(features, fraction, seed, mix=None) -> np.ndarray:
    """M4B: M4 with every I(t) ordering replaced by I(t) per logical byte."""
    return importance_steps(features, fraction, seed, mix, per_byte=True)


def select_importance_per_byte(features, fraction, seed, mix=None) -> np.ndarray:
    return importance_per_byte_steps(features, fraction, seed, mix) != None


def _single_step(fn, name):
    def steps(features, fraction, seed, **_):
        sel = fn(features, fraction, seed)
        out = np.full(len(features), None, dtype=object)
        out[sel] = name
        return out
    return steps


# Every method as a step function: (features, fraction, seed, **params) -> step labels.
STEP_METHODS = {
    "M1": _single_step(select_random, "random"),
    "M2": _single_step(select_latency, "latency"),
    "M3": hybrid_steps,
    "M4": importance_steps,
    "M4B": importance_per_byte_steps,
}
METHODS = {
    "M1": select_random,
    "M2": select_latency,
    "M3": select_hybrid,
    "M4": select_importance,
    "M4B": select_importance_per_byte,
}
# Methods whose ranking uses I(t); the audit records importance_score only for these.
SCORING_METHODS = {"M4", "M4B"}
