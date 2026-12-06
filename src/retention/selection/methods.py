"""M3 hybrid retention (N4), plus the method registry.

Same interface as the baselines (docs/retention-methods.md):
    select(features, fraction, seed, **params) -> bool array aligned to the rows of features
and a `*_steps` twin that returns which step kept each trace, for the audit.

M3 needs the fp_count column added by retention.scoring.importance.score_traces.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from retention.selection.allocate import Bucket, allocate_buckets
from retention.selection.baselines import seeded_uniform, select_latency, select_random

HYBRID_MIX = {"latency": 0.50, "rarity": 0.30, "random": 0.20}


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


def select_hybrid(features, fraction, seed, mix=None) -> np.ndarray:
    return hybrid_steps(features, fraction, seed, mix) != None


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
}
METHODS = {
    "M1": select_random,
    "M2": select_latency,
    "M3": select_hybrid,
}
# Methods whose ranking uses I(t); the audit records importance_score only for these.
SCORING_METHODS: set = set()
