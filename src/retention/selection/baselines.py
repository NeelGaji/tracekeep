"""Baseline retention methods M1 (random) and M2 (latency-aware).

Method interface (proposed, see docs/retention-methods.md):
    select(features: pandas.DataFrame, fraction: float, seed: int) -> numpy bool array
`features` needs trace_id, window_id, logical_bytes and, for M2, max_valid_duration_ms.
The result is aligned to the rows of `features`.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from retention.selection.budget import allocate_by_window


def seeded_uniform(trace_ids, seed: int) -> np.ndarray:
    """Reproducible value in [0, 1) for each (seed, trace_id).

    Depends only on the pair, not on row order, so results do not change if the
    data is read or sorted differently.
    """
    keys = np.array([f"{seed}:{t}" for t in trace_ids], dtype=object)
    return pd.util.hash_array(keys).astype("float64") / 2.0**64


def select_random(features: pd.DataFrame, fraction: float, seed: int) -> np.ndarray:
    """M1: random priorities, filled per window up to the byte budget."""
    priority = seeded_uniform(features["trace_id"], seed)
    return allocate_by_window(features, priority, fraction)


def select_latency(features: pd.DataFrame, fraction: float, seed: int) -> np.ndarray:
    """M2: longest max_valid_duration_ms first. Ties are broken by the seeded random value."""
    tie = seeded_uniform(features["trace_id"], seed)
    return allocate_by_window(
        features, features["max_valid_duration_ms"].to_numpy(), fraction, tiebreak=tie
    )


METHODS = {"M1": select_random, "M2": select_latency}
