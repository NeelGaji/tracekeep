"""Multi-bucket allocation shared by M3 and M4.

Each window's byte budget B is split into sub-quotas (floor(share * B)). Buckets
fill in order with the S4 fill rule (greedy_fill: skip what does not fit, keep
going), each one blocked from traces an earlier bucket already took. Whatever is
left of B at the end is refilled in `refill` order, so the window ends at the
same utilization as M1/M2.

The result records which step kept each trace (None = dropped). That label goes
into the audit record as `selection_step`.
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

from retention.selection.budget import greedy_fill, window_budgets


@dataclass
class Bucket:
    name: str
    share: float
    keys: list                 # sort keys, primary first, ascending (negate to sort descending)
    eligible: np.ndarray | None = None   # bool mask; None = every trace


def _order(keys, idx):
    # np.lexsort treats the LAST key as primary.
    return np.lexsort(tuple(np.asarray(k)[idx] for k in reversed(keys)))


def allocate_buckets(features: pd.DataFrame, fraction: float, buckets, refill: Bucket) -> np.ndarray:
    """Return an object array of step names aligned to `features` (None = not kept)."""
    total_share = sum(b.share for b in buckets)
    if total_share > 1 + 1e-9:
        raise ValueError(f"bucket shares add up to {total_share}, more than 1")

    sizes = features["logical_bytes"].to_numpy()
    budgets = window_budgets(features, fraction)
    steps = np.full(len(features), None, dtype=object)

    for window_id, idx in features.groupby("window_id").indices.items():
        budget = int(budgets[window_id])
        taken = np.zeros(len(idx), dtype=bool)
        used = 0
        for b in [*buckets, refill]:
            quota = budget - used if b is refill else int(np.floor(b.share * budget + 1e-9))
            order = _order(b.keys, idx)
            if b.eligible is not None:
                order = order[np.asarray(b.eligible)[idx][order]]
            mask, spent = greedy_fill(sizes[idx], order, quota, blocked=taken)
            taken |= mask
            used += spent
            steps[idx[mask]] = b.name
    return steps


def step_counts(features: pd.DataFrame, steps: np.ndarray) -> pd.DataFrame:
    """Traces and bytes kept by each step, per window (the per-bucket fill log)."""
    df = pd.DataFrame({
        "window_id": features["window_id"].to_numpy(),
        "step": steps,
        "bytes": features["logical_bytes"].to_numpy(),
    }).dropna(subset=["step"])
    return df.groupby(["window_id", "step"]).agg(traces=("bytes", "size"), bytes=("bytes", "sum")).reset_index()
