"""Byte budgets and the shared fill rule (S4).

Every retention method gets the same budget in each five-minute window:
    budget_bytes = floor(budget_fraction * total logical_bytes of the window)
and the same fill rule: walk the traces in priority order, keep a trace if it
fits in the remaining bytes, skip it otherwise and keep going. See
docs/retention-methods.md.
"""
from __future__ import annotations

import numpy as np
import pandas as pd


def window_budgets(features: pd.DataFrame, fraction: float) -> pd.Series:
    """Budget in logical bytes for each window_id."""
    totals = features.groupby("window_id")["logical_bytes"].sum()
    return np.floor(totals * fraction + 1e-9).astype("int64")


def greedy_fill(sizes, order, budget, blocked=None):
    """Select items in `order` (indices, best first) while they fit in `budget`.

    An item that does not fit is skipped and the walk continues, so one huge
    trace cannot block the smaller ones behind it. Items marked in `blocked`
    (already selected by an earlier step) are skipped.

    Returns (selected mask aligned to `sizes`, bytes used).
    """
    sizes_l = list(sizes)
    selected = np.zeros(len(sizes_l), dtype=bool)
    remaining = int(budget)
    if not sizes_l:
        return selected, 0
    smallest = min(sizes_l)
    blocked_l = None if blocked is None else list(blocked)
    for i in order:
        if remaining < smallest:
            break
        if blocked_l is not None and blocked_l[i]:
            continue
        s = sizes_l[i]
        if s <= remaining:
            selected[i] = True
            remaining -= s
    return selected, int(budget) - remaining


def allocate_by_window(features, priority, fraction, tiebreak=None) -> np.ndarray:
    """Apply the budget and fill rule in every window.

    priority: higher is kept first. tiebreak: lower is kept first among equal
    priorities (default: row order). Returns a boolean array aligned to `features`.
    """
    sizes = features["logical_bytes"].to_numpy()
    prio = np.asarray(priority, dtype="float64")
    tie = np.zeros(len(features)) if tiebreak is None else np.asarray(tiebreak, dtype="float64")
    budgets = window_budgets(features, fraction)

    selected = np.zeros(len(features), dtype=bool)
    for window_id, idx in features.groupby("window_id").indices.items():
        order = np.lexsort((tie[idx], -prio[idx]))
        mask, _ = greedy_fill(sizes[idx], order, budgets[window_id])
        selected[idx[mask]] = True
    return selected


def allocation_summary(features, selected, fraction) -> pd.DataFrame:
    """Per-window budget check: traces, bytes used against the budget."""
    df = features[["window_id", "logical_bytes"]].copy()
    df["selected"] = np.asarray(selected, dtype=bool)
    df["selected_bytes"] = df["logical_bytes"].where(df["selected"], 0)
    out = df.groupby("window_id").agg(
        traces=("logical_bytes", "size"),
        selected=("selected", "sum"),
        window_bytes=("logical_bytes", "sum"),
        used_bytes=("selected_bytes", "sum"),
    )
    out["budget_bytes"] = window_budgets(features, fraction)
    out["utilization"] = out["used_bytes"] / out["budget_bytes"].where(out["budget_bytes"] > 0)
    return out.reset_index()
