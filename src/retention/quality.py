"""Drop traces by data-quality flag, to measure how data quality affects the results (proposal section 2).

Flags come from the `quality_flags` column of the trace feature table
(docs/feature-contract.md): `has_unknown_names`, `no_known_edges`, `slice_edge`.
"""
from __future__ import annotations

import pandas as pd

KNOWN_FLAGS = ("has_unknown_names", "no_known_edges", "slice_edge")


def flagged_mask(quality_flags: pd.Series, exclude: list[str] | tuple[str, ...]) -> pd.Series:
    """True for every trace that carries at least one flag in `exclude`. Null or empty flags never match."""
    unknown = set(exclude) - set(KNOWN_FLAGS)
    if unknown:
        raise ValueError(f"unknown quality flags {sorted(unknown)}; expected some of {list(KNOWN_FLAGS)}")
    drop = set(exclude)

    def hit(flags) -> bool:
        if flags is None or (isinstance(flags, float) and pd.isna(flags)):
            return False
        return bool(drop.intersection(list(flags)))

    return quality_flags.map(hit).astype(bool)


def drop_flagged(feats: pd.DataFrame, edges: pd.DataFrame, exclude) -> tuple[pd.DataFrame, pd.DataFrame, int]:
    """Remove flagged traces from the feature and edge tables. Returns (feats, edges, n_dropped)."""
    if not exclude:
        return feats, edges, 0
    mask = flagged_mask(feats["quality_flags"], exclude)
    dropped = set(feats.loc[mask, "trace_id"])
    return (feats.loc[~mask].reset_index(drop=True),
            edges.loc[~edges["trace_id"].isin(dropped)].reset_index(drop=True),
            int(mask.sum()))
