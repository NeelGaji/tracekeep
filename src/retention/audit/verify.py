"""Exactly-once audit check (N3).

For every (run_id, method, budget, seed): each eligible trace_id appears exactly
once, nothing outside the eligible set appears, and the kept bytes fit the
budget in every window. Budgets are recomputed from the audit itself
(floor(budget * window bytes)), so the check needs no other input than the
eligible trace ids.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

from retention.audit.schema import PARTITION_KEYS


def verify_decisions(decisions: pd.DataFrame, eligible_ids) -> pd.DataFrame:
    """One row per partition with counts of missing, duplicated and extra traces and over-budget windows."""
    eligible = pd.Index(pd.unique(pd.Series(list(eligible_ids), dtype="string")))
    rows = []
    for key, g in decisions.groupby(PARTITION_KEYS, sort=True):
        counts = g["trace_id"].astype("string").value_counts()
        present = counts.index
        w = g.drop_duplicates("trace_id")
        bytes_w = w.groupby("window_id")["est_trace_bytes"].sum()
        kept_w = w[w["selected"]].groupby("window_id")["est_trace_bytes"].sum().reindex(bytes_w.index, fill_value=0)
        budget_w = np.floor(bytes_w * float(key[2]) + 1e-9)
        rows.append({
            **dict(zip(PARTITION_KEYS, key)),
            "rows": len(g),
            "missing": int((~eligible.isin(present)).sum()),
            "duplicated": int((counts > 1).sum()),
            "extra": int((~present.isin(eligible)).sum()),
            "over_budget_windows": int((kept_w > budget_w).sum()),
        })
    report = pd.DataFrame(rows)
    if not report.empty:
        report["ok"] = (report[["missing", "duplicated", "extra", "over_budget_windows"]] == 0).all(axis=1)
    return report


class AuditError(AssertionError):
    pass


def assert_complete(decisions: pd.DataFrame, eligible_ids) -> pd.DataFrame:
    report = verify_decisions(decisions, eligible_ids)
    if report.empty:
        raise AuditError("no decision rows")
    bad = report[~report["ok"]]
    if len(bad):
        raise AuditError("audit invariant violated:\n" + bad.to_string(index=False))
    return report
