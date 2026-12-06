import pandas as pd

TRACE_ID = "trace_id"
WINDOW_ID = "window_id"
DURATION = "max_valid_duration_ms"
PATTERN_FP = "edge_fingerprint"
TRACE_BYTES = "logical_bytes"
TS = "earliest_ts"
IS_SLOW = "is_slow"          # created by add_proxy_labels
IS_RARE = "is_rare"          # created by add_proxy_labels


def add_proxy_labels(calib, evaluation, slow_quantile=0.95, rare_max_count=5):
    """Add is_slow / is_rare to the evaluation table using ONLY calibration data.
    slow: max duration above the calibration 95th percentile.
    rare: edge pattern seen <= 5 times in calibration (unseen patterns count as rare).
    These are proxy labels, not confirmed incidents."""
    threshold = calib[DURATION].quantile(slow_quantile)
    counts = calib[PATTERN_FP].value_counts()
    out = evaluation.copy()
    out[IS_SLOW] = out[DURATION] > threshold
    out[IS_RARE] = out[PATTERN_FP].map(counts).fillna(0) <= rare_max_count
    return out


def _kept(features, selected_ids):
    return features[features[TRACE_ID].isin(set(selected_ids))]


def slow_call_recall(features, selected_ids) -> float:
    """Share of slow-call traces that were kept."""
    slow = features[features[IS_SLOW]]
    if slow.empty:
        return float("nan")
    return float(slow[TRACE_ID].isin(set(selected_ids)).mean())


def rare_pattern_coverage(features, selected_ids) -> dict:
    """Distinct rare patterns kept vs. all distinct rare patterns."""
    rare = features[features[IS_RARE]]
    total = rare[PATTERN_FP].nunique()
    kept = _kept(rare, selected_ids)[PATTERN_FP].nunique()
    return {"distinct_kept": kept, "distinct_total": total,
            "coverage": kept / total if total else float("nan")}


def logical_bytes(features, selected_ids) -> int:
    return int(_kept(features, selected_ids)[TRACE_BYTES].sum())


def storage_reduction(features, selected_ids) -> float:
    """1 - kept_bytes / all_bytes (higher = more storage saved)."""
    total = features[TRACE_BYTES].sum()
    return 1 - logical_bytes(features, selected_ids) / total if total else float("nan")


def budget_respected(features, selected_ids, budget_frac: float, tol: float = 1e-9) -> bool:
    """True if kept bytes <= budget_frac * total bytes in EVERY five-minute window."""
    all_by_w = features.groupby(WINDOW_ID)[TRACE_BYTES].sum()
    kept_by_w = _kept(features, selected_ids).groupby(WINDOW_ID)[TRACE_BYTES].sum()
    kept_by_w = kept_by_w.reindex(all_by_w.index, fill_value=0)
    return bool((kept_by_w <= budget_frac * all_by_w + tol).all())


def audit_completeness(eligible_ids, decisions: pd.DataFrame) -> pd.DataFrame:
    """Per (method, run_id): fraction of eligible traces with exactly one decision."""
    eligible = set(eligible_ids)
    rows = []
    for (method, run_id), g in decisions.groupby(["method", "run_id"]):
        counts = g[g[TRACE_ID].isin(eligible)].groupby(TRACE_ID).size()
        rows.append({
            "method": method, "run_id": run_id,
            "exactly_one_frac": (counts == 1).sum() / len(eligible) if eligible else float("nan"),
            "missing": len(eligible) - len(counts),
            "duplicated": int((counts > 1).sum()),
        })
    return pd.DataFrame(rows)


def leakage_check(calib: pd.DataFrame, evaluation: pd.DataFrame) -> bool:
    """True if calibration is strictly earlier than evaluation and shares no traces."""
    disjoint = set(calib[TRACE_ID]).isdisjoint(set(evaluation[TRACE_ID]))
    earlier = calib[TS].max() < evaluation[TS].min()
    return bool(disjoint and earlier)


def summarize(results: pd.DataFrame) -> pd.DataFrame:
    """results: one row per (method, budget, seed) plus metric columns.
    Returns mean/std across seeds for each (method, budget)."""
    metrics = [c for c in results.columns if c not in ("method", "budget", "seed")]
    return results.groupby(["method", "budget"])[metrics].agg(["mean", "std"])
