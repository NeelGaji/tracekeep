import numpy as np
import pandas as pd
import pytest

from retention.scoring.importance import (
    REASON_CODES,
    CalibrationTables,
    count_rarity,
    log_scaled,
    score_traces,
)
from retention.synthetic import fit_tables, make_traces


def tiny_cal():
    stats = {c: {"p50": 10, "p90": 50, "p95": 80, "p99": 100, "max": 200}
             for c in ["max_valid_duration_ms", "call_count", "max_fan_out", "depth", "distinct_edges", "logical_bytes"]}
    return CalibrationTables(
        slow_call_threshold_ms=80, rare_max_count=5, n_traces=1000, numeric_stats=stats, window_ids=[0],
        edge_counts=pd.DataFrame({"edge_id": [1, 2], "trace_count": [900, 3]}),
        fingerprint_counts=pd.DataFrame({"edge_fingerprint": ["fpA", "fpB"], "trace_count": [900, 2]}),
    )


def trace(tid, fp="fpA", dur=10, calls=10, fan=10, depth=10, edges=10):
    return {"trace_id": tid, "window_id": 1, "edge_fingerprint": fp, "max_valid_duration_ms": dur,
            "call_count": calls, "max_fan_out": fan, "depth": depth, "distinct_edges": edges, "logical_bytes": 100}


@pytest.fixture
def scored():
    feats = pd.DataFrame([
        trace("plain"),
        trace("slow", dur=500),
        trace("rare_fp", fp="fpB"),
        trace("new_fp", fp="fpZ"),
        trace("wide", fan=1000),
        trace("no_edges", fp="fpA"),
    ])
    edges = pd.DataFrame({"trace_id": ["plain", "slow", "rare_fp", "new_fp", "new_fp", "wide"],
                          "edge_id": [1, 1, 2, 1, 99, 1]})
    return score_traces(feats, edges, tiny_cal()).set_index("trace_id")


def test_log_scaled_bounds():
    v = log_scaled([0, 10, 100, 10**9], 10, 100)
    assert v.tolist() == [0.0, 0.0, 1.0, 1.0]
    assert log_scaled([5, 50], 10, 10).tolist() == [0.0, 1.0]   # flat calibration feature


def test_count_rarity():
    r = count_rarity([0, 1, 1000, 10**6], 1000)
    assert r[0] == 1.0 and 0 < r[1] < 1 and r[2] == 0.0 and r[3] == 0.0


def test_reason_codes(scored):
    assert scored.loc["plain", "reason_codes"] == []
    assert scored.loc["slow", "reason_codes"] == ["slow_call"]
    assert scored.loc["rare_fp", "reason_codes"] == ["rare_pattern", "rare_edge"]
    assert scored.loc["new_fp", "reason_codes"] == ["rare_pattern", "unseen_dependency"]
    assert scored.loc["wide", "reason_codes"] == ["unusual_structure"]
    assert scored.loc["no_edges", "reason_codes"] == []


def test_components_bounded_and_ordered(scored):
    for c in ["L_latency", "R_rarity", "A_structure", "importance_score"]:
        assert scored[c].between(0, 1).all(), c
    i = scored["importance_score"]
    assert i["slow"] > i["plain"] and i["rare_fp"] > i["plain"] and i["wide"] > i["plain"]
    assert i["new_fp"] > i["rare_fp"]          # never seen beats seen twice
    assert scored.loc["no_edges", "R_rarity"] < scored.loc["plain", "R_rarity"] + 1e-12


def test_weights_override_for_ablation(scored):
    feats = scored.reset_index()[["trace_id", "window_id", "edge_fingerprint", "max_valid_duration_ms",
                                  "call_count", "max_fan_out", "depth", "distinct_edges", "logical_bytes"]]
    edges = pd.DataFrame({"trace_id": ["plain"], "edge_id": [1]})
    lat = score_traces(feats, edges, tiny_cal(), weights={"latency": 1, "rarity": 0, "structure": 0})
    assert np.allclose(lat["importance_score"], lat["L_latency"])


def test_held_out_data_cannot_move_the_score():
    feats, edges = make_traces(n_per_window=400, windows=(0, 1, 2))
    cal = fit_tables(feats, edges)
    held = feats[feats.window_id > 0]
    base = score_traces(held, edges, cal)
    # Blow up one held-out trace; every other trace's score must not change.
    held2 = held.copy()
    held2.loc[held2.index[0], ["max_valid_duration_ms", "call_count"]] = [10**8, 10**6]
    again = score_traces(held2, edges, cal)
    assert np.allclose(base["importance_score"].iloc[1:], again["importance_score"].iloc[1:])
    assert again["importance_score"].iloc[0] >= base["importance_score"].iloc[0]


def test_every_reason_code_is_known():
    feats, edges = make_traces(n_per_window=400, windows=(0, 1))
    s = score_traces(feats[feats.window_id == 1], edges, fit_tables(feats, edges))
    seen = {c for codes in s["reason_codes"] for c in codes}
    assert seen <= set(REASON_CODES)
    assert {"slow_call", "rare_pattern", "unseen_dependency"} <= seen
