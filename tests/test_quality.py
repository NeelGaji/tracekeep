import numpy as np
import pandas as pd
import pytest

from retention.quality import drop_flagged, flagged_mask


def _tables():
    feats = pd.DataFrame({
        "trace_id": ["a", "b", "c", "d"],
        "quality_flags": [np.array([], dtype=object), np.array(["slice_edge"]),
                          ["has_unknown_names", "slice_edge"], None],
    })
    edges = pd.DataFrame({"trace_id": ["a", "b", "b", "c", "d"], "edge_id": [1, 2, 3, 4, 5]})
    return feats, edges


def test_mask_matches_any_listed_flag():
    feats, _ = _tables()
    assert flagged_mask(feats["quality_flags"], ["slice_edge"]).tolist() == [False, True, True, False]
    assert flagged_mask(feats["quality_flags"], ["has_unknown_names"]).tolist() == [False, False, True, False]


def test_drop_removes_traces_and_their_edges():
    feats, edges = _tables()
    f, e, n = drop_flagged(feats, edges, ["slice_edge"])
    assert n == 2
    assert f["trace_id"].tolist() == ["a", "d"]
    assert e["trace_id"].tolist() == ["a", "d"]


def test_no_flags_is_a_no_op():
    feats, edges = _tables()
    f, e, n = drop_flagged(feats, edges, [])
    assert n == 0 and len(f) == 4 and len(e) == 5


def test_unknown_flag_is_rejected():
    feats, _ = _tables()
    with pytest.raises(ValueError):
        flagged_mask(feats["quality_flags"], ["typo_flag"])
