import pandas as pd
import pytest
from retention.evaluation.metrics import (
    slow_call_recall, rare_pattern_coverage, storage_reduction,
    budget_respected, audit_completeness, leakage_check, add_proxy_labels,
)


@pytest.fixture
def feats():
    return pd.DataFrame({
        "trace_id": ["a", "b", "c", "d"],
        "window_id": [0, 0, 1, 1],
        "is_slow": [True, True, False, False],
        "is_rare": [False, True, True, False],
        "edge_fingerprint": ["p1", "p2", "p3", "p1"],
        "logical_bytes": [100, 100, 100, 100],
        "earliest_ts": [1, 2, 3, 4],
    })


def test_slow_recall(feats):
    assert slow_call_recall(feats, ["a"]) == 0.5


def test_rare_coverage(feats):
    r = rare_pattern_coverage(feats, ["b"])
    assert r["distinct_kept"] == 1 and r["distinct_total"] == 2


def test_storage(feats):
    assert storage_reduction(feats, ["a"]) == 0.75


def test_budget(feats):
    assert budget_respected(feats, ["a", "c"], 0.5)
    assert not budget_respected(feats, ["a", "b"], 0.5)


def test_audit(feats):
    dec = pd.DataFrame({
        "trace_id": ["a", "b", "b", "c"],
        "method": "M1",
        "run_id": 1,
        "budget": 0.1,
        "seed": 0,
        "selected": True,
    })
    out = audit_completeness(feats["trace_id"], dec).iloc[0]
    assert out["missing"] == 1
    assert out["duplicated"] == 1
    assert not out["ok"]


def test_audit_multiple_partitions(feats):
    ids = feats["trace_id"].tolist()
    dec = pd.DataFrame([
        {"trace_id": t, "method": "M1", "run_id": 1,
         "budget": b, "seed": s}
        for b in (0.1, 0.25, 0.5)
        for s in (0, 1, 2)
        for t in ids
    ])

    out = audit_completeness(ids, dec)
    assert len(out) == 9
    assert out["ok"].all()
    assert (out["exactly_one_frac"] == 1).all()

    dec.loc[0, "trace_id"] = "ghost"
    out = audit_completeness(ids, dec)
    assert out["missing"].sum() == 1
    assert out["extra"].sum() == 1
    assert out["ok"].sum() == 8


def test_leakage(feats):
    assert leakage_check(feats.iloc[:2], feats.iloc[2:])
    assert not leakage_check(feats.iloc[:3], feats.iloc[2:])


def test_proxy_labels():
    calib = pd.DataFrame({"trace_id": range(100), "max_valid_duration_ms": range(100),
                          "edge_fingerprint": ["common"] * 99 + ["rare"]})
    ev = pd.DataFrame({"trace_id": ["x", "y", "z"], "max_valid_duration_ms": [10, 500, 10],
                       "edge_fingerprint": ["common", "common", "new"]})
    out = add_proxy_labels(calib, ev)
    assert list(out["is_slow"]) == [False, True, False]
    assert list(out["is_rare"]) == [False, False, True]
