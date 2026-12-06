"""Conformance test every retention method must pass (N1). Add new methods to METHODS."""
import pandas as pd
import pytest

from retention.audit.schema import AUDIT_COLUMNS
from retention.scoring.importance import score_traces
from retention.selection.allocate import step_counts
from retention.selection.base import RunConfig, make_run_id, run_method
from retention.selection.budget import allocation_summary
from retention.selection.methods import (
    METHODS,
    STEP_METHODS,
    hybrid_steps,
    importance_steps,
)
from retention.synthetic import fit_tables, make_traces


@pytest.fixture(scope="module")
def held():
    feats, edges = make_traces()
    cal = fit_tables(feats, edges)
    return score_traces(feats[feats.window_id > 0], edges, cal)


@pytest.mark.parametrize("method", sorted(METHODS))
@pytest.mark.parametrize("fraction", [0.10, 0.25, 0.50])
def test_budget_and_utilization(held, method, fraction):
    sel = METHODS[method](held, fraction, 0)
    assert sel.dtype == bool and len(sel) == len(held)
    summ = allocation_summary(held, sel, fraction)
    assert (summ["used_bytes"] <= summ["budget_bytes"]).all()
    assert summ["utilization"].min() >= 0.98


@pytest.mark.parametrize("method", sorted(METHODS))
def test_deterministic_and_row_order_free(held, method):
    a = METHODS[method](held, 0.25, 1)
    assert (a == METHODS[method](held, 0.25, 1)).all()
    shuffled = held.sample(frac=1, random_state=3)
    b = pd.Series(METHODS[method](shuffled.reset_index(drop=True), 0.25, 1), index=shuffled["trace_id"].to_numpy())
    assert (b.reindex(held["trace_id"]).to_numpy() == a).all()


@pytest.mark.parametrize("method", sorted(METHODS))
def test_steps_agree_with_select(held, method):
    steps = STEP_METHODS[method](held, 0.25, 2)
    assert ((steps != None) == METHODS[method](held, 0.25, 2)).all()


@pytest.mark.parametrize("method", sorted(METHODS))
def test_run_method_rows_match_audit_schema(held, method):
    rid = make_run_id({"x": 1}, commit="test")
    d = run_method(held, RunConfig(method, 0.25, 0, rid))
    assert list(d.columns) == AUDIT_COLUMNS
    assert len(d) == len(held) and d["trace_id"].is_unique
    assert d["importance_score"].notna().all() == (method in ("M4", "M4B"))


def test_run_id_stable_and_config_sensitive():
    assert make_run_id({"a": 1, "b": 2}, "c") == make_run_id({"b": 2, "a": 1}, "c")
    assert make_run_id({"a": 1}, "c") != make_run_id({"a": 2}, "c")


def test_hybrid_fills_each_bucket_then_refills(held):
    steps = hybrid_steps(held, 0.25, 0)
    log = step_counts(held, steps).pivot(index="window_id", columns="step", values="bytes").fillna(0)
    budget = (held.groupby("window_id")["logical_bytes"].sum() * 0.25)
    share = log.div(budget, axis=0)
    assert (share["latency"] > 0.47).all() and (share["latency"] <= 0.50).all()
    assert (share["rarity"] > 0.27).all() and (share["rarity"] <= 0.30).all()
    assert (share["random"] > 0.17).all() and (share["random"] <= 0.20).all()


def test_hybrid_buckets_overlap_without_double_picks():
    # The slowest traces are also the rarest: the rarity bucket must skip them, not re-pick them.
    df = pd.DataFrame({
        "trace_id": [f"t{i}" for i in range(20)], "window_id": 0, "logical_bytes": 10,
        "max_valid_duration_ms": list(range(100, 80, -1)), "fp_count": list(range(20)),
    })
    steps = hybrid_steps(df, 0.5, 0)       # budget 100 bytes = 10 traces: 5 latency, 3 rarity, 2 random
    assert (steps[:5] == "latency").all()
    assert (steps[5:8] == "rarity").all()  # next rarest after the latency picks
    assert (steps != None).sum() == 10


def test_m4_diversity_spreads_over_patterns():
    # 30 traces of one rare pattern with high I(t), 10 other rare patterns with low I(t).
    rows = [("a", 1, 0.9)] * 30 + [(f"p{i}", 0, 0.1) for i in range(10)] + [("common", 500, 0.0)] * 60
    df = pd.DataFrame(rows, columns=["edge_fingerprint", "fp_count", "importance_score"])
    df["trace_id"] = [f"t{i}" for i in range(len(df))]
    df["window_id"], df["logical_bytes"] = 0, 10
    df["rare_pattern"] = df["fp_count"] <= 5
    steps = importance_steps(df, 0.5, 0, mix={"importance": 0.2, "diversity": 0.2, "random": 0.0})
    div = df[steps == "diversity"]
    assert div["edge_fingerprint"].nunique() == len(div) == 10   # one per pattern, not 10 copies of "a"


def test_m4_keeps_at_least_the_rare_patterns_m2_keeps(held):
    rare = held["rare_pattern"].to_numpy()
    for f in (0.10, 0.25, 0.50):
        for seed in (0, 1, 2):
            m2 = held.loc[METHODS["M2"](held, f, seed) & rare, "edge_fingerprint"].nunique()
            m4 = held.loc[METHODS["M4"](held, f, seed) & rare, "edge_fingerprint"].nunique()
            assert m4 >= m2, (f, seed, m2, m4)


def size_biased_traces():
    """Big traces score high (as on real Alibaba data); each small trace has its own rare pattern."""
    big = pd.DataFrame({"edge_fingerprint": "big", "fp_count": 50, "importance_score": 0.9,
                        "logical_bytes": 1000, "rare_pattern": False}, index=range(10))
    small = pd.DataFrame({"edge_fingerprint": [f"p{i}" for i in range(100)], "fp_count": 0,
                          "importance_score": 0.6, "logical_bytes": 100, "rare_pattern": True})
    df = pd.concat([big, small], ignore_index=True)
    df["trace_id"] = [f"t{i}" for i in range(len(df))]
    df["window_id"] = 0
    return df


def test_m4b_does_not_spend_budget_on_a_few_huge_traces():
    df = size_biased_traces()                            # 20,000 bytes; 10% budget = 2,000
    m4, m4b = METHODS["M4"](df, 0.10, 0), METHODS["M4B"](df, 0.10, 0)
    assert m4b.sum() > m4.sum()
    rare = df["rare_pattern"].to_numpy()
    assert df.loc[m4b & rare, "edge_fingerprint"].nunique() > df.loc[m4 & rare, "edge_fingerprint"].nunique()


def test_m4b_equals_m4_when_all_traces_are_the_same_size(held):
    same = held.assign(logical_bytes=100)
    for seed in (0, 1):
        assert (METHODS["M4"](same, 0.25, seed) == METHODS["M4B"](same, 0.25, seed)).all()
