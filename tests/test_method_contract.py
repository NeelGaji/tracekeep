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
    SCORING_METHODS,
    STEP_METHODS,
    hybrid_steps,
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
    assert d["importance_score"].notna().all() == (method in SCORING_METHODS)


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
