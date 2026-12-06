"""Conformance test every retention method must pass (N1). Add new methods to METHODS."""
import pandas as pd
import pytest

from retention.scoring.importance import score_traces
from retention.selection.base import RunConfig, make_run_id, run_method
from retention.selection.budget import allocation_summary
from retention.selection.methods import (
    METHODS,
    SCORING_METHODS,
    STEP_METHODS,
)
from retention.synthetic import fit_tables, make_traces

# Mirrors docs/audit-schema.md; replaced by the pyarrow schema in X3.
DECISION_COLUMNS = ["trace_id", "window_id", "schema_version", "importance_score", "reason_codes", "method",
                    "budget", "seed", "selected", "selection_step", "est_trace_bytes", "processing_time_ms", "run_id"]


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
    assert list(d.columns) == DECISION_COLUMNS
    assert len(d) == len(held) and d["trace_id"].is_unique
    assert d["importance_score"].notna().all() == (method in SCORING_METHODS)


def test_run_id_stable_and_config_sensitive():
    assert make_run_id({"a": 1, "b": 2}, "c") == make_run_id({"b": 2, "a": 1}, "c")
    assert make_run_id({"a": 1}, "c") != make_run_id({"a": 2}, "c")

