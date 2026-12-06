import numpy as np
import pandas as pd
import pytest

from retention.selection.baselines import (
    METHODS,
    seeded_uniform,
    select_latency,
    select_random,
)
from retention.selection.budget import (
    allocate_by_window,
    allocation_summary,
    greedy_fill,
    window_budgets,
)


def make_features(n_per_window=2000, windows=(0, 1, 2), seed=7):
    rng = np.random.default_rng(seed)
    rows = []
    for w in windows:
        sizes = (rng.lognormal(7.5, 1.2, n_per_window)).astype(int) + 100
        durs = rng.lognormal(3, 1.5, n_per_window).astype(int)
        for i in range(n_per_window):
            rows.append((f"w{w}-t{i}", w, int(sizes[i]), int(durs[i])))
    return pd.DataFrame(rows, columns=["trace_id", "window_id", "logical_bytes", "max_valid_duration_ms"])


def test_greedy_fill_takes_what_fits():
    sel, used = greedy_fill([5, 3, 3, 2], [0, 1, 2, 3], 8)
    assert sel.tolist() == [True, True, False, False] and used == 8


def test_greedy_fill_skips_traces_that_do_not_fit_and_continues():
    sel, used = greedy_fill([10, 3, 3], [0, 1, 2], 8)
    assert sel.tolist() == [False, True, True] and used == 6


def test_greedy_fill_respects_blocked():
    sel, used = greedy_fill([2, 2, 2], [0, 1, 2], 4, blocked=[False, True, False])
    assert sel.tolist() == [True, False, True] and used == 4


def test_greedy_fill_empty_and_zero_budget():
    assert greedy_fill([], [], 10)[1] == 0
    assert greedy_fill([1, 2], [0, 1], 0)[0].tolist() == [False, False]


def test_window_budgets_are_fraction_of_window_bytes():
    f = pd.DataFrame({"window_id": [0, 0, 1], "logical_bytes": [60, 40, 200], "trace_id": list("abc")})
    assert window_budgets(f, 0.25).to_dict() == {0: 25, 1: 50}
    assert window_budgets(f, 0.10).to_dict() == {0: 10, 1: 20}


@pytest.mark.parametrize("method", ["M1", "M2"])
@pytest.mark.parametrize("fraction", [0.10, 0.25, 0.50])
def test_methods_never_exceed_the_budget_and_fill_it(method, fraction):
    f = make_features()
    sel = METHODS[method](f, fraction, 0)
    s = allocation_summary(f, sel, fraction)
    assert (s["used_bytes"] <= s["budget_bytes"]).all()
    assert (s["utilization"] > 0.98).all()      # skip-and-continue fills the window


def test_every_method_gets_the_same_budget():
    f = make_features()
    b = window_budgets(f, 0.25)
    for m in METHODS.values():
        s = allocation_summary(f, m(f, 0.25, 1), 0.25)
        assert s.set_index("window_id")["budget_bytes"].to_dict() == b.to_dict()


def test_random_is_reproducible_and_seed_dependent():
    f = make_features()
    a, b = select_random(f, 0.25, 0), select_random(f, 0.25, 0)
    c = select_random(f, 0.25, 1)
    assert (a == b).all()
    assert (a != c).any()


def test_random_does_not_depend_on_row_order():
    f = make_features()
    shuffled = f.sample(frac=1.0, random_state=3).reset_index(drop=True)
    s1 = set(f.loc[select_random(f, 0.25, 0), "trace_id"])
    s2 = set(shuffled.loc[select_random(shuffled, 0.25, 0), "trace_id"])
    assert s1 == s2


def test_seeded_uniform_range():
    u = seeded_uniform([f"t{i}" for i in range(1000)], 0)
    assert (u >= 0).all() and (u < 1).all() and 0.4 < u.mean() < 0.6


def test_latency_picks_the_longest_traces():
    f = pd.DataFrame({
        "trace_id": [f"t{i}" for i in range(5)],
        "window_id": 0,
        "logical_bytes": 100,
        "max_valid_duration_ms": [5, 900, 30, 700, 10],
    })
    sel = select_latency(f, 0.40, 0)          # budget 200 bytes = 2 traces
    assert f.loc[sel, "trace_id"].tolist() == ["t1", "t3"]


def test_latency_skips_a_huge_trace_that_does_not_fit():
    f = pd.DataFrame({
        "trace_id": ["big", "a", "b"],
        "window_id": 0,
        "logical_bytes": [1000, 100, 100],
        "max_valid_duration_ms": [999, 50, 40],
    })
    sel = select_latency(f, 0.10, 0)          # budget 120 bytes, "big" cannot fit
    assert f.loc[sel, "trace_id"].tolist() == ["a"]


def test_allocate_is_independent_per_window():
    f = pd.DataFrame({
        "trace_id": list("abcd"), "window_id": [0, 0, 1, 1],
        "logical_bytes": [100, 100, 100, 100], "max_valid_duration_ms": [1, 2, 3, 4],
    })
    sel = allocate_by_window(f, f["max_valid_duration_ms"], 0.5)
    assert f.loc[sel, "trace_id"].tolist() == ["b", "d"]
