"""Registry of retention methods (N1).

Same interface as the baselines (docs/retention-methods.md):
    select(features, fraction, seed, **params) -> bool array aligned to the rows of features
plus a step function per method that returns which step kept each trace
(None = dropped), for the audit's selection_step.
"""
from __future__ import annotations

import numpy as np

from retention.selection.baselines import select_latency, select_random


def _single_step(fn, name):
    def steps(features, fraction, seed, **_):
        sel = fn(features, fraction, seed)
        out = np.full(len(features), None, dtype=object)
        out[sel] = name
        return out
    return steps


# Every method as a step function: (features, fraction, seed, **params) -> step labels.
STEP_METHODS = {
    "M1": _single_step(select_random, "random"),
    "M2": _single_step(select_latency, "latency"),
}
METHODS = {
    "M1": select_random,
    "M2": select_latency,
}
# Methods whose ranking uses I(t); the audit records importance_score only for these.
SCORING_METHODS: set = set()
