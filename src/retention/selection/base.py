"""Method contract, run config and run_id (N1).

One call of `run_method` = one (method, budget, seed) over the held-out traces.
It returns one decision row per trace, already in the audit schema
(retention.audit.schema.AUDIT_COLUMNS), so the audit writer only has to store it.

run_id identifies the whole experiment (config file + code version), not one
(method, budget, seed). The audit is partitioned by run_id/method/budget/seed,
and the exactly-once invariant is checked per (run_id, method, budget, seed).
"""
from __future__ import annotations

import hashlib
import json
import subprocess
import time
from dataclasses import dataclass, field

import numpy as np
import pandas as pd

from retention.selection.methods import SCORING_METHODS, STEP_METHODS


@dataclass(frozen=True)
class RunConfig:
    method: str
    budget: float
    seed: int
    run_id: str
    schema_version: str = "1.0"
    params: dict = field(default_factory=dict)   # e.g. {"mix": {...}} for M3/M4


def git_short_hash(default: str = "nogit") -> str:
    try:
        out = subprocess.run(["git", "rev-parse", "--short", "HEAD"], check=False, capture_output=True, text=True, timeout=5)
        dirty = subprocess.run(["git", "status", "--porcelain", "--untracked-files=no"],
                               check=False, capture_output=True, text=True, timeout=5).stdout.strip()
        h = out.stdout.strip()
        return (h + ("-dirty" if dirty else "")) if out.returncode == 0 and h else default
    except (OSError, subprocess.SubprocessError):
        return default


def make_run_id(config: dict, commit: str | None = None) -> str:
    """sha256 of the experiment config (canonical JSON), first 10 hex chars, plus the commit."""
    digest = hashlib.sha256(json.dumps(config, sort_keys=True, default=str).encode()).hexdigest()[:10]
    return f"{digest}-{commit or git_short_hash()}"


def run_method(features: pd.DataFrame, cfg: RunConfig) -> pd.DataFrame:
    """Run one method and return its decision rows (one per row of `features`).

    features must already be scored (score_traces) so every method's rows carry
    the same reason codes. processing_time_ms is the method's wall time divided
    evenly over the traces it decided on (selection only, not scoring).
    """
    if cfg.method not in STEP_METHODS:
        raise KeyError(f"unknown method {cfg.method!r}; known: {sorted(STEP_METHODS)}")
    start = time.perf_counter()
    steps = STEP_METHODS[cfg.method](features, cfg.budget, cfg.seed, **cfg.params)
    elapsed_ms = (time.perf_counter() - start) * 1000.0
    n = len(features)

    score = (features["importance_score"].astype("float64")
             if cfg.method in SCORING_METHODS else pd.Series(np.nan, index=features.index))
    return pd.DataFrame({
        "trace_id": features["trace_id"].astype(str).to_numpy(),
        "window_id": features["window_id"].astype("int64").to_numpy(),
        "schema_version": cfg.schema_version,
        "importance_score": score.to_numpy(),
        "reason_codes": features["reason_codes"].to_numpy(),
        "method": cfg.method,
        "budget": float(cfg.budget),
        "seed": int(cfg.seed),
        "selected": steps != None,
        "selection_step": steps,
        "est_trace_bytes": features["logical_bytes"].astype("int64").to_numpy(),
        "processing_time_ms": elapsed_ms / n if n else 0.0,
        "run_id": cfg.run_id,
    })
