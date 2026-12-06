"""Decision-audit writer (N3).

Layout:  <root>/run_id=<id>/method=<M>/budget=<b>/seed=<s>/decisions.parquet
Each file is checked against AUDIT_SCHEMA, written once, then made read-only
(chmod 444). Writing the same partition twice is an error, not an overwrite.
"""
from __future__ import annotations

import os
import stat
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from retention.audit.schema import AUDIT_COLUMNS, AUDIT_SCHEMA, EXCLUDED_INPUTS_SCHEMA

READ_ONLY = stat.S_IRUSR | stat.S_IRGRP | stat.S_IROTH   # 0o444


def partition_path(root, run_id, method, budget, seed) -> Path:
    return Path(root) / f"run_id={run_id}" / f"method={method}" / f"budget={budget:g}" / f"seed={seed}"


def to_table(decisions: pd.DataFrame, schema: pa.Schema = AUDIT_SCHEMA) -> pa.Table:
    missing = [c for c in schema.names if c not in decisions.columns]
    if missing:
        raise ValueError(f"decision rows are missing columns: {missing}")
    return pa.Table.from_pandas(decisions[schema.names], schema=schema, preserve_index=False)


def _write_once(table: pa.Table, path: Path) -> Path:
    if path.exists():
        raise FileExistsError(f"{path} already exists; audit files are write-once")
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    pq.write_table(table, tmp)
    os.replace(tmp, path)
    os.chmod(path, READ_ONLY)
    return path


def write_decisions(decisions: pd.DataFrame, root) -> Path:
    """Write one (run_id, method, budget, seed) partition. Returns the file path."""
    keys = decisions[["run_id", "method", "budget", "seed"]].drop_duplicates()
    if len(keys) != 1:
        raise ValueError(f"expected one run_id/method/budget/seed per call, got {len(keys)}")
    k = keys.iloc[0]
    table = to_table(decisions[AUDIT_COLUMNS])
    return _write_once(table, partition_path(root, k.run_id, k.method, float(k.budget), int(k.seed)) / "decisions.parquet")


def write_excluded_inputs(invalid_rows: pd.DataFrame, root, run_id: str) -> Path:
    df = invalid_rows.copy()
    for c in EXCLUDED_INPUTS_SCHEMA.names:
        if c not in ("invalid_reason", "run_id"):
            df[c] = df[c].astype("string") if c in df else None
    df["run_id"] = run_id
    table = to_table(df, EXCLUDED_INPUTS_SCHEMA)
    return _write_once(table, Path(root) / f"run_id={run_id}" / "excluded_inputs.parquet")


def read_audit(root, run_id: str | None = None) -> pd.DataFrame:
    """Read every decision file under root (optionally one run). Partition keys come from the files."""
    base = Path(root) / f"run_id={run_id}" if run_id else Path(root)
    files = sorted(base.rglob("decisions.parquet"))
    if not files:
        return pd.DataFrame(columns=AUDIT_COLUMNS)
    return pd.concat([pq.read_table(f, schema=AUDIT_SCHEMA).to_pandas() for f in files], ignore_index=True)
