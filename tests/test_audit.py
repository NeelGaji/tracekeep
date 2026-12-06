import os
import stat

import pandas as pd
import pyarrow.parquet as pq
import pytest

from retention.audit.schema import AUDIT_SCHEMA
from retention.audit.verify import AuditError, assert_complete, verify_decisions
from retention.audit.writer import read_audit, write_decisions, write_excluded_inputs
from retention.scoring.importance import score_traces
from retention.selection.base import RunConfig, make_run_id, run_method
from retention.synthetic import fit_tables, make_traces


@pytest.fixture(scope="module")
def held():
    feats, edges = make_traces(n_per_window=300, windows=(0, 1, 2))
    return score_traces(feats[feats.window_id > 0], edges, fit_tables(feats, edges))


@pytest.fixture
def decisions(held):
    rid = make_run_id({"t": 1}, "test")
    return pd.concat([run_method(held, RunConfig(m, b, s, rid))
                      for m in ("M1", "M2") for b in (0.1, 0.5) for s in (0, 1)], ignore_index=True)


def test_write_read_roundtrip_read_only(tmp_path, decisions):
    for _, g in decisions.groupby(["method", "budget", "seed"]):
        path = write_decisions(g, tmp_path)
        assert stat.S_IMODE(os.stat(path).st_mode) == 0o444
    assert pq.read_schema(path).remove_metadata().equals(AUDIT_SCHEMA)
    back = read_audit(tmp_path)
    assert len(back) == len(decisions)
    assert back.groupby(["method", "budget", "seed"]).size().nunique() == 1


def test_partition_is_write_once(tmp_path, decisions):
    g = decisions[(decisions.method == "M1") & (decisions.budget == 0.1) & (decisions.seed == 0)]
    write_decisions(g, tmp_path)
    with pytest.raises(FileExistsError):
        write_decisions(g, tmp_path)


def test_one_partition_per_write(tmp_path, decisions):
    with pytest.raises(ValueError):
        write_decisions(decisions, tmp_path)


def test_verify_passes_on_clean_run(held, decisions):
    report = assert_complete(decisions, held["trace_id"])
    assert len(report) == 8 and report["ok"].all()


def test_verify_catches_duplicate_missing_extra(held, decisions):
    dup = pd.concat([decisions, decisions.iloc[[0]]])
    with pytest.raises(AuditError):
        assert_complete(dup, held["trace_id"])
    with pytest.raises(AuditError):
        assert_complete(decisions.iloc[1:], held["trace_id"])
    extra = decisions.copy()
    extra.loc[extra.index[0], "trace_id"] = "ghost"
    r = verify_decisions(extra, held["trace_id"])
    assert r["extra"].sum() == 1 and r["missing"].sum() == 1


def test_verify_catches_over_budget(held, decisions):
    cheat = decisions.copy()
    cheat.loc[(cheat.method == "M1") & (cheat.budget == 0.1), "selected"] = True
    r = verify_decisions(cheat, held["trace_id"])
    assert (r.loc[(r.method == "M1") & (r.budget == 0.1), "over_budget_windows"] > 0).all()


def test_excluded_inputs(tmp_path):
    bad = pd.DataFrame({"traceid": ["x"], "timestamp": ["oops"], "rpcid": ["0.1"], "um": ["a"],
                        "rpctype": ["rpc"], "dm": ["b"], "interface": ["i"], "rt": ["1"],
                        "invalid_reason": ["bad_timestamp"]})
    p = write_excluded_inputs(bad, tmp_path, "r1")
    assert pq.read_table(p).num_rows == 1
