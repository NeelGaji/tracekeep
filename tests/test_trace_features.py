from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from retention.features.traces import FEATURE_COLUMNS, build_trace_features
from retention.ingest.calls import clean, read_raw

FIXTURE = str(Path(__file__).parent / "fixtures" / "calls_sample.csv")
RECORD_SCHEMA = (
    "traceid string, timestamp long, rpcid string, um string, rpctype string, "
    "dm string, interface string, rt int"
)


@pytest.fixture(scope="module")
def spark():
    s = (
        SparkSession.builder.master("local[1]")
        .appName("tracekeep-feature-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="module")
def features(spark):
    records, _ = clean(read_raw(spark, FIXTURE))
    return {r["trace_id"]: r for r in build_trace_features(records, last_window_id=1).collect()}


def test_columns_follow_contract(spark):
    records, _ = clean(read_raw(spark, FIXTURE))
    assert build_trace_features(records).columns == FEATURE_COLUMNS


def test_one_row_per_trace(features):
    assert set(features) == {"t1", "t2", "t3"}


def test_t1_features(features):
    f = features["t1"]
    assert f["earliest_ts"] == 1000 and f["window_id"] == 0
    assert f["max_valid_duration_ms"] == 25
    assert f["call_count"] == 4                  # 1 rpc + 2 mc + 1 db
    assert f["distinct_edges"] == 3              # A->B, B->C, B->D
    assert f["depth"] == 3
    assert f["max_fan_out"] == 2                 # 0.1 has children 0.1.1 and 0.1.2
    assert f["logical_bytes"] == 125
    assert f["unknown_edge_share"] == 0.0
    assert f["quality_flags"] == []
    assert len(f["edge_fingerprint"]) == 16


def test_t2_unknown_names_and_window_of_earliest_call(features):
    f = features["t2"]
    assert f["earliest_ts"] == 299999 and f["window_id"] == 0   # not window 1
    assert f["max_valid_duration_ms"] == 40
    assert f["call_count"] == 3
    assert f["distinct_edges"] == 0
    assert f["unknown_edge_share"] == 1.0
    assert set(f["quality_flags"]) == {"has_unknown_names", "no_known_edges"}
    assert f["logical_bytes"] == 86


def test_t3_slice_edge_flag(features):
    f = features["t3"]
    assert f["window_id"] == 1 and f["depth"] == 2 and f["max_fan_out"] == 1
    assert f["logical_bytes"] == 36
    assert "slice_edge" in f["quality_flags"]
    assert "slice_edge" not in features["t1"]["quality_flags"]


def test_fingerprint_depends_on_edge_set_not_order(spark):
    rows = [
        ("a", 1, "0.1", "X", "rpc", "Y", "i", 5),
        ("a", 2, "0.2", "Y", "rpc", "Z", "i", 5),
        ("b", 3, "0.1", "Y", "rpc", "Z", "i", 9),   # same edges as a, other order
        ("b", 4, "0.2", "X", "rpc", "Y", "i", 9),
        ("c", 5, "0.1", "X", "rpc", "Z", "i", 9),   # different edge set
    ]
    records = spark.createDataFrame(rows, RECORD_SCHEMA)
    fp = {r["trace_id"]: r["edge_fingerprint"] for r in build_trace_features(records).collect()}
    assert fp["a"] == fp["b"]
    assert fp["a"] != fp["c"]


def test_trace_edges_match_distinct_edges(spark):
    from retention.features.traces import build_trace_edges

    records, _ = clean(read_raw(spark, FIXTURE))
    feats = build_trace_features(records)
    trace_edges, edge_dim = build_trace_edges(records, feats)
    per_trace = {r["trace_id"]: r["n"] for r in trace_edges.groupBy("trace_id").count().withColumnRenamed("count", "n").collect()}
    expected = {r["trace_id"]: r["distinct_edges"] for r in feats.collect() if r["distinct_edges"] > 0}
    assert per_trace == expected
    assert edge_dim.count() == 3                      # A->B, B->C, B->D
    assert set(trace_edges.columns) == {"trace_id", "window_id", "edge_id"}


def test_interior_orphan_share(spark):
    rows = [
        ("g", 1, "0.1", "A", "rpc", "B", "i", 5),
        ("g", 2, "0.1.2.5", "B", "rpc", "C", "i", 5),   # parent 0.1.2 is missing
        ("g", 3, "0.1.3", "B", "rpc", "C", "i", 5),     # parent 0.1 is there
        ("ok", 1, "0.1", "A", "rpc", "B", "i", 5),
        ("ok", 2, "0.1.1", "B", "rpc", "C", "i", 5),
        ("top", 1, "0.1", "A", "rpc", "B", "i", 5),      # top-level call missing: not counted
        ("alone", 1, "0.1.1", "A", "rpc", "B", "i", 5),  # parent 0.1 is missing
    ]
    records = spark.createDataFrame(rows, RECORD_SCHEMA)
    share = {r["trace_id"]: r["interior_orphan_share"] for r in build_trace_features(records).collect()}
    assert share["g"] == pytest.approx(1 / 3)
    assert share["ok"] == 0.0
    assert share["top"] == 0.0
    assert share["alone"] == 1.0


def test_fixture_traces_have_no_interior_gaps(features):
    assert all(f["interior_orphan_share"] == 0.0 for f in features.values())
