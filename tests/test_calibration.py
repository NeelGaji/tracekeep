import pytest
from pyspark.sql import SparkSession

from retention.features.calibration import (
    Calibration,
    apply_markers,
    calibration_window_ids,
    fit_calibration,
)

FEATURE_SCHEMA = (
    "trace_id string, window_id long, edge_fingerprint string, max_valid_duration_ms int, "
    "call_count long, distinct_edges long, max_fan_out long, depth int, logical_bytes long"
)
EDGE_SCHEMA = "trace_id string, window_id long, edge_id long"


@pytest.fixture(scope="module")
def spark():
    s = (
        SparkSession.builder.master("local[1]")
        .appName("tracekeep-calibration-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def feat(tid, win, fp, dur):
    return (tid, win, fp, dur, 10, 2, 3, 4, 1000)


@pytest.fixture(scope="module")
def data(spark):
    """Window 0 is calibration (5 windows -> first 20% = 1 window)."""
    rows, edges = [], []
    for i in range(10):                      # edge 1 + fingerprint fp_common, 8 traces
        fp = "fp_common" if i < 8 else "fp_rare"
        rows.append(feat(f"c{i}", 0, fp, i + 1))
        edges.append((f"c{i}", 0, 1 if i < 8 else 2))   # edge 2 in 2 traces
    rows += [
        feat("h1", 3, "fp_common", 5),       # common everything
        feat("h2", 3, "fp_rare", 5),         # rare edge, rare pattern
        feat("h3", 3, "fp_new", 5),          # unseen edge, unseen pattern
        feat("h4", 3, "fp_new2", 5),         # common edge + unseen edge
        feat("h5", 3, "fp_common", 5000),    # slow
        feat("far", 4, "fp_common", 10**6),  # huge outlier in held-out data
    ]
    edges += [("h1", 3, 1), ("h2", 3, 2), ("h3", 3, 3), ("h4", 3, 1), ("h4", 3, 3),
              ("h5", 3, 1), ("far", 4, 1)]
    for w in (1, 2):                         # filler traces so the slice has 5 windows
        rows.append(feat(f"f{w}", w, "fp_common", 5))
        edges.append((f"f{w}", w, 1))
    return spark.createDataFrame(rows, FEATURE_SCHEMA), spark.createDataFrame(edges, EDGE_SCHEMA)


def test_calibration_window_ids(spark):
    def ids(n):
        df = spark.createDataFrame([(i,) for i in range(n)], "window_id long")
        return calibration_window_ids(df, 0.20)
    assert ids(10) == [0, 1]
    assert ids(2) == [0]
    assert ids(1) == [0]
    assert len(ids(145)) == 29
    assert len(ids(15)) == 3


def test_fit_uses_only_calibration_windows(data):
    features, edges = data
    cal = fit_calibration(features, edges, fraction=0.20, slow_percentile=95, rare_max_count=5)
    assert cal.window_ids == [0]
    assert cal.n_traces == 10
    assert 9 <= cal.slow_call_threshold_ms <= 10          # p95 of durations 1..10
    assert cal.numeric_stats["max_valid_duration_ms"]["max"] == 10   # the 10**6 outlier is not seen
    counts = {r["edge_id"]: r["trace_count"] for r in cal.edge_counts.collect()}
    assert counts == {1: 8, 2: 2}
    fps = {r["edge_fingerprint"]: r["trace_count"] for r in cal.fingerprint_counts.collect()}
    assert fps == {"fp_common": 8, "fp_rare": 2}


def test_markers(data):
    features, edges = data
    cal = fit_calibration(features, edges)
    out = {r["trace_id"]: r for r in apply_markers(features, edges, cal).collect()}

    h1 = out["h1"]
    assert (h1["slow_call"], h1["rare_pattern"], h1["rare_edge"], h1["unseen_dependency"]) == (False,) * 4
    h2 = out["h2"]
    assert h2["rare_pattern"] and h2["rare_edge"] and not h2["unseen_dependency"]
    h3 = out["h3"]
    assert h3["rare_pattern"] and h3["unseen_dependency"] and not h3["rare_edge"]
    h4 = out["h4"]
    assert h4["unseen_dependency"] and not h4["rare_edge"]
    assert out["h5"]["slow_call"] and not out["h5"]["rare_pattern"]


def test_save_and_load_round_trip(spark, data, tmp_path):
    features, edges = data
    cal = fit_calibration(features, edges)
    cal.save(str(tmp_path / "cal"))
    back = Calibration.load(spark, str(tmp_path / "cal"))
    assert back.window_ids == cal.window_ids
    assert back.slow_call_threshold_ms == cal.slow_call_threshold_ms
    assert back.numeric_stats == cal.numeric_stats
    assert back.edge_counts.count() == cal.edge_counts.count()
    assert back.fingerprint_counts.count() == cal.fingerprint_counts.count()


def test_empty_calibration_raises(spark):
    empty = spark.createDataFrame([], FEATURE_SCHEMA)
    edges = spark.createDataFrame([], EDGE_SCHEMA)
    with pytest.raises(ValueError):
        fit_calibration(empty.filter("window_id = 0"), edges)
