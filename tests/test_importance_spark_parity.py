"""The pandas reason codes must agree with Sreesritha's Spark apply_markers (S3)."""
import pytest
from pyspark.sql import SparkSession

from retention.features.calibration import apply_markers, fit_calibration
from retention.scoring.importance import CalibrationTables, score_traces
from retention.synthetic import make_traces

COLS = ["trace_id", "window_id", "edge_fingerprint", "max_valid_duration_ms", "call_count",
        "distinct_edges", "max_fan_out", "depth", "logical_bytes"]


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("tracekeep-parity")
         .config("spark.sql.shuffle.partitions", "2").config("spark.ui.enabled", "false").getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


def test_markers_match_spark(spark, tmp_path):
    feats, edges = make_traces(n_per_window=300, windows=(0, 1, 2, 3, 4))
    sf = spark.createDataFrame(feats[COLS])
    se = spark.createDataFrame(edges)
    cal = fit_calibration(sf, se)
    cal.save(str(tmp_path / "cal"))
    tables = CalibrationTables.load(tmp_path / "cal")

    spark_m = apply_markers(sf, se, cal).select(
        "trace_id", "slow_call", "rare_pattern", "rare_edge", "unseen_dependency").toPandas()
    ours = score_traces(feats, edges, tables)
    m = ours.merge(spark_m, on="trace_id", suffixes=("", "_spark"))
    assert len(m) == len(feats)
    for c in ["slow_call", "rare_pattern", "rare_edge", "unseen_dependency"]:
        assert (m[c] == m[c + "_spark"]).all(), c
