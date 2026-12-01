from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from retention.ingest.calls import (
    RAW_COLUMNS,
    clean,
    collapse_calls,
    dedup,
    quality_summary,
    read_raw,
    validate,
)

FIXTURE = str(Path(__file__).parent / "fixtures" / "calls_sample.csv")


@pytest.fixture(scope="module")
def spark():
    s = (
        SparkSession.builder.master("local[1]")
        .appName("tracekeep-ingest-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="module")
def raw(spark):
    return read_raw(spark, FIXTURE)


def test_read_drops_index_column(raw):
    assert raw.columns == RAW_COLUMNS
    assert raw.count() == 14


def test_validate_splits_invalid_rows(raw):
    valid, invalid = validate(raw)
    assert valid.count() == 10
    assert invalid.count() == 4
    reasons = {r["invalid_reason"] for r in invalid.collect()}
    assert reasons == {"missing_traceid", "missing_rpcid", "bad_timestamp", "bad_rt"}
    types = dict(valid.dtypes)
    assert types["timestamp"] == "bigint"
    assert types["rt"] == "int"


def test_dedup_by_type_keeps_repeated_mc_rows(raw):
    valid, _ = validate(raw)
    out = dedup(valid, "by_type")
    assert out.count() == 9
    assert out.filter("rpctype = 'mc'").count() == 2
    assert out.filter("rpctype = 'rpc' and traceid = 't1'").count() == 2


def test_dedup_modes(raw):
    valid, _ = validate(raw)
    assert dedup(valid, "all").count() == 8
    assert dedup(valid, "none").count() == 10
    with pytest.raises(ValueError):
        dedup(valid, "nope")


def test_unknown_names_become_null_and_flagged(raw):
    records, _ = clean(raw)
    rows = {(r["traceid"], r["rpcid"]): r for r in records.collect() if r["traceid"] == "t2"}
    http = rows[("t2", "0.1")]
    assert http["dm"] is None and http["dm_unknown"] is True and http["um_unknown"] is False
    qmark = rows[("t2", "0.1.1")]
    assert qmark["um"] is None and qmark["um_unknown"] is True
    empty = rows[("t2", "0.1.2")]
    assert empty["um"] is None and empty["um_unknown"] is True and empty["dm"] == "B"


def test_window_id_follows_timestamp(raw):
    records, _ = clean(raw)
    win = {(r["traceid"], r["rpcid"]): r["window_id"] for r in records.collect()}
    assert win[("t2", "0.1")] == 0      # timestamp 299999
    assert win[("t2", "0.1.1")] == 1    # timestamp 300000


def test_collapse_calls_on_fixture(raw):
    records, _ = clean(raw)
    calls = {(r["traceid"], r["rpcid"]): r for r in collapse_calls(records).collect()}
    rpc = calls[("t1", "0.1")]            # one +25 row, one -20 row (dup removed)
    assert rpc["n_records"] == 2 and rpc["n_calls"] == 1 and rpc["max_abs_rt"] == 25
    mc = calls[("t1", "0.1.1")]           # two identical mc rows are two calls
    assert mc["n_calls"] == 2
    zero_rpc = calls[("t2", "0.1.2")]     # single rt=0 row on a paired type
    assert zero_rpc["n_calls"] == 1 and zero_rpc["max_abs_rt"] == 0


@pytest.mark.parametrize(
    "rts, expected",
    [([5, -4], 1), ([5, 6], 2), ([-3, -3, -3], 3), ([0, 0], 1), ([0, 0, 0], 2), ([7, 0], 1)],
)
def test_collapse_paired_call_counts(spark, rts, expected):
    rows = [("t", "0.1", "A", "B", "rpc", 10, rt) for rt in rts]
    df = spark.createDataFrame(
        rows, "traceid string, rpcid string, um string, dm string, rpctype string, timestamp long, rt int"
    )
    assert collapse_calls(df).first()["n_calls"] == expected


def test_quality_summary(raw):
    records, invalid = clean(raw)
    s = quality_summary(raw, invalid, records)
    assert s["raw_rows"] == 14
    assert s["invalid_rows"] == 4
    assert s["removed_by_dedup"] == 1
    assert s["clean_records"] == 9
    assert s["traces"] == 3
    assert s["invalid_by_reason"]["bad_rt"] == 1
