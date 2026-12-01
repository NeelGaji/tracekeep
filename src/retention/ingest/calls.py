"""Raw MS_CallGraph ingestion: validation, dedup, name cleanup, call collapse.

The rules implemented here are written up in docs/ingest-rules.md.
Keep the two in sync.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

RAW_COLUMNS = ["traceid", "timestamp", "rpcid", "um", "rpctype", "dm", "interface", "rt"]

# Call types logged on both sides of the call: the sign of rt tells the side.
# mc, db, userDefined (and anything else) are logged once.
PAIRED_TYPES = ("rpc", "http", "mq")

UNKNOWN_NAME = "(?)"
DEFAULT_WINDOW_MS = 5 * 60 * 1000
DEDUP_MODES = ("by_type", "all", "none")


def read_raw(spark: SparkSession, path: str) -> DataFrame:
    """Read one or more MSCallGraph CSV files as strings.

    The files have an unnamed index column in front, so columns are picked
    by name and the index column is dropped.
    """
    return spark.read.csv(path, header=True).select(*RAW_COLUMNS)


def validate(raw: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split raw rows into (valid, invalid).

    valid has typed columns (timestamp long, rt int). invalid keeps the raw
    strings plus an invalid_reason column.
    """
    typed = (
        raw.withColumn("timestamp_n", F.expr("try_cast(`timestamp` as bigint)"))
        .withColumn("rt_n", F.expr("try_cast(`rt` as int)"))
    )
    reason = (
        F.when(F.col("traceid").isNull(), "missing_traceid")
        .when(F.col("rpcid").isNull(), "missing_rpcid")
        .when(F.col("timestamp_n").isNull(), "bad_timestamp")
        .when(F.col("rt_n").isNull(), "bad_rt")
    )
    flagged = typed.withColumn("invalid_reason", reason)

    invalid = flagged.filter(F.col("invalid_reason").isNotNull()).select(
        *RAW_COLUMNS, "invalid_reason"
    )
    valid = (
        flagged.filter(F.col("invalid_reason").isNull())
        .drop("timestamp", "rt", "invalid_reason")
        .withColumnRenamed("timestamp_n", "timestamp")
        .withColumnRenamed("rt_n", "rt")
        .select(*RAW_COLUMNS)
    )
    return valid, invalid


def _is_paired() -> F.Column:
    return F.coalesce(F.col("rpctype").isin(*PAIRED_TYPES), F.lit(False))


def dedup(df: DataFrame, mode: str = "by_type") -> DataFrame:
    """Drop exact duplicate rows.

    by_type: only for rpc/http/mq. Repeated identical mc/db/userDefined rows
             are kept, they look like real repeated calls.
    all:     for every call type.
    none:    no dedup.
    """
    if mode == "none":
        return df
    if mode == "all":
        return df.dropDuplicates()
    if mode == "by_type":
        paired = _is_paired()
        return df.filter(paired).dropDuplicates().unionByName(df.filter(~paired))
    raise ValueError(f"dedup mode must be one of {DEDUP_MODES}, got {mode!r}")


def mark_unknown_names(df: DataFrame) -> DataFrame:
    """Set um/dm to null when unknown ('(?)' or empty) and add um_unknown/dm_unknown."""
    for c in ("um", "dm"):
        unknown = F.col(c).isNull() | (F.col(c) == UNKNOWN_NAME)
        df = df.withColumn(c + "_unknown", unknown).withColumn(
            c, F.when(unknown, F.lit(None)).otherwise(F.col(c))
        )
    return df


def add_window(df: DataFrame, window_ms: int = DEFAULT_WINDOW_MS) -> DataFrame:
    """window_id = timestamp // window_ms. With 5-minute windows this is also
    the number of the MSCallGraph archive the row came from."""
    return df.withColumn(
        "window_id", F.floor(F.col("timestamp") / F.lit(window_ms)).cast("long")
    )


def clean(
    raw: DataFrame,
    dedup_mode: str = "by_type",
    window_ms: int = DEFAULT_WINDOW_MS,
) -> tuple[DataFrame, DataFrame]:
    """Full S1 pipeline. Returns (records, invalid)."""
    valid, invalid = validate(raw)
    records = add_window(mark_unknown_names(dedup(valid, dedup_mode)), window_ms)
    return records, invalid


def collapse_calls(records: DataFrame) -> DataFrame:
    """One row per (traceid, rpcid, um, dm, rpctype) with an estimated call count.

    Single-sided types: n_calls = number of rows.
    rpc/http/mq: n_calls = max(rows with rt>0, rows with rt<0, ceil(rows with rt=0 / 2)),
    i.e. the busier side of the pair. Unknown names stay null.
    """
    g = records.groupBy("traceid", "rpcid", "um", "dm", "rpctype").agg(
        F.count("*").alias("n_records"),
        F.sum((F.col("rt") > 0).cast("long")).alias("pos"),
        F.sum((F.col("rt") < 0).cast("long")).alias("neg"),
        F.sum((F.col("rt") == 0).cast("long")).alias("zero"),
        F.min("timestamp").alias("first_ts"),
        F.max(F.abs(F.col("rt"))).alias("max_abs_rt"),
    )
    paired_calls = F.greatest(
        F.col("pos"), F.col("neg"), F.ceil(F.col("zero") / F.lit(2)).cast("long")
    )
    n_calls = F.when(_is_paired(), paired_calls).otherwise(F.col("n_records"))
    return g.withColumn("n_calls", n_calls).drop("pos", "neg", "zero")


def quality_summary(raw: DataFrame, invalid: DataFrame, records: DataFrame) -> dict:
    """Row counts for the data-quality report. Runs several Spark jobs."""
    n_raw = raw.count()
    n_invalid = invalid.count()
    by_reason = {
        r["invalid_reason"]: r["count"]
        for r in invalid.groupBy("invalid_reason").count().collect()
    }
    agg = records.agg(
        F.count("*").alias("n_records"),
        F.countDistinct("traceid").alias("n_traces"),
        F.sum(F.col("um_unknown").cast("long")).alias("um_unknown"),
        F.sum(F.col("dm_unknown").cast("long")).alias("dm_unknown"),
    ).first()
    return {
        "raw_rows": n_raw,
        "invalid_rows": n_invalid,
        "invalid_by_reason": by_reason,
        "removed_by_dedup": n_raw - n_invalid - agg["n_records"],
        "clean_records": agg["n_records"],
        "traces": agg["n_traces"],
        "um_unknown": agg["um_unknown"] or 0,
        "dm_unknown": agg["dm_unknown"] or 0,
    }
