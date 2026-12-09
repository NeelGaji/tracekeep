"""Materialize retained cleaned call records and measure actual Parquet + audit bytes.

Uses the original raw slice, preprocessing rules, feature table and existing audit run.
Each partition is a separate hypothetical retention policy, not an additive storage bill.
"""
import argparse
import json
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import yaml
from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F

from retention.audit.verify import assert_complete
from retention.audit.schema import AUDIT_SCHEMA
from retention.features.traces import record_bytes
from retention.ingest.calls import RAW_COLUMNS, clean, read_raw, DEDUP_MODES


def parquet_bytes(path):
    return sum(p.stat().st_size for p in Path(path).rglob("*.parquet") if p.is_file())


def write_calls(records, dest, partitions):
    records.select(*RAW_COLUMNS).repartition(partitions, "traceid").write.mode("errorifexists").option("compression", "snappy").parquet(str(dest))
    return parquet_bytes(dest)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--raw", required=True, help="Exact raw CSV glob used for the experiment")
    p.add_argument("--features", required=True, type=Path)
    p.add_argument("--calibration", required=True, type=Path, help="Calibration directory from the same run")
    p.add_argument("--audit-run", required=True, type=Path, help="One existing run_id=... directory")
    p.add_argument("--out", required=True, type=Path, help="New directory for retained Parquet files and measurements")
    p.add_argument("--config", default="configs/base.yaml", type=Path)
    p.add_argument("--methods", nargs="+", default=["M1", "M2", "M3", "M4", "M4B"])
    p.add_argument("--seeds", nargs="+", type=int, default=[0], help="Default one seed per method/budget; use 0 1 2 for all")
    p.add_argument("--dedup-mode", choices=DEDUP_MODES, default="by_type")
    p.add_argument("--partitions", type=int, default=8)
    p.add_argument("--driver-memory", default="4g")
    args = p.parse_args()
    if args.out.exists():
        raise ValueError("Output directory must not already exist; choose a new path.")
    if not args.audit_run.name.startswith("run_id=") or not args.audit_run.is_dir():
        raise ValueError("--audit-run must be an existing run_id=... directory")
    cfg = yaml.safe_load(args.config.read_text())
    run_id = args.audit_run.name.removeprefix("run_id=")
    files = [(m, b, s, args.audit_run / f"method={m}" / f"budget={b:g}" / f"seed={s}" / "decisions.parquet")
             for m in args.methods for b in cfg["budgets"] for s in args.seeds]
    missing = [str(f) for _, _, _, f in files if not f.is_file()]
    if missing:
        raise FileNotFoundError("Missing expected audit partitions: " + ", ".join(missing))
    cal_windows = json.loads((args.calibration / "calibration.json").read_text())["window_ids"]
    spark = SparkSession.builder.master(cfg["spark"]["master"]).config("spark.driver.memory", args.driver_memory).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        feats = spark.read.parquet(str(args.features / "trace_features"))
        eligible = feats.filter(~F.col("window_id").isin(cal_windows)).select(F.col("trace_id").alias("traceid"), "logical_bytes", "window_id")
        eligible_pd = eligible.toPandas()
        if eligible_pd.empty or eligible_pd.traceid.duplicated().any():
            raise ValueError("Expected unique held-out trace IDs")
        expected = eligible_pd.set_index("traceid").logical_bytes
        expected_windows = eligible_pd.set_index("traceid").window_id
        records, _ = clean(read_raw(spark, args.raw), args.dedup_mode, cfg["window_minutes"] * 60000)
        held_records = records.join(eligible.select("traceid"), "traceid", "left_semi").persist(StorageLevel.DISK_ONLY)
        actual = held_records.groupBy("traceid").agg(F.sum(record_bytes()).alias("logical_bytes"), F.count("*").alias("records")).toPandas().set_index("traceid")
        if set(actual.index) != set(expected.index) or not actual.logical_bytes.reindex(expected.index).eq(expected).all():
            raise ValueError("Raw data or preprocessing does not match the feature table. Stop rather than report incorrect storage.")
        args.out.mkdir(parents=True)
        baseline = write_calls(held_records, args.out / "baseline_all", args.partitions)
        baseline_logical = int(expected.sum())
        excluded = args.audit_run / "excluded_inputs.parquet"
        excluded_bytes = excluded.stat().st_size if excluded.is_file() else 0
        rows = []
        for method, budget, seed, file in files:
            d = pq.ParquetFile(file).read().to_pandas()
            if not set(AUDIT_SCHEMA.names) <= set(d):
                raise ValueError(f"Incomplete audit schema in {file}")
            assert_complete(d, expected.index)
            for key, value in [("run_id", run_id), ("method", method), ("budget", budget), ("seed", seed)]:
                if not d[key].eq(value).all():
                    raise ValueError(f"Partition key mismatch: {file}, {key}")
            if not d.set_index("trace_id").est_trace_bytes.reindex(expected.index).eq(expected).all():
                raise ValueError(f"Audit logical sizes do not match feature table: {file}")
            if not d.set_index("trace_id").window_id.reindex(expected.index).eq(expected_windows).all():
                raise ValueError(f"Audit window IDs do not match feature table: {file}")
            ids = d.loc[d.selected, "trace_id"].astype(str).tolist()
            selected = spark.createDataFrame([(t,) for t in ids], "traceid string")
            kept = held_records.join(selected, "traceid", "left_semi")
            dest = args.out / f"method={method}" / f"budget={budget:g}" / f"seed={seed}"
            physical = write_calls(kept, dest, args.partitions)
            audit_bytes = file.stat().st_size
            logical = int(expected.loc[ids].sum())
            total = physical + audit_bytes + excluded_bytes
            rows.append(dict(run_id=run_id, method=method, budget=budget, seed=seed,
                             held_out_traces=len(expected), traces_kept=len(ids), records_kept=int(actual.loc[ids, "records"].sum()),
                             baseline_logical_bytes=baseline_logical, retained_logical_bytes=logical,
                             baseline_parquet_bytes=baseline, retained_parquet_bytes=physical,
                             decision_audit_bytes=audit_bytes, shared_excluded_input_bytes=excluded_bytes,
                             total_policy_bytes=total, total_physical_reduction=1-total/baseline if baseline else float("nan"),
                             audit_completeness=1.0, compression="snappy", partitions=args.partitions))
            pd.DataFrame(rows).to_csv(args.out / "storage_overhead.csv", index=False)
            print(rows[-1], flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
