"""Score held-out traces, run M1-M4B at every budget and seed, write the decision audit, verify it.

Example:
    python scripts/run_methods.py --features data/sample/features \
        --calibration data/sample/calibration --audit data/sample/audit --out data/sample/results.csv

Data-quality sensitivity (proposal section 2): rerun with flagged held-out traces removed, e.g.
    ... --exclude-flags slice_edge has_unknown_names --out results/quality_excl.csv
Calibration is unchanged; only the held-out set shrinks. Use a new --audit directory.

Weights, budgets, seeds and the M3/M4/M4B mixes come from the config. run_id = hash of
the config + git commit, so a rerun with the same config and code refuses to
overwrite its audit (delete the run_id directory to rerun on purpose).
"""
import argparse
import time
from pathlib import Path

import pandas as pd
import yaml

from retention.audit.schema import SCHEMA_VERSION
from retention.audit.verify import assert_complete
from retention.audit.writer import read_audit, write_decisions, write_excluded_inputs
from retention.evaluation.metrics import (
    rare_pattern_coverage,
    slow_call_recall,
    storage_reduction,
)
from retention.quality import KNOWN_FLAGS, drop_flagged
from retention.scoring.importance import CalibrationTables, score_traces
from retention.selection.allocate import step_counts
from retention.selection.base import RunConfig, make_run_id, run_method

FEATURE_COLS = ["trace_id", "window_id", "earliest_ts", "edge_fingerprint", "max_valid_duration_ms",
                "call_count", "distinct_edges", "max_fan_out", "depth", "logical_bytes"]


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--features", required=True, help="directory written by build_features.py")
    p.add_argument("--calibration", required=True, help="directory written by build_calibration.py")
    p.add_argument("--audit", required=True, help="root directory for the decision audit")
    p.add_argument("--config", default="configs/base.yaml")
    p.add_argument("--methods", nargs="+", default=["M1", "M2", "M3", "M4", "M4B"])
    p.add_argument("--out", help="optional CSV path for per-run metrics")
    p.add_argument("--exclude-flags", nargs="*", default=[], choices=KNOWN_FLAGS, metavar="FLAG",
                   help=f"drop held-out traces carrying any of these quality flags: {', '.join(KNOWN_FLAGS)}")
    args = p.parse_args()

    cfg = yaml.safe_load(Path(args.config).read_text())
    run_id = make_run_id(cfg)
    cal = CalibrationTables.load(args.calibration)
    feats_dir = Path(args.features)

    t0 = time.perf_counter()
    feats = pd.read_parquet(feats_dir / "trace_features",
                            columns=FEATURE_COLS + (["quality_flags"] if args.exclude_flags else []),
                            filters=[("window_id", "not in", cal.window_ids)])
    edges = pd.read_parquet(feats_dir / "trace_edges", columns=["trace_id", "window_id", "edge_id"],
                            filters=[("window_id", "not in", cal.window_ids)])
    if feats.empty:
        raise SystemExit("no held-out windows: every window is in the calibration set")
    n_all = len(feats)
    feats, edges, n_dropped = drop_flagged(feats, edges, args.exclude_flags)
    if args.exclude_flags:
        print(f"excluded {n_dropped:,} of {n_all:,} held-out traces ({n_dropped / n_all:.1%}) "
              f"flagged {args.exclude_flags}")
        if feats.empty:
            raise SystemExit("every held-out trace was excluded")
        feats = feats.drop(columns="quality_flags")
    held = score_traces(feats, edges, cal, weights=cfg.get("importance_weights"))
    held["is_slow"], held["is_rare"] = held["slow_call"], held["rare_pattern"]
    print(f"run_id {run_id}: {len(held):,} held-out traces in windows "
          f"{sorted(held['window_id'].unique().tolist())}, scored in {time.perf_counter() - t0:.1f}s")
    print("reason code shares:", held[["slow_call", "rare_pattern", "rare_edge", "unseen_dependency",
                                       "unusual_structure"]].mean().round(4).to_dict())

    mixes = {"M3": cfg["methods"]["hybrid"], "M4": cfg["methods"]["importance"],
             "M4B": cfg["methods"]["importance"]}
    rows = []
    for method in args.methods:
        params = {"mix": mixes[method]} if method in mixes else {}
        for budget in cfg["budgets"]:
            for seed in cfg["seeds"]:
                d = run_method(held, RunConfig(method, budget, seed, run_id, SCHEMA_VERSION, params))
                write_decisions(d, args.audit)
                kept = d.loc[d["selected"], "trace_id"]
                sel = d["selected"].to_numpy()
                rows.append({
                    "method": method, "budget": budget, "seed": seed,
                    "excluded_flags": "+".join(args.exclude_flags) or "none",
                    "traces_kept_pct": round(100 * sel.mean(), 2),
                    "storage_reduction": round(storage_reduction(held, kept), 4),
                    "slow_recall": round(slow_call_recall(held, kept), 4),
                    "rare_pattern_coverage": round(rare_pattern_coverage(held, kept)["coverage"], 4),
                    "unseen_dep_recall": round(float(held.loc[sel, "unseen_dependency"].sum()
                                                     / max(held["unseen_dependency"].sum(), 1)), 4),
                    "select_ms": round(d["processing_time_ms"].sum(), 1),
                })
                if method in mixes and seed == cfg["seeds"][0]:
                    sc = step_counts(held, d["selection_step"].to_numpy())
                    print(f"{method} @ {budget:.0%} bytes by step:",
                          sc.groupby("step")["bytes"].sum().to_dict())

    invalid = feats_dir / "invalid_rows"
    if invalid.exists():
        write_excluded_inputs(pd.read_parquet(invalid), args.audit, run_id)

    report = assert_complete(read_audit(args.audit, run_id), held["trace_id"])
    print(f"audit OK: {len(report)} partitions, every held-out trace exactly once, budgets respected")

    res = pd.DataFrame(rows)
    if args.out:
        res.to_csv(args.out, index=False)
    cols = ["traces_kept_pct", "storage_reduction", "slow_recall", "rare_pattern_coverage", "unseen_dep_recall"]
    print(res.groupby(["method", "budget"])[cols].mean().round(4).to_string())


if __name__ == "__main__":
    main()
