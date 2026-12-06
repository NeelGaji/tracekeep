"""Run M1 (random) and M2 (latency-aware) on the held-out windows and print a summary.

Example:
    python scripts/run_baselines.py --features data/sample/features --calibration data/sample/calibration

Budgets and seeds come from the config. Calibration windows are excluded, so only
held-out data is evaluated. Reports budget use and slow-call recall, where a slow
call is a trace above the calibration threshold.
"""
import argparse
import json
from pathlib import Path

import pandas as pd
import yaml

from retention.selection.baselines import METHODS
from retention.selection.budget import allocation_summary


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--features", required=True, help="directory written by build_features.py")
    p.add_argument("--calibration", required=True, help="directory written by build_calibration.py")
    p.add_argument("--config", default="configs/base.yaml")
    p.add_argument("--out", help="optional CSV path for the per-run results")
    args = p.parse_args()

    cfg = yaml.safe_load(Path(args.config).read_text())
    cal = json.loads((Path(args.calibration) / "calibration.json").read_text())

    cols = ["trace_id", "window_id", "logical_bytes", "max_valid_duration_ms"]
    df = pd.read_parquet(Path(args.features) / "trace_features", columns=cols)
    held = df[~df["window_id"].isin(cal["window_ids"])].reset_index(drop=True)
    if held.empty:
        raise SystemExit("no held-out windows: every window is in the calibration set")

    slow = held["max_valid_duration_ms"] > cal["slow_call_threshold_ms"]
    print(f"held-out windows: {sorted(held['window_id'].unique().tolist())}, "
          f"traces: {len(held):,}, slow-call traces: {int(slow.sum()):,}")

    rows = []
    for name, select in METHODS.items():
        for fraction in cfg["budgets"]:
            for seed in cfg["seeds"]:
                sel = select(held, fraction, seed)
                summ = allocation_summary(held, sel, fraction)
                rows.append({
                    "method": name,
                    "budget": fraction,
                    "seed": seed,
                    "traces_kept_pct": round(100 * sel.mean(), 2),
                    "bytes_kept_pct": round(100 * held.loc[sel, "logical_bytes"].sum() / held["logical_bytes"].sum(), 2),
                    "min_utilization": round(float(summ["utilization"].min()), 4),
                    "slow_recall": round(float((sel & slow).sum() / slow.sum()), 4),
                })
    res = pd.DataFrame(rows)
    if args.out:
        res.to_csv(args.out, index=False)
    agg = res.groupby(["method", "budget"])[
        ["traces_kept_pct", "bytes_kept_pct", "min_utilization", "slow_recall"]
    ].mean().round(4)
    print(agg.to_string())


if __name__ == "__main__":
    main()
