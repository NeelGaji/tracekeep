"""Compare latency-only, rarity-only and full importance weights on fixed held-out data."""
import argparse
import time
from pathlib import Path

import pandas as pd
import yaml

from retention.audit.schema import SCHEMA_VERSION
from retention.audit.verify import assert_complete
from retention.audit.writer import write_decisions, write_excluded_inputs
from retention.evaluation.metrics import rare_pattern_coverage, slow_call_recall, storage_reduction
from retention.scoring.importance import CalibrationTables, score_traces
from retention.selection.base import RunConfig, make_run_id, run_method

WEIGHTS = {
    "latency_only": {"latency": 1.0, "rarity": 0.0, "structure": 0.0},
    "rarity_only": {"latency": 0.0, "rarity": 1.0, "structure": 0.0},
    "full": {"latency": 0.45, "rarity": 0.35, "structure": 0.20},
}


def recall(held, selected, column):
    mask = held[column].astype(bool)
    return float(selected[mask.to_numpy()].mean()) if mask.any() else float("nan")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--features", required=True, type=Path)
    p.add_argument("--calibration", required=True, type=Path)
    p.add_argument("--audit", required=True, type=Path, help="Use a new audit directory for ablations")
    p.add_argument("--out", required=True, type=Path)
    p.add_argument("--config", default="configs/base.yaml", type=Path)
    p.add_argument("--methods", nargs="+", choices=["M4", "M4B"], default=["M4"])
    p.add_argument("--slice-id", required=True, help="Actual input archive identifier, e.g. MSCallGraph_0-3")
    args = p.parse_args()
    cfg = yaml.safe_load(args.config.read_text())
    cfg["dataset"]["slice_id"] = args.slice_id
    cal = CalibrationTables.load(args.calibration)
    filters = [("window_id", "not in", cal.window_ids)]
    feats = pd.read_parquet(args.features / "trace_features", filters=filters)
    edges = pd.read_parquet(args.features / "trace_edges", filters=filters)
    if feats.empty or feats.trace_id.duplicated().any():
        raise ValueError("Expected nonempty, unique held-out traces")
    rare_edges = set(cal.edge_counts.loc[cal.edge_counts.trace_count.between(1, cal.rare_max_count), "edge_id"])
    rare_edges_in_eval = edges[edges.edge_id.isin(rare_edges)]
    rare_total = rare_edges_in_eval.edge_id.nunique()
    rows = []
    for name, weights in WEIGHTS.items():
        variant_cfg = {**cfg, "importance_weights": weights, "experiment": "ablation", "variant": name}
        run_id = make_run_id(variant_cfg)
        start = time.perf_counter()
        held = score_traces(feats, edges, cal, weights=weights)
        scoring_ms = (time.perf_counter() - start) * 1000
        held["is_slow"], held["is_rare"] = held.slow_call, held.rare_pattern
        invalid = args.features / "invalid_rows"
        if invalid.exists():
            write_excluded_inputs(pd.read_parquet(invalid), args.audit, run_id)
        for method in args.methods:
            for budget in cfg["budgets"]:
                for seed in cfg["seeds"]:
                    d = run_method(held, RunConfig(method, budget, seed, run_id, SCHEMA_VERSION,
                                                   {"mix": cfg["methods"]["importance"]}))
                    assert_complete(d, held.trace_id)
                    write_decisions(d, args.audit)
                    kept = d.loc[d.selected, "trace_id"]
                    mask = d.selected.to_numpy()
                    rare_kept = rare_edges_in_eval.loc[rare_edges_in_eval.trace_id.isin(kept), "edge_id"].nunique()
                    rows.append(dict(run_id=run_id, variant=name, method=method, budget=budget, seed=seed,
                                     latency_weight=weights["latency"], rarity_weight=weights["rarity"], structure_weight=weights["structure"],
                                     held_out_traces=len(held), held_out_windows=held.window_id.nunique(),
                                     traces_kept_pct=100 * mask.mean(), storage_reduction=storage_reduction(held, kept),
                                     slow_recall=slow_call_recall(held, kept), rare_pattern_coverage=rare_pattern_coverage(held, kept)["coverage"],
                                     rare_edge_coverage=rare_kept / rare_total if rare_total else float("nan"),
                                     structural_anomaly_recall=recall(held, mask, "unusual_structure"),
                                     unseen_dep_recall=recall(held, mask, "unseen_dependency"),
                                     pattern_diversity=held.loc[mask, "edge_fingerprint"].nunique(),
                                     audit_ok=True, scoring_ms=scoring_ms, select_ms=d.processing_time_ms.sum()))
                    print(name, method, budget, seed, "audit OK", flush=True)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows).to_csv(args.out, index=False)
    print(f"Wrote {len(rows)} combinations to {args.out}")


if __name__ == "__main__":
    main()
