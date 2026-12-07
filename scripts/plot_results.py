"""Generate TraceKeep evaluation figures from a run_methods.py results CSV.

Example:
    python scripts/plot_results.py --input results/real_m1-m4_v1.csv --out results/figures_v1

Figures show means and sample standard deviations across the experiment seeds.
The three recall/coverage columns are fractions; traces_kept_pct is already a percentage.
"""
import argparse
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import PercentFormatter
import numpy as np
import pandas as pd

METRICS = {
    "slow_recall": ("Slow-call recall", 100),
    "rare_pattern_coverage": ("Rare-pattern coverage", 100),
    "unseen_dep_recall": ("Unseen-dependency recall", 100),
    "traces_kept_pct": ("Traces retained", 1),
}
METHOD_LABELS = {
    "M1": "M1 Random", "M2": "M2 Latency-aware", "M3": "M3 Hybrid",
    "M4": "M4 Importance-aware", "M4B": "M4B Importance per byte",
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    df = pd.read_csv(args.input)
    keys = ["method", "budget", "seed"]
    missing = set(keys + list(METRICS)) - set(df.columns)
    if missing:
        raise ValueError(f"Missing CSV columns: {sorted(missing)}")
    if df.empty or df[keys].isna().any().any() or df.duplicated(keys).any():
        raise ValueError("Expected one row per method, budget and seed.")
    methods = sorted(df["method"].unique())
    budgets = sorted(df["budget"].unique())
    for method in methods:
        for budget in budgets:
            seeds = set(df.loc[(df.method == method) & (df.budget == budget), "seed"])
            if seeds != {0, 1, 2}:
                raise ValueError(f"Expected seeds 0, 1, 2 for {method}, budget {budget}.")
    if len(budgets) != 3 or not np.allclose(budgets, [0.10, 0.25, 0.50]):
        raise ValueError("Expected budgets 10%, 25%, 50%.")
    summary = df.groupby(["method", "budget"])[list(METRICS)].agg(["mean", "std"])
    args.out.mkdir(parents=True, exist_ok=True)
    flat = summary.copy()
    flat.columns = [f"{metric}_{stat}" for metric, stat in flat.columns]
    flat.to_csv(args.out / "summary.csv")
    x = np.asarray(budgets) * 100
    for metric, (title, scale) in METRICS.items():
        fig, ax = plt.subplots(figsize=(9, 5.4))
        for i, method in enumerate(methods):
            stats = summary.loc[method, metric].reindex(budgets)
            mean = stats["mean"] * scale
            std = stats["std"] * scale
            label = METHOD_LABELS.get(method, method)
            if metric == "traces_kept_pct":
                width = 11 / len(methods)
                offset = (i - (len(methods) - 1) / 2) * width
                ax.bar(x + offset, mean, width=width, yerr=std,
                       capsize=3, label=label)
            else:
                ax.errorbar(x, mean, yerr=std, marker="o", linewidth=2,
                            markersize=5, capsize=4, label=label,
                            linestyle=["-", "--", "-.", ":", "-"][i % 5])
        ax.set_title(f"{title} vs. storage budget", fontsize=15, pad=12)
        ax.set_xlabel("Logical storage budget")
        ax.set_ylabel(title)
        ax.set_xticks(x, [f"{b:g}%" for b in x])
        ax.yaxis.set_major_formatter(PercentFormatter(xmax=100))
        ax.set_ylim(0, 105)
        ax.grid(axis="y", alpha=0.25)
        ax.set_axisbelow(True)
        ax.legend(loc="upper left", bbox_to_anchor=(1.01, 1), frameon=False)
        fig.text(0.12, 0.025, f"Source: {args.input.name} | Mean ± SD across seeds 0, 1, 2",
                 fontsize=9)
        fig.tight_layout(rect=(0, 0.06, 1, 1))
        fig.savefig(args.out / f"{metric}.png", dpi=240, bbox_inches="tight")
        plt.close(fig)
    print(f"Saved four figures and summary.csv to {args.out}")


if __name__ == "__main__":
    main()
