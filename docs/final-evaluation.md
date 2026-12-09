# Final evaluation and reproducibility

Run commands from the repository root. Python 3.10+, Java 17 for Spark, and sufficient disk space for raw data and output Parquet are recommended. Install the project with `python -m pip install -e ".[dev]"`.

## Reproduce the committed figures (no raw data or Spark needed)

```sh
python scripts/plot_results.py --input results/real_m1-m4b_v2.csv --out output/final_figures
python -m pytest src/retention/evaluation/tests/test_evaluation_metrics.py -q
python -m streamlit run dashboard/app.py
```

The dashboard uses the committed v2 CSV by default. It includes the four requested utility/retention figures and selection runtime, and accepts an actual decision-audit Parquet partition or small CSV. For the local audit explorer, use `data/sample/audit` or the directory containing `run_id=...` folders. Use only trusted local data. Run locally rather than exposing the local-file browser on a public deployment. A missing audit file is displayed as unavailable, not as synthetic evidence.

The v2 experiment uses archives 0–3, calibration window 0 (130,512 traces) and held-out windows 1–3 (395,888 traces), five methods, three logical byte budgets and three seeds. M4B was created after inspecting M4's evaluation on this slice. Treat its results as exploratory until a separate unseen slice has been tested.

## Run the ablations (requires real feature and calibration Parquet)

Use the exact feature and calibration directories from the v2 run. The default is the proposal's three M4 score variants, 27 combinations. The 70/20/10 bucket mix and calibration are fixed; only the score weights vary. This is a score-weight ablation, not a removal of the separate diversity or random buckets. For M4 and M4B together append `--methods M4 M4B` (54 combinations). Use a new audit directory because audit files are write-once.

```sh
python scripts/run_ablations.py --features data/sample/features --calibration data/sample/calibration --audit data/sample/ablation_audit --out results/ablations.csv --slice-id MSCallGraph_0-3
```

The output includes run IDs, score weights, slow recall, rare-pattern and rare-edge coverage (known calibration rare edges only), structural-anomaly and unseen-dependency recall, distinct retained patterns, storage reduction, and scoring/selection times. Undefined recall is NaN rather than zero. This reruns on the existing evaluation slice and does not constitute fresh validation of M4B.

## Materialize retained calls and measure storage

This requires the original archive CSVs, feature and calibration outputs, and the exact v2 audit directory. Replace `ACTUAL_RUN_ID` below with the existing audit run ID. Use a new output directory; the script does not overwrite existing files. It reconstructs the same validated, deduplicated call records, verifies estimated logical bytes against the feature and decision tables, and writes all observed cleaned records for each retained trace. It cannot recover events absent from the sampled dataset or discarded during preprocessing.

```sh
python scripts/measure_storage.py --raw "data/raw/MSCallGraph_*.csv" --features data/sample/features --calibration data/sample/calibration --audit-run data/sample/audit/run_id=ACTUAL_RUN_ID --out output/storage_v2
```

By default the script materializes seed 0 at each budget/method (15 policies); append `--seeds 0 1 2` for all 45, which can consume considerable disk space and time. Use the exact raw glob for archives 0–3; do not include unrelated archives. Baseline and retained datasets use the same Snappy compression and partition count. Physical bytes are the sizes of Parquet data files, not filesystem allocation, metadata directories or replicas. The excluded-input audit is shared and counted once in each hypothetical policy footprint. The physical baseline is all eligible cleaned calls without an audit, and the policy total is retained Parquet plus decision audit plus excluded-input audit. Do not sum alternative methods as if they were deployed simultaneously.

Copy the resulting `output/storage_v2/storage_overhead.csv` to `results/storage_overhead.csv` after checking it. Do not commit raw calls, retained Parquet or large audit files.

## Verify and report

```sh
python -m pytest -q
python -m pytest src/retention/evaluation/tests/test_evaluation_metrics.py -q
```

The second command is explicit because the repository pytest configuration discovers `tests/` by default, not the nested evaluation test folder. Record the Git commit, configuration and run IDs along with the actual output. The new scripts require a real-data execution by the teammate with the original files before claiming ablation or physical-storage results. A fresh-clone check is not complete merely because these instructions exist. Do not describe the local Spark core-count benchmark as a multi-node experiment.
