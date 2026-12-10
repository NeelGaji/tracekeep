"""TraceKeep evaluation dashboard. Run: streamlit run dashboard/app.py"""
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
METRICS = {
    "slow_recall": ("Slow-call recall (%)", 100),
    "rare_pattern_coverage": ("Rare-pattern coverage (%)", 100),
    "unseen_dep_recall": ("Unseen-dependency recall (%)", 100),
    "traces_kept_pct": ("Traces retained (%)", 1),
    "select_ms": ("Selection runtime (ms)", 1),
}
LABELS = {"M1": "M1 Random", "M2": "M2 Latency-aware", "M3": "M3 Hybrid",
          "M4": "M4 Importance-aware", "M4B": "M4B Importance per byte"}
KEYS = ["method", "budget", "seed"]


def summarize(df):
    required = set(KEYS) | (set(METRICS) - {"select_ms"})
    if not required <= set(df):
        raise ValueError(f"Missing columns: {sorted(required - set(df))}")
    if df.empty or df[KEYS].isna().any().any() or df.duplicated(KEYS).any():
        raise ValueError("Expected unique method/budget/seed rows.")
    d = df.copy()
    available = {k: v for k, v in METRICS.items() if k in d}
    for key, (_, scale) in available.items():
        d[key] = pd.to_numeric(d[key], errors="raise") * scale
    result = d.groupby(["method", "budget"])[list(available)].agg(["mean", "std"])
    result.columns = [f"{key}_{stat}" for key, stat in result.columns]
    result = result.reset_index()
    result["method_label"] = result.method.map(LABELS).fillna(result.method)
    result["budget_pct"] = result.budget * 100
    return result


def audit_view():
    st.subheader("Decision audit explorer")
    st.caption("Inspect actual audit decisions, not simulated examples. Local audit files are git-ignored.")
    audit_root = st.text_input("Local audit directory", str(ROOT / "data/sample/audit"))
    files = sorted(Path(audit_root).expanduser().glob("run_id=*/method=*/budget=*/seed=*/decisions.parquet"))
    upload = st.file_uploader("Or upload one audit partition or small audit CSV", type=["parquet", "csv"])
    if upload is None and not files:
        st.info("No audit files available. Ask the data-pipeline owner for a small real audit sample or a partition.")
        return
    try:
        if upload is not None:
            source = upload.name
            if upload.name.endswith(".csv"):
                audit = pd.read_csv(upload, dtype={"trace_id": str})
            else:
                import pyarrow.parquet as pq
                audit = pq.ParquetFile(upload).read().to_pandas()
        else:
            p = st.selectbox("Audit partition", files, format_func=lambda p: str(p.relative_to(Path(audit_root).expanduser())))
            source = str(p)
            import pyarrow.parquet as pq
            audit = pq.ParquetFile(p).read().to_pandas()
        cols = ["trace_id", "selected", "reason_codes", "method", "budget", "seed", "run_id"]
        if not set(cols) <= set(audit):
            st.error(f"Missing audit columns: {sorted(set(cols) - set(audit))}")
            return
        st.caption(f"Source: {source} · {len(audit):,} decision rows loaded (may be a sample).")
        q = st.text_input("Trace ID (exact match)").strip()
        choice = st.radio("Decision", ["All", "Retained", "Discarded"], horizontal=True)
        if choice != "All":
            selected = audit.selected.astype(str).str.lower().map({"true": True, "false": False, "1": True, "0": False})
            audit = audit[selected == (choice == "Retained")]
        if q:
            audit = audit[audit.trace_id.astype(str) == q]
        show = [c for c in ["trace_id", "method", "budget", "seed", "selected", "importance_score", "reason_codes", "selection_step", "est_trace_bytes", "window_id", "run_id"] if c in audit]
        st.write(f"{len(audit):,} matching rows (showing up to 100).")
        st.dataframe(audit[show].head(100), use_container_width=True, hide_index=True)
        st.caption("Reason codes are diagnostic proxy labels, not verified security incidents. They describe trace features; selection also depends on the budget and method.")
    except Exception as exc:
        st.error(f"Could not read audit data: {exc}")


def main():
    st.set_page_config(page_title="TraceKeep", layout="wide")
    st.title("TraceKeep | Evaluation dashboard")
    st.caption("Importance-aware trace retention under equal logical byte budgets")

    streaming_file = ROOT / "results" / "Real_Streaming_Results.csv"

    if streaming_file.exists():
        r = pd.read_csv(streaming_file).iloc[0]

        with st.expander("Real-data streaming validation", expanded=True):
            st.caption(
                "Alibaba MSCallGraph | Held-out window 1 | "
                "Bounded historical replay"
            )

            a, b, c, d = st.columns(4)

            a.metric("Input traces", f"{int(r.input_traces):,}")
            b.metric("Retained traces", f"{int(r.retained_traces):,}")
            c.metric(
                "Logical storage reduction",
                f"{1-r.retained_logical_bytes/r.total_logical_bytes:.2%}"
            )
            d.metric(
                "Audit completeness",
                "100%" if str(r.audit_ok).lower() == "true"
                else "Unverified"
            )

            a, b, c, d = st.columns(4)

            a.metric(
                "Consumer throughput",
                f"{r.consumer_traces_per_s:.2f}/s"
            )
            b.metric(
                "Window-close latency",
                f"{r.window_close_to_output_s:.2f} s"
            )
            c.metric("Slow-call recall", f"{r.slow_recall:.2%}")
            d.metric(
                "Rare-pattern coverage",
                f"{r.rare_pattern_coverage:.2%}"
            )

            if r.window_close_to_output_s <= 60:
                st.success("60-second target met on this subset.")

            st.caption(
                f"{r.method} | {r.budget:.0%} logical byte budget | "
                f"{int(r.workers)} Spark worker | "
                f"Seed {int(r.seed)} | "
                f"Replay rate: {r.actual_replay_rate:.2f} traces/s"
            )

            st.caption(
                "Subset integration experiment, separate from "
                "the larger batch evaluation. Not a production "
                "streaming or multi-worker scalability benchmark."
            )

    st.divider()

    files = sorted((ROOT / "results").glob("real_m*.csv"), reverse=True)
    default = next((i for i, p in enumerate(files) if p.name == "real_m1-m4b_v2.csv"), 0)
    upload = st.sidebar.file_uploader("Upload results CSV", type="csv")
    if upload is not None:
        source, df = upload.name, pd.read_csv(upload)
    elif files:
        p = st.sidebar.selectbox("Results file", files, index=default, format_func=lambda p: p.name)
        source, df = p.name, pd.read_csv(p)
    else:
        st.error("No results CSV found. Upload a run_methods.py results file.")
        return
    try:
        summary = summarize(df)
    except ValueError as exc:
        st.error(str(exc))
        return
    available = {k: v for k, v in METRICS.items() if k in df}
    methods = sorted(df.method.unique())
    budgets = sorted(df.budget.unique())
    chosen = st.sidebar.multiselect("Methods", methods, default=methods)
    budget = st.sidebar.selectbox("Budget for summary", budgets, format_func=lambda b: f"{b:.0%}")
    st.caption(f"Source: {source} | Means and sample SD across seeds | Logical bytes, not physical storage.")
    if upload is None and source == "real_m1-m4b_v2.csv":
        a, b, c = st.columns(3)
        a.metric("Held-out traces", "395,888")
        b.metric("5-minute evaluation windows", "3")
        c.metric("Experiment combinations", str(len(df)))
        st.info("M4B was developed after inspecting M4's evaluation results; fresh-data validation is still needed.")
    if not chosen:
        st.warning("Select at least one method.")
    else:
        shown = summary[summary.method.isin(chosen)]
        result = shown[shown.budget == budget]
        st.subheader(f"Comparison at {budget:.0%} logical byte budget")
        cols = ["method_label"] + [f"{k}_mean" for k in available]
        labels = {"method_label": "Method", **{f"{k}_mean": v[0] for k, v in available.items()}}
        st.dataframe(result[cols].rename(columns=labels).round(2), use_container_width=True, hide_index=True)
        st.subheader("Performance across budgets")
        for i, (metric, (title, _)) in enumerate(available.items()):
            if i % 2 == 0:
                left, right = st.columns(2)
            target = left if i % 2 == 0 else right
            with target:
                y, err = f"{metric}_mean", f"{metric}_std"
                common = dict(data_frame=shown, x="budget_pct", y=y, color="method_label", error_y=err,
                              labels={"budget_pct": "Logical storage budget (%)", y: title, "method_label": "Method"}, title=title)
                fig = px.bar(**common, barmode="group") if metric == "traces_kept_pct" else px.line(**common, markers=True)
                fig.update_xaxes(tickmode="array", tickvals=[b*100 for b in budgets])
                if metric != "select_ms":
                    fig.update_yaxes(range=[0, 105])
                st.plotly_chart(fig, use_container_width=True)
        st.download_button("Download displayed summary", shown.to_csv(index=False), "tracekeep_summary.csv", "text/csv")
        st.caption("Selection runtime excludes Spark ingestion, scoring and audit I/O; it is not end-to-end latency.")
    st.divider()
    audit_view()


if __name__ == "__main__":
    main()
