"""LLMLens dashboard (phase 4). Run with: streamlit run dashboard.py

Layout only. Every number comes from llmlens/dashboard_data.py, which the tests check against SQL.
"""

from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

from llmlens import dashboard_data as dd

st.set_page_config(page_title="LLMLens", layout="wide")
st.title("LLMLens")
st.warning("**Synthetic data.** Model names, prices, traffic and incidents are invented by a seeded generator. "
           "No real LLM calls are shown.", icon="⚠️")


def stop_with(message: str) -> None:
    st.info(message)
    st.stop()


# ---------------------------------------------------------------- 1. filters

root = dd.data_root()
datasets = dd.available_datasets(root)
if not datasets:
    stop_with(f"No dataset with a database found under `{root}/`. Run `python -m llmlens generate`, "
              "`ingest`, `transform` and `detect` first (see the README).")

with st.sidebar:
    st.header("Filters")
    data_dir = st.selectbox("Dataset", datasets, format_func=lambda p: str(p.relative_to(root)))
    st.caption(dd.engine_label(data_dir))
    try:
        lo, hi = dd.date_bounds(data_dir)
        all_models = dd.models(data_dir)
    except dd.DashboardDataError as exc:
        stop_with(str(exc))
    picked = st.date_input("Dates (UTC)", value=(lo, hi), min_value=lo, max_value=hi)
    chosen = st.multiselect("Models", all_models, default=all_models)

# While the user is picking a range, the date widget briefly returns only one date (or none).
if isinstance(picked, (tuple, list)):
    start, end = (picked[0], picked[-1]) if picked else (lo, hi)
else:
    start = end = picked

if not chosen:
    stop_with("No model selected. Pick at least one model in the sidebar.")

try:
    head = dd.headline(data_dir, start, end, chosen)
    hours = dd.hourly(data_dir, start, end, chosen)
    flagged = dd.anomalies(data_dir, start, end, chosen)
    quality = dd.data_quality(data_dir)
except dd.DashboardDataError as exc:
    stop_with(str(exc))

if head["calls"] == 0:
    stop_with("No calls for these filters. Widen the date range or pick other models.")

# ---------------------------------------------------------------- 2. headline numbers

st.subheader(f"{start} to {end}, {len(chosen)} model(s)")
c1, c2, c3, c4 = st.columns(4)
c1.metric("Total cost", f"${head['total_cost_usd']:,.2f}")
c2.metric("Calls", f"{head['calls']:,}")
c3.metric("Error rate", "-" if head["error_rate"] is None else f"{head['error_rate']:.2%}")
c4.metric("p95 latency (ok calls)", "-" if head["p95_latency_ms"] is None else f"{head['p95_latency_ms']:,.0f} ms",
          help="Calculated from the individual calls, not by averaging hourly p95 values.")

# ---------------------------------------------------------------- 3. charts


def metric_chart(title: str, column: str, baseline: str, kind: str) -> alt.LayerChart:
    data = hours.assign(flagged=hours[f"flag_{kind}"])
    x = alt.X("hour:T", title=None)
    color = alt.Color("model:N", title="Model")
    tooltip = [alt.Tooltip("hour:T", format="%Y-%m-%d %H:00"), "model:N",
               alt.Tooltip(f"{column}:Q", title="value", format=",.4g"),
               alt.Tooltip(f"{baseline}:Q", title="baseline", format=",.4g")]
    line = alt.Chart(data).mark_line(strokeWidth=1.3).encode(x, alt.Y(f"{column}:Q", title=title), color, tooltip=tooltip)
    base = alt.Chart(data).mark_line(strokeDash=[5, 4], strokeWidth=1, opacity=0.8).encode(
        x, alt.Y(f"{baseline}:Q"), color, tooltip=tooltip)
    # Flagged hours: red AND a different shape (diamond), so colour is not the only signal.
    flags = alt.Chart(data[data.flagged]).mark_point(shape="diamond", filled=True, size=110, color="#d62728",
                                                     stroke="black", strokeWidth=0.6).encode(
        x, alt.Y(f"{column}:Q"), tooltip=tooltip + [alt.Tooltip("model:N", title="flagged")])
    return (line + base + flags).properties(height=220)


st.caption("Solid line: hourly value. Dashed line: baseline (median of the previous 72 hours). "
           "◆ Red diamond: flagged hour. Hours not judged (too few calls or too little history) have no baseline.")
left, right = st.columns(2)
for i, (title, (column, baseline, kind)) in enumerate(dd.CHARTS.items()):
    with (left if i % 2 == 0 else right):
        st.markdown(f"**{title}**")
        st.altair_chart(metric_chart(title, column, baseline, kind), width="stretch")

# ---------------------------------------------------------------- 4. anomalies

st.subheader(f"Detected anomalies ({len(flagged)})")
if flagged.empty:
    st.write("No hours were flagged for these filters.")
else:
    st.dataframe(flagged, hide_index=True, width="stretch")

# ---------------------------------------------------------------- 5. data quality

st.subheader("Data quality (whole dataset, not filtered)")
q1, q2, q3, q4 = st.columns(4)
q1.metric("Raw rows loaded", f"{quality['raw']:,}", help=f"from {quality['files']} files")
q2.metric("Clean rows", f"{quality['clean']:,}")
q3.metric("Duplicates removed", f"{quality['duplicates']:,}")
q4.metric("Quarantined rows", f"{quality['quarantined']:,}")
if not quality["by_reason"].empty:
    st.altair_chart(alt.Chart(quality["by_reason"]).mark_bar().encode(
        alt.X("rows:Q", title="Quarantined rows"), alt.Y("reason:N", title=None, sort="-x"),
        tooltip=["reason:N", "rows:Q"]).properties(height=260), width="stretch")

# ---------------------------------------------------------------- 6. evaluation

st.subheader("How well does detection work? (synthetic evaluation)")
try:
    st.markdown(dd.evaluation_sections())
    st.caption("Shown from docs/EVALUATION.md, so the numbers live in one place.")
except dd.DashboardDataError as exc:
    st.info(str(exc))
