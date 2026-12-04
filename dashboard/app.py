"""Streamlit dashboard: `uv run streamlit run dashboard/app.py`."""

import os
from pathlib import Path

import altair as alt
import duckdb
import streamlit as st

DB = Path(os.getenv("WW_DUCKDB_PATH", Path(__file__).resolve().parents[1] / "data/warehouse.duckdb"))

st.set_page_config(page_title="Walla Walla Valley Streamflow", layout="wide")
st.title("Walla Walla Valley streamflow")
st.caption("USGS daily mean discharge (cfs). Provisional data is subject to revision.")

if not DB.exists():
    st.warning(f"No warehouse at {DB}. Run `make run` (or `make demo` for synthetic data).")
    st.stop()


@st.cache_data(ttl=600)
def load():
    with duckdb.connect(str(DB), read_only=True) as con:
        daily = con.sql("select * from marts.mart_streamflow_daily").df()
        gaps = con.sql("select * from marts.mart_streamflow_gaps").df()
    return daily, gaps


daily, gaps = load()
if daily.empty:
    st.info("Warehouse is empty.")
    st.stop()

sites = sorted(daily["location_name"].dropna().unique())
pick = st.multiselect("Gauges", sites, default=sites)
lo, hi = daily["observation_date"].min(), daily["observation_date"].max()
start, end = st.slider("Date range", min_value=lo.to_pydatetime(), max_value=hi.to_pydatetime(),
                       value=(lo.to_pydatetime(), hi.to_pydatetime()), format="YYYY-MM-DD")
d = daily[daily["location_name"].isin(pick)
          & daily["observation_date"].between(start, end)]

latest = d.sort_values("observation_date").groupby("location_name").tail(1)
cols = st.columns(max(len(latest), 1))
for col, (_, r) in zip(cols, latest.iterrows()):
    has_baseline = r.pct_of_median == r.pct_of_median  # NaN-safe
    col.metric(r.location_name, f"{r.discharge_cfs:,.0f} cfs",
               f"{r.pct_of_median:.0f}% of median" if has_baseline else None, delta_color="off")
    if not has_baseline:
        col.caption("No seasonal baseline yet (needs another water year).")

base = alt.Chart(d).encode(x=alt.X("observation_date:T", title=None))
line = base.mark_line().encode(
    y=alt.Y("discharge_7d_avg:Q", title="7-day avg discharge (cfs)"),
    color=alt.Color("location_name:N", title="Gauge"),
    tooltip=["location_name", "observation_date:T", "discharge_cfs", "discharge_7d_avg",
             "pct_of_median", "approval_status"],
)
season_days = d.loc[d["is_irrigation_season"], ["observation_date"]].drop_duplicates()
irrigation = (
    alt.Chart(season_days)
    .transform_calculate(next_day="timeOffset('date', datum.observation_date, 1)")
    .mark_rect(opacity=0.08, color="gray")
    .encode(x="observation_date:T", x2="next_day:T")
)
anoms = base.transform_filter("datum.is_anomaly").mark_point(shape="triangle", size=70).encode(
    y="discharge_cfs:Q", color="location_name:N")
st.altair_chart((irrigation + line + anoms).properties(height=380), width="stretch")
st.caption("Shaded: irrigation season (Apr-Oct). Triangles: >3 sigma vs. trailing 30 days (log scale).")

c1, c2 = st.columns(2)
with c1:
    st.subheader("Data status")
    st.dataframe(
        d.groupby("location_name").agg(
            days=("observation_date", "count"),
            provisional=("is_provisional", "sum"),
            revised=("was_revised", "sum"),
            estimated=("is_estimated", "sum"),
        ),
        width="stretch",
    )
with c2:
    st.subheader("Missing days")
    st.dataframe(gaps.sort_values("observation_date", ascending=False).head(50),
                 width="stretch", hide_index=True)
