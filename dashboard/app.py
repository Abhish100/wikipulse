from pathlib import Path

import altair as alt
import duckdb
import streamlit as st

DB = Path(__file__).resolve().parent.parent / "wikipulse.duckdb"
COLORS = alt.Scale(domain=["Non-bot", "Bot"], range=["#2a78d6", "#eb6834"])

st.set_page_config(page_title="WikiPulse", layout="wide")


def query(sql):
    # Open, read and close, so the database is not kept locked.
    con = duckdb.connect(str(DB), read_only=True)
    try:
        return con.execute(sql).df()
    finally:
        con.close()


st.title("WikiPulse")
st.caption("Activity in the Wikimedia events collected by this pipeline. Times are in UTC.")

totals = query("""
    SELECT count(*) AS events,
           100.0 * count(*) FILTER (WHERE is_bot) / nullif(count(*), 0) AS bot_pct,
           count(DISTINCT wiki) AS wikis,
           max(event_time_utc) AS latest
    FROM silver_wiki_events
""").iloc[0]

if totals["events"] == 0:
    st.warning("No data yet. Load bronze and run dbt first.")
    st.stop()

a, b, c = st.columns(3)
a.metric("Events collected", f"{int(totals['events']):,}")
b.metric("Bot share", f"{totals['bot_pct']:.1f}%")
c.metric("Wikis seen", f"{int(totals['wikis']):,}")
st.caption(f"Latest event: {totals['latest']:%d %b %Y, %H:%M} UTC")


def stacked(df):
    return df.melt(
        id_vars=[df.columns[0]], var_name="Type", value_name="Events"
    )


# Busiest wikis
top_n = st.slider("Number of wikis to show", 5, 20, 10)
wikis = query(f"""
    SELECT wiki, non_bot_events AS "Non-bot", bot_events AS "Bot"
    FROM gold_wiki_activity
    ORDER BY total_events DESC, wiki
    LIMIT {int(top_n)}
""")

st.subheader("Busiest wikis")
st.altair_chart(
    alt.Chart(stacked(wikis))
    .mark_bar(stroke="white", strokeWidth=1)
    .encode(
        x=alt.X("Events:Q", title="Events"),
        y=alt.Y("wiki:N", sort=list(wikis["wiki"]), title=None),
        color=alt.Color("Type:N", scale=COLORS, title=None),
        order=alt.Order("Type:N", sort="descending"),
        tooltip=["wiki:N", "Type:N", alt.Tooltip("Events:Q", format=",")],
    ),
    width="stretch",
)

# Events over time
minutes = query("""
    SELECT event_minute,
           total_events - bot_events AS "Non-bot",
           bot_events AS "Bot"
    FROM gold_events_per_minute
    WHERE event_minute > (SELECT max(event_minute) FROM gold_events_per_minute)
                         - INTERVAL 60 MINUTE
    ORDER BY event_minute
""")

st.subheader("Collected events per minute")
st.caption("The 60 minutes up to the latest event. Gaps mean no collected data; some minutes may be partial.")
st.altair_chart(
    alt.Chart(stacked(minutes))
    .mark_bar()
    .encode(
        x=alt.X("yearmonthdatehoursminutes(event_minute):T", title="Time (UTC)",
                axis=alt.Axis(format="%H:%M")),
        y=alt.Y("Events:Q", title="Events"),
        color=alt.Color("Type:N", scale=COLORS, title=None),
        order=alt.Order("Type:N", sort="descending"),
        tooltip=[
            alt.Tooltip("yearmonthdatehoursminutes(event_minute):T", title="UTC", format="%H:%M"),
            "Type:N",
            alt.Tooltip("Events:Q", format=","),
        ],
    ),
    width="stretch",
)

with st.expander("View the data as tables"):
    st.dataframe(wikis, hide_index=True)
    st.dataframe(minutes, hide_index=True)
