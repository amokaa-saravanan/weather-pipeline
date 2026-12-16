import os, sqlite3
import pandas as pd
import streamlit as st

DB = os.getenv("WEATHER_DB", "/data/weather.db")
st.set_page_config(page_title="Weather Pipeline", layout="wide")
st.title("Kafka + Airflow weather pipeline")


def q(sql):
    try:
        c = sqlite3.connect(f"file:{DB}?mode=ro", uri=True, timeout=10)
        df = pd.read_sql_query(sql, c)
        c.close()
        return df
    except Exception:
        return pd.DataFrame()


@st.fragment(run_every=15)
def view():
    latest = q("""SELECT r.city, r.ts, r.temperature, r.humidity, r.wind_speed, r.precipitation
                  FROM weather_raw r JOIN (SELECT city, MAX(ts) m FROM weather_raw GROUP BY city) x
                  ON r.city = x.city AND r.ts = x.m ORDER BY r.city""")
    if latest.empty:
        st.info("No data yet. Wait for the `weather_etl` DAG in Airflow (port 8080) to run (every 5 min), "
                "or trigger it manually.")
        return
    total = q("SELECT COUNT(*) n FROM weather_raw")["n"][0]
    a, b, c = st.columns(3)
    a.metric("Rows loaded via Kafka→Airflow", int(total))
    b.metric("Hottest now", f"{latest.temperature.max()} °C",
             latest.loc[latest.temperature.idxmax(), "city"])
    c.metric("Latest reading (UTC)", latest.ts.max()[11:19])

    st.subheader("Current conditions")
    st.dataframe(latest, use_container_width=True, hide_index=True)

    hist = q("SELECT city, ts, temperature FROM weather_raw ORDER BY ts DESC LIMIT 1500")
    if not hist.empty:
        hist["ts"] = pd.to_datetime(hist["ts"])
        st.subheader("Temperature over time")
        st.line_chart(hist.pivot_table(index="ts", columns="city", values="temperature"))

    left, right = st.columns(2)
    with left:
        st.subheader("Last-hour stats (Airflow output)")
        st.dataframe(q("SELECT * FROM city_stats"), use_container_width=True, hide_index=True)
    with right:
        st.subheader("Recent alerts")
        st.dataframe(q("SELECT * FROM alerts ORDER BY ts DESC LIMIT 20"),
                     use_container_width=True, hide_index=True)


view()
