from datetime import datetime, time, timedelta, timezone

import streamlit as st
from psycopg import sql

from meteo.dashboard.common import CITY_NAMES, COLUMN_LABELS, DATASET_LABELS, query_df
from meteo.db import TABLES
from meteo.transform import COLUMNS

st.set_page_config(page_title="Historique", layout="wide")
st.title("Historique")

dataset = st.radio("Jeu de données", list(DATASET_LABELS), format_func=DATASET_LABELS.get, horizontal=True)
column = st.selectbox("Variable", COLUMNS[dataset], format_func=COLUMN_LABELS.get)
cities = st.multiselect("Villes", list(CITY_NAMES), default=list(CITY_NAMES), format_func=CITY_NAMES.get)

if column not in COLUMNS[dataset]:
    st.stop()
table = sql.Identifier(TABLES[dataset])
value = sql.Identifier(column)

bounds = query_df(sql.SQL("SELECT min(observed_at) AS first, max(observed_at) AS last FROM {}").format(table)).iloc[0]
if bounds["first"] is None:
    st.info("Aucune mesure en base pour ce jeu de données.")
    st.stop()
first, last = bounds["first"].date(), bounds["last"].date()
period = st.date_input("Période", value=(max(first, last - timedelta(days=7)), last),
                       min_value=first, max_value=last, format="DD/MM/YYYY")
if not cities or len(period) != 2:
    st.info("Choisissez au moins une ville et une période complète.")
    st.stop()

start = datetime.combine(period[0], time.min, tzinfo=timezone.utc)
end = datetime.combine(period[1] + timedelta(days=1), time.min, tzinfo=timezone.utc)
params = {"cities": cities, "start": start, "end": end}
where = sql.SQL("WHERE city_id = ANY(%(cities)s) AND observed_at >= %(start)s AND observed_at < %(end)s")

series = query_df(
    sql.SQL("SELECT observed_at, city_id, {value} AS value FROM {table} {where} ORDER BY observed_at")
    .format(value=value, table=table, where=where),
    params,
)
if series.empty:
    st.info("Aucune mesure sur cette période.")
    st.stop()

series["ville"] = series["city_id"].map(CITY_NAMES)
st.subheader(COLUMN_LABELS[column])
st.line_chart(series.pivot(index="observed_at", columns="ville", values="value"))

daily = query_df(
    sql.SQL("""
        SELECT date_trunc('day', observed_at)::date AS jour, city_id,
               min({value}) AS minimum, round(avg({value})::numeric, 2) AS moyenne, max({value}) AS maximum
        FROM {table} {where}
        GROUP BY 1, 2 ORDER BY 1 DESC, 2
    """).format(value=value, table=table, where=where),
    params,
)
daily.insert(1, "ville", daily.pop("city_id").map(CITY_NAMES))
st.subheader("Statistiques journalières")
st.dataframe(daily, hide_index=True)
