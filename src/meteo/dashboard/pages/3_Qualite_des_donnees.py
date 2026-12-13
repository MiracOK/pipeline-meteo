import streamlit as st

from meteo.dashboard.common import CITY_NAMES, query_df

st.set_page_config(page_title="Qualité des données", layout="wide")
st.title("Qualité des données")

st.subheader("Rejets par pipeline et par motif")
by_reason = query_df(r"""
    SELECT CASE pipeline WHEN 'batch' THEN 'lots' ELSE 'flux' END AS pipeline,
           regexp_replace(reason, '\s*[:(].*$', '') AS motif,
           count(*) AS rejets
    FROM rejected_record
    GROUP BY 1, 2
    ORDER BY 3 DESC
""")
if by_reason.empty:
    st.info("Aucun rejet enregistré.")
else:
    st.bar_chart(by_reason, x="motif", y="rejets", color="pipeline", horizontal=True)

st.subheader("50 derniers rejets")
latest = query_df("""
    SELECT rejected_at, pipeline, reason, city_id, observed_at, payload::text AS payload
    FROM rejected_record
    ORDER BY rejected_at DESC, reject_id DESC
    LIMIT 50
""")
latest["city_id"] = latest["city_id"].map(lambda c: CITY_NAMES.get(c, c))
st.dataframe(
    latest.rename(columns={"rejected_at": "rejeté le", "reason": "raison", "city_id": "ville", "observed_at": "mesure du"}),
    hide_index=True,
)

st.subheader("Exécutions du batch")
runs = query_df("""
    SELECT run_id, started_at, finished_at, status, rows_read, rows_inserted, rows_updated, rows_unchanged, rows_rejected
    FROM batch_run
    ORDER BY run_id DESC
""")
st.dataframe(
    runs.rename(columns={
        "run_id": "n°", "started_at": "début", "finished_at": "fin", "status": "statut", "rows_read": "lues",
        "rows_inserted": "insérées", "rows_updated": "mises à jour", "rows_unchanged": "inchangées", "rows_rejected": "rejetées",
    }),
    hide_index=True,
)

st.subheader("Mesures par source")
sources = query_df("""
    SELECT 'Météo' AS table, source, count(*) AS mesures FROM weather_measurement GROUP BY source
    UNION ALL
    SELECT 'Qualité de l''air', source, count(*) FROM air_quality_measurement GROUP BY source
""")
st.dataframe(sources.pivot(index="table", columns="source", values="mesures").fillna(0).astype(int))
