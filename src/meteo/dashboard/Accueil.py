from pathlib import Path

import streamlit as st

from meteo.dashboard.common import query_df

PAGES = [
    ("pages/1_Historique.py", "Historique : courbes et statistiques journalières (PostgreSQL)"),
    ("pages/2_Temps_reel.py", "Temps réel : dernières mesures, classements et alertes (Redis)"),
    ("pages/3_Qualite_des_donnees.py", "Qualité des données : rejets et exécutions du batch (PostgreSQL)"),
]

st.set_page_config(page_title="Pipeline météo", layout="wide")
st.title("Pipeline météo")
st.write(
    "La météo et la qualité de l'air de huit villes françaises, chargées par lots depuis Open-Meteo, "
    "diffusées en continu dans Kafka, puis stockées dans PostgreSQL (historique) et Redis (temps réel)."
)

counts = query_df("""
    SELECT (SELECT count(*) FROM weather_measurement) AS weather,
           (SELECT count(*) FROM air_quality_measurement) AS air_quality,
           GREATEST((SELECT max(observed_at) FROM weather_measurement),
                    (SELECT max(observed_at) FROM air_quality_measurement)) AS last_observed_at
""").iloc[0]

col1, col2, col3 = st.columns(3)
col1.metric("Mesures météo", f"{counts['weather']:,}".replace(",", " "))
col2.metric("Mesures de qualité de l'air", f"{counts['air_quality']:,}".replace(",", " "))
last = counts["last_observed_at"]
col3.metric("Dernière mesure (UTC)", "aucune" if last is None else f"{last:%d/%m %H:%M}")

runs = query_df("""
    SELECT run_id, started_at, status, rows_read, rows_inserted, rows_rejected
    FROM batch_run ORDER BY run_id DESC LIMIT 1
""")
if runs.empty:
    st.info("Aucune exécution du batch pour l'instant.")
else:
    run = runs.iloc[0]
    st.write(
        f"Dernier batch : n° {run['run_id']} du {run['started_at']:%d/%m/%Y %H:%M}, statut **{run['status']}**, "
        f"{run['rows_read']} lignes lues, {run['rows_inserted']} insérées, {run['rows_rejected']} rejetées."
    )

st.subheader("Pages")
here = Path(__file__).parent
for path, label in PAGES:
    if (here / path).exists():
        st.page_link(path, label=label)
