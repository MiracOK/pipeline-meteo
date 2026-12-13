import json
from datetime import datetime, timezone

import pandas as pd
import streamlit as st

from meteo.alerts import RULES
from meteo.dashboard.common import CITY_NAMES, redis_client
from meteo.redis_store import RANKINGS, latest_key

ALERT_LABELS = {code: label for code, label, *_ in RULES}
RANKING_TITLES = {"temperature": "Températures (°C)", "wind": "Vent moyen (km/h)", "aqi": "Indice européen de qualité de l'air"}

st.set_page_config(page_title="Temps réel", layout="wide")
st.title("Temps réel")
st.caption("Lu uniquement dans Redis, actualisé toutes les 5 secondes.")


def number(value, unit="", digits=1):
    if value in (None, ""):
        return "–"
    return f"{float(value):.{digits}f}{unit}"


def consumer_status(rds):
    heartbeat = rds.get("meteo:consumer:heartbeat")
    if heartbeat is None:
        st.warning("Le consommateur n'a encore traité aucun message.")
        return
    age = (datetime.now(timezone.utc) - datetime.fromisoformat(heartbeat)).total_seconds()
    if age < 60:
        st.success(f"Consommateur actif : dernier message il y a {age:.0f} s.")
    else:
        st.error(f"Consommateur inactif : dernier message il y a {age / 60:.0f} min.")


def city_cards(rds):
    for city_id, name in CITY_NAMES.items():
        latest = rds.hgetall(latest_key(city_id))
        with st.container(border=True):
            title, temperature, apparent, wind, aqi = st.columns([2, 1, 1, 1.3, 0.7])
            title.markdown(f"**{name}**")
            if not latest:
                title.caption("pas encore de mesure")
                continue
            observed_at = latest.get("weather_observed_at")
            if observed_at:
                title.caption(f"mesure du {datetime.fromisoformat(observed_at):%d/%m/%Y à %H:%M} UTC")
            temperature.metric("Température", number(latest.get("temperature_c"), " °C"))
            apparent.metric("Ressenti", number(latest.get("apparent_temperature_c"), " °C"))
            wind.metric("Vent", number(latest.get("wind_speed_kmh"), " km/h"))
            aqi.metric("EAQI", number(latest.get("european_aqi"), digits=0))


def rankings(rds):
    columns = st.columns(len(RANKINGS))
    for column, name in zip(columns, RANKINGS):
        ranking = rds.zrevrange(f"meteo:rank:{name}", 0, -1, withscores=True)
        column.markdown(f"**{RANKING_TITLES[name]}**")
        rows = [{"ville": CITY_NAMES.get(city, city), "valeur": score} for city, score in ranking]
        column.dataframe(pd.DataFrame(rows), hide_index=True)


def alerts(rds):
    left, right = st.columns(2)
    left.markdown("**Alertes actives**")
    active = [
        {"ville": CITY_NAMES.get(city, city), "alerte": a["label"], "valeur": a["value"], "seuil": a["threshold"]}
        for city, raw in sorted(rds.hgetall("meteo:alerts:active").items())
        for a in json.loads(raw)
    ]
    if active:
        left.dataframe(pd.DataFrame(active), hide_index=True)
    else:
        left.caption("aucune alerte en cours")

    right.markdown("**20 dernières alertes**")
    log = []
    for member in rds.zrevrange("meteo:alerts:log", 0, 19):
        city, code, observed_at = member.split("|", 2)
        log.append({"date (UTC)": f"{datetime.fromisoformat(observed_at):%d/%m %H:%M}",
                    "ville": CITY_NAMES.get(city, city), "alerte": ALERT_LABELS.get(code, code)})
    if log:
        right.dataframe(pd.DataFrame(log), hide_index=True)
    else:
        right.caption("journal vide")


def counters(rds):
    stats = rds.hgetall("meteo:stats")
    distinct = sum(rds.pfcount(f"meteo:distinct:{city}") for city in CITY_NAMES)
    columns = st.columns(4)
    columns[0].metric("Messages traités", stats.get("messages_ok", 0))
    columns[1].metric("Messages rejetés", stats.get("messages_rejected", 0))
    columns[2].metric("Dont météo / air", f"{stats.get('ok_weather', 0)} / {stats.get('ok_air_quality', 0)}")
    columns[3].metric("Mesures distinctes (HyperLogLog)", distinct)


@st.fragment(run_every=5)
def live():
    rds = redis_client()
    consumer_status(rds)
    city_cards(rds)
    st.subheader("Classements")
    rankings(rds)
    st.subheader("Alertes")
    alerts(rds)
    st.subheader("Compteurs")
    counters(rds)


live()
