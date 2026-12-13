import pandas as pd
import psycopg
import streamlit as st

from meteo import config, db, redis_store

CITY_NAMES = {c.city_id: c.name for c in config.CITIES}

DATASET_LABELS = {"weather": "Météo", "air_quality": "Qualité de l'air"}

COLUMN_LABELS = {
    "temperature_c": "Température (°C)",
    "apparent_temperature_c": "Température ressentie (°C)",
    "relative_humidity_pct": "Humidité relative (%)",
    "precipitation_mm": "Précipitations (mm)",
    "wind_speed_kmh": "Vent moyen (km/h)",
    "wind_gusts_kmh": "Rafales (km/h)",
    "wind_direction_deg": "Direction du vent (°)",
    "pressure_hpa": "Pression (hPa)",
    "cloud_cover_pct": "Nébulosité (%)",
    "weather_code": "Code météo WMO",
    "pm10_ugm3": "PM10 (µg/m³)",
    "pm2_5_ugm3": "PM2,5 (µg/m³)",
    "nitrogen_dioxide_ugm3": "Dioxyde d'azote (µg/m³)",
    "ozone_ugm3": "Ozone (µg/m³)",
    "european_aqi": "Indice européen (EAQI)",
}


@st.cache_resource
def postgres():
    conn = db.connect()
    conn.autocommit = True
    return conn


@st.cache_resource
def redis_client():
    return redis_store.connect()


def query_df(sql, params=None):
    try:
        cur = postgres().execute(sql, params)
    except psycopg.OperationalError:
        postgres.clear()
        cur = postgres().execute(sql, params)
    columns = [d.name for d in cur.description]
    return pd.DataFrame(cur.fetchall(), columns=columns)
