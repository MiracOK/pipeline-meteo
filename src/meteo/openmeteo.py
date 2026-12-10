from meteo.http_client import get_json

WEATHER_URL = "https://api.open-meteo.com/v1/forecast"
AIR_QUALITY_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"

WEATHER_VARIABLES = {
    "temperature_2m": "temperature_c",
    "apparent_temperature": "apparent_temperature_c",
    "relative_humidity_2m": "relative_humidity_pct",
    "precipitation": "precipitation_mm",
    "wind_speed_10m": "wind_speed_kmh",
    "wind_gusts_10m": "wind_gusts_kmh",
    "wind_direction_10m": "wind_direction_deg",
    "pressure_msl": "pressure_hpa",
    "cloud_cover": "cloud_cover_pct",
    "weather_code": "weather_code",
}

AIR_QUALITY_VARIABLES = {
    "pm10": "pm10_ugm3",
    "pm2_5": "pm2_5_ugm3",
    "nitrogen_dioxide": "nitrogen_dioxide_ugm3",
    "ozone": "ozone_ugm3",
    "european_aqi": "european_aqi",
}

DATASETS = {
    "weather": {"url": WEATHER_URL, "variables": WEATHER_VARIABLES},
    "air_quality": {"url": AIR_QUALITY_URL, "variables": AIR_QUALITY_VARIABLES},
}


def _location_params(cities):
    return {
        "latitude": ",".join(str(c.latitude) for c in cities),
        "longitude": ",".join(str(c.longitude) for c in cities),
        "timezone": "GMT",
    }


def history_request(dataset, city, start_date, end_date):
    spec = DATASETS[dataset]
    params = _location_params([city])
    params.update(
        hourly=",".join(spec["variables"]),
        start_date=start_date.isoformat(),
        end_date=end_date.isoformat(),
    )
    return spec["url"], params


def fetch_history(dataset, city, start_date, end_date):
    url, params = history_request(dataset, city, start_date, end_date)
    return url, params, get_json(url, params)


def fetch_current(dataset, cities):
    spec = DATASETS[dataset]
    params = _location_params(cities)
    params["current"] = ",".join(spec["variables"])
    data = get_json(spec["url"], params)
    if isinstance(data, dict):
        data = [data]
    return list(zip(cities, data))
